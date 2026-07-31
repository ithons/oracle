import type {
  JsonObject,
  JsonValue,
  OperationEvent,
  OperationEventKind,
  OperationStageStatus,
  OperationStatus,
} from "./contracts";

export type EventStreamState = "connecting" | "open" | "closed";

export interface EventSubscription {
  close(): void;
}

const OPERATION_STATUSES = new Set<OperationStatus>([
  "queued",
  "running",
  "cancel_requested",
  "succeeded",
  "failed",
  "cancelled",
  "interrupted",
]);
const TERMINAL_STATUSES = new Set<OperationStatus>([
  "succeeded",
  "failed",
  "cancelled",
  "interrupted",
]);
const EVENT_KINDS = new Set<OperationEventKind>(["operation.status", "operation.stage"]);
const STAGE_STATUSES = new Set<OperationStageStatus>([
  "pending",
  "running",
  "completed",
  "failed",
  "skipped",
]);

export function subscribeToOperation(
  operationId: string,
  onEvent: (event: OperationEvent) => void,
  onStateChange: (state: EventStreamState) => void,
): EventSubscription {
  onStateChange("connecting");
  const source = new EventSource(
    `/api/v1/operations/${encodeURIComponent(operationId)}/events`,
  );
  source.onopen = () => onStateChange("open");
  source.onmessage = (message: MessageEvent<string>) => {
    const parsed = parseEvent(message.data);
    if (parsed !== null) {
      onEvent(parsed);
      if (parsed.status !== null && TERMINAL_STATUSES.has(parsed.status)) {
        source.close();
        onStateChange("closed");
      }
    }
  };
  source.onerror = () => onStateChange("connecting");
  return {
    close() {
      source.close();
      onStateChange("closed");
    },
  };
}

function parseEvent(value: string): OperationEvent | null {
  let payload: unknown;
  try {
    payload = JSON.parse(value) as unknown;
  } catch {
    return null;
  }
  if (
    !isRecord(payload) ||
    typeof payload.sequence !== "number" ||
    !Number.isInteger(payload.sequence) ||
    typeof payload.operation_id !== "string" ||
    !isOperationEventKind(payload.kind) ||
    !isNullableOperationStatus(payload.status) ||
    !isNullableString(payload.stage) ||
    !isNullableStageStatus(payload.stage_status) ||
    !isJsonObject(payload.payload) ||
    !isNullableString(payload.message) ||
    typeof payload.created_at !== "string"
  ) {
    return null;
  }
  return {
    sequence: payload.sequence,
    operation_id: payload.operation_id,
    kind: payload.kind,
    status: payload.status,
    stage: payload.stage,
    stage_status: payload.stage_status,
    payload: payload.payload,
    message: payload.message,
    created_at: payload.created_at,
  };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function isNullableString(value: unknown): value is string | null {
  return value === null || typeof value === "string";
}

function isOperationEventKind(value: unknown): value is OperationEventKind {
  return typeof value === "string" && EVENT_KINDS.has(value as OperationEventKind);
}

function isNullableOperationStatus(value: unknown): value is OperationStatus | null {
  return value === null ||
    (typeof value === "string" && OPERATION_STATUSES.has(value as OperationStatus));
}

function isNullableStageStatus(value: unknown): value is OperationStageStatus | null {
  return value === null ||
    (typeof value === "string" && STAGE_STATUSES.has(value as OperationStageStatus));
}

function isJsonObject(value: unknown): value is JsonObject {
  return isRecord(value) && !Array.isArray(value) && Object.values(value).every(isJsonValue);
}

function isJsonValue(value: unknown): value is JsonValue {
  if (
    value === null ||
    typeof value === "string" ||
    typeof value === "boolean"
  ) {
    return true;
  }
  if (typeof value === "number") return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isJsonValue);
  return isJsonObject(value);
}
