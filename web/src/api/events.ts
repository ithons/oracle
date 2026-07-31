import type { OperationEvent } from "./contracts";

export type EventStreamState = "connecting" | "open" | "closed";

export interface EventSubscription {
  close(): void;
}

const TERMINAL_STATUSES = new Set(["succeeded", "failed", "cancelled", "interrupted"]);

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
    typeof payload.operation_id !== "string" ||
    typeof payload.kind !== "string" ||
    typeof payload.created_at !== "string"
  ) {
    return null;
  }
  return payload as unknown as OperationEvent;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}
