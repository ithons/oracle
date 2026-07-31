import { useEffect, useState } from "react";

import { cancelOperation } from "../api/client";
import type { OperationEvent, OperationSummary } from "../api/contracts";
import { subscribeToOperation, type EventStreamState } from "../api/events";
import { formatDate, sentenceCase, shortId } from "../utils/format";
import { AppLink } from "../utils/router";
import { StatusPill } from "./StatusPill";

const ACTIVE_STATUSES = new Set(["queued", "running", "cancel_requested"]);

export function OperationRow({
  operation,
  mode,
  csrfToken,
  onChanged,
}: {
  readonly operation: OperationSummary;
  readonly mode: "live" | "snapshot";
  readonly csrfToken?: string | undefined;
  readonly onChanged: () => void;
}) {
  const [latest, setLatest] = useState<OperationEvent | null>(null);
  const [streamState, setStreamState] = useState<EventStreamState>("closed");
  const [cancelError, setCancelError] = useState<string | null>(null);
  const [cancelling, setCancelling] = useState(false);
  const liveEvent = mode === "live" ? latest : null;
  const status = liveEvent?.status ?? operation.status;
  const stage = liveEvent?.stage ?? operation.current_stage;

  useEffect(() => {
    if (mode !== "live" || !ACTIVE_STATUSES.has(operation.status)) {
      return;
    }
    const subscription = subscribeToOperation(
      operation.id,
      (event) => {
        setLatest((current) =>
          current === null || event.sequence > current.sequence ? event : current,
        );
        if (event.status !== null && !ACTIVE_STATUSES.has(event.status)) {
          onChanged();
        }
      },
      setStreamState,
    );
    return () => subscription.close();
  }, [mode, operation.id, operation.status, onChanged]);

  async function requestCancellation() {
    if (csrfToken === undefined) return;
    setCancelling(true);
    setCancelError(null);
    try {
      await cancelOperation(operation.id, csrfToken);
      onChanged();
    } catch (error: unknown) {
      setCancelError(
        error instanceof Error ? error.message : "Oracle could not request cancellation.",
      );
    } finally {
      setCancelling(false);
    }
  }

  return (
    <li className="operation-row">
      <div className="operation-id">
        <span>{sentenceCase(operation.kind)}</span>
        <strong>{operation.market ?? shortId(operation.id)}</strong>
        <small>{formatDate(operation.created_at)}</small>
      </div>
      <div className="operation-stage" aria-live="polite">
        <span>{stage === null ? "Waiting for first stage" : sentenceCase(stage)}</span>
        {mode === "live" && ACTIVE_STATUSES.has(status) && (
          <small>{streamState === "open" ? "Live stage feed" : "Reconnecting to stage feed"}</small>
        )}
        {liveEvent?.message !== null && liveEvent?.message !== undefined && (
          <small>{liveEvent.message}</small>
        )}
      </div>
      <StatusPill status={status} />
      <div className="operation-actions">
        <AppLink to={`/operations/${encodeURIComponent(operation.id)}`} className="text-link">
          Open operation
        </AppLink>
        {operation.run_id !== null && (
          <AppLink to={`/runs/${encodeURIComponent(operation.run_id)}`} className="text-link">
            Open run
          </AppLink>
        )}
        {mode === "live" && ACTIVE_STATUSES.has(status) && status !== "cancel_requested" && (
          <button
            type="button"
            className="button button-quiet"
            onClick={() => void requestCancellation()}
            disabled={csrfToken === undefined || cancelling}
            title={csrfToken === undefined ? "Reload readiness before cancelling" : undefined}
          >
            {cancelling ? "Requesting" : "Request cancel"}
          </button>
        )}
        {cancelError !== null && (
          <p className="inline-error" role="alert">
            {cancelError}
          </p>
        )}
      </div>
    </li>
  );
}
