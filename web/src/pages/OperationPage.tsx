import { type FormEvent, useEffect, useState } from "react";

import {
  acknowledgeOperation,
  cancelOperation,
  getOperation,
  getReadiness,
  retryOperation,
} from "../api/client";
import type {
  OperationDetail,
  OperationEvent,
  OperationSummary,
} from "../api/contracts";
import { subscribeToOperation, type EventStreamState } from "../api/events";
import { ErrorState, LoadingState } from "../components/AsyncState";
import { StatusPill } from "../components/StatusPill";
import { useApi, type Loadable } from "../hooks/useApi";
import { formatDate, sentenceCase, shortId } from "../utils/format";
import { AppLink } from "../utils/router";

const ACTIVE_STATUSES = new Set(["queued", "running", "cancel_requested"]);
const TERMINAL_STATUSES = new Set(["succeeded", "failed", "cancelled", "interrupted"]);

export function OperationPage({ operationId }: { readonly operationId: string }) {
  const [operation, setOperation] = useState<Loadable<OperationDetail>>({ status: "loading" });
  const [streamState, setStreamState] = useState<EventStreamState>("closed");
  const [streamError, setStreamError] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const [actionFeedback, setActionFeedback] = useState<string | null>(null);
  const [pendingAction, setPendingAction] = useState<
    "acknowledge" | "cancel" | "retry" | null
  >(null);
  const [costConfirmed, setCostConfirmed] = useState(false);
  const [createdRetry, setCreatedRetry] = useState<OperationSummary | null>(null);
  const readiness = useApi(getReadiness, `operation-readiness-${operationId}`);

  useEffect(() => {
    const controller = new AbortController();
    setOperation({ status: "loading" });
    setStreamError(null);
    setActionError(null);
    setActionFeedback(null);
    setCostConfirmed(false);
    setCreatedRetry(null);
    void getOperation(operationId, controller.signal)
      .then((detail) => setOperation({ status: "ready", data: detail }))
      .catch((error: unknown) => {
        if (!(error instanceof DOMException && error.name === "AbortError")) {
          setOperation({
            status: "error",
            error: error instanceof Error ? error : new Error("Unknown local service error."),
          });
        }
      });
    return () => controller.abort();
  }, [operationId]);

  const streamOperationId =
    operation.status === "ready" && ACTIVE_STATUSES.has(operation.data.status)
      ? operation.data.id
      : null;

  useEffect(() => {
    if (streamOperationId === null) {
      setStreamState("closed");
      return;
    }
    const subscription = subscribeToOperation(
      streamOperationId,
      (event) => {
        setOperation((current) => mergeOperationEvent(current, event));
        if (event.status !== null && TERMINAL_STATUSES.has(event.status)) {
          void getOperation(streamOperationId)
            .then((detail) => {
              setOperation((current) =>
                current.status === "ready" && current.data.id === detail.id
                  ? { status: "ready", data: detail }
                  : current,
              );
            })
            .catch((error: unknown) => {
              setStreamError(
                error instanceof Error
                  ? error.message
                  : "Oracle could not refresh the terminal operation record.",
              );
            });
        }
      },
      setStreamState,
    );
    return () => subscription.close();
  }, [streamOperationId]);

  if (operation.status === "loading") {
    return <LoadingState label={`Loading operation ${shortId(operationId)}`} />;
  }
  if (operation.status === "error") {
    return <ErrorState title="This operation is unavailable" error={operation.error} />;
  }

  const detail = operation.data;
  const isTerminal = TERMINAL_STATUSES.has(detail.status);
  const csrfToken = readiness.status === "ready" ? readiness.data.csrf_token : undefined;
  const forecastRetryBlocked =
    detail.kind === "forecast" &&
    readiness.status === "ready" &&
    readiness.data.status === "blocked";
  const operationWorkerBlocked =
    readiness.status === "ready" &&
    readiness.data.checks.some(
      (check) => check.id === "operation_worker" && check.status === "blocked",
    );
  const storedLiveCostConfirmation =
    detail.kind === "forecast" ? liveCostConfirmation(detail) : null;
  const orderedEvents = [...detail.events].sort((left, right) => left.sequence - right.sequence);

  async function acknowledgeTerminal() {
    if (csrfToken === undefined) {
      setActionError("System readiness must finish before this operation can be acknowledged.");
      return;
    }
    setPendingAction("acknowledge");
    setActionError(null);
    setActionFeedback(null);
    try {
      const updated = await acknowledgeOperation(detail.id, csrfToken);
      setOperation({ status: "ready", data: updated });
      setActionFeedback("Terminal state acknowledged.");
    } catch (error: unknown) {
      setActionError(
        error instanceof Error ? error.message : "Oracle could not acknowledge this operation.",
      );
    } finally {
      setPendingAction(null);
    }
  }

  async function requestCancellation() {
    if (csrfToken === undefined) {
      setActionError("System readiness must finish before cancellation can be requested.");
      return;
    }
    setPendingAction("cancel");
    setActionError(null);
    setActionFeedback(null);
    try {
      const updated = await cancelOperation(detail.id, csrfToken);
      setOperation((current) =>
        current.status === "ready"
          ? { status: "ready", data: { ...current.data, ...updated } }
          : current,
      );
      setActionFeedback("Cancellation requested. The worker will stop at a safe boundary.");
    } catch (error: unknown) {
      setActionError(
        error instanceof Error
          ? error.message
          : "Oracle could not request cancellation for this operation.",
      );
    } finally {
      setPendingAction(null);
    }
  }

  async function submitRetry(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (operationWorkerBlocked) {
      setActionError("Retry is disabled while the operation worker check is blocked.");
      return;
    }
    if (detail.kind === "forecast" && storedLiveCostConfirmation === null) {
      setActionError("Forecast retry is disabled because the historical cost record is incomplete.");
      return;
    }
    if (detail.kind === "forecast" && !costConfirmed) {
      setActionError("Confirm the live provider cost before retrying this forecast.");
      return;
    }
    if (csrfToken === undefined) {
      setActionError("System readiness must finish before this operation can be retried.");
      return;
    }
    setPendingAction("retry");
    setActionError(null);
    setActionFeedback(null);
    try {
      const response = await retryOperation(
        detail.id,
        {
          idempotency_key: crypto.randomUUID(),
          confirm_live_cost: detail.kind === "forecast" ? costConfirmed : false,
        },
        csrfToken,
      );
      setCreatedRetry(response.operation);
      setOperation((current) =>
        current.status === "ready"
          ? {
              status: "ready",
              data: {
                ...current.data,
                lineage: {
                  ...current.data.lineage,
                  retried_by_operation_id: response.operation.id,
                },
              },
            }
          : current,
      );
      setActionFeedback(`Retry created as ${response.operation.id}.`);
      setCostConfirmed(false);
    } catch (error: unknown) {
      setActionError(
        error instanceof Error ? error.message : "Oracle could not retry this operation.",
      );
    } finally {
      setPendingAction(null);
    }
  }

  return (
    <>
      <header className="page-header record-header operation-detail-header">
        <div>
          <div className="record-context">
            <AppLink to="/" className="back-link">
              Active work
            </AppLink>
            <span>Attempt {detail.lineage.attempt}</span>
            <span>Created {formatDate(detail.created_at)}</span>
          </div>
          <h1 className="operation-title">{detail.market ?? `${sentenceCase(detail.kind)} operation`}</h1>
          <p className="operation-identifier">{detail.id}</p>
        </div>
        <div className="run-status">
          <StatusPill status={detail.status} />
          {detail.error_type !== null && <strong>{detail.error_type}</strong>}
          {detail.error_message !== null && <p>{detail.error_message}</p>}
        </div>
      </header>

      <OperationLineage detail={detail} />

      <div className="operation-detail-grid">
        <section className="instrument-section" aria-labelledby="event-timeline-heading">
          <div className="section-heading">
            <h2 id="event-timeline-heading">Persisted event timeline</h2>
            {streamOperationId !== null && (
              <span aria-live="polite">
                {streamState === "open" ? "Live event feed" : "Reconnecting to event feed"}
              </span>
            )}
          </div>
          <p className="timeline-intro">
            Sequence reflects durable write order. Event payloads are sanitized by the local API.
          </p>
          {streamError !== null && <p className="inline-error" role="alert">{streamError}</p>}
          {orderedEvents.length === 0 ? (
            <p className="muted">No durable events were recorded.</p>
          ) : (
            <ol className="operation-timeline" aria-label="Persisted operation events">
              {orderedEvents.map((event) => <OperationTimelineEvent key={event.sequence} event={event} />)}
            </ol>
          )}
        </section>

        <aside className="operation-sidecar" aria-label="Operation state and actions">
          <section className="operation-facts" aria-labelledby="operation-state-heading">
            <div className="section-heading">
              <h2 id="operation-state-heading">Operation state</h2>
            </div>
            <dl className="provenance-list">
              <div><dt>Kind</dt><dd>{sentenceCase(detail.kind)}</dd></div>
              <div><dt>Current stage</dt><dd>{detail.current_stage === null ? "None" : sentenceCase(detail.current_stage)}</dd></div>
              <div><dt>Started</dt><dd>{formatDate(detail.started_at)}</dd></div>
              <div><dt>Completed</dt><dd>{formatDate(detail.completed_at)}</dd></div>
              <div><dt>Events</dt><dd>{detail.events.length}</dd></div>
              {detail.run_id !== null && (
                <div>
                  <dt>Forecast run</dt>
                  <dd>
                    <AppLink to={`/runs/${encodeURIComponent(detail.run_id)}`}>
                      {shortId(detail.run_id)}
                    </AppLink>
                  </dd>
                </div>
              )}
            </dl>
          </section>

          <section className="terminal-station" aria-labelledby="operation-actions-heading">
            <div className="section-heading">
              <h2 id="operation-actions-heading">Operation actions</h2>
            </div>
            {readiness.status === "loading" && (
              <p className="action-readiness" role="status">
                Loading action authorization.
              </p>
            )}
            {readiness.status === "error" && (
              <p className="inline-error" role="alert">
                Action controls are unavailable: {readiness.error.message}
              </p>
            )}
            {ACTIVE_STATUSES.has(detail.status) ? (
              <div className="terminal-action-block">
                <h3>Cancellation</h3>
                {detail.status === "cancel_requested" ? (
                  <p>Cancellation is pending. The worker will stop at a safe boundary.</p>
                ) : (
                  <>
                    <p>Request a cooperative stop. Persisted events remain available.</p>
                    <button
                      type="button"
                      className="button button-quiet"
                      disabled={csrfToken === undefined || pendingAction !== null}
                      onClick={() => void requestCancellation()}
                    >
                      {pendingAction === "cancel"
                        ? "Requesting cancellation"
                        : "Request cancellation"}
                    </button>
                  </>
                )}
              </div>
            ) : !isTerminal ? (
              <p className="muted">
                Acknowledgement and manual retry become available after this operation reaches a
                terminal state.
              </p>
            ) : (
              <>
                <div className="terminal-action-block">
                  <h3>Acknowledgement</h3>
                  {detail.acknowledgement.acknowledged ? (
                    <p>
                      Acknowledged {formatDate(detail.acknowledgement.acknowledged_at)}.
                    </p>
                  ) : (
                    <button
                      type="button"
                      className="button button-quiet"
                      disabled={csrfToken === undefined || pendingAction !== null}
                      onClick={() => void acknowledgeTerminal()}
                    >
                      {pendingAction === "acknowledge"
                        ? "Recording acknowledgement"
                        : "Acknowledge terminal state"}
                    </button>
                  )}
                </div>

                <div className="terminal-action-block">
                  <h3>Manual retry</h3>
                  {detail.lineage.retried_by_operation_id !== null ? (
                    <p>
                      Retried as{" "}
                      <AppLink
                        to={`/operations/${encodeURIComponent(detail.lineage.retried_by_operation_id)}`}
                      >
                        {shortId(detail.lineage.retried_by_operation_id)}
                      </AppLink>
                      .
                    </p>
                  ) : (
                    <form className="retry-form" onSubmit={(event) => void submitRetry(event)}>
                      {detail.kind === "forecast" && storedLiveCostConfirmation !== null ? (
                        <label className="cost-confirmation">
                          <input
                            type="checkbox"
                            checked={costConfirmed}
                            onChange={(event) => setCostConfirmed(event.target.checked)}
                            disabled={
                              pendingAction !== null ||
                              operationWorkerBlocked ||
                              forecastRetryBlocked
                            }
                          />
                          <span>{storedLiveCostConfirmation}</span>
                        </label>
                      ) : detail.kind === "forecast" ? (
                        <p className="inline-warning">
                          This operation&apos;s historical cost record is incomplete because its
                          stored confirmation is missing. Forecast retry is disabled.
                        </p>
                      ) : (
                        <p>Start a new attempt from the same sanitized request.</p>
                      )}
                      {forecastRetryBlocked && (
                        <p className="inline-error">
                          System readiness currently blocks a live forecast retry.
                        </p>
                      )}
                      {operationWorkerBlocked && (
                        <p className="inline-error">
                          The operation worker check is blocked. Retry is unavailable until the
                          worker is ready.
                        </p>
                      )}
                      <button
                        type="submit"
                        className="button button-secondary"
                        disabled={
                          pendingAction !== null ||
                          csrfToken === undefined ||
                          operationWorkerBlocked ||
                          forecastRetryBlocked ||
                          (detail.kind === "forecast" && storedLiveCostConfirmation === null) ||
                          (detail.kind === "forecast" && !costConfirmed)
                        }
                      >
                        {pendingAction === "retry" ? "Creating retry" : "Retry operation"}
                      </button>
                    </form>
                  )}
                </div>
              </>
            )}
            {actionError !== null && <p className="inline-error" role="alert">{actionError}</p>}
            {actionFeedback !== null && (
              <p className="action-feedback" role="status">
                {actionFeedback}
                {createdRetry !== null && (
                  <>
                    {" "}
                    <AppLink to={`/operations/${encodeURIComponent(createdRetry.id)}`}>
                      Open retry
                    </AppLink>
                  </>
                )}
              </p>
            )}
          </section>
        </aside>
      </div>

      <section className="instrument-section" aria-labelledby="operation-audit-heading">
        <div className="section-heading">
          <h2 id="operation-audit-heading">Sanitized operation audit</h2>
          <span>Credentials are redacted by the local API</span>
        </div>
        <div className="operation-audit-grid">
          <AuditRecord title="Request" value={detail.request} />
          {detail.result === null ? (
            <article className="audit-record">
              <h3>Result</h3>
              <p className="muted">No result payload was persisted.</p>
            </article>
          ) : (
            <AuditRecord title="Result" value={detail.result} />
          )}
        </div>
      </section>
    </>
  );
}

function OperationLineage({ detail }: { readonly detail: OperationDetail }) {
  return (
    <section className="operation-lineage" aria-labelledby="lineage-heading">
      <h2 id="lineage-heading">Retry lineage</h2>
      <dl>
        <div>
          <dt>Root</dt>
          <dd><OperationReference operationId={detail.lineage.root_operation_id} currentId={detail.id} /></dd>
        </div>
        <div>
          <dt>Source</dt>
          <dd>
            {detail.lineage.retry_of_operation_id === null
              ? "Original attempt"
              : <OperationReference operationId={detail.lineage.retry_of_operation_id} currentId={detail.id} />}
          </dd>
        </div>
        <div>
          <dt>Current</dt>
          <dd>{shortId(detail.id)}</dd>
        </div>
        <div>
          <dt>Child</dt>
          <dd>
            {detail.lineage.retried_by_operation_id === null
              ? "No retry"
              : <OperationReference operationId={detail.lineage.retried_by_operation_id} currentId={detail.id} />}
          </dd>
        </div>
      </dl>
    </section>
  );
}

function OperationReference({
  operationId,
  currentId,
}: {
  readonly operationId: string;
  readonly currentId: string;
}) {
  if (operationId === currentId) return <span>{shortId(operationId)} (current)</span>;
  return (
    <AppLink to={`/operations/${encodeURIComponent(operationId)}`}>
      {shortId(operationId)}
    </AppLink>
  );
}

function OperationTimelineEvent({ event }: { readonly event: OperationEvent }) {
  const eventStatus = event.stage_status ?? event.status;
  const label = event.stage ?? sentenceCase(event.kind.replace("operation.", ""));
  const hasPayload = Object.keys(event.payload).length > 0;
  return (
    <li>
      <span className="operation-event-sequence" aria-hidden="true">{event.sequence}</span>
      <article className="operation-event-record">
        <header>
          <div>
            <span className="sr-only">Event {event.sequence}: </span>
            <strong>{sentenceCase(label)}</strong>
            <time dateTime={event.created_at}>{formatDate(event.created_at)}</time>
          </div>
          {eventStatus !== null && <StatusPill status={eventStatus} />}
        </header>
        {event.message !== null && <p>{event.message}</p>}
        {hasPayload && (
          <details>
            <summary>Event payload</summary>
            <pre tabIndex={0}>{JSON.stringify(event.payload, null, 2)}</pre>
          </details>
        )}
      </article>
    </li>
  );
}

function AuditRecord({ title, value }: { readonly title: string; readonly value: object }) {
  return (
    <article className="audit-record">
      <h3>{title}</h3>
      <pre tabIndex={0}>{JSON.stringify(value, null, 2)}</pre>
    </article>
  );
}

function liveCostConfirmation(detail: OperationDetail): string | null {
  const confirmation = detail.request.live_cost_confirmation;
  return typeof confirmation === "string" && confirmation.trim().length > 0
    ? confirmation
    : null;
}

function mergeOperationEvent(
  current: Loadable<OperationDetail>,
  event: OperationEvent,
): Loadable<OperationDetail> {
  if (current.status !== "ready" || current.data.id !== event.operation_id) return current;
  const events = current.data.events.some((item) => item.sequence === event.sequence)
    ? current.data.events
    : [...current.data.events, event].sort((left, right) => left.sequence - right.sequence);
  return {
    status: "ready",
    data: {
      ...current.data,
      events,
      status: event.status ?? current.data.status,
      current_stage: event.stage ?? current.data.current_stage,
    },
  };
}
