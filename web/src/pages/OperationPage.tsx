import { type FormEvent, useEffect, useState } from "react";

import {
  acknowledgeOperation,
  ApiError,
  cancelOperation,
  getExperimentSummary,
  getOperation,
  getReadiness,
  getReplaySummary,
  preflightExperiment,
  preflightForecast,
  retryOperation,
} from "../api/client";
import type {
  ExperimentObservedUsage,
  ExperimentPreflight,
  ExperimentSummaryArtifact,
  ForecastPreflightResponse,
  JsonObject,
  JsonValue,
  OperationDetail,
  OperationEvent,
  OperationKind,
  OperationRetryRequest,
  OperationSummary,
  ReplaySummary,
} from "../api/contracts";
import { subscribeToOperation, type EventStreamState } from "../api/events";
import { ErrorState, LoadingState } from "../components/AsyncState";
import { StatusPill } from "../components/StatusPill";
import { useApi, type Loadable } from "../hooks/useApi";
import { formatDate, sentenceCase, shortId } from "../utils/format";
import { releaseIdempotencyKey, reserveIdempotencyKey } from "../utils/idempotency";
import { AppLink } from "../utils/router";

const ACTIVE_STATUSES = new Set(["queued", "running", "cancel_requested"]);
const TERMINAL_STATUSES = new Set(["succeeded", "failed", "cancelled", "interrupted"]);

function cancellationFeedback(
  operation: Pick<OperationSummary, "status" | "started_at">,
): string {
  if (operation.status === "cancel_requested") {
    return "Cancellation requested. The worker will stop at a safe boundary.";
  }
  if (operation.status === "cancelled") {
    return operation.started_at === null
      ? "Operation cancelled before execution began."
      : "Operation cancelled at a safe boundary after execution began.";
  }
  if (operation.status === "succeeded") {
    return "Operation completed before cancellation could take effect.";
  }
  if (operation.status === "failed") {
    return "Operation failed before cancellation could take effect.";
  }
  if (operation.status === "interrupted") {
    return "Operation was interrupted before cancellation could take effect.";
  }
  return `Operation remains ${sentenceCase(operation.status).toLowerCase()}.`;
}

type ExperimentRetryInspection =
  | { readonly status: "idle" }
  | { readonly status: "checking" }
  | {
      readonly status: "ready";
      readonly preflight: ExperimentPreflight;
      readonly preflightHash: string;
    }
  | { readonly status: "error"; readonly message: string };

type ForecastRetryInspection =
  | { readonly status: "idle" }
  | { readonly status: "checking" }
  | { readonly status: "ready"; readonly preflight: ForecastPreflightResponse }
  | { readonly status: "error"; readonly message: string };

interface ExperimentIncompleteUsageReceipt {
  readonly catalogId: string;
  readonly configFingerprint: string;
  readonly authorizationFingerprint: string;
  readonly requestedMarkets: number;
  readonly observedUsage: ExperimentObservedUsage;
}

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
  const [experimentRetryInspection, setExperimentRetryInspection] =
    useState<ExperimentRetryInspection>({ status: "idle" });
  const [forecastRetryInspection, setForecastRetryInspection] =
    useState<ForecastRetryInspection>({ status: "idle" });
  const [createdRetry, setCreatedRetry] = useState<OperationSummary | null>(null);
  const readiness = useApi(getReadiness, `operation-readiness-${operationId}`);

  useEffect(() => {
    const controller = new AbortController();
    setOperation({ status: "loading" });
    setStreamError(null);
    setActionError(null);
    setActionFeedback(null);
    setCostConfirmed(false);
    setExperimentRetryInspection({ status: "idle" });
    setForecastRetryInspection({ status: "idle" });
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
  const experimentIncompleteUsage =
    detail.kind === "experiment" &&
    (detail.status === "failed" ||
      detail.status === "cancelled" ||
      detail.status === "interrupted")
      ? parseExperimentIncompleteUsage(detail.result)
      : null;
  const isTerminal = TERMINAL_STATUSES.has(detail.status);
  const csrfToken = readiness.status === "ready" ? readiness.data.csrf_token : undefined;
  const paidOperation = detail.kind === "forecast" || detail.kind === "experiment";
  const paidRetryBlocked =
    paidOperation &&
    readiness.status === "ready" &&
    readiness.data.status === "blocked";
  const operationWorkerBlocked =
    readiness.status === "ready" &&
    readiness.data.checks.some(
      (check) => check.id === "operation_worker" && check.status === "blocked",
    );
  const forecastRetryMarket =
    detail.kind === "forecast" ? operationRequestString(detail, "market") : null;
  const forecastRetryAuthorization =
    forecastRetryInspection.status === "ready" &&
    forecastRetryInspection.preflight.ready &&
    forecastRetryInspection.preflight.config_fingerprint !== null &&
    forecastRetryInspection.preflight.authorization_fingerprint !== null &&
    forecastRetryInspection.preflight.requested_market === forecastRetryMarket &&
    forecastRetryInspection.preflight.market_ticker === forecastRetryMarket
      ? forecastRetryInspection
      : null;
  const experimentCatalogId =
    detail.kind === "experiment" ? operationRequestString(detail, "catalog_id") : null;
  const experimentRetryAuthorization =
    experimentRetryInspection.status === "ready" &&
    experimentRetryInspection.preflight.ready &&
    experimentRetryInspection.preflight.experiment.config_fingerprint !== null &&
    experimentRetryInspection.preflight.authorization_fingerprint !== null
      ? experimentRetryInspection
      : null;
  const retryCostConfirmation =
    detail.kind === "forecast"
      ? forecastRetryAuthorization?.preflight.confirmation_text ?? null
      : detail.kind === "experiment"
        ? experimentRetryAuthorization?.preflight.confirmation_text ?? null
        : null;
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
      if (TERMINAL_STATUSES.has(updated.status)) {
        setOperation((current) =>
          current.status === "ready"
            ? { status: "ready", data: { ...current.data, ...updated } }
            : current,
        );
        setActionFeedback(cancellationFeedback(updated));
        try {
          const refreshed = await getOperation(detail.id);
          setOperation({ status: "ready", data: refreshed });
          setActionFeedback(cancellationFeedback(refreshed));
        } catch (error: unknown) {
          setActionError(
            error instanceof Error
              ? `The operation is terminal, but Oracle could not refresh its complete persisted record: ${error.message}`
              : "The operation is terminal, but Oracle could not refresh its complete persisted record.",
          );
        }
      } else {
        setOperation((current) =>
          current.status === "ready"
            ? { status: "ready", data: { ...current.data, ...updated } }
            : current,
        );
        setActionFeedback(cancellationFeedback(updated));
      }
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

  async function refreshExperimentAuthorization() {
    if (experimentCatalogId === null) {
      setExperimentRetryInspection({
        status: "error",
        message: "Experiment retry is disabled because the catalog identity is missing.",
      });
      return;
    }
    if (csrfToken === undefined) {
      setExperimentRetryInspection({
        status: "error",
        message: "System readiness must finish before the campaign can be re-authorized.",
      });
      return;
    }
    setExperimentRetryInspection({ status: "checking" });
    setCostConfirmed(false);
    setActionError(null);
    setActionFeedback(null);
    try {
      const response = await preflightExperiment({ catalog_id: experimentCatalogId }, csrfToken);
      if (response.preflight.experiment.catalog_id !== experimentCatalogId) {
        setExperimentRetryInspection({
          status: "error",
          message: "Experiment preflight returned a different catalog entry.",
        });
        return;
      }
      setExperimentRetryInspection({
        status: "ready",
        preflight: response.preflight,
        preflightHash: response.preflight_hash,
      });
    } catch (error: unknown) {
      setExperimentRetryInspection({
        status: "error",
        message:
          error instanceof Error
            ? error.message
            : "Oracle could not refresh experiment authorization.",
      });
    }
  }

  async function refreshForecastAuthorization() {
    if (forecastRetryMarket === null) {
      setForecastRetryInspection({
        status: "error",
        message: "Forecast retry is disabled because the stored market identity is missing.",
      });
      return;
    }
    if (csrfToken === undefined) {
      setForecastRetryInspection({
        status: "error",
        message: "System readiness must finish before the market can be re-authorized.",
      });
      return;
    }
    setForecastRetryInspection({ status: "checking" });
    setCostConfirmed(false);
    setActionError(null);
    setActionFeedback(null);
    try {
      const preflight = await preflightForecast({ market: forecastRetryMarket }, csrfToken);
      if (
        preflight.requested_market !== forecastRetryMarket ||
        preflight.market_ticker !== forecastRetryMarket
      ) {
        setForecastRetryInspection({
          status: "error",
          message: "Forecast preflight returned a different market identity.",
        });
        return;
      }
      setForecastRetryInspection({ status: "ready", preflight });
    } catch (error: unknown) {
      setForecastRetryInspection({
        status: "error",
        message:
          error instanceof Error
            ? error.message
            : "Oracle could not refresh forecast authorization.",
      });
    }
  }

  async function submitRetry(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (operationWorkerBlocked) {
      setActionError("Retry is disabled while the operation worker check is blocked.");
      return;
    }
    if (detail.kind === "forecast" && forecastRetryAuthorization === null) {
      setActionError("Refresh a ready forecast preflight before retrying this operation.");
      return;
    }
    if (detail.kind === "experiment" && experimentRetryAuthorization === null) {
      setActionError("Refresh a ready experiment preflight before retrying this operation.");
      return;
    }
    if (paidOperation && !costConfirmed) {
      setActionError("Confirm the request and credit envelope before retrying this operation.");
      return;
    }
    if (csrfToken === undefined) {
      setActionError("System readiness must finish before this operation can be retried.");
      return;
    }
    const authorizationFields =
      detail.kind === "forecast" && forecastRetryAuthorization !== null
        ? {
            config_fingerprint:
              forecastRetryAuthorization.preflight.config_fingerprint ?? undefined,
            authorization_fingerprint:
              forecastRetryAuthorization.preflight.authorization_fingerprint ?? undefined,
            preflight_hash: forecastRetryAuthorization.preflight.preflight_hash,
          }
        : detail.kind === "experiment" && experimentRetryAuthorization !== null
          ? {
              config_fingerprint:
                experimentRetryAuthorization.preflight.experiment.config_fingerprint ?? undefined,
              authorization_fingerprint:
                experimentRetryAuthorization.preflight.authorization_fingerprint ?? undefined,
              preflight_hash: experimentRetryAuthorization.preflightHash,
            }
          : {};
    const retryIdentity = JSON.stringify({
      operation_id: detail.id,
      kind: detail.kind,
      ...authorizationFields,
    });
    setPendingAction("retry");
    setActionError(null);
    setActionFeedback(null);
    let idempotencyKey: string | undefined;
    try {
      idempotencyKey = await reserveIdempotencyKey("operation-retry", retryIdentity);
      const retryRequest: OperationRetryRequest = {
        idempotency_key: idempotencyKey,
        confirm_live_cost: paidOperation ? costConfirmed : false,
        ...authorizationFields,
      };
      const response = await retryOperation(
        detail.id,
        retryRequest,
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
      setActionFeedback(
        `Retry operation available (${sentenceCase(response.operation.status)}): ` +
          `${response.operation.id}.`,
      );
      setCostConfirmed(false);
    } catch (error: unknown) {
      if (
        (detail.kind === "forecast" || detail.kind === "experiment") &&
        isStaleAuthorizationConflict(error)
      ) {
        if (idempotencyKey !== undefined) {
          releaseIdempotencyKey("operation-retry", retryIdentity, idempotencyKey);
        }
        if (detail.kind === "forecast") {
          setForecastRetryInspection({
            status: "error",
            message: `${error.message} Refresh forecast authorization before retrying.`,
          });
        } else {
          setExperimentRetryInspection({
            status: "error",
            message: `${error.message} Refresh experiment authorization before retrying.`,
          });
        }
        setCostConfirmed(false);
        setActionError(null);
      } else {
        setActionError(
          error instanceof Error ? error.message : "Oracle could not retry this operation.",
        );
      }
    } finally {
      setPendingAction(null);
    }
  }

  return (
    <>
      <header className="page-header record-header operation-detail-header">
        <div>
          <div className="record-context">
            <AppLink to={operationHome(detail.kind).href} className="back-link">
              {operationHome(detail.kind).label}
            </AppLink>
            <span>Attempt {detail.lineage.attempt}</span>
            <span>Created {formatDate(detail.created_at)}</span>
          </div>
          <h1 className="operation-title">{detail.market ?? operationTitle(detail.kind)}</h1>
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
                      {detail.kind === "forecast" && (
                        <div className="experiment-retry-preflight">
                          <button
                            type="button"
                            className="button button-quiet"
                            disabled={
                              pendingAction !== null ||
                              forecastRetryInspection.status === "checking"
                            }
                            onClick={() => void refreshForecastAuthorization()}
                          >
                            {forecastRetryInspection.status === "checking"
                              ? "Refreshing authorization"
                              : "Refresh forecast authorization"}
                          </button>
                          {forecastRetryInspection.status === "ready" && (
                            <ForecastRetryAuthorization
                              preflight={forecastRetryInspection.preflight}
                            />
                          )}
                          {forecastRetryInspection.status === "error" && (
                            <p className="inline-error" role="alert">
                              {forecastRetryInspection.message}
                            </p>
                          )}
                        </div>
                      )}
                      {detail.kind === "experiment" && (
                        <div className="experiment-retry-preflight">
                          <button
                            type="button"
                            className="button button-quiet"
                            disabled={
                              pendingAction !== null ||
                              experimentRetryInspection.status === "checking"
                            }
                            onClick={() => void refreshExperimentAuthorization()}
                          >
                            {experimentRetryInspection.status === "checking"
                              ? "Refreshing authorization"
                              : "Refresh experiment authorization"}
                          </button>
                          {experimentRetryInspection.status === "ready" && (
                            <ExperimentRetryAuthorization
                              preflight={experimentRetryInspection.preflight}
                              preflightHash={experimentRetryInspection.preflightHash}
                            />
                          )}
                          {experimentRetryInspection.status === "error" && (
                            <p className="inline-error" role="alert">
                              {experimentRetryInspection.message}
                            </p>
                          )}
                        </div>
                      )}
                      {paidOperation && retryCostConfirmation !== null ? (
                        <label className="cost-confirmation">
                          <input
                            type="checkbox"
                            checked={costConfirmed}
                            onChange={(event) => setCostConfirmed(event.target.checked)}
                            disabled={
                              pendingAction !== null ||
                              operationWorkerBlocked ||
                              paidRetryBlocked
                            }
                          />
                          <span>{retryCostConfirmation}</span>
                        </label>
                      ) : detail.kind === "forecast" ? (
                        <p className="inline-warning">
                          Refresh and verify the current market before authorizing another paid
                          attempt.
                        </p>
                      ) : detail.kind === "experiment" ? (
                        <p className="inline-warning">
                          Refresh and check the current market set before authorizing another paid
                          attempt.
                        </p>
                      ) : (
                        <p>Start a new attempt from the same sanitized request.</p>
                      )}
                      {paidRetryBlocked && (
                        <p className="inline-error">
                          System readiness currently blocks this live request.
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
                          paidRetryBlocked ||
                          (paidOperation && retryCostConfirmation === null) ||
                          (paidOperation && !costConfirmed)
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

      {detail.kind === "replay" && detail.status === "succeeded" && (
        <ReplayResult operationId={detail.id} />
      )}
      {detail.kind === "experiment" && detail.status === "succeeded" && (
        <ExperimentResult operationId={detail.id} />
      )}
      {experimentIncompleteUsage !== null && (
        <ExperimentIncompleteUsage
          receipt={experimentIncompleteUsage}
          terminalStatus={
            detail.status === "cancelled"
              ? "cancelled"
              : detail.status === "interrupted"
                ? "interrupted"
                : "failed"
          }
        />
      )}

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

function ReplayResult({ operationId }: { readonly operationId: string }) {
  const result = useApi(
    (signal) => getReplaySummary(operationId, signal),
    `replay-summary-${operationId}`,
  );

  return (
    <section className="instrument-section replay-result" aria-labelledby="replay-result-heading">
      <div className="section-heading">
        <div>
          <h2 id="replay-result-heading">Integrity-checked replay summary</h2>
          <p className="section-description">
            Aggregate scores loaded from the content-addressed summary artifact.
          </p>
        </div>
        {result.status === "ready" && <StatusPill status="checked" />}
      </div>
      {result.status === "loading" && <LoadingState label="Loading replay summary" />}
      {result.status === "error" && (
        <ErrorState title="Replay summary is unavailable" error={result.error} />
      )}
      {result.status === "ready" && (
        <ReplaySummaryRecord
          summary={result.data.summary}
          artifactHash={result.data.summary_artifact_hash}
        />
      )}
    </section>
  );
}

function ExperimentRetryAuthorization({
  preflight,
  preflightHash,
}: {
  readonly preflight: ExperimentPreflight;
  readonly preflightHash: string;
}) {
  const availabilityByTicker = new Map(
    preflight.market_availability.map((market) => [market.ticker, market]),
  );
  return (
    <section
      className="experiment-retry-authorization"
      aria-label="Fresh experiment authorization"
    >
      <header>
        <strong>Fresh exact authorization</strong>
        <StatusPill status={preflight.ready ? "ready" : "blocked"} />
      </header>
      <p>
        {preflight.verified_market_count} of {preflight.markets.length} markets available now.
      </p>
      <dl className="experiment-retry-costs">
        <div><dt>Gemini logical calls</dt><dd>{preflight.gemini_call_ceiling}</dd></div>
        <div><dt>Provider HTTP attempts</dt><dd>{preflight.gemini_provider_request_ceiling}</dd></div>
        <div><dt>Firecrawl searches</dt><dd>{preflight.firecrawl_search_request_ceiling}</dd></div>
        <div><dt>Firecrawl scrapes</dt><dd>{preflight.firecrawl_scrape_request_ceiling}</dd></div>
        <div><dt>Firecrawl credits</dt><dd>{preflight.firecrawl_credit_ceiling}</dd></div>
      </dl>
      <div className="experiment-retry-market-set">
        <strong>Authorized market set</strong>
        <ol>
          {preflight.markets.map((market) => (
            <li key={market.ticker}>
              <code>{market.ticker}</code>
              <span>{market.label ?? market.domain ?? "Unlabelled market"}</span>
              <small>
                Contract {availabilityByTicker.get(market.ticker)?.contract_fingerprint ?? "Unavailable"}
              </small>
            </li>
          ))}
        </ol>
      </div>
      <dl className="experiment-retry-identity">
        <div>
          <dt>Config fingerprint</dt>
          <dd><code>{preflight.experiment.config_fingerprint ?? "Unavailable"}</code></dd>
        </div>
        <div>
          <dt>Runtime config</dt>
          <dd><code>{preflight.runtime_config_fingerprint}</code></dd>
        </div>
        <div>
          <dt>Authorization fingerprint</dt>
          <dd><code>{preflight.authorization_fingerprint ?? "Unavailable"}</code></dd>
        </div>
        <div>
          <dt>Preflight hash</dt>
          <dd><code>{preflightHash}</code></dd>
        </div>
      </dl>
      {preflight.blockers.length > 0 && (
        <div className="experiment-retry-blockers" role="alert">
          <strong>Retry blockers</strong>
          <ul>{preflight.blockers.map((blocker) => <li key={blocker}>{blocker}</li>)}</ul>
        </div>
      )}
    </section>
  );
}

function ForecastRetryAuthorization({
  preflight,
}: {
  readonly preflight: ForecastPreflightResponse;
}) {
  return (
    <section
      className="experiment-retry-authorization"
      aria-label="Fresh forecast authorization"
    >
      <header>
        <strong>Fresh request and credit envelope</strong>
        <StatusPill status={preflight.ready ? "ready" : "blocked"} />
      </header>
      <p>
        <code>{preflight.market_ticker}</code> was inspected against the current configuration.
      </p>
      <dl className="experiment-retry-costs">
        <div><dt>Agents</dt><dd>{preflight.agent_count}</dd></div>
        <div><dt>Gemini logical calls</dt><dd>{preflight.gemini_call_ceiling}</dd></div>
        <div><dt>Provider HTTP attempts</dt><dd>{preflight.gemini_provider_request_ceiling}</dd></div>
        <div><dt>Max retries per logical call</dt><dd>{preflight.max_retries}</dd></div>
        <div><dt>Firecrawl searches</dt><dd>{preflight.firecrawl_search_request_ceiling}</dd></div>
        <div><dt>Firecrawl scrapes</dt><dd>{preflight.firecrawl_scrape_request_ceiling}</dd></div>
        <div><dt>Firecrawl credits</dt><dd>{preflight.firecrawl_credit_ceiling}</dd></div>
      </dl>
      <dl className="experiment-retry-identity">
        <div>
          <dt>Config fingerprint</dt>
          <dd><code>{preflight.config_fingerprint ?? "Unavailable"}</code></dd>
        </div>
        <div>
          <dt>Agent roster fingerprint</dt>
          <dd><code>{preflight.agent_roster_fingerprint ?? "Unavailable"}</code></dd>
        </div>
        <div>
          <dt>Authorization fingerprint</dt>
          <dd><code>{preflight.authorization_fingerprint ?? "Unavailable"}</code></dd>
        </div>
        <div>
          <dt>Preflight hash</dt>
          <dd><code>{preflight.preflight_hash}</code></dd>
        </div>
      </dl>
      {preflight.blockers.length > 0 && (
        <div className="experiment-retry-blockers" role="alert">
          <strong>Retry blockers</strong>
          <ul>{preflight.blockers.map((blocker) => <li key={blocker}>{blocker}</li>)}</ul>
        </div>
      )}
    </section>
  );
}

function ReplaySummaryRecord({
  summary,
  artifactHash,
}: {
  readonly summary: ReplaySummary;
  readonly artifactHash: string;
}) {
  return (
    <article className="replay-result-record">
      <header>
        <div>
          <span className="record-kicker">Deterministic pipeline replay</span>
          <h3>{summary.dataset?.name ?? summary.dataset?.dataset_id ?? "Replay dataset"}</h3>
          <p>{summary.scored_cases} of {summary.total_cases} cases had recorded outcomes.</p>
        </div>
        <dl className="replay-result-counts">
          <div><dt>Total cases</dt><dd>{summary.total_cases}</dd></div>
          <div><dt>Scored</dt><dd>{summary.scored_cases}</dd></div>
        </dl>
      </header>

      <div className="replay-score-table-shell">
        <table className="replay-score-table">
          <caption>Mean replay scores by forecast target</caption>
          <thead>
            <tr>
              <th scope="col">Target</th>
              <th scope="col">Brier</th>
              <th scope="col">Log loss</th>
              <th scope="col">Brier improvement vs market</th>
            </tr>
          </thead>
          <tbody>
            <ReplayScoreRow
              label="Market baseline"
              brier={summary.mean_market_brier}
              logLoss={summary.mean_market_log_loss}
              improvement={null}
            />
            <ReplayScoreRow
              label="Blind aggregate"
              brier={summary.mean_raw_brier}
              logLoss={summary.mean_raw_log_loss}
              improvement={summary.mean_raw_brier_improvement}
            />
            <ReplayScoreRow
              label="Final aggregate"
              brier={summary.mean_final_brier}
              logLoss={summary.mean_final_log_loss}
              improvement={summary.mean_final_brier_improvement}
            />
          </tbody>
        </table>
      </div>

      {summary.agent_scores.length > 0 && (
        <details className="replay-agent-scores">
          <summary>Agent score breakdown</summary>
          <div className="table-shell">
            <table className="data-table">
              <thead>
                <tr>
                  <th scope="col">Agent</th>
                  <th scope="col">Phase</th>
                  <th scope="col">Forecasts</th>
                  <th scope="col">Mean Brier</th>
                  <th scope="col">Mean log loss</th>
                </tr>
              </thead>
              <tbody>
                {summary.agent_scores.map((score) => (
                  <tr key={`${score.agent_id}-${score.phase}`}>
                    <th scope="row">{score.agent_id}</th>
                    <td>{sentenceCase(score.phase)}</td>
                    <td className="number">{score.count}</td>
                    <td className="number">{formatScore(score.mean_brier)}</td>
                    <td className="number">{formatScore(score.mean_log_loss)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </details>
      )}

      <p className="replay-artifact-reference">
        Content-addressed summary artifact <code>{artifactHash}</code>
      </p>
    </article>
  );
}

function ExperimentResult({ operationId }: { readonly operationId: string }) {
  const result = useApi(
    (signal) => getExperimentSummary(operationId, signal),
    `experiment-summary-${operationId}`,
  );

  return (
    <section
      className="instrument-section experiment-result"
      aria-labelledby="experiment-result-heading"
    >
      <div className="section-heading">
        <div>
          <h2 id="experiment-result-heading">Integrity-checked experiment summary</h2>
          <p className="section-description">
            Market-set results and observed provider usage loaded from the integrity-checked,
            content-addressed summary.
          </p>
        </div>
        {result.status === "ready" && <StatusPill status="checked" />}
      </div>
      {result.status === "loading" && (
        <LoadingState label="Loading experiment summary" />
      )}
      {result.status === "error" && (
        <ErrorState title="Experiment summary is unavailable" error={result.error} />
      )}
      {result.status === "ready" && (
        <ExperimentSummaryRecord
          summary={result.data.summary}
          artifactHash={result.data.summary_artifact_hash}
        />
      )}
    </section>
  );
}

function ExperimentSummaryRecord({
  summary,
  artifactHash,
}: {
  readonly summary: ExperimentSummaryArtifact;
  readonly artifactHash: string;
}) {
  const authorized = summary.authorized_preflight;
  const aggregate = summary.summary;
  return (
    <article className="experiment-result-record">
      <header>
        <div>
          <span className="record-kicker">{summary.schema_version}</span>
          <h3>{aggregate.experiment_id}</h3>
          <p>
            {aggregate.valid_records} completed records from an authorized market set of {summary.basket.length} markets.
          </p>
        </div>
        <StatusPill status={aggregate.cohort_complete ? "complete" : "incomplete"} />
      </header>

      <dl className="experiment-result-counts" aria-label="Experiment completion counts">
        <ResultFact label="Authorized markets" value={summary.basket.length} />
        <ResultFact label="Valid records" value={aggregate.valid_records} />
        <ResultFact label="Failed markets" value={summary.failures.length} tone="fault" />
        <ResultFact label="Trade candidates" value={aggregate.trade_candidate_count} />
      </dl>

      <section className="experiment-usage" aria-labelledby="experiment-usage-heading">
        <div className="section-heading">
          <div>
            <h4 id="experiment-usage-heading">Observed usage against authorization</h4>
            <p className="section-description">
              {summary.observed_usage.complete
                ? "Every persisted provider trace in the authorized market set is included."
                : "Recorded usage is shown. Some provider activity may be missing, and estimates may differ from billed usage."}
            </p>
          </div>
          <StatusPill status={summary.observed_usage.complete ? "complete" : "incomplete"} />
        </div>
        <dl>
          <UsageFact label="Gemini logical calls" used={summary.observed_usage.gemini_calls} ceiling={authorized.gemini_call_ceiling} />
          <UsageFact label="Provider HTTP attempts" used={summary.observed_usage.gemini_provider_requests} ceiling={authorized.gemini_provider_request_ceiling} />
          <UsageFact label="Firecrawl searches" used={summary.observed_usage.firecrawl_search_requests} ceiling={authorized.firecrawl_search_request_ceiling} />
          <UsageFact label="Firecrawl scrapes" used={summary.observed_usage.firecrawl_scrape_requests} ceiling={authorized.firecrawl_scrape_request_ceiling} />
          <UsageFact label="Firecrawl credits" used={summary.observed_usage.firecrawl_reported_or_estimated_credits} ceiling={authorized.firecrawl_credit_ceiling} />
        </dl>
      </section>

      <div className="experiment-summary-grid">
        <CountBreakdown title="Production actions" counts={aggregate.production_action_counts} />
        <CountBreakdown title="Primary rejections" counts={aggregate.rejection_reason_counts} />
      </div>

      {summary.records.length > 0 && (
        <section className="experiment-records" aria-labelledby="experiment-records-heading">
          <h4 id="experiment-records-heading">Per-market records</h4>
          <div
            className="table-scroll"
            tabIndex={0}
            aria-label="Scrollable experiment result records"
          >
            <table>
              <caption className="sr-only">Experiment result records by market</caption>
              <thead>
                <tr>
                  <th scope="col">Market</th>
                  <th scope="col">Raw</th>
                  <th scope="col">Final</th>
                  <th scope="col">Market</th>
                  <th scope="col">Production action</th>
                  <th scope="col">Primary rejection</th>
                  <th scope="col">Run</th>
                </tr>
              </thead>
              <tbody>
                {summary.records.map((record) => (
                  <tr key={record.run_id}>
                    <th scope="row">
                      {record.market_ticker}
                      {record.domain !== null && <small>{record.domain}</small>}
                    </th>
                    <td>{formatResultProbability(record.raw_probability)}</td>
                    <td>{formatResultProbability(record.final_probability)}</td>
                    <td>{formatResultProbability(record.market_probability)}</td>
                    <td>{record.production_action}</td>
                    <td>{record.primary_rejection_reason ?? "None"}</td>
                    <td>
                      <AppLink to={`/runs/${encodeURIComponent(record.run_id)}`}>
                        {shortId(record.run_id)}
                      </AppLink>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}

      {summary.failures.length > 0 && (
        <section className="experiment-failures" aria-labelledby="experiment-failures-heading">
          <h4 id="experiment-failures-heading">Market failures</h4>
          <ul>
            {summary.failures.map((failure) => (
              <li key={`${failure.requested_ticker}:${failure.error_type}`}>
                <strong>{failure.requested_ticker}</strong>
                <span>{failure.error_type}: {failure.message}</span>
              </li>
            ))}
          </ul>
        </section>
      )}

      <details className="experiment-result-provenance">
        <summary>Bound authorization identity</summary>
        <dl>
          <div><dt>Catalog</dt><dd>{summary.catalog_id}</dd></div>
          <div><dt>Config fingerprint</dt><dd><code>{summary.config_fingerprint}</code></dd></div>
          <div><dt>Runtime config</dt><dd><code>{authorized.runtime_config_fingerprint}</code></dd></div>
          <div><dt>Authorization fingerprint</dt><dd><code>{authorized.authorization_fingerprint ?? "Unavailable"}</code></dd></div>
          <div><dt>Agent roster fingerprint</dt><dd><code>{authorized.agent_roster_fingerprint}</code></dd></div>
          <div><dt>Runtime</dt><dd>{summary.model}, {summary.thinking_level} thinking</dd></div>
          {authorized.market_availability.map((market) => (
            <div key={market.ticker}>
              <dt>{market.ticker} contract</dt>
              <dd><code>{market.contract_fingerprint ?? "Unavailable"}</code></dd>
            </div>
          ))}
          <div><dt>Artifact hash</dt><dd><code>{artifactHash}</code></dd></div>
        </dl>
      </details>
    </article>
  );
}

function ExperimentIncompleteUsage({
  receipt,
  terminalStatus,
}: {
  readonly receipt: ExperimentIncompleteUsageReceipt;
  readonly terminalStatus: "failed" | "cancelled" | "interrupted";
}) {
  const terminalEvent =
    terminalStatus === "cancelled"
      ? "cancellation"
      : terminalStatus === "interrupted"
        ? "interruption"
        : "failure";
  return (
    <section
      className="instrument-section experiment-result"
      aria-labelledby="experiment-incomplete-usage-heading"
    >
      <div className="section-heading">
        <div>
          <h2 id="experiment-incomplete-usage-heading">
            Recorded provider usage before {terminalEvent}
          </h2>
          <p className="section-description">
            These counts come from recoverable records. Additional activity may be missing after
            {terminalEvent}, and estimates can differ from billed usage.
          </p>
        </div>
        <StatusPill status="incomplete" />
      </div>
      <dl className="experiment-result-counts" aria-label="Incomplete experiment provider usage">
        <ResultFact label="Requested markets" value={receipt.requestedMarkets} />
        <ResultFact label="Gemini logical calls" value={receipt.observedUsage.gemini_calls} />
        <ResultFact
          label="Provider HTTP attempts"
          value={receipt.observedUsage.gemini_provider_requests}
        />
        <ResultFact
          label="Firecrawl searches"
          value={receipt.observedUsage.firecrawl_search_requests}
        />
        <ResultFact
          label="Firecrawl scrapes"
          value={receipt.observedUsage.firecrawl_scrape_requests}
        />
        <ResultFact
          label="Firecrawl credits"
          value={receipt.observedUsage.firecrawl_reported_or_estimated_credits}
        />
      </dl>
      <p className="replay-artifact-reference">
        Catalog {receipt.catalogId}. Configuration <code>{receipt.configFingerprint}</code>.
        Authorization <code>{receipt.authorizationFingerprint}</code>
      </p>
    </section>
  );
}

function parseExperimentIncompleteUsage(
  result: JsonObject | null,
): ExperimentIncompleteUsageReceipt | null {
  if (
    result === null ||
    result.schema_version !== "oracle.experiment.incomplete-usage.v1" ||
    typeof result.catalog_id !== "string" ||
    result.catalog_id.length === 0 ||
    !isSha256String(result.config_fingerprint) ||
    !isSha256String(result.authorization_fingerprint) ||
    !isPositiveInteger(result.requested_markets) ||
    !isJsonObject(result.observed_usage)
  ) {
    return null;
  }
  const usage = result.observed_usage;
  if (
    usage.complete !== false ||
    !isNonnegativeInteger(usage.gemini_calls) ||
    !isNonnegativeInteger(usage.gemini_provider_requests) ||
    !isNonnegativeInteger(usage.firecrawl_search_requests) ||
    !isNonnegativeInteger(usage.firecrawl_scrape_requests) ||
    !isNonnegativeInteger(usage.firecrawl_reported_or_estimated_credits)
  ) {
    return null;
  }
  return {
    catalogId: result.catalog_id,
    configFingerprint: result.config_fingerprint,
    authorizationFingerprint: result.authorization_fingerprint,
    requestedMarkets: result.requested_markets,
    observedUsage: {
      complete: false,
      gemini_calls: usage.gemini_calls,
      gemini_provider_requests: usage.gemini_provider_requests,
      firecrawl_search_requests: usage.firecrawl_search_requests,
      firecrawl_scrape_requests: usage.firecrawl_scrape_requests,
      firecrawl_reported_or_estimated_credits:
        usage.firecrawl_reported_or_estimated_credits,
    },
  };
}

function isJsonObject(value: JsonValue | undefined): value is JsonObject {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isNonnegativeInteger(value: JsonValue | undefined): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= 0;
}

function isPositiveInteger(value: JsonValue | undefined): value is number {
  return isNonnegativeInteger(value) && value > 0;
}

function isSha256String(value: JsonValue | undefined): value is string {
  return typeof value === "string" && /^[0-9a-f]{64}$/.test(value);
}

function ResultFact({
  label,
  value,
  tone,
}: {
  readonly label: string;
  readonly value: number;
  readonly tone?: "fault" | undefined;
}) {
  return (
    <div className={tone === undefined ? undefined : `metric-${tone}`}>
      <dt>{label}</dt>
      <dd>{value}</dd>
    </div>
  );
}

function UsageFact({
  label,
  used,
  ceiling,
}: {
  readonly label: string;
  readonly used: number;
  readonly ceiling: number;
}) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>{used} <span>/ {ceiling} ceiling</span></dd>
    </div>
  );
}

function CountBreakdown({
  title,
  counts,
}: {
  readonly title: string;
  readonly counts: Readonly<Record<string, number>>;
}) {
  const entries = Object.entries(counts).sort(([left], [right]) => left.localeCompare(right));
  return (
    <section>
      <h4>{title}</h4>
      {entries.length === 0 ? (
        <p className="muted">None recorded.</p>
      ) : (
        <dl>
          {entries.map(([label, count]) => (
            <div key={label}><dt>{sentenceCase(label)}</dt><dd>{count}</dd></div>
          ))}
        </dl>
      )}
    </section>
  );
}

function formatResultProbability(value: number | null): string {
  return value === null ? "Not available" : `${(value * 100).toFixed(1)}%`;
}

function ReplayScoreRow({
  label,
  brier,
  logLoss,
  improvement,
}: {
  readonly label: string;
  readonly brier: number | null;
  readonly logLoss: number | null;
  readonly improvement: number | null;
}) {
  return (
    <tr>
      <th scope="row">{label}</th>
      <td>{formatScore(brier)}</td>
      <td>{formatScore(logLoss)}</td>
      <td>{formatSignedScore(improvement)}</td>
    </tr>
  );
}

function formatScore(value: number | null): string {
  return value === null ? "Not scored" : value.toFixed(4);
}

function formatSignedScore(value: number | null): string {
  if (value === null) return "Not applicable";
  return `${value > 0 ? "+" : ""}${value.toFixed(4)}`;
}

function operationHome(kind: OperationKind): { readonly href: string; readonly label: string } {
  if (kind === "outcome_sync") return { href: "/outcomes", label: "Outcome register" };
  if (kind === "replay") return { href: "/lab", label: "Replay lab" };
  if (kind === "experiment") return { href: "/experiments", label: "Experiment workbench" };
  return { href: "/", label: "Forecast desk" };
}

function operationTitle(kind: OperationKind): string {
  if (kind === "outcome_sync") return "Outcome synchronization";
  if (kind === "replay") return "Deterministic replay";
  if (kind === "experiment") return "Edge audit experiment";
  return `${sentenceCase(kind)} operation`;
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

function operationRequestString(detail: OperationDetail, key: string): string | null {
  const value = detail.request[key];
  return typeof value === "string" && value.trim().length > 0 ? value : null;
}

function isStaleAuthorizationConflict(error: unknown): error is ApiError {
  return (
    error instanceof ApiError &&
    (error.status === 404 ||
      (error.status === 409 &&
        /changed|preflight|authorization|not available|configuration|blocked|disagrees/i.test(
          error.message,
        )))
  );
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
