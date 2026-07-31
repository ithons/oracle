import { type FormEvent, useEffect, useState } from "react";

import {
  getOutcomeHistory,
  getOutcomeStatuses,
  getReadiness,
  startOutcomeSync,
} from "../api/client";
import type {
  OutcomeMarketStatus,
  OutcomeObservation,
  OperationSummary,
} from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { OutcomesNavigation } from "../components/OutcomesNavigation";
import { StatusPill } from "../components/StatusPill";
import { useApi } from "../hooks/useApi";
import { formatDate, sentenceCase, shortId } from "../utils/format";
import { reserveIdempotencyKey } from "../utils/idempotency";
import { AppLink, useRouter } from "../utils/router";

const STATUS_PAGE_SIZE = 20;
const HISTORY_PAGE_SIZE = 20;

export function OutcomesPage() {
  const { search, navigate } = useRouter();
  const params = new URLSearchParams(search);
  const statusOffset = readOffset(params, "status_offset");
  const historyOffset = readOffset(params, "history_offset");
  const marketFilter = cleanFilter(params.get("market"));
  const operationFilter = cleanFilter(params.get("operation"));
  const [draftMarket, setDraftMarket] = useState(marketFilter ?? "");
  const [draftOperation, setDraftOperation] = useState(operationFilter ?? "");
  const [syncLimit, setSyncLimit] = useState("100");
  const [refresh, setRefresh] = useState(0);
  const [syncing, setSyncing] = useState(false);
  const [syncError, setSyncError] = useState<string | null>(null);
  const [createdOperation, setCreatedOperation] = useState<OperationSummary | null>(null);
  const readiness = useApi(getReadiness, "outcome-readiness");
  const statuses = useApi(
    (signal) =>
      getOutcomeStatuses({ limit: STATUS_PAGE_SIZE, offset: statusOffset }, signal),
    `outcome-status-${statusOffset}-${refresh}`,
  );
  const history = useApi(
    (signal) =>
      getOutcomeHistory(
        {
          ...(marketFilter === undefined ? {} : { marketTicker: marketFilter }),
          ...(operationFilter === undefined ? {} : { operationId: operationFilter }),
          limit: HISTORY_PAGE_SIZE,
          offset: historyOffset,
        },
        signal,
      ),
    `outcome-history-${marketFilter ?? ""}-${operationFilter ?? ""}-${historyOffset}-${refresh}`,
  );

  useEffect(() => {
    setDraftMarket(marketFilter ?? "");
    setDraftOperation(operationFilter ?? "");
  }, [marketFilter, operationFilter]);

  const csrfToken = readiness.status === "ready" ? readiness.data.csrf_token : undefined;
  const operationWorkerBlocked =
    readiness.status === "ready" &&
    readiness.data.checks.some(
      (check) => check.id === "operation_worker" && check.status === "blocked",
    );
  const parsedSyncLimit = Number(syncLimit);
  const syncLimitValid =
    Number.isInteger(parsedSyncLimit) && parsedSyncLimit >= 1 && parsedSyncLimit <= 100;

  async function startSync(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!syncLimitValid) {
      setSyncError("Enter a provider request ceiling from 1 to 100.");
      return;
    }
    if (operationWorkerBlocked) {
      setSyncError("Outcome sync is unavailable until the operation worker is ready.");
      return;
    }
    if (csrfToken === undefined) {
      setSyncError("System readiness must finish before outcome sync can start.");
      return;
    }
    setSyncing(true);
    setSyncError(null);
    setCreatedOperation(null);
    const identity = JSON.stringify({ limit: parsedSyncLimit });
    let idempotencyKey: string | undefined;
    try {
      idempotencyKey = await reserveIdempotencyKey("outcome-sync", identity);
      const response = await startOutcomeSync(
        { idempotency_key: idempotencyKey, limit: parsedSyncLimit },
        csrfToken,
      );
      setCreatedOperation(response.operation);
    } catch (error: unknown) {
      setSyncError(error instanceof Error ? error.message : "Oracle could not start outcome sync.");
    } finally {
      setSyncing(false);
    }
  }

  function applyHistoryFilters(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    updateQuery({
      market: cleanFilter(draftMarket),
      operation: cleanFilter(draftOperation),
      history_offset: undefined,
    });
  }

  function showMarketHistory(ticker: string) {
    updateQuery({ market: ticker, operation: undefined, history_offset: undefined });
    document.getElementById("observation-history")?.scrollIntoView?.();
  }

  function updateQuery(
    changes: Readonly<Record<string, string | number | undefined>>,
  ) {
    const next = new URLSearchParams(search);
    for (const [key, value] of Object.entries(changes)) {
      if (value === undefined || value === 0) next.delete(key);
      else next.set(key, String(value));
    }
    navigate(`/outcomes${next.size > 0 ? `?${next.toString()}` : ""}`);
  }

  return (
    <>
      <OutcomesNavigation />
      <header className="route-header outcome-route-header">
        <div>
          <h1>Outcome register</h1>
          <p>
            Reconcile finalized markets with immutable provider observations. Each accepted outcome
            is tied to the exact observation that established it.
          </p>
        </div>
        <div className="route-status">
          <span>Mutation policy</span>
          <strong>Provider observed only</strong>
        </div>
      </header>

      <section className="outcome-sync-bench" aria-labelledby="outcome-sync-heading">
        <div className="section-heading">
          <div>
            <h2 id="outcome-sync-heading">Sync market resolutions</h2>
            <p className="section-description">
              The ceiling limits new Kalshi outcome requests. Oracle may also repair up to the
              same number of previously observed markets without additional provider requests.
            </p>
          </div>
          <span className="no-spend-note">Gemini 0 · Firecrawl 0</span>
        </div>
        <form className="outcome-sync-form" onSubmit={(event) => void startSync(event)}>
          <label className="field">
            <span>Provider request ceiling</span>
            <input
              type="number"
              min="1"
              max="100"
              step="1"
              inputMode="numeric"
              value={syncLimit}
              disabled={syncing}
              onChange={(event) => {
                setSyncLimit(event.target.value);
                setSyncError(null);
              }}
              aria-describedby="sync-ceiling-note"
              aria-invalid={!syncLimitValid}
            />
          </label>
          <p id="sync-ceiling-note" className="field-note">
            This is a request ceiling, not a promise that every selected market will call Kalshi.
          </p>
          <button
            type="submit"
            className="button button-primary"
            disabled={
              syncing || csrfToken === undefined || operationWorkerBlocked || !syncLimitValid
            }
          >
            {syncing ? "Starting sync" : "Start outcome sync"}
          </button>
        </form>
        {readiness.status === "loading" && (
          <p className="action-readiness" role="status">Checking operation worker readiness.</p>
        )}
        {readiness.status === "error" && (
          <p className="inline-error" role="alert">
            Start controls are unavailable: {readiness.error.message}
          </p>
        )}
        {operationWorkerBlocked && (
          <p className="inline-error">
            The operation worker is blocked. Gemini and Firecrawl checks do not gate this sync.
          </p>
        )}
        {syncError !== null && <p className="inline-error" role="alert">{syncError}</p>}
        {createdOperation !== null && (
          <p className="action-feedback" role="status">
            Operation available ({sentenceCase(createdOperation.status)}).{" "}
            <AppLink to={`/operations/${encodeURIComponent(createdOperation.id)}`}>
              Open operation {shortId(createdOperation.id)}
            </AppLink>. Use Retry there to start another sync with the same ceiling.
          </p>
        )}
      </section>

      <section className="instrument-section" aria-labelledby="accepted-outcomes-heading">
        <div className="section-heading">
          <div>
            <h2 id="accepted-outcomes-heading">Accepted outcomes</h2>
            <p className="section-description">
              Accepted outcomes and the latest observation for each tracked market.
            </p>
          </div>
          <button
            type="button"
            className="text-button"
            onClick={() => setRefresh((value) => value + 1)}
          >
            Refresh records
          </button>
        </div>
        {statuses.status === "loading" && <LoadingState label="Loading accepted outcomes" />}
        {statuses.status === "error" && (
          <ErrorState title="Outcome status is unavailable" error={statuses.error} />
        )}
        {statuses.status === "ready" && statuses.data.markets.length === 0 && (
          <EmptyState
            title={
              statusOffset > 0
                ? "This outcome status page is empty"
                : "No outcome observations yet"
            }
            detail={
              statusOffset > 0
                ? "Return to the previous page. No fallback or repeated records are shown."
                : "Start a sync to observe unresolved markets. " +
                  "Oracle does not accept manually entered outcomes."
            }
          />
        )}
        {statuses.status === "ready" && statuses.data.markets.length > 0 && (
          <ul className="outcome-register" aria-label="Tracked market outcomes">
            {statuses.data.markets.map((market) => (
              <OutcomeMarketRecord
                key={market.market_ticker}
                market={market}
                onShowHistory={showMarketHistory}
              />
            ))}
          </ul>
        )}
        {statuses.status === "ready" &&
          (statuses.data.markets.length > 0 || statusOffset > 0) && (
            <Pagination
              label="Outcome status pages"
              offset={statusOffset}
              count={statuses.data.markets.length}
              limit={STATUS_PAGE_SIZE}
              onMove={(next) => updateQuery({ status_offset: next })}
            />
          )}
      </section>

      <section
        id="observation-history"
        className="instrument-section"
        aria-labelledby="history-heading"
      >
        <div className="section-heading">
          <div>
            <h2 id="history-heading">Observation history</h2>
            <p className="section-description">
              Provider metadata and immutable artifact references. Raw payloads are never exposed
              here.
            </p>
          </div>
          {history.status === "ready" && (
            <span>{history.data.observations.length} records on this page</span>
          )}
        </div>

        <form
          className="history-filter-bench"
          aria-label="Filter outcome observations"
          onSubmit={applyHistoryFilters}
        >
          <label className="field">
            <span>Market ticker</span>
            <input
              value={draftMarket}
              onChange={(event) => setDraftMarket(event.target.value)}
              placeholder="KX..."
              maxLength={128}
            />
          </label>
          <label className="field">
            <span>Operation ID</span>
            <input
              value={draftOperation}
              onChange={(event) => setDraftOperation(event.target.value)}
              placeholder="Optional exact ID"
              maxLength={64}
            />
          </label>
          <div className="filter-actions">
            <button type="submit" className="button button-secondary">Apply filters</button>
            {(marketFilter !== undefined || operationFilter !== undefined) && (
              <button
                type="button"
                className="button button-quiet"
                onClick={() =>
                  updateQuery({
                    market: undefined,
                    operation: undefined,
                    history_offset: undefined,
                  })
                }
              >
                Clear
              </button>
            )}
          </div>
        </form>

        {history.status === "loading" && <LoadingState label="Loading observation history" />}
        {history.status === "error" && (
          <ErrorState title="Observation history is unavailable" error={history.error} />
        )}
        {history.status === "ready" && history.data.observations.length === 0 && (
          <EmptyState
            title={
              historyOffset > 0
                ? "This observation history page is empty"
                : marketFilter !== undefined || operationFilter !== undefined
                ? "No observations match"
                : "No observations yet"
            }
            detail={
              historyOffset > 0
                ? "Return to the previous page. No fallback or repeated records are shown."
                : marketFilter !== undefined || operationFilter !== undefined
                ? "Clear or change the exact filters. No fallback records are shown."
                : "Provider observations will appear after an outcome sync reaches a market."
            }
          />
        )}
        {history.status === "ready" && history.data.observations.length > 0 && (
          <ol className="observation-history-list" aria-label="Outcome observation history">
            {history.data.observations.map((observation) => (
              <ObservationRecord key={observation.id} observation={observation} />
            ))}
          </ol>
        )}
        {history.status === "ready" &&
          (history.data.observations.length > 0 || historyOffset > 0) && (
            <Pagination
              label="Outcome history pages"
              offset={historyOffset}
              count={history.data.observations.length}
              limit={HISTORY_PAGE_SIZE}
              onMove={(next) => updateQuery({ history_offset: next })}
            />
          )}
      </section>
    </>
  );
}

function OutcomeMarketRecord({
  market,
  onShowHistory,
}: {
  readonly market: OutcomeMarketStatus;
  readonly onShowHistory: (ticker: string) => void;
}) {
  const observation = market.latest_observation;
  return (
    <li>
      <article className="outcome-market-record">
        <header>
          <div>
            <AppLink
              to={`/markets/${encodeURIComponent(market.market_ticker)}`}
              className="outcome-ticker"
            >
              {market.market_ticker}
            </AppLink>
            <span>
              {market.observation_count} observation
              {market.observation_count === 1 ? "" : "s"}
            </span>
          </div>
          <StatusPill status={market.accepted === null ? "unresolved" : "accepted"} />
        </header>
        <div className="outcome-market-grid">
          <section aria-label={`Accepted outcome for ${market.market_ticker}`}>
            <span className="record-kicker">Accepted outcome</span>
            {market.accepted === null ? (
              <p className="outcome-unresolved">Not accepted</p>
            ) : (
              <>
                <strong className="outcome-verdict">
                  {market.accepted.outcome ? "YES" : "NO"}
                </strong>
                <dl className="compact-facts">
                  <div><dt>Resolved</dt><dd>{formatDate(market.accepted.resolved_at)}</dd></div>
                  <div><dt>Accepted</dt><dd>{formatDate(market.accepted.accepted_at)}</dd></div>
                  <div>
                    <dt>Observation</dt>
                    <dd><code>{shortId(market.accepted.accepted_observation_id)}</code></dd>
                  </div>
                </dl>
              </>
            )}
          </section>
          <section aria-label={`Latest observation for ${market.market_ticker}`}>
            <span className="record-kicker">Latest observation</span>
            {observation === null ? (
              <p className="outcome-unresolved">No observation record</p>
            ) : (
              <>
                <div className="observation-summary-line">
                  <StatusPill status={observation.disposition} />
                  <span>{formatDate(observation.attempted_at)}</span>
                </div>
                <p className="observation-context">
                  {providerLabel(observation)}
                  {observation.issue === null ? "" : ` · ${sentenceCase(observation.issue)}`}
                </p>
                {observation.payload_artifact_hash !== null && (
                  <p className="artifact-reference">
                    Artifact <code>{observation.payload_artifact_hash}</code>
                  </p>
                )}
              </>
            )}
          </section>
        </div>
        <footer>
          <button
            type="button"
            className="text-button"
            onClick={() => onShowHistory(market.market_ticker)}
          >
            Filter observation history
          </button>
        </footer>
      </article>
    </li>
  );
}

function ObservationRecord({ observation }: { readonly observation: OutcomeObservation }) {
  return (
    <li>
      <article className="observation-record">
        <header>
          <div>
            <strong>{observation.market_ticker}</strong>
            <code>{observation.id}</code>
          </div>
          <StatusPill status={observation.disposition} />
        </header>
        <dl className="observation-facts">
          <div><dt>Attempted</dt><dd>{formatDate(observation.attempted_at)}</dd></div>
          <div><dt>Fetched</dt><dd>{formatDate(observation.fetched_at)}</dd></div>
          <div><dt>Payload ticker</dt><dd>{observation.payload_ticker ?? "Not available"}</dd></div>
          <div><dt>Provider path</dt><dd>{providerLabel(observation)}</dd></div>
          <div>
            <dt>Fetch</dt>
            <dd>
              {observation.fetch_status === null
                ? "Legacy record"
                : sentenceCase(observation.fetch_status)}
            </dd>
          </div>
          <div><dt>HTTP</dt><dd>{observation.http_status ?? "Not available"}</dd></div>
          <div>
            <dt>Provider state</dt>
            <dd>{observation.provider_status ?? "Not available"}</dd>
          </div>
          <div><dt>Observed result</dt><dd>{truthLabel(observation.observed_outcome)}</dd></div>
          <div>
            <dt>Provider resolved</dt>
            <dd>{formatDate(observation.provider_resolved_at)}</dd>
          </div>
          <div>
            <dt>Issue</dt>
            <dd>{observation.issue === null ? "None" : sentenceCase(observation.issue)}</dd>
          </div>
        </dl>
        <div className="observation-references">
          <p>
            Payload artifact{" "}
            {observation.payload_artifact_hash === null ? (
              <span>Not retained</span>
            ) : (
              <code>{observation.payload_artifact_hash}</code>
            )}
          </p>
          {observation.operation_id !== null && (
            <AppLink
              to={`/operations/${encodeURIComponent(observation.operation_id)}`}
              className="text-link"
            >
              Open sync {shortId(observation.operation_id)}
            </AppLink>
          )}
        </div>
      </article>
    </li>
  );
}

function Pagination({
  label,
  offset,
  count,
  limit,
  onMove,
}: {
  readonly label: string;
  readonly offset: number;
  readonly count: number;
  readonly limit: number;
  readonly onMove: (offset: number) => void;
}) {
  return (
    <nav className="pagination" aria-label={label}>
      <button
        type="button"
        className="button button-quiet"
        disabled={offset === 0}
        onClick={() => onMove(Math.max(0, offset - limit))}
      >
        Previous
      </button>
      <span>{count === 0 ? "No records on this page" : `${offset + 1} to ${offset + count}`}</span>
      <button
        type="button"
        className="button button-quiet"
        disabled={count < limit}
        onClick={() => onMove(offset + limit)}
      >
        Next
      </button>
    </nav>
  );
}

function providerLabel(observation: OutcomeObservation): string {
  if (observation.provider === null || observation.endpoint_tier === null) return "Legacy import";
  return `${sentenceCase(observation.provider)} · ${sentenceCase(observation.endpoint_tier)}`;
}

function truthLabel(value: boolean | null): string {
  if (value === null) return "No final result";
  return value ? "Yes" : "No";
}

function cleanFilter(value: string | null): string | undefined {
  const normalized = value?.trim();
  return normalized === undefined || normalized.length === 0 ? undefined : normalized;
}

function readOffset(params: URLSearchParams, key: string): number {
  const value = Number(params.get(key) ?? "0");
  return Number.isInteger(value) && value >= 0 ? value : 0;
}
