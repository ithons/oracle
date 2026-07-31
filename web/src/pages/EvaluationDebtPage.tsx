import { type FormEvent, useEffect, useMemo, useState } from "react";

import { getEvaluationDebt } from "../api/client";
import type {
  EvaluationCoverageStatus,
  EvaluationDebtReason,
  EvaluationDebtSummary,
  EvaluationMarketDebt,
  EvaluationRunCoverage,
} from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { OutcomesNavigation } from "../components/OutcomesNavigation";
import { useApi } from "../hooks/useApi";
import { formatDate, shortId } from "../utils/format";
import { AppLink, useRouter } from "../utils/router";

const COVERAGE_STATES = [
  "no_accepted_outcome",
  "complete",
  "complete_with_exclusions",
  "debt",
  "blocked",
] as const satisfies readonly EvaluationCoverageStatus[];

const COVERAGE_LABELS: Readonly<Record<EvaluationCoverageStatus, string>> = {
  no_accepted_outcome: "Awaiting accepted outcome",
  complete: "Complete",
  complete_with_exclusions: "Complete with durable exclusions",
  debt: "Evaluation debt",
  blocked: "Blocked source graph",
};

const REASON_LABELS: Readonly<Record<EvaluationDebtReason, string>> = {
  missing_evaluation: "No target evaluations stored",
  partial_target_coverage: "Partial target coverage",
  missing_policy_evaluation: "Missing policy evaluation",
  failed_scoring: "Scoring failed",
  interrupted_scoring: "Scoring interrupted",
  scoring_in_progress: "Scoring in progress",
  invalid_source_graph: "Invalid source graph",
};

type RetryableFilter = "" | "true" | "false";

interface DebtFilters {
  readonly status: EvaluationCoverageStatus | "";
  readonly market: string;
  readonly retryable: RetryableFilter;
}

export function EvaluationDebtPage() {
  const { search, navigate } = useRouter();
  const filters = useMemo(() => filtersFromSearch(search), [search]);
  const [draft, setDraft] = useState(filters);

  useEffect(() => setDraft(filters), [filters]);
  useEffect(() => {
    const canonical = debtSearch(filters).toString();
    if (search === (canonical.length > 0 ? `?${canonical}` : "")) return;
    navigate(`/outcomes/debt${canonical.length > 0 ? `?${canonical}` : ""}`, {
      replace: true,
    });
  }, [filters, navigate, search]);

  const queryKey = debtSearch(filters).toString();
  const report = useApi(
    (signal) =>
      getEvaluationDebt(
        {
          ...(filters.status === "" ? {} : { statuses: [filters.status] }),
          ...(filters.market === "" ? {} : { market: filters.market }),
          ...(filters.retryable === ""
            ? {}
            : { retryable: filters.retryable === "true" }),
        },
        signal,
      ),
    `evaluation-debt-${queryKey}`,
  );

  function applyFilters(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    navigateToFilters({ ...draft, market: draft.market.trim() });
  }

  function navigateToFilters(next: DebtFilters) {
    const params = debtSearch(next);
    navigate(`/outcomes/debt${params.size > 0 ? `?${params.toString()}` : ""}`);
  }

  function clearFilters() {
    navigate("/outcomes/debt");
  }

  const filtered = filters.status !== "" || filters.market !== "" || filters.retryable !== "";

  return (
    <>
      <OutcomesNavigation />
      <header className="route-header debt-route-header">
        <div>
          <h1>Evaluation debt</h1>
          <p>
            Separate completed forecasts waiting for truth from accepted truth whose scoring record
            is incomplete.
          </p>
        </div>
        {report.status === "ready" && (
          <div className="route-status">
            <span>Global debt</span>
            <strong>{formatCount(report.data.summary.debt_run_count, "run")} need coverage</strong>
            <small>Observed {formatDate(report.data.observed_at)}</small>
          </div>
        )}
      </header>

      <TruthRules />

      {report.status === "loading" && <LoadingState label="Reading evaluation coverage" />}
      {report.status === "error" && (
        <ErrorState title="Evaluation debt is unavailable" error={report.error} />
      )}
      {report.status === "ready" && (
        <>
          <GlobalDebtSummary summary={report.data.summary} />
          <MarketRollup markets={report.data.markets} />
        </>
      )}

      <section className="debt-ledger" aria-labelledby="debt-ledger-heading">
        <div className="section-heading debt-ledger-heading">
          <div>
            <h2 id="debt-ledger-heading">Run coverage ledger</h2>
            {report.status === "ready" && (
              <p className="section-description" aria-live="polite">
                Showing all {report.data.filtered_run_count} matching completed runs.{" "}
                {report.data.total_run_count} completed runs exist globally.
              </p>
            )}
          </div>
        </div>

        <form className="debt-filter-bench" onSubmit={applyFilters} aria-label="Filter evaluation debt">
          <label className="field">
            <span>Coverage state</span>
            <select
              value={draft.status}
              onChange={(event) =>
                setDraft({
                  ...draft,
                  status: event.target.value as EvaluationCoverageStatus | "",
                })
              }
            >
              <option value="">All states</option>
              {COVERAGE_STATES.map((status) => (
                <option key={status} value={status}>{COVERAGE_LABELS[status]}</option>
              ))}
            </select>
          </label>
          <label className="field">
            <span>Exact market ticker</span>
            <input
              value={draft.market}
              maxLength={128}
              placeholder="KX..."
              onChange={(event) => setDraft({ ...draft, market: event.target.value })}
            />
          </label>
          <label className="field">
            <span>Retryability</span>
            <select
              value={draft.retryable}
              onChange={(event) =>
                setDraft({ ...draft, retryable: event.target.value as RetryableFilter })
              }
            >
              <option value="">All records</option>
              <option value="true">Retryable now</option>
              <option value="false">Not retryable now</option>
            </select>
          </label>
          <div className="filter-actions debt-filter-actions">
            <button type="submit" className="button button-primary">Apply filters</button>
            <button type="button" className="button button-quiet" onClick={clearFilters}>
              Clear
            </button>
          </div>
        </form>

        {report.status === "ready" && report.data.runs.length === 0 && (
          <EmptyState
            title={
              report.data.total_run_count === 0
                ? "No completed runs yet"
                : filtered && report.data.filtered_run_count === 0
                  ? "No runs match these filters"
                  : "This coverage page is empty"
            }
            detail={
              report.data.total_run_count === 0
                ? "Complete a forecast before Oracle can track its path from accepted truth to evaluation."
                : filtered && report.data.filtered_run_count === 0
                  ? "The global summary is unchanged. Clear a filter to inspect all completed runs."
                  : "Oracle could not produce a complete bounded coverage view. Refresh or narrow the filters."
            }
            action={filtered && report.data.filtered_run_count === 0 ? (
              <button type="button" className="text-button" onClick={clearFilters}>
                Clear all filters
              </button>
            ) : undefined}
          />
        )}
        {report.status === "ready" && report.data.runs.length > 0 && (
          <ol className="debt-run-list" aria-label="Completed run evaluation coverage">
            {report.data.runs.map((run) => <DebtRunRecord key={run.run_id} run={run} />)}
          </ol>
        )}
      </section>
    </>
  );
}

function TruthRules() {
  return (
    <section className="debt-truth-rules" aria-labelledby="debt-truth-heading">
      <div>
        <span className="eyebrow">Reading rule</span>
        <h2 id="debt-truth-heading">Debt begins only after truth is accepted</h2>
      </div>
      <ol>
        <li><strong>Waiting is not debt.</strong> A run without an accepted outcome cannot be scored.</li>
        <li><strong>Missing coverage is debt.</strong> Accepted truth must reach every expected target and policy decision.</li>
        <li><strong>Exclusion can be complete.</strong> A durable exclusion records why a target cannot be scored.</li>
        <li><strong>Broken provenance blocks repair.</strong> An invalid source graph is debt, but it is not retryable.</li>
      </ol>
    </section>
  );
}

function GlobalDebtSummary({ summary }: { readonly summary: EvaluationDebtSummary }) {
  return (
    <section className="debt-summary" aria-labelledby="debt-summary-heading">
      <div className="section-heading">
        <div>
          <h2 id="debt-summary-heading">Global truth balance</h2>
          <p className="section-description">
            These counts always describe every completed run, regardless of ledger filters.
          </p>
        </div>
        <span>{formatCount(summary.market_count, "market")}</span>
      </div>
      <dl className="debt-state-ledger">
        <SummaryMetric label="Completed runs" value={summary.completed_run_count} tone="quiet" />
        <SummaryMetric label="Evaluation debt" value={summary.debt_run_count} tone="fault" />
        <SummaryMetric label="Markets with debt" value={summary.debt_market_count} tone="fault" />
        <SummaryMetric label="Retryable now" value={summary.retryable_debt_run_count} tone="warning" />
        <SummaryMetric label="Blocked graphs" value={summary.blocked_run_count} tone="fault" />
        <SummaryMetric label="Awaiting truth, not debt" value={summary.no_accepted_outcome_run_count} tone="warning" />
        <SummaryMetric
          label="Complete without exclusions"
          value={summary.complete_run_count}
          tone="ok"
        />
        <SummaryMetric
          label="Complete with exclusions"
          value={summary.complete_with_exclusions_run_count}
          tone="ok"
        />
      </dl>
      <dl className="debt-coverage-ledger">
        <SummaryMetric label="Scored targets" value={summary.scored_target_count} tone="ok" />
        <SummaryMetric label="Durable exclusions" value={summary.excluded_target_count} tone="quiet" />
        <SummaryMetric label="Missing targets" value={summary.missing_target_count} tone="fault" />
        <SummaryMetric
          label="Missing policy evaluations"
          value={summary.missing_policy_evaluation_count}
          tone="fault"
        />
        <SummaryMetric label="Failed scoring runs" value={summary.failed_scoring_run_count} tone="warning" />
        <SummaryMetric
          label="Interrupted scoring runs"
          value={summary.interrupted_scoring_run_count}
          tone="warning"
        />
      </dl>
    </section>
  );
}

function SummaryMetric({
  label,
  value,
  tone,
}: {
  readonly label: string;
  readonly value: number;
  readonly tone: "ok" | "warning" | "fault" | "quiet";
}) {
  return (
    <div className={`debt-metric debt-metric-${tone}`}>
      <dt>{label}</dt>
      <dd>{value.toLocaleString()}</dd>
    </div>
  );
}

function MarketRollup({ markets }: { readonly markets: readonly EvaluationMarketDebt[] }) {
  if (markets.length === 0) return null;
  return (
    <details className="debt-market-rollup">
      <summary>Inspect current-view market rollup ({markets.length})</summary>
      <div className="table-scroll">
        <table>
          <caption className="sr-only">Evaluation coverage summarized by market</caption>
          <thead>
            <tr>
              <th scope="col">Market</th>
              <th scope="col">Completed</th>
              <th scope="col">Debt</th>
              <th scope="col">Retryable</th>
              <th scope="col">Blocked</th>
              <th scope="col">Awaiting truth</th>
              <th scope="col">Exclusions</th>
              <th scope="col">Earliest eligible</th>
            </tr>
          </thead>
          <tbody>
            {markets.map((market) => (
              <tr key={market.market_ticker}>
                <th scope="row">
                  <AppLink to={`/markets/${encodeURIComponent(market.market_ticker)}`}>
                    {market.market_ticker}
                  </AppLink>
                  {market.reasons.length > 0 && (
                    <small>{market.reasons.map((reason) => REASON_LABELS[reason]).join(", ")}</small>
                  )}
                </th>
                <td>{market.completed_run_count}</td>
                <td>{market.debt_run_count}</td>
                <td>{market.retryable_debt_run_count}</td>
                <td>{market.blocked_run_count}</td>
                <td>{market.no_accepted_outcome_run_count}</td>
                <td>{market.excluded_target_count}</td>
                <td>{formatDate(market.earliest_eligible_at)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </details>
  );
}

function DebtRunRecord({ run }: { readonly run: EvaluationRunCoverage }) {
  const missingTargetIdentities = run.missing_target_ids.length;
  const missingPolicyIdentities = run.missing_policy_decision_ids.length;
  const missingTargets = run.expected_target_count === null ? null : missingTargetIdentities;
  const missingPolicies = run.expected_policy_count === null ? null : missingPolicyIdentities;
  return (
    <li className={`debt-run-record debt-run-${run.status}`}>
      <header>
        <div>
          <span className="record-kicker">{run.market_ticker}</span>
          <code>{run.run_id}</code>
        </div>
        <div className="debt-run-statuses">
          <CoverageBadge status={run.status} />
          {run.is_debt && (
            <span className={`retryability-badge ${run.retryable ? "retryable" : "not-retryable"}`}>
              {run.retryable ? "Retryable now" : "Not retryable now"}
            </span>
          )}
        </div>
      </header>
      <div className="debt-run-reasons">
        <strong>Why this state</strong>
        {run.reasons.length > 0 ? (
          <ul>
            {run.reasons.map((reason) => <li key={reason}>{REASON_LABELS[reason]}</li>)}
          </ul>
        ) : (
          <p>{coverageExplanation(run.status)}</p>
        )}
        {run.blocking_error_type !== null && <code>{run.blocking_error_type}</code>}
      </div>
      <div className="debt-run-body">
        <section aria-label="Evaluation coverage counts">
          <h3>Coverage account</h3>
          <dl className="debt-count-grid">
            <Count label="Expected targets" value={run.expected_target_count} />
            <Count label="Stored targets" value={run.stored_target_count} />
            <Count label="Scored" value={run.scored_target_count} />
            <Count label="Excluded" value={run.excluded_target_count} />
            <Count
              label="Missing targets"
              value={missingTargets}
              alert={missingTargets !== null && missingTargets > 0}
            />
            <Count label="Expected policies" value={run.expected_policy_count} />
            <Count label="Stored policies" value={run.stored_policy_count} />
            <Count
              label="Missing policies"
              value={missingPolicies}
              alert={missingPolicies !== null && missingPolicies > 0}
            />
            <Count label="Scoring attempts" value={run.scoring_attempt_count} />
          </dl>
        </section>
        <section aria-label="Evaluation coverage timing">
          <h3>Truth and attempts</h3>
          <dl className="debt-time-list">
            <TimeFact label="Outcome accepted" value={run.accepted_outcome_at} />
            <TimeFact label="Eligible for scoring" value={run.eligible_at} />
            <TimeFact label="First attempted" value={run.first_attempted_at} />
            <TimeFact label="Last attempted" value={run.last_attempted_at} />
          </dl>
          {run.last_operation_status !== null && (
            <p className="debt-last-attempt">Last operation: {run.last_operation_status.replaceAll("_", " ")}</p>
          )}
        </section>
      </div>
      {(missingTargetIdentities > 0 || missingPolicyIdentities > 0) && (
        <details className="debt-missing-identities">
          <summary>
            Inspect missing identities ({missingTargetIdentities + missingPolicyIdentities})
          </summary>
          {missingTargetIdentities > 0 && (
            <IdentityList label="Targets" identities={run.missing_target_ids} />
          )}
          {missingPolicyIdentities > 0 && (
            <IdentityList label="Policy decisions" identities={run.missing_policy_decision_ids} />
          )}
        </details>
      )}
      <nav className="debt-record-links" aria-label={`Records for run ${run.run_id}`}>
        <AppLink to={`/runs/${encodeURIComponent(run.run_id)}`}>Run {shortId(run.run_id)}</AppLink>
        <AppLink to={`/markets/${encodeURIComponent(run.market_ticker)}`}>Market {run.market_ticker}</AppLink>
        {run.last_operation_id !== null && (
          <AppLink to={`/operations/${encodeURIComponent(run.last_operation_id)}`}>
            Last operation {shortId(run.last_operation_id)}
          </AppLink>
        )}
      </nav>
    </li>
  );
}

function CoverageBadge({ status }: { readonly status: EvaluationCoverageStatus }) {
  const tone = status === "complete" || status === "complete_with_exclusions"
    ? "ok"
    : status === "no_accepted_outcome"
      ? "warning"
      : "fault";
  return (
    <span className={`status-pill status-${tone}`}>
      <span className="status-dot" aria-hidden="true" />
      {COVERAGE_LABELS[status]}
    </span>
  );
}

function Count({
  label,
  value,
  alert = false,
}: {
  readonly label: string;
  readonly value: number | null;
  readonly alert?: boolean;
}) {
  return (
    <div className={alert ? "count-alert" : undefined}>
      <dt>{label}</dt>
      <dd>{value === null ? "Unavailable" : value.toLocaleString()}</dd>
    </div>
  );
}

function TimeFact({ label, value }: { readonly label: string; readonly value: string | null }) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>{value === null ? "Not yet" : <time dateTime={value}>{formatDate(value)}</time>}</dd>
    </div>
  );
}

function IdentityList({ label, identities }: { readonly label: string; readonly identities: readonly string[] }) {
  return (
    <section>
      <h3>{label}</h3>
      <ul>{identities.map((identity) => <li key={identity}><code>{identity}</code></li>)}</ul>
    </section>
  );
}

function coverageExplanation(status: EvaluationCoverageStatus): string {
  switch (status) {
    case "no_accepted_outcome":
      return "No accepted outcome exists, so this run is not yet eligible and is not debt.";
    case "complete":
      return "Every expected target and policy decision has a durable evaluation.";
    case "complete_with_exclusions":
      return "Every expected target is scored or has a durable exclusion.";
    case "debt":
      return "Accepted truth has not reached every expected evaluation record.";
    case "blocked":
      return "The immutable source graph cannot derive a safe expected coverage set.";
  }
}

function filtersFromSearch(search: string): DebtFilters {
  const params = new URLSearchParams(search);
  const status = params.getAll("status").find((value) => isCoverageStatus(value)) ?? "";
  const retryableValue = params.get("retryable");
  return {
    status,
    market: cleanValue(params.get("market")),
    retryable: retryableValue === "true" || retryableValue === "false" ? retryableValue : "",
  };
}

function debtSearch(filters: DebtFilters): URLSearchParams {
  const params = new URLSearchParams();
  if (filters.status !== "") params.set("status", filters.status);
  if (filters.market !== "") params.set("market", filters.market.trim());
  if (filters.retryable !== "") params.set("retryable", filters.retryable);
  return params;
}

function isCoverageStatus(value: string): value is EvaluationCoverageStatus {
  return COVERAGE_STATES.some((status) => status === value);
}

function cleanValue(value: string | null): string {
  return value?.trim() ?? "";
}

function formatCount(value: number, noun: string): string {
  return `${value.toLocaleString()} ${noun}${value === 1 ? "" : "s"}`;
}
