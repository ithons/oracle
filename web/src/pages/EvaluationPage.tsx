import { type FormEvent, useEffect, useId, useMemo, useState } from "react";

import { getEvaluationCohorts } from "../api/client";
import type {
  CalibrationBinSummary,
  EvaluationCohortSummary,
  EvaluationTargetKind,
  ForecastPhase,
} from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { StatusPill } from "../components/StatusPill";
import { useApi } from "../hooks/useApi";
import { sentenceCase, shortId } from "../utils/format";
import { useRouter } from "../utils/router";

const PAGE_SIZE = 25;
const DEFAULT_BUCKET_COUNT = 10;
const TARGET_KINDS = [
  "agent",
  "blind_aggregate",
  "final_price_exposed_aggregate",
  "market_baseline",
] as const satisfies readonly EvaluationTargetKind[];
const PHASES = [
  "blind",
  "blind_revision",
  "market_reveal",
  "market_aware",
  "final",
] as const satisfies readonly ForecastPhase[];

interface EvaluationFilters {
  readonly cohortId: string;
  readonly targetKind: EvaluationTargetKind | "";
  readonly agentId: string;
  readonly phase: ForecastPhase | "";
  readonly domain: string;
  readonly bucketCount: number;
  readonly offset: number;
}

export function EvaluationPage() {
  const { search, navigate } = useRouter();
  const filters = useMemo(() => filtersFromSearch(search), [search]);
  const [draft, setDraft] = useState(filters);

  useEffect(() => setDraft(filters), [filters]);

  const queryKey = evaluationSearch(filters).toString();
  const cohorts = useApi(
    (signal) =>
      getEvaluationCohorts(
        {
          cohortId: optionalFilter(filters.cohortId),
          targetKind: filters.targetKind || undefined,
          agentId: optionalFilter(filters.agentId),
          phase: filters.phase || undefined,
          domain: optionalFilter(filters.domain),
          bucketCount: filters.bucketCount,
          limit: PAGE_SIZE,
          offset: filters.offset,
        },
        signal,
      ),
    `evaluation-${queryKey}`,
  );

  function applyFilters(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    navigateToFilters({ ...draft, offset: 0 });
  }

  function navigateToFilters(next: EvaluationFilters) {
    const params = evaluationSearch(next);
    navigate(`/evaluation${params.size > 0 ? `?${params.toString()}` : ""}`);
  }

  function clearFilters() {
    navigate("/evaluation");
  }

  const first = filters.offset + 1;
  const last =
    cohorts.status === "ready"
      ? Math.min(filters.offset + cohorts.data.summaries.length, cohorts.data.total)
      : filters.offset;
  const hasPrevious = filters.offset > 0;
  const hasNext =
    cohorts.status === "ready" && filters.offset + cohorts.data.limit < cohorts.data.total;

  return (
    <>
      <header className="route-header evaluation-route-header">
        <div>
          <h1>Evaluation evidence</h1>
          <p>
            Compare like-for-like forecast cohorts without hiding excluded records, sparse
            calibration bins, or the market pairing denominator.
          </p>
        </div>
        <div className="route-status">
          <span>Interpretation</span>
          <strong>Descriptive, not automatic</strong>
        </div>
      </header>

      <section className="evaluation-method" aria-labelledby="evaluation-method-heading">
        <div>
          <span className="eyebrow">Reading rule</span>
          <h2 id="evaluation-method-heading">Lower error is better</h2>
        </div>
        <p>
          Paired Brier delta is defined as target Brier minus market baseline Brier on the same
          forecasts. Negative values favor the target; positive values favor the market. These
          summaries never change agent weights or configuration.
        </p>
      </section>

      <form className="evaluation-filters" onSubmit={applyFilters} aria-label="Evaluation filters">
        <label>
          <span>Target</span>
          <select
            value={draft.targetKind}
            onChange={(event) =>
              setDraft({
                ...draft,
                targetKind: event.target.value as EvaluationTargetKind | "",
              })
            }
          >
            <option value="">All targets</option>
            {TARGET_KINDS.map((kind) => (
              <option key={kind} value={kind}>
                {sentenceCase(kind)}
              </option>
            ))}
          </select>
        </label>
        <label>
          <span>Phase</span>
          <select
            value={draft.phase}
            onChange={(event) =>
              setDraft({ ...draft, phase: event.target.value as ForecastPhase | "" })
            }
          >
            <option value="">All phases</option>
            {PHASES.map((phase) => (
              <option key={phase} value={phase}>
                {sentenceCase(phase)}
              </option>
            ))}
          </select>
        </label>
        <label>
          <span>Agent ID</span>
          <input
            value={draft.agentId}
            maxLength={128}
            placeholder="agent identifier"
            onChange={(event) => setDraft({ ...draft, agentId: event.target.value })}
          />
        </label>
        <label>
          <span>Domain</span>
          <input
            value={draft.domain}
            maxLength={128}
            placeholder="e.g. economics"
            onChange={(event) => setDraft({ ...draft, domain: event.target.value })}
          />
        </label>
        <label className="evaluation-filter-wide">
          <span>Cohort ID</span>
          <input
            value={draft.cohortId}
            minLength={64}
            maxLength={64}
            pattern="[0-9a-f]{64}"
            placeholder="64-character fingerprint"
            onChange={(event) => setDraft({ ...draft, cohortId: event.target.value })}
          />
        </label>
        <label>
          <span>Calibration bins</span>
          <input
            type="number"
            min={1}
            max={100}
            step={1}
            required
            value={draft.bucketCount}
            onChange={(event) =>
              setDraft({ ...draft, bucketCount: Number(event.target.value) })
            }
          />
        </label>
        <div className="evaluation-filter-actions">
          <button className="button button-primary" type="submit">
            Apply filters
          </button>
          <button className="text-button" type="button" onClick={clearFilters}>
            Clear
          </button>
        </div>
      </form>

      {cohorts.status === "loading" && <LoadingState label="Loading evaluation cohorts" />}
      {cohorts.status === "error" && (
        <ErrorState title="Evaluation evidence is unavailable" error={cohorts.error} />
      )}
      {cohorts.status === "ready" && cohorts.data.summaries.length === 0 && (
        <EmptyState
          title="No matching cohorts"
          detail="No persisted evaluation cohort matches these filters. Clear a filter or synchronize more resolved outcomes."
          action={
            <button className="text-button" type="button" onClick={clearFilters}>
              Clear filters
            </button>
          }
        />
      )}
      {cohorts.status === "ready" && cohorts.data.summaries.length > 0 && (
        <section className="evaluation-results" aria-labelledby="evaluation-results-heading">
          <div className="section-heading evaluation-results-heading">
            <div>
              <h2 id="evaluation-results-heading">Comparable cohorts</h2>
              <p className="section-description" aria-live="polite">
                Showing {first} to {last} of {cohorts.data.total}. Calibration uses {cohorts.data.bucket_count} bins.
              </p>
            </div>
          </div>
          <div className="cohort-list">
            {cohorts.data.summaries.map((summary) => (
              <EvaluationCohortCard key={`${summary.cohort_id}:${summary.target_id}`} summary={summary} />
            ))}
          </div>
          <nav className="pagination-controls" aria-label="Evaluation result pages">
            <button
              type="button"
              className="button button-quiet"
              disabled={!hasPrevious}
              onClick={() => navigateToFilters({ ...filters, offset: Math.max(0, filters.offset - PAGE_SIZE) })}
            >
              Previous {PAGE_SIZE}
            </button>
            <span>
              {first} to {last} of {cohorts.data.total}
            </span>
            <button
              type="button"
              className="button button-quiet"
              disabled={!hasNext}
              onClick={() => navigateToFilters({ ...filters, offset: filters.offset + PAGE_SIZE })}
            >
              Next {PAGE_SIZE}
            </button>
          </nav>
        </section>
      )}
    </>
  );
}

function EvaluationCohortCard({ summary }: { readonly summary: EvaluationCohortSummary }) {
  return (
    <article className="cohort-card">
      <header className="cohort-card-header">
        <div>
          <span className="eyebrow">{sentenceCase(summary.target_kind)}</span>
          <h3>{summary.target_id}</h3>
          <p className="cohort-identity">
            Cohort <code title={summary.cohort_id}>{shortId(summary.cohort_id)}</code>
            {summary.cohort.domain !== null ? ` · ${summary.cohort.domain}` : " · No domain"}
          </p>
        </div>
        <StatusPill status={summary.cohort.research_quality_status} />
      </header>

      <dl className="cohort-denominators" aria-label="Cohort denominators">
        <Metric label="Scored forecasts" value={String(summary.forecast_count)} />
        <Metric label="Unique markets scored" value={String(summary.unique_market_count)} />
        <Metric label="Excluded records" value={String(summary.excluded_count)} tone="fault" />
        <Metric label="Paired forecasts" value={String(summary.paired_market_baseline_count)} />
        <Metric
          label="Paired unique markets"
          value={String(summary.paired_market_baseline_unique_market_count)}
        />
      </dl>

      <div className="cohort-analysis-grid">
        <section className="score-panel" aria-labelledby={`score-${summary.cohort_id}-${summary.target_id}`}>
          <h4 id={`score-${summary.cohort_id}-${summary.target_id}`}>Error scores</h4>
          <dl className="score-list">
            <Metric label="Mean Brier" value={formatMetric(summary.mean_brier_score)} />
            <Metric label="Mean log loss" value={formatMetric(summary.mean_log_loss)} />
            <Metric
              label="Paired Brier delta"
              value={formatSignedMetric(summary.mean_paired_brier_delta_vs_market)}
              tone={deltaTone(summary.mean_paired_brier_delta_vs_market)}
            />
          </dl>
          <p className="metric-definition">
            Target minus market baseline, across {summary.paired_market_baseline_count} paired forecasts from {summary.paired_market_baseline_unique_market_count} unique markets.
          </p>
        </section>

        <section className="exclusion-panel" aria-labelledby={`exclusions-${summary.cohort_id}-${summary.target_id}`}>
          <h4 id={`exclusions-${summary.cohort_id}-${summary.target_id}`}>Exclusions</h4>
          {summary.exclusion_counts.length === 0 ? (
            <p className="quiet-copy">No exclusions recorded.</p>
          ) : (
            <ul className="exclusion-list">
              {summary.exclusion_counts.map((exclusion) => (
                <li key={exclusion.reason}>
                  <span>{sentenceCase(exclusion.reason)}</span>
                  <strong>{exclusion.count}</strong>
                </li>
              ))}
            </ul>
          )}
        </section>
      </div>

      <CalibrationEvidence bins={summary.calibration_bins} targetId={summary.target_id} />

      <details className="cohort-provenance">
        <summary>Audit cohort identity</summary>
        <dl>
          <Metric label="Agent" value={summary.agent_id ?? "Not applicable"} />
          <Metric label="Phase" value={summary.phase === null ? "Not applicable" : sentenceCase(summary.phase)} />
          <Metric label="Execution mode" value={sentenceCase(summary.cohort.execution_mode)} />
          <Metric
            label="Quality protocol"
            value={`v${summary.cohort.research_quality_version}, evaluator v${summary.evaluator_version}`}
          />
          <Metric label="Manifest hash" value={summary.cohort.manifest_hash} code />
          <Metric label="Config hash" value={summary.cohort.config_hash} code />
          <Metric label="Model fingerprint" value={summary.cohort.actual_model_fingerprint} code />
        </dl>
      </details>
    </article>
  );
}

function CalibrationEvidence({
  bins,
  targetId,
}: {
  readonly bins: readonly CalibrationBinSummary[];
  readonly targetId: string;
}) {
  const titleId = useId();
  const descriptionId = useId();
  const populated = bins.filter(
    (bin) => bin.mean_probability !== null && bin.empirical_outcome_rate !== null,
  );
  return (
    <section className="calibration-panel" aria-labelledby={`${titleId}-heading`}>
      <div className="calibration-heading">
        <div>
          <h4 id={`${titleId}-heading`}>Calibration evidence</h4>
          <p>Mean forecast probability against observed outcome rate. Empty bins remain in the table.</p>
        </div>
        <span>{populated.length} populated bins</span>
      </div>
      <div className="calibration-layout">
        <svg
          className="calibration-chart"
          viewBox="0 0 340 340"
          role="img"
          aria-labelledby={`${titleId} ${descriptionId}`}
        >
          <title id={titleId}>Calibration plot for {targetId}</title>
          <desc id={descriptionId}>
            Forecast probability is on the horizontal axis and observed outcome rate is on the vertical axis. The diagonal line represents perfect calibration.
          </desc>
          <rect x="44" y="20" width="276" height="276" className="calibration-field" />
          {[0, 0.25, 0.5, 0.75, 1].map((tick) => {
            const position = 44 + tick * 276;
            const inverted = 296 - tick * 276;
            return (
              <g key={tick}>
                <line x1={position} x2={position} y1="20" y2="296" className="calibration-gridline" />
                <line x1="44" x2="320" y1={inverted} y2={inverted} className="calibration-gridline" />
                <text x={position} y="316" textAnchor="middle">{formatAxis(tick)}</text>
                <text x="35" y={inverted + 4} textAnchor="end">{formatAxis(tick)}</text>
              </g>
            );
          })}
          <line x1="44" y1="296" x2="320" y2="20" className="calibration-reference" />
          {populated.map((bin) => {
            const mean = bin.mean_probability ?? 0;
            const observed = bin.empirical_outcome_rate ?? 0;
            return (
              <circle
                key={bin.bin_index}
                cx={44 + mean * 276}
                cy={296 - observed * 276}
                r={Math.min(12, 4 + Math.sqrt(bin.forecast_count))}
                className="calibration-point"
              >
                <title>
                  Bin {bin.bin_index + 1}: {formatPercent(mean)} forecast, {formatPercent(observed)} observed, {bin.forecast_count} forecasts
                </title>
              </circle>
            );
          })}
          <text x="182" y="338" textAnchor="middle" className="calibration-axis-label">Mean forecast</text>
          <text x="12" y="158" textAnchor="middle" transform="rotate(-90 12 158)" className="calibration-axis-label">Observed rate</text>
        </svg>
        <div
          className="table-scroll"
          tabIndex={0}
          aria-label={`Scrollable calibration table for ${targetId}`}
        >
          <table className="calibration-table">
            <caption className="sr-only">Calibration bins for {targetId}</caption>
            <thead>
              <tr>
                <th scope="col">Range</th>
                <th scope="col">Forecasts</th>
                <th scope="col">Markets</th>
                <th scope="col">Mean forecast</th>
                <th scope="col">Observed</th>
                <th scope="col">Mean Brier</th>
              </tr>
            </thead>
            <tbody>
              {bins.map((bin) => (
                <tr key={bin.bin_index}>
                  <th scope="row">{formatBinRange(bin)}</th>
                  <td>{bin.forecast_count}</td>
                  <td>{bin.unique_market_count}</td>
                  <td>{formatPercent(bin.mean_probability)}</td>
                  <td>{formatPercent(bin.empirical_outcome_rate)}</td>
                  <td>{formatMetric(bin.mean_brier_score)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </section>
  );
}

function Metric({
  label,
  value,
  tone,
  code = false,
}: {
  readonly label: string;
  readonly value: string;
  readonly tone?: "good" | "fault" | undefined;
  readonly code?: boolean;
}) {
  return (
    <div className={tone === undefined ? undefined : `metric-${tone}`}>
      <dt>{label}</dt>
      <dd>{code ? <code>{value}</code> : value}</dd>
    </div>
  );
}

function filtersFromSearch(search: string): EvaluationFilters {
  const params = new URLSearchParams(search);
  const target = params.get("target_kind") ?? "";
  const phase = params.get("phase") ?? "";
  const bucketCount = Number(params.get("bucket_count"));
  const offset = Number(params.get("offset"));
  return {
    cohortId: params.get("cohort_id") ?? "",
    targetKind: TARGET_KINDS.includes(target as EvaluationTargetKind)
      ? (target as EvaluationTargetKind)
      : "",
    agentId: params.get("agent_id") ?? "",
    phase: PHASES.includes(phase as ForecastPhase) ? (phase as ForecastPhase) : "",
    domain: params.get("domain") ?? "",
    bucketCount:
      Number.isInteger(bucketCount) && bucketCount >= 1 && bucketCount <= 100
        ? bucketCount
        : DEFAULT_BUCKET_COUNT,
    offset: Number.isInteger(offset) && offset >= 0 ? offset : 0,
  };
}

function evaluationSearch(filters: EvaluationFilters): URLSearchParams {
  const params = new URLSearchParams();
  if (filters.cohortId.trim() !== "") params.set("cohort_id", filters.cohortId.trim());
  if (filters.targetKind !== "") params.set("target_kind", filters.targetKind);
  if (filters.agentId.trim() !== "") params.set("agent_id", filters.agentId.trim());
  if (filters.phase !== "") params.set("phase", filters.phase);
  if (filters.domain.trim() !== "") params.set("domain", filters.domain.trim());
  if (filters.bucketCount !== DEFAULT_BUCKET_COUNT) {
    params.set("bucket_count", String(filters.bucketCount));
  }
  if (filters.offset > 0) params.set("offset", String(filters.offset));
  return params;
}

function optionalFilter(value: string): string | undefined {
  const normalized = value.trim();
  return normalized === "" ? undefined : normalized;
}

function formatMetric(value: number | null): string {
  return value === null ? "Not available" : value.toFixed(4);
}

function formatSignedMetric(value: number | null): string {
  if (value === null) return "Not available";
  return `${value > 0 ? "+" : ""}${value.toFixed(4)}`;
}

function deltaTone(value: number | null): "good" | "fault" | undefined {
  if (value === null || value === 0) return undefined;
  return value < 0 ? "good" : "fault";
}

function formatPercent(value: number | null): string {
  return value === null ? "Empty" : `${(value * 100).toFixed(1)}%`;
}

function formatAxis(value: number): string {
  return `${Math.round(value * 100)}`;
}

function formatBinRange(bin: CalibrationBinSummary): string {
  const left = `${Math.round(bin.lower_bound * 100)}%`;
  const right = `${Math.round(bin.upper_bound * 100)}%`;
  return `${left} to ${right}${bin.includes_upper_bound ? " inclusive" : ""}`;
}
