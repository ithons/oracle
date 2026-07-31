import { type FormEvent, useEffect, useState } from "react";

import { getProviderAttempts, getProviderSummary } from "../api/client";
import type {
  ProviderAttemptSummary,
  ProviderBreachStatus,
  ProviderName,
  ProviderTerminalStatus,
  ProviderUsageStatus,
} from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { StatusPill } from "../components/StatusPill";
import { SystemNavigation } from "../components/SystemNavigation";
import { useApi } from "../hooks/useApi";
import { formatDate, sentenceCase, shortId } from "../utils/format";
import { AppLink, useRouter } from "../utils/router";

const PAGE_SIZE = 25;
const PROVIDERS = ["vertex", "firecrawl"] as const;
const TERMINAL_STATES = ["open", "succeeded", "error", "cancelled", "crashed"] as const;
const USAGE_STATES = ["exact", "estimated", "incomplete"] as const;
const BREACH_STATES = ["none", "possible", "confirmed"] as const;

interface ProviderFilters {
  readonly provider?: ProviderName | undefined;
  readonly terminalStatus?: "open" | ProviderTerminalStatus | undefined;
  readonly usageStatus?: ProviderUsageStatus | undefined;
  readonly breachStatus?: ProviderBreachStatus | undefined;
}

export function ProvidersPage() {
  const { search, navigate } = useRouter();
  const params = new URLSearchParams(search);
  const filters = readFilters(params);
  const offset = readOffset(params);
  const snapshotAt = cleanValue(params.get("snapshot_at"));
  const [draftProvider, setDraftProvider] = useState(filters.provider ?? "");
  const [draftTerminal, setDraftTerminal] = useState(filters.terminalStatus ?? "");
  const [draftUsage, setDraftUsage] = useState(filters.usageStatus ?? "");
  const [draftBreach, setDraftBreach] = useState(filters.breachStatus ?? "");
  const [generation, setGeneration] = useState(0);
  const summary = useApi(getProviderSummary, `provider-summary-${generation}`);
  const attempts = useApi(
    (signal) =>
      getProviderAttempts(
        {
          ...filters,
          limit: PAGE_SIZE,
          offset,
          ...(snapshotAt === undefined ? {} : { snapshotAt }),
        },
        signal,
      ),
    providerRequestKey(filters, offset, snapshotAt, generation),
  );

  useEffect(() => {
    setDraftProvider(filters.provider ?? "");
    setDraftTerminal(filters.terminalStatus ?? "");
    setDraftUsage(filters.usageStatus ?? "");
    setDraftBreach(filters.breachStatus ?? "");
  }, [filters.breachStatus, filters.provider, filters.terminalStatus, filters.usageStatus]);

  useEffect(() => {
    if (snapshotAt !== undefined || attempts.status !== "ready") return;
    const anchored = new URLSearchParams(search);
    anchored.set("snapshot_at", attempts.data.snapshot_at);
    window.history.replaceState(null, "", `/system/providers?${anchored.toString()}`);
  }, [attempts, search, snapshotAt]);

  function applyFilters(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const next = new URLSearchParams();
    setWhenPresent(next, "provider", draftProvider);
    setWhenPresent(next, "terminal_status", draftTerminal);
    setWhenPresent(next, "usage_status", draftUsage);
    setWhenPresent(next, "breach_status", draftBreach);
    navigate(`/system/providers${next.size > 0 ? `?${next.toString()}` : ""}`);
  }

  function clearFilters() {
    navigate("/system/providers");
  }

  function refresh() {
    const next = new URLSearchParams(search);
    next.delete("snapshot_at");
    next.delete("offset");
    navigate(`/system/providers${next.size > 0 ? `?${next.toString()}` : ""}`, {
      replace: true,
    });
    setGeneration((value) => value + 1);
  }

  function move(nextOffset: number) {
    const next = new URLSearchParams(search);
    if (nextOffset === 0) next.delete("offset");
    else next.set("offset", String(nextOffset));
    if (attempts.status === "ready") next.set("snapshot_at", attempts.data.snapshot_at);
    navigate(`/system/providers?${next.toString()}`);
  }

  const first =
    attempts.status === "ready" && attempts.data.attempts.length > 0
      ? attempts.data.offset + 1
      : 0;
  const last =
    attempts.status === "ready" && attempts.data.attempts.length > 0
      ? Math.min(attempts.data.offset + attempts.data.attempts.length, attempts.data.total)
      : 0;
  const hasNext =
    attempts.status === "ready" &&
    attempts.data.offset + attempts.data.limit < attempts.data.total;

  return (
    <>
      <SystemNavigation />
      <header className="route-header provider-route-header">
        <div>
          <h1>Provider truth</h1>
          <p>
            Reconcile every authorized Gemini and Firecrawl dispatch with its terminal receipt.
            Ranges expose what Oracle cannot prove exactly.
          </p>
        </div>
        {summary.status === "ready" && (
          <div className="route-status">
            <span>Unclosed reservations</span>
            <StatusPill status={summary.data.open_attempts === 0 ? "sealed" : "open"} />
            <strong>{formatInteger(summary.data.open_attempts)} open attempts</strong>
          </div>
        )}
      </header>

      <section className="instrument-section" aria-labelledby="provider-balance-heading">
        <div className="section-heading">
          <div>
            <h2 id="provider-balance-heading">Journal balance</h2>
            <p className="section-description">
              Durable starts must resolve into receipts. Usage certainty is recorded separately
              from provider success.
            </p>
          </div>
          {summary.status === "ready" && (
            <span className="section-note">Generated {formatDate(summary.data.generated_at)}</span>
          )}
        </div>
        {summary.status === "loading" && <LoadingState label="Balancing provider receipts" />}
        {summary.status === "error" && (
          <ErrorState title="Provider totals are unavailable" error={summary.error} />
        )}
        {summary.status === "ready" && (
          <>
            <div className="provider-journal-equation" aria-label="Provider journal balance">
              <JournalTerm label="Terminal receipts" value={summary.data.terminal_attempts} />
              <span className="journal-operator" aria-hidden="true">+</span>
              <JournalTerm
                label="Open reservations"
                value={summary.data.open_attempts}
                alert={summary.data.open_attempts > 0}
              />
              <span className="journal-operator" aria-hidden="true">=</span>
              <JournalTerm label="Starts recorded" value={summary.data.total_attempts} total />
            </div>
            <dl className="provider-certainty-ledger">
              <Metric label="Exact usage" value={summary.data.usage.exact} tone="exact" />
              <Metric label="Estimated usage" value={summary.data.usage.estimated} tone="estimated" />
              <Metric
                label="Incomplete usage"
                value={summary.data.usage.incomplete}
                tone="incomplete"
              />
              <Metric
                label="Possible usage ceiling overruns"
                value={summary.data.breaches.possible}
                tone="possible"
              />
              <Metric
                label="Confirmed usage ceiling overruns"
                value={summary.data.breaches.confirmed}
                tone="confirmed"
              />
            </dl>
            <dl className="provider-usage-band">
              <div>
                <dt>Observed provider requests</dt>
                <dd>{formatRange(summary.data.requests.minimum, summary.data.requests.maximum)}</dd>
              </div>
              <div>
                <dt>Exact Gemini tokens</dt>
                <dd>{formatInteger(summary.data.gemini_total_tokens)}</dd>
              </div>
              <div>
                <dt>Firecrawl reported credits</dt>
                <dd>{formatInteger(summary.data.firecrawl.reported_credits)}</dd>
              </div>
              <div>
                <dt>Firecrawl estimated credits</dt>
                <dd>{formatInteger(summary.data.firecrawl.estimated_credits)}</dd>
              </div>
              <div>
                <dt>Firecrawl unresolved credits</dt>
                <dd>
                  {formatRange(
                    summary.data.firecrawl.unresolved_credits_min,
                    summary.data.firecrawl.unresolved_credits_max,
                  )}
                </dd>
              </div>
            </dl>
          </>
        )}
      </section>

      <section className="instrument-section" aria-labelledby="provider-attempts-heading">
        <div className="section-heading">
          <div>
            <h2 id="provider-attempts-heading">Attempt receipts</h2>
            {attempts.status === "ready" && (
              <p className="section-description" aria-live="polite">
                Showing {first} to {last} of {attempts.data.total} attempts.
              </p>
            )}
          </div>
          <button type="button" className="text-button" onClick={refresh}>
            Refresh journal
          </button>
        </div>

        <form className="provider-filter-bench" onSubmit={applyFilters} aria-label="Filter provider attempts">
          <SelectFilter
            label="Provider"
            value={draftProvider}
            options={PROVIDERS}
            onChange={setDraftProvider}
          />
          <SelectFilter
            label="Terminal state"
            value={draftTerminal}
            options={TERMINAL_STATES}
            onChange={(value) => {
              setDraftTerminal(value);
              if (value === "open") setDraftUsage("");
            }}
          />
          <SelectFilter
            label="Usage certainty"
            value={draftUsage}
            options={USAGE_STATES}
            onChange={setDraftUsage}
            disabled={draftTerminal === "open"}
          />
          <SelectFilter
            label="Usage ceiling state"
            value={draftBreach}
            options={BREACH_STATES}
            onChange={setDraftBreach}
            optionLabel={usageCeilingOptionLabel}
          />
          <div className="filter-actions provider-filter-actions">
            <button type="submit" className="button button-primary">Apply filters</button>
            <button type="button" className="button button-quiet" onClick={clearFilters}>
              Clear
            </button>
          </div>
        </form>

        {attempts.status === "loading" && <LoadingState label="Loading provider attempts" />}
        {attempts.status === "error" && (
          <ErrorState title="Provider attempts are unavailable" error={attempts.error} />
        )}
        {attempts.status === "ready" && attempts.data.attempts.length === 0 && (
          <EmptyState
            title={
              attempts.data.total === 0
                ? hasFilters(filters)
                  ? "No attempts match these filters"
                  : "No provider attempts yet"
                : "No attempts on this page"
            }
            detail={
              attempts.data.total === 0
                ? hasFilters(filters)
                  ? "Clear a filter to inspect the complete provider journal."
                  : "Paid provider work will appear here only after its durable authorization is recorded."
                : "Clear a filter or move to the previous page."
            }
            action={hasFilters(filters) ? (
              <button type="button" className="text-button" onClick={clearFilters}>
                Clear all filters
              </button>
            ) : undefined}
          />
        )}
        {attempts.status === "ready" && attempts.data.attempts.length > 0 && (
          <ol className="provider-attempt-list" aria-label="Provider attempt receipts">
            {attempts.data.attempts.map((attempt) => (
              <ProviderAttemptRecord key={attempt.id} attempt={attempt} />
            ))}
          </ol>
        )}

        {attempts.status === "ready" && attempts.data.total > 0 && (
          <nav className="pagination" aria-label="Provider attempt pages">
            <button
              type="button"
              className="button button-quiet"
              disabled={offset === 0}
              onClick={() => move(Math.max(0, offset - PAGE_SIZE))}
            >
              Previous
            </button>
            <span>{first} to {last} of {attempts.data.total}</span>
            <button
              type="button"
              className="button button-quiet"
              disabled={!hasNext}
              onClick={() => move(offset + PAGE_SIZE)}
            >
              Next
            </button>
          </nav>
        )}
      </section>
    </>
  );
}

function JournalTerm({
  label,
  value,
  alert = false,
  total = false,
}: {
  readonly label: string;
  readonly value: number;
  readonly alert?: boolean;
  readonly total?: boolean;
}) {
  const classes = ["journal-term", alert ? "journal-term-alert" : "", total ? "journal-term-total" : ""]
    .filter(Boolean)
    .join(" ");
  return (
    <div className={classes}>
      <span>{label}</span>
      <strong>{formatInteger(value)}</strong>
    </div>
  );
}

function Metric({
  label,
  value,
  tone,
}: {
  readonly label: string;
  readonly value: number;
  readonly tone: "exact" | "estimated" | "incomplete" | "possible" | "confirmed";
}) {
  return (
    <div className={`certainty-metric certainty-${tone}`}>
      <dt>{label}</dt>
      <dd>{formatInteger(value)}</dd>
    </div>
  );
}

function SelectFilter({
  label,
  value,
  options,
  onChange,
  disabled = false,
  optionLabel,
}: {
  readonly label: string;
  readonly value: string;
  readonly options: readonly string[];
  readonly onChange: (value: string) => void;
  readonly disabled?: boolean;
  readonly optionLabel?: ((value: string) => string) | undefined;
}) {
  return (
    <label className="field">
      <span>{label}</span>
      <select
        value={value}
        disabled={disabled}
        onChange={(event) => onChange(event.target.value)}
      >
        <option value="">All</option>
        {options.map((option) => (
          <option key={option} value={option}>
            {optionLabel?.(option) ?? sentenceCase(option)}
          </option>
        ))}
      </select>
    </label>
  );
}

function ProviderAttemptRecord({ attempt }: { readonly attempt: ProviderAttemptSummary }) {
  const state = attempt.terminal_status ?? "open";
  const usage = attempt.usage_status ?? "unresolved";
  const modelMismatch =
    attempt.provider === "vertex" &&
    attempt.model !== null &&
    attempt.served_model !== null &&
    attempt.model !== attempt.served_model;
  const classes = [
    "provider-attempt-record",
    attempt.terminal_status === null ? "provider-attempt-open" : "",
    attempt.breach_status === "confirmed" || modelMismatch ? "provider-attempt-breach" : "",
  ]
    .filter(Boolean)
    .join(" ");

  return (
    <li className={classes}>
      <header>
        <div>
          <span className="provider-identity">
            {sentenceCase(attempt.provider)} · {sentenceCase(attempt.provider_operation)}
          </span>
          <code>{attempt.id}</code>
        </div>
        <div className="provider-attempt-statuses">
          <StatusPill status={state} />
          <StatusPill status={usage} />
          {modelMismatch && (
            <span className="status-pill status-fault">
              <span className="status-dot" aria-hidden="true" />
              Model mismatch
            </span>
          )}
          <UsageCeilingBadge status={attempt.breach_status} />
        </div>
      </header>
      <div className="provider-attempt-body">
        <dl className="provider-attempt-facts">
          <div>
            <dt>Request observation</dt>
            <dd>{formatRange(attempt.request_count_min, attempt.request_count_max)}</dd>
          </div>
          <div>
            <dt>{attempt.provider === "vertex" ? "Gemini tokens" : "Firecrawl credits"}</dt>
            <dd>{providerUsage(attempt)}</dd>
          </div>
          <div>
            <dt>Started</dt>
            <dd><time dateTime={attempt.started_at}>{formatDate(attempt.started_at)}</time></dd>
          </div>
          <div>
            <dt>Finished</dt>
            <dd>
              {attempt.finished_at === null ? (
                "No terminal receipt"
              ) : (
                <time dateTime={attempt.finished_at}>{formatDate(attempt.finished_at)}</time>
              )}
            </dd>
          </div>
          {attempt.provider === "vertex" ? (
            <>
              <div>
                <dt>Requested model</dt>
                <dd>{attempt.model ?? "Unavailable"}</dd>
              </div>
              <div>
                <dt>Served model</dt>
                <dd>{servedModelTruth(attempt)}</dd>
              </div>
            </>
          ) : (
            <div>
              <dt>Model</dt>
              <dd>Not applicable</dd>
            </div>
          )}
          <div>
            <dt>Terminal error</dt>
            <dd>{attempt.terminal_error_code === null ? "None recorded" : sentenceCase(attempt.terminal_error_code)}</dd>
          </div>
        </dl>
        <nav className="provider-attempt-links" aria-label={`Records for ${attempt.id}`}>
          <AppLink to={`/operations/${encodeURIComponent(attempt.operation_id)}`}>
            Operation {shortId(attempt.operation_id)}
          </AppLink>
          <AppLink to={`/runs/${encodeURIComponent(attempt.run_id)}`}>
            Run {shortId(attempt.run_id)}
          </AppLink>
        </nav>
      </div>
    </li>
  );
}

function UsageCeilingBadge({ status }: { readonly status: ProviderBreachStatus }) {
  return (
    <span className={`breach-badge breach-${status}`}>
      <span aria-hidden="true" />
      {status === "none"
        ? "No usage ceiling overrun"
        : `${sentenceCase(status)} usage ceiling overrun`}
    </span>
  );
}

function usageCeilingOptionLabel(value: string): string {
  return value === "none"
    ? "No overrun"
    : `${sentenceCase(value)} overrun`;
}

function providerUsage(attempt: ProviderAttemptSummary): string {
  if (attempt.provider === "vertex") {
    return attempt.gemini_total_tokens === null
      ? "Token count unresolved"
      : `${formatInteger(attempt.gemini_total_tokens)} total`;
  }
  const parts: string[] = [];
  if (attempt.firecrawl_reported_credits !== null) {
    parts.push(`${formatInteger(attempt.firecrawl_reported_credits)} reported`);
  }
  if (attempt.firecrawl_estimated_credits !== null) {
    parts.push(`${formatInteger(attempt.firecrawl_estimated_credits)} estimated`);
  }
  if (attempt.firecrawl_unresolved_credits_min !== null) {
    parts.push(
      `${formatRange(
        attempt.firecrawl_unresolved_credits_min,
        attempt.firecrawl_unresolved_credits_max,
      )} unresolved`,
    );
  }
  return parts.length === 0 ? "Credit use unresolved" : parts.join(" · ");
}

function servedModelTruth(attempt: ProviderAttemptSummary): string {
  if (attempt.served_model !== null) return attempt.served_model;
  return attempt.terminal_status === null ? "Pending" : "Unavailable";
}

function readFilters(params: URLSearchParams): ProviderFilters {
  const terminalStatus = readEnum(params.get("terminal_status"), TERMINAL_STATES);
  return {
    provider: readEnum(params.get("provider"), PROVIDERS),
    terminalStatus,
    usageStatus:
      terminalStatus === "open"
        ? undefined
        : readEnum(params.get("usage_status"), USAGE_STATES),
    breachStatus: readEnum(params.get("breach_status"), BREACH_STATES),
  };
}

function readEnum<const T extends string>(
  value: string | null,
  values: readonly T[],
): T | undefined {
  return values.find((candidate) => candidate === value);
}

function readOffset(params: URLSearchParams): number {
  const value = Number(params.get("offset") ?? "0");
  return Number.isInteger(value) && value >= 0 ? value : 0;
}

function cleanValue(value: string | null): string | undefined {
  const clean = value?.trim();
  return clean === undefined || clean.length === 0 ? undefined : clean;
}

function setWhenPresent(params: URLSearchParams, key: string, value: string) {
  if (value.length > 0) params.set(key, value);
}

function providerRequestKey(
  filters: ProviderFilters,
  offset: number,
  snapshotAt: string | undefined,
  generation: number,
): string {
  return [
    "provider-attempts",
    filters.provider ?? "all",
    filters.terminalStatus ?? "all",
    filters.usageStatus ?? "all",
    filters.breachStatus ?? "all",
    String(offset),
    snapshotAt ?? "new",
    String(generation),
  ].join(":");
}

function hasFilters(filters: ProviderFilters): boolean {
  return Object.values(filters).some((value) => value !== undefined);
}

function formatInteger(value: number): string {
  return new Intl.NumberFormat().format(value);
}

function formatRange(minimum: number, maximum: number | null): string {
  if (maximum === minimum) return formatInteger(minimum);
  return `${formatInteger(minimum)} to ${maximum === null ? "unknown" : formatInteger(maximum)}`;
}
