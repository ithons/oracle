import { type FormEvent, useState } from "react";

import { getRuns } from "../api/client";
import type { RunView } from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { RunTable } from "../components/RunTable";
import { useApi } from "../hooks/useApi";
import { useRouter } from "../utils/router";

const PAGE_SIZE = 25;

function readView(params: URLSearchParams): RunView {
  const value = params.get("view");
  return value === "attention" || value === "resolved" ? value : "all";
}

function readOffset(params: URLSearchParams): number {
  const value = Number(params.get("offset") ?? "0");
  return Number.isInteger(value) && value >= 0 ? value : 0;
}

export function LedgerPage() {
  const { search, navigate } = useRouter();
  const params = new URLSearchParams(search);
  const query = params.get("query") ?? "";
  const view = readView(params);
  const offset = readOffset(params);
  const [draftQuery, setDraftQuery] = useState(query);
  const [draftView, setDraftView] = useState<RunView>(view);
  const runs = useApi(
    (signal) => getRuns({ query, view, limit: PAGE_SIZE, offset }, signal),
    search,
  );

  function applyFilters(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const next = new URLSearchParams();
    if (draftQuery.trim().length > 0) next.set("query", draftQuery.trim());
    if (draftView !== "all") next.set("view", draftView);
    const suffix = next.size > 0 ? `?${next.toString()}` : "";
    navigate(`/ledger${suffix}`);
  }

  function move(nextOffset: number) {
    const next = new URLSearchParams(search);
    if (nextOffset === 0) next.delete("offset");
    else next.set("offset", String(nextOffset));
    navigate(`/ledger${next.size > 0 ? `?${next.toString()}` : ""}`);
  }

  return (
    <>
      <header className="page-header">
        <div>
          <p className="eyebrow">Oracle / truth ledger</p>
          <h1>Every conclusion keeps its evidence.</h1>
          <p className="lede">Compare blind belief, revealed belief, gate result, and resolution.</p>
        </div>
      </header>

      <form className="filter-bench" aria-label="Filter forecast runs" onSubmit={applyFilters}>
        <label className="field">
          <span>Market or question</span>
          <input
            value={draftQuery}
            onChange={(event) => setDraftQuery(event.target.value)}
            placeholder="Ticker, title, or run ID"
          />
        </label>
        <label className="field">
          <span>Ledger view</span>
          <select value={draftView} onChange={(event) => setDraftView(event.target.value as RunView)}>
            <option value="all">All runs</option>
            <option value="attention">Needs attention</option>
            <option value="resolved">Resolved</option>
          </select>
        </label>
        <button type="submit" className="button button-secondary">Apply filters</button>
      </form>

      <section className="instrument-section ledger-section" aria-labelledby="ledger-heading">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Persisted runs</p>
            <h2 id="ledger-heading">Forecast ledger</h2>
          </div>
          {runs.status === "ready" && (
            <span className="section-count">{runs.data.total}</span>
          )}
        </div>
        {runs.status === "loading" && <LoadingState label="Loading forecast ledger" />}
        {runs.status === "error" && <ErrorState title="The ledger is unavailable" error={runs.error} />}
        {runs.status === "ready" && runs.data.runs.length === 0 && (
          <EmptyState
            title={query.length > 0 || view !== "all" ? "No runs match these filters" : "No forecasts yet"}
            detail={
              query.length > 0 || view !== "all"
                ? "Change the search or view. No hidden fallback data is being shown."
                : "Start a forecast from the Control Room to create the first ledger entry."
            }
          />
        )}
        {runs.status === "ready" && runs.data.runs.length > 0 && (
          <>
            <RunTable runs={runs.data.runs} caption="Filtered forecast runs" />
            <nav className="pagination" aria-label="Ledger pages">
              <button
                type="button"
                className="button button-quiet"
                disabled={offset === 0}
                onClick={() => move(Math.max(0, offset - PAGE_SIZE))}
              >
                Previous
              </button>
              <span>
                {offset + 1} to {Math.min(offset + runs.data.runs.length, runs.data.total)} of{" "}
                {runs.data.total}
              </span>
              <button
                type="button"
                className="button button-quiet"
                disabled={offset + runs.data.runs.length >= runs.data.total}
                onClick={() => move(offset + PAGE_SIZE)}
              >
                Next
              </button>
            </nav>
          </>
        )}
      </section>
    </>
  );
}
