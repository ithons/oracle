import { getMarketRuns } from "../api/client";
import { BeliefTrace } from "../components/BeliefTrace";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { RunTable } from "../components/RunTable";
import { useApi } from "../hooks/useApi";
import { AppLink, useRouter } from "../utils/router";

const PAGE_SIZE = 25;

function readOffset(search: string): number {
  const value = Number(new URLSearchParams(search).get("offset") ?? "0");
  return Number.isInteger(value) && value >= 0 ? value : 0;
}

export function MarketPage({ ticker }: { readonly ticker: string }) {
  const { search, navigate } = useRouter();
  const offset = readOffset(search);
  const cohort = useApi(
    (signal) => getMarketRuns(ticker, { limit: PAGE_SIZE, offset }, signal),
    `${ticker}:${offset}`,
  );

  function move(nextOffset: number) {
    const params = new URLSearchParams();
    if (nextOffset > 0) params.set("offset", String(nextOffset));
    const suffix = params.size > 0 ? `?${params.toString()}` : "";
    navigate(`/markets/${encodeURIComponent(ticker)}${suffix}`);
  }

  if (cohort.status === "loading") return <LoadingState label={`Loading ${ticker}`} />;
  if (cohort.status === "error") {
    return <ErrorState title="This market cohort is unavailable" error={cohort.error} />;
  }

  const runs = cohort.data.runs;
  const pageFirst = runs[0];
  const latest = offset === 0 ? pageFirst : undefined;
  const hashes = new Set(runs.map((run) => run.config_hash));

  return (
    <>
      <header className="page-header record-header market-header">
        <div>
          <div className="record-context">
            <AppLink to="/forecasts/runs" className="back-link">Forecast history</AppLink>
            <span>{ticker}</span>
            <span>{cohort.data.total} {cohort.data.total === 1 ? "run" : "runs"}</span>
            {hashes.size > 1 && <span>{hashes.size} configurations on this page</span>}
          </div>
          <h1 className="record-question">{pageFirst?.title ?? ticker}</h1>
        </div>
      </header>

      {pageFirst === undefined ? (
        <EmptyState
          title={cohort.data.total > 0 ? "No runs on this page" : "No runs are persisted for this market"}
          detail={
            cohort.data.total > 0
              ? "Return to a previous page to inspect the persisted cohort."
              : "The market may have been removed or the ticker may be incorrect."
          }
        />
      ) : (
        <>
          {latest !== undefined && (
            <section className="instrument-section" aria-labelledby="latest-trace-heading">
              <div className="section-heading">
                <h2 id="latest-trace-heading">Latest belief trace</h2>
                <AppLink to={`/runs/${encodeURIComponent(latest.id)}`} className="text-link">
                  Inspect full run
                </AppLink>
              </div>
              <BeliefTrace
                blind={latest.raw_blind_probability}
                market={null}
                final={latest.final_probability}
                outcome={latest.outcome}
              />
            </section>
          )}

          <section className="instrument-section" aria-labelledby="cohort-heading">
            <div className="section-heading">
              <h2 id="cohort-heading">Cohort comparison</h2>
              {hashes.size > 1 && <span className="inline-warning">Configuration drift detected</span>}
            </div>
            <RunTable runs={runs} caption={`Forecast runs for ${ticker}`} />
          </section>
        </>
      )}

      {(cohort.data.total > 0 || offset > 0) && (
        <nav className="pagination" aria-label="Market cohort pages">
          <button
            type="button"
            className="button button-quiet"
            disabled={offset === 0}
            onClick={() => move(Math.max(0, offset - PAGE_SIZE))}
          >
            Previous
          </button>
          <span>
            {runs.length > 0
              ? `${offset + 1} to ${Math.min(offset + runs.length, cohort.data.total)} of ${cohort.data.total}`
              : `No runs at this offset. ${cohort.data.total} total.`}
          </span>
          <button
            type="button"
            className="button button-quiet"
            disabled={offset + runs.length >= cohort.data.total}
            onClick={() => move(offset + PAGE_SIZE)}
          >
            Next
          </button>
        </nav>
      )}
    </>
  );
}
