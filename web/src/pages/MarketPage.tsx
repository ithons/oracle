import { getMarketRuns } from "../api/client";
import { BeliefTrace } from "../components/BeliefTrace";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { RunTable } from "../components/RunTable";
import { useApi } from "../hooks/useApi";
import { AppLink } from "../utils/router";

export function MarketPage({ ticker }: { readonly ticker: string }) {
  const cohort = useApi((signal) => getMarketRuns(ticker, signal), ticker);

  if (cohort.status === "loading") return <LoadingState label={`Loading ${ticker}`} />;
  if (cohort.status === "error") {
    return <ErrorState title="This market cohort is unavailable" error={cohort.error} />;
  }

  const runs = cohort.data.runs;
  const latest = runs[0];
  const hashes = new Set(runs.map((run) => run.config_hash));

  return (
    <>
      <header className="page-header record-header market-header">
        <div>
          <div className="record-context">
            <AppLink to="/ledger" className="back-link">Ledger</AppLink>
            <span>{ticker}</span>
            <span>{runs.length} {runs.length === 1 ? "run" : "runs"}</span>
            {hashes.size > 1 && <span>{hashes.size} configurations</span>}
          </div>
          <h1 className="record-question">{latest?.title ?? ticker}</h1>
        </div>
      </header>

      {latest === undefined ? (
        <EmptyState
          title="No runs are persisted for this market"
          detail="The market may have been removed or the ticker may be incorrect."
        />
      ) : (
        <>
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

          <section className="instrument-section" aria-labelledby="cohort-heading">
            <div className="section-heading">
              <h2 id="cohort-heading">Cohort comparison</h2>
              {hashes.size > 1 && <span className="inline-warning">Configuration drift detected</span>}
            </div>
            <RunTable runs={runs} caption={`Forecast runs for ${ticker}`} />
          </section>
        </>
      )}
    </>
  );
}
