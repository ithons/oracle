import { getTradingMarkets } from "../api/client";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { useApi } from "../hooks/useApi";
import { formatDate, sentenceCase } from "../utils/format";

export function MarketsPage() {
  const universe = useApi(getTradingMarkets, "trading-markets");
  return (
    <>
      <header className="route-header">
        <div>
          <span className="eyebrow">Selection record</span>
          <h1>Markets</h1>
          <p>Every included and excluded contract from the latest discovery scan.</p>
        </div>
      </header>
      {universe.status === "loading" && <LoadingState label="Reading market universe" />}
      {universe.status === "error" && (
        <ErrorState title="Market universe unavailable" error={universe.error} />
      )}
      {universe.status === "ready" && universe.data.scan_id === null && (
        <EmptyState
          title="No universe scan"
          detail="The supervisor has not completed a market discovery scan in this workspace."
        />
      )}
      {universe.status === "ready" && universe.data.scan_id !== null && (
        <>
          <section className="universe-funnel" aria-label="Latest discovery funnel">
            <FunnelDatum label="Observed" value={universe.data.decisions.length} />
            <FunnelDatum label="Included" value={universe.data.included_count} />
            <FunnelDatum label="Excluded" value={universe.data.excluded_count} />
            <FunnelDatum label="Pages" value={universe.data.page_count} />
            <div className="universe-scan-time">
              <span>Completed</span>
              <strong>{formatDate(universe.data.completed_at)}</strong>
            </div>
          </section>
          <section className="record-panel" aria-labelledby="universe-decisions-heading">
            <div className="section-heading">
              <h2 id="universe-decisions-heading">Selection decisions</h2>
              <span>{sentenceCase(universe.data.status ?? "unknown")}</span>
            </div>
            <div className="table-scroll">
              <table className="trading-record-table">
                <thead><tr><th>Ticker</th><th>Event</th><th>Category</th><th>Close</th><th>Decision</th><th>Score</th><th>Reason</th></tr></thead>
                <tbody>
                  {universe.data.decisions.map((decision) => (
                    <tr key={decision.id}>
                      <th scope="row">{decision.ticker}</th>
                      <td>{decision.event_ticker}</td>
                      <td>{decision.category}</td>
                      <td>{formatDate(decision.close_time)}</td>
                      <td><span className={decision.included ? "decision-included" : "decision-excluded"}>{decision.included ? "Included" : "Excluded"}</span></td>
                      <td>{decision.score ?? "Not scored"}</td>
                      <td title={decision.reason_detail ?? undefined}>{sentenceCase(decision.reason_code)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        </>
      )}
    </>
  );
}

function FunnelDatum({ label, value }: { readonly label: string; readonly value: number }) {
  return <div><span>{label}</span><strong>{value}</strong></div>;
}
