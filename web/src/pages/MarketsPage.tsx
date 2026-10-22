import { getTradingMarkets } from "../api/client";
import type { UniverseFunnelResponse, UniverseResponse } from "../api/contracts";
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
          <p>How the latest discovery scan narrowed open contracts to scheduled forecasts.</p>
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
        <ScanRecord universe={universe.data} />
      )}
    </>
  );
}

function ScanRecord({ universe }: { readonly universe: UniverseResponse }) {
  const funnel = universe.funnel;
  return (
    <>
      <section className="universe-funnel" aria-label="Latest discovery funnel">
        <FunnelDatum label="Observed" value={funnel?.observed ?? universe.decisions.length} />
        <FunnelDatum label="Included" value={universe.included_count} />
        <FunnelDatum label="Excluded" value={universe.excluded_count} />
        <FunnelDatum label="Scheduled" value={funnel?.scheduled ?? universe.included_count} />
        <div className="universe-scan-time">
          <span>Completed</span>
          <strong>{formatDate(universe.completed_at)}</strong>
        </div>
      </section>
      {funnel !== null && <FunnelReasons funnel={funnel} />}
      {funnel !== null
        ? <FunnelSample funnel={funnel} status={universe.status} />
        : <LegacyDecisions universe={universe} />}
    </>
  );
}

function FunnelReasons({ funnel }: { readonly funnel: UniverseFunnelResponse }) {
  const reasons = Object.entries(funnel.market_reasons)
    .filter(([reason]) => reason !== "included")
    .sort(([, left], [, right]) => right - left);
  return (
    <section className="record-panel" aria-labelledby="universe-reasons-heading">
      <div className="section-heading">
        <h2 id="universe-reasons-heading">Why markets were left out</h2>
        <span>{schedulingNote(funnel)}</span>
      </div>
      {reasons.length === 0 ? (
        <p>No observed market was excluded.</p>
      ) : (
        <div className="table-scroll">
          <table className="trading-record-table">
            <thead><tr><th>Reason</th><th>Markets</th></tr></thead>
            <tbody>
              {reasons.map(([reason, count]) => (
                <tr key={reason}><th scope="row">{sentenceCase(reason)}</th><td>{count}</td></tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

function schedulingNote(funnel: UniverseFunnelResponse): string {
  const repeat = `${funnel.already_scheduled} eligible already scheduled earlier`;
  return funnel.budget_exhausted ? `Daily forecast cap reached; ${repeat}` : sentenceCase(repeat);
}

function FunnelSample({
  funnel,
  status,
}: {
  readonly funnel: UniverseFunnelResponse;
  readonly status: string | null;
}) {
  return (
    <section className="record-panel" aria-labelledby="universe-decisions-heading">
      <div className="section-heading">
        <h2 id="universe-decisions-heading">Selection decisions</h2>
        <span>{sentenceCase(status ?? "unknown")}: top eligible and a sample of exclusions</span>
      </div>
      <div className="table-scroll">
        <table className="trading-record-table">
          <thead><tr><th>Ticker</th><th>Event</th><th>Category</th><th>Resolves</th><th>Decision</th><th>Score</th><th>Reason</th></tr></thead>
          <tbody>
            {funnel.sample.map((entry) => (
              <tr key={`${entry.ticker}-${entry.reason_code}`}>
                <th scope="row">{entry.ticker}</th>
                <td>{entry.event_ticker ?? "None"}</td>
                <td>{entry.category ?? "None"}</td>
                <td>{formatDate(entry.horizon_time)}</td>
                <td>
                  <span className={entry.included ? "decision-included" : "decision-excluded"}>
                    {sampleDecision(entry.included, entry.scheduled)}
                  </span>
                </td>
                <td>{entry.score ?? "Not scored"}</td>
                <td title={entry.reason_detail ?? undefined}>{sentenceCase(entry.reason_code)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function sampleDecision(included: boolean, scheduled: boolean): string {
  if (scheduled) return "Scheduled";
  return included ? "Eligible" : "Excluded";
}

function LegacyDecisions({ universe }: { readonly universe: UniverseResponse }) {
  return (
    <section className="record-panel" aria-labelledby="universe-decisions-heading">
      <div className="section-heading">
        <h2 id="universe-decisions-heading">Selection decisions</h2>
        <span>{sentenceCase(universe.status ?? "unknown")}</span>
      </div>
      <div className="table-scroll">
        <table className="trading-record-table">
          <thead><tr><th>Ticker</th><th>Event</th><th>Category</th><th>Close</th><th>Decision</th><th>Score</th><th>Reason</th></tr></thead>
          <tbody>
            {universe.decisions.map((decision) => (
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
  );
}

function FunnelDatum({ label, value }: { readonly label: string; readonly value: number }) {
  return <div><span>{label}</span><strong>{value}</strong></div>;
}
