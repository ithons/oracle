import { getTradingPerformance, getTradingStatus } from "../api/client";
import type { TradingPerformanceResponse, TradingStatusResponse } from "../api/contracts";
import { ErrorState, LoadingState } from "../components/AsyncState";
import { useLiveApi } from "../hooks/useApi";
import { isLivePerformance, isLiveStatus } from "../utils/campaign";
import { AppLink } from "../utils/router";

export function CockpitPage() {
  const status = useLiveApi(getTradingStatus, "cockpit-trading-status", isLiveStatus);
  const performance = useLiveApi(getTradingPerformance, "cockpit-performance", isLivePerformance);

  return (
    <>
      <header className="route-header cockpit-header">
        <div>
          <span className="eyebrow">Operator cockpit</span>
          <h1>Capital under control</h1>
          <p>One view of authority, bankroll, exposure, and safety state.</p>
        </div>
        <AppLink to="/forecast-evidence/new" className="button button-secondary">
          Open forecast evidence
        </AppLink>
      </header>
      {status.status === "loading" && <LoadingState label="Reading trading state" />}
      {status.status === "error" && (
        <ErrorState title="Trading state unavailable" error={status.error} />
      )}
      {status.status === "ready" && (
        <CockpitGrid
          status={status.data}
          performance={performance.status === "ready" ? performance.data : null}
        />
      )}
      {performance.status === "error" && (
        <ErrorState title="Campaign returns unavailable" error={performance.error} />
      )}
    </>
  );
}

function CockpitGrid({
  status,
  performance,
}: {
  readonly status: TradingStatusResponse;
  readonly performance: TradingPerformanceResponse | null;
}) {
  const noMandate = status.campaign_id === null;
  return (
    <div className="cockpit-layout">
      <section className="cockpit-authority" aria-labelledby="authority-heading">
        <span className="panel-index">01 / Authority</span>
        <h2 id="authority-heading">{noMandate ? "No active mandate" : status.campaign_id}</h2>
        <p>{authorityText(status)}</p>
        <dl className="cockpit-definition-grid">
          <Datum term="Forecast mode" value={status.forecast_mode} />
          <Datum term="Account" value={status.account_environment} />
          <Datum term="Runtime version" value={String(status.version)} />
          <Datum term="Open alerts" value={String(status.open_alerts)} />
        </dl>
      </section>

      <section className="cockpit-capital" aria-labelledby="capital-heading">
        <span className="panel-index">02 / Capital</span>
        <h2 id="capital-heading">Portfolio state</h2>
        <div className="capital-readouts">
          <Metric label="Cash" value={money(status.cash)} />
          <Metric label="Reserved" value={money(status.reserved_cash)} />
          <Metric label="Open exposure" value={money(status.open_exposure)} />
          <Metric label="Equity" value={money(status.equity)} />
          <Metric label="Drawdown" value={drawdown(status.drawdown_bps)} />
        </div>
        {performance !== null && performance.strategies.length > 0 && (
          <CampaignReturns performance={performance} />
        )}
      </section>

      <section className="cockpit-safety" aria-labelledby="safety-heading">
        <span className="panel-index">03 / Safety</span>
        <h2 id="safety-heading">Interlocks</h2>
        <ul className="safety-readouts">
          <SafetyState label="Risk allocation" fault={status.risk_halted} />
          <SafetyState label="Emergency stop" fault={status.emergency_stopped} />
          <SafetyState label="Market feed" fault={status.feed_age_seconds === null || status.feed_stale} />
        </ul>
        <p className="feed-observation">{feedText(status)}</p>
      </section>

      <section className="cockpit-provenance" aria-labelledby="provenance-heading">
        <span className="panel-index">04 / Capital provenance</span>
        <h2 id="provenance-heading">No capital without a sealed forecast</h2>
        <ol aria-label="Capital provenance path">
          {[
            "Question",
            "Evidence",
            "Forecast",
            "Price reveal",
            "Allocation",
            "Risk",
            "Order",
            "Fill",
            "Settlement",
            "Return",
          ].map((stage) => <li key={stage}>{stage}</li>)}
        </ol>
      </section>
    </div>
  );
}

function CampaignReturns({ performance }: { readonly performance: TradingPerformanceResponse }) {
  return (
    <table className="trading-record-table cockpit-returns" aria-label="Campaign returns">
      <thead>
        <tr><th>Strategy</th><th>Trading ROI</th><th>Conservative all-in ROI, shared cost</th><th>Provider cost</th></tr>
      </thead>
      <tbody>
        {performance.strategies.map((item) => (
          <tr key={item.strategy}>
            <th scope="row">{item.strategy}</th>
            <td>{item.trading_roi}</td>
            <td>{item.conservative_all_in_roi}</td>
            <td>{item.provider_cost_status === "provisional" ? "Provisional" : "Final"}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function authorityText(status: TradingStatusResponse): string {
  if (status.campaign_id === null) {
    return "Trading cannot allocate capital until a campaign mandate is active.";
  }
  if (!status.campaign_active) {
    return "The mandate has ended or expired. Open positions keep settling; no new work starts.";
  }
  return `${status.strategy ?? "Unassigned strategy"} operating in ${status.trading_mode} mode.`;
}

function feedText(status: TradingStatusResponse): string {
  if (status.feed_age_seconds === null) return "No completed universe scan is available.";
  const age = `Latest completed scan is ${status.feed_age_seconds} seconds old.`;
  return status.feed_stale ? `${age} The campaign scanner is stale.` : age;
}

function Datum({ term, value }: { readonly term: string; readonly value: string }) {
  return <div><dt>{term}</dt><dd>{value}</dd></div>;
}

function Metric({ label, value }: { readonly label: string; readonly value: string }) {
  return <div><span>{label}</span><strong>{value}</strong></div>;
}

function SafetyState({ label, fault }: { readonly label: string; readonly fault: boolean }) {
  return <li className={fault ? "safety-fault" : "safety-clear"}><span>{label}</span><b>{fault ? "HALTED" : "CLEAR"}</b></li>;
}

function money(value: string | null): string {
  return value === null ? "Unavailable" : `$${value}`;
}

function drawdown(bps: string | null): string {
  if (bps === null) return "Unavailable";
  return `${(Number(bps) / 100).toFixed(2)}%`;
}
