import { getTradingSystem } from "../api/client";
import type { EquityMarkResponse, MandatePinResponse, TradingSystemResponse } from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { SystemNavigation } from "../components/SystemNavigation";
import { useLiveApi } from "../hooks/useApi";
import { isLiveSystem } from "../utils/campaign";
import { formatDate, sentenceCase } from "../utils/format";

export function TradingSystemPage() {
  const system = useLiveApi(getTradingSystem, "trading-system", isLiveSystem);
  return (
    <>
      <SystemNavigation />
      <header className="route-header">
        <div>
          <span className="eyebrow">Trading supervisor</span>
          <h1>Trading system</h1>
          <p>Mandate identity, source clocks, scheduler state, reconciliation, and alerts.</p>
        </div>
      </header>
      {system.status === "loading" && <LoadingState label="Reading trading supervisor state" />}
      {system.status === "error" && (
        <ErrorState title="Trading system unavailable" error={system.error} />
      )}
      {system.status === "ready" && (
        <div className="trading-system-layout">
          {system.data.mandate_pin?.blocking === true && <PinAlert pin={system.data.mandate_pin} />}
          <section className="system-record" aria-labelledby="mandate-system-heading">
            <div className="section-heading"><h2 id="mandate-system-heading">Authority</h2><span>Runtime v{system.data.runtime_version}</span></div>
            <dl className="system-record-grid">
              <Datum term="Campaign" value={system.data.campaign_id ?? "No mandate"} />
              <Datum term="State" value={mandateState(system.data)} />
              <Datum term="Configuration pin" value={pinState(system.data.mandate_pin)} />
              <Datum term="Mandate hash" value={system.data.mandate_hash ?? "Unavailable"} />
              <Datum term="Starts" value={formatDate(system.data.mandate_starts_at)} />
              <Datum term="Expires" value={formatDate(system.data.mandate_expires_at)} />
              <Datum term="Runtime updated" value={formatDate(system.data.runtime_updated_at)} />
              <Datum term="Supervisor tick" value={formatDate(system.data.supervisor_last_tick_at)} />
            </dl>
          </section>
          <section className="system-record" aria-labelledby="source-clocks-heading">
            <div className="section-heading"><h2 id="source-clocks-heading">Source clocks</h2></div>
            <dl className="system-record-grid">
              <Datum term="Universe scan" value={formatDate(system.data.latest_scan_at)} />
              <Datum term="Contract metadata" value={formatDate(system.data.latest_contract_at)} />
              <Datum term="Executable valuation" value={formatDate(system.data.latest_valuation_at)} />
            </dl>
          </section>
          {system.data.equity_marks.length > 0 && (
            <section className="system-record" aria-labelledby="equity-marks-heading">
              <div className="section-heading"><h2 id="equity-marks-heading">Drawdown</h2></div>
              <ul className="system-count-list">{system.data.equity_marks.map((mark) => <li key={mark.strategy}>
                <span>{sentenceCase(mark.strategy)}: ${mark.current_equity} of peak ${mark.current_peak_equity}. {markLabel(mark)}</span>
                <strong>{percent(mark.current_drawdown_bps)}</strong>
              </li>)}</ul>
            </section>
          )}
          <section className="system-record" aria-labelledby="scheduler-heading">
            <div className="section-heading"><h2 id="scheduler-heading">Forecast scheduler</h2></div>
            {Object.keys(system.data.forecast_jobs).length === 0 ? (
              <EmptyState title="No forecast jobs" detail="No campaign forecast job has been scheduled." />
            ) : <ul className="system-count-list">{Object.entries(system.data.forecast_jobs).map(([status, count]) => <li key={status}><span>{sentenceCase(status)}</span><strong>{count}</strong></li>)}</ul>}
          </section>
          <section className="system-record" aria-labelledby="reconciliation-heading">
            <div className="section-heading"><h2 id="reconciliation-heading">Reconciliation</h2></div>
            {system.data.reconciliations.length === 0 ? (
              <EmptyState title="Never reconciled" detail="No broker reconciliation has completed in this workspace." />
            ) : <ul className="system-count-list">{system.data.reconciliations.map((item) => <li key={item.broker}><span>{sentenceCase(item.broker)}</span><strong>{sentenceCase(item.status)}</strong></li>)}</ul>}
          </section>
          <section className="system-record system-alerts" aria-labelledby="trading-alerts-heading">
            <div className="section-heading"><h2 id="trading-alerts-heading">Trading alerts</h2><span>{system.data.alerts.length} unresolved</span></div>
            {system.data.alerts.length === 0 ? (
              <EmptyState title="No unresolved alerts" detail="Risk and reconciliation controls have no open alerts." />
            ) : <ul>{system.data.alerts.map((alert) => <li key={alert.id}><div><strong>{sentenceCase(alert.code)}</strong><span>{alert.severity.toUpperCase()} / {sentenceCase(alert.status)}</span></div><p>{alert.detail}</p></li>)}</ul>}
          </section>
        </div>
      )}
    </>
  );
}

function PinAlert({ pin }: { readonly pin: MandatePinResponse }) {
  return (
    <section className="system-record system-alerts" role="alert" aria-labelledby="pin-alert-heading">
      <div className="section-heading"><h2 id="pin-alert-heading">Campaign dispatch blocked</h2><span>Checked {formatDate(pin.checked_at)}</span></div>
      <p>{pin.detail ?? "The live configuration no longer matches the mandate pin."}</p>
    </section>
  );
}

// Marks append only on a new peak, a fallback change or 15 minutes of drift, so one can be old.
function markLabel(mark: EquityMarkResponse): string {
  const fallback = mark.fallback_marked_positions > 0 ? `, ${mark.fallback_marked_positions} at last executable value` : "";
  return `Last mark ${formatDate(mark.marked_at)}: ${percent(mark.drawdown_bps)}${fallback}`;
}

function percent(bps: number): string {
  return `${(bps / 100).toFixed(2)}%`;
}

function mandateState(system: TradingSystemResponse): string {
  if (system.campaign_id === null) return "No campaign";
  if (system.mandate_active) return "Active";
  return system.mandate_ended_at === null ? "Expired; settling" : `Ended ${formatDate(system.mandate_ended_at)}; settling`;
}

function pinState(pin: MandatePinResponse | null): string {
  if (pin === null) return "Not applicable";
  if (pin.status === "unchecked") return "Checked at next dispatch";
  return pin.status === "match" ? "Matches" : `${sentenceCase(pin.status)}${pin.blocking ? ", blocking dispatch" : ""}`;
}

function Datum({ term, value }: { readonly term: string; readonly value: string }) {
  return <div><dt>{term}</dt><dd>{value}</dd></div>;
}
