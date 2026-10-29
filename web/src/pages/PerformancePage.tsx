import { getTradingPerformance, getTradingPromotion } from "../api/client";
import type {
  PromotionGateResponse,
  StrategyPerformanceResponse,
  TradingPerformanceResponse,
} from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { useApi, useLiveApi } from "../hooks/useApi";
import { isLivePerformance } from "../utils/campaign";
import { formatDate, sentenceCase } from "../utils/format";

export function PerformancePage() {
  const performance = useLiveApi(getTradingPerformance, "trading-performance", isLivePerformance);
  const promotion = useApi(getTradingPromotion, "trading-promotion");
  return (
    <>
      <header className="route-header">
        <div>
          <span className="eyebrow">Isolated strategy economics</span>
          <h1>Performance</h1>
          <p>Executable-value snapshots with trading and provider costs kept separate.</p>
        </div>
        {performance.status === "ready" && (
          <span className="snapshot-time">As of {formatDate(performance.data.generated_at)}</span>
        )}
      </header>
      {performance.status === "loading" && <LoadingState label="Rebuilding strategy economics" />}
      {performance.status === "error" && (
        <ErrorState title="Performance unavailable" error={performance.error} />
      )}
      {performance.status === "ready" && performance.data.campaign_id === null && (
        <EmptyState title="No campaign yet" detail="Performance begins when a campaign mandate starts." />
      )}
      {performance.status === "ready" && performance.data.campaign_id !== null && (
        <>
          <p className="campaign-state">{campaignState(performance.data)}</p>
          <div className="strategy-performance-grid">
            {performance.data.strategies.map((strategy) => (
              <StrategyPerformance key={strategy.strategy} strategy={strategy} />
            ))}
          </div>
        </>
      )}
      <section className="promotion-evidence" aria-labelledby="promotion-heading">
        <div className="section-heading">
          <div><span className="eyebrow">Immutable eligibility evidence</span><h2 id="promotion-heading">Promotion gates</h2></div>
        </div>
        {promotion.status === "loading" && <LoadingState label="Loading promotion evidence" />}
        {promotion.status === "error" && <ErrorState title="Promotion evidence unavailable" error={promotion.error} />}
        {promotion.status === "ready" && promotion.data.cohorts.length === 0 && (
          <EmptyState title="No registered cohorts" detail="A strategy cohort must accumulate preregistered paper evidence before any gate can pass." />
        )}
        {promotion.status === "ready" && promotion.data.cohorts.map((cohort) => (
          <article className="promotion-cohort" key={cohort.cohort_hash}>
            <header><h3>{sentenceCase(cohort.strategy)}</h3><span>{cohort.latest_report?.eligible ? "Eligible evidence" : "Not eligible"}</span></header>
            {cohort.latest_report === null ? <p>No immutable gate report has been produced.</p> : (
              <ul>{cohort.latest_report.gates.map((gate) => <PromotionGate gate={gate} key={gate.code} />)}</ul>
            )}
            {cohort.certificate !== null && <p>Evidence certificate {cohort.certificate.certificate_hash.slice(0, 12)}. It does not change trading authority.</p>}
          </article>
        ))}
      </section>
    </>
  );
}

function campaignState(performance: TradingPerformanceResponse): string {
  if (performance.campaign_active) return `${performance.campaign_id} is active and refreshing.`;
  const ended = performance.mandate_ended_at ?? performance.mandate_expires_at;
  return `${performance.campaign_id} stopped new work ${formatDate(ended)}; open positions keep settling.`;
}

function PromotionGate({ gate }: { readonly gate: PromotionGateResponse }) {
  return <li><span>{gate.passed ? "Pass" : "Fail"}</span><strong>{sentenceCase(gate.code)}</strong><small>{gate.observed}; requires {gate.required}</small></li>;
}

function StrategyPerformance({ strategy }: { readonly strategy: StrategyPerformanceResponse }) {
  const provisional = strategy.provider_cost_status === "provisional";
  return (
    <article className="strategy-performance-card">
      <header>
        <div><span>Strategy</span><h2>{sentenceCase(strategy.strategy)}</h2></div>
        <span className={strategy.terminal ? "performance-terminal" : "performance-snapshot"}>
          {strategy.terminal ? "Terminal" : "Open snapshot"}
        </span>
      </header>
      <div className="strategy-return-pair">
        <Return label="Trading ROI" value={strategy.trading_roi} />
        <Return label="Conservative all-in ROI, shared cost" value={strategy.conservative_all_in_roi} />
        <Return label="All-in ROI, net shared cost" value={strategy.all_in_roi} />
        {!strategy.uses_llm && <Return label="All-in ROI, own cost" value={strategy.own_cost_all_in_roi} />}
      </div>
      <p className="shared-cost-note">
        {strategy.uses_llm
          ? "Provider cost is shared: every strategy is charged the whole forecasting bill."
          : "No LLM input: this baseline adds no provider cost, so it is shown with the shared bill and without it."}
      </p>
      {provisional && (
        <p className="provisional-cost" role="note">
          Provider cost is provisional: ${strategy.provider_cost_outstanding} is still reserved
          for unfinished forecasts.
        </p>
      )}
      <dl className="performance-ledger">
        <Datum term="Starting bankroll" value={`$${strategy.starting_bankroll}`} />
        <Datum term="Equity" value={`$${strategy.equity}`} />
        <Datum term="Peak equity" value={strategy.peak_equity === null ? "Not marked" : `$${strategy.peak_equity}`} />
        <Datum term="Drawdown from peak" value={`${(strategy.drawdown_bps / 100).toFixed(2)}%`} />
        <Datum term="Drawdown halt" value={strategy.risk_halted_at === null ? "Trading" : `Halted ${formatDate(strategy.risk_halted_at)}`} />
        <Datum term="Cash" value={`$${strategy.cash}`} />
        <Datum term="Reserved cash" value={`$${strategy.reserved_cash}`} />
        <Datum term="Open exposure" value={`$${strategy.open_exposure}`} />
        <Datum term="Realized P&L" value={`$${strategy.realized_pnl}`} />
        <Datum term="Unrealized P&L" value={`$${strategy.unrealized_pnl}`} />
        <Datum term="Fees paid" value={`$${strategy.fees}`} />
        <Datum term="Shared provider cost, gross" value={`$${strategy.provider_cost_finalized}`} />
        <Datum term="Shared provider credit" value={`$${strategy.provider_cost_credit}`} />
        <Datum term="Shared provider cost, net" value={`$${strategy.provider_cost_net}`} />
        <Datum term="Shared outstanding provider reserve" value={`$${strategy.provider_cost_outstanding}`} />
        <Datum term="All-in P&L, net shared cost" value={`$${strategy.all_in_pnl}`} />
        {!strategy.uses_llm && <Datum term="All-in P&L, own cost" value={`$${strategy.own_cost_all_in_pnl}`} />}
        {strategy.provider_overrun_jobs > 0 && <Datum term="Provider overrun, in gross" value={`$${strategy.provider_cost_overrun} over ${strategy.provider_overrun_jobs} forecasts`} />}
      </dl>
      {strategy.risk_violations.length > 0 && (
        <ul className="system-count-list risk-violations" aria-label={`${strategy.strategy} risk cuts`}>
          {strategy.risk_violations.map((item) => <li key={item.code}><span>{item.label}</span><strong>{item.count}</strong></li>)}
        </ul>
      )}
      {strategy.by_research_quality.length > 0 && (
        <table className="trading-record-table quality-breakdown" aria-label={`${strategy.strategy} by research quality`}>
          <thead><tr><th>Research</th><th>Open</th><th>Settled</th><th>Realized</th><th>Unrealized</th></tr></thead>
          <tbody>{strategy.by_research_quality.map((item) => <tr key={item.research_quality}>
            <th scope="row">{sentenceCase(item.research_quality)}</th><td>{item.open_positions}</td><td>{item.settled_positions}</td><td>${item.realized_pnl}</td><td>${item.unrealized_pnl}</td>
          </tr>)}</tbody>
        </table>
      )}
      <footer>
        <span>{strategy.open_positions} open / {strategy.settled_positions} settled</span>
        <span>{strategy.valuation_complete ? "Executable marks complete" : "Incomplete executable marks"}</span>
        <span>{strategy.reconciliation_status === "complete" ? "Components reconcile" : "Partial reconciliation"}</span>
        {strategy.fallback_marked_positions > 0 && <span>{strategy.fallback_marked_positions} valued at last executable mark or cost</span>}
      </footer>
    </article>
  );
}

function Return({ label, value }: { readonly label: string; readonly value: string }) {
  return <div><span>{label}</span><strong>{value}</strong></div>;
}

function Datum({ term, value }: { readonly term: string; readonly value: string }) {
  return <div><dt>{term}</dt><dd>{value}</dd></div>;
}
