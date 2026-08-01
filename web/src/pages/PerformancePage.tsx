import { getTradingPerformance } from "../api/client";
import type { StrategyPerformanceResponse } from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { useApi } from "../hooks/useApi";
import { formatDate, sentenceCase } from "../utils/format";

export function PerformancePage() {
  const performance = useApi(getTradingPerformance, "trading-performance");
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
        <EmptyState title="No active campaign" detail="Performance begins when a campaign mandate becomes active." />
      )}
      {performance.status === "ready" && performance.data.campaign_id !== null && (
        <div className="strategy-performance-grid">
          {performance.data.strategies.map((strategy) => (
            <StrategyPerformance key={strategy.strategy} strategy={strategy} />
          ))}
        </div>
      )}
    </>
  );
}

function StrategyPerformance({ strategy }: { readonly strategy: StrategyPerformanceResponse }) {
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
        <Return label="All-in ROI" value={strategy.all_in_roi} />
      </div>
      <dl className="performance-ledger">
        <Datum term="Starting bankroll" value={`$${strategy.starting_bankroll}`} />
        <Datum term="Equity" value={`$${strategy.equity}`} />
        <Datum term="Cash" value={`$${strategy.cash}`} />
        <Datum term="Reserved cash" value={`$${strategy.reserved_cash}`} />
        <Datum term="Open exposure" value={`$${strategy.open_exposure}`} />
        <Datum term="Realized P&L" value={`$${strategy.realized_pnl}`} />
        <Datum term="Unrealized P&L" value={`$${strategy.unrealized_pnl}`} />
        <Datum term="Fees paid" value={`$${strategy.fees}`} />
        <Datum term="Finalized provider cost" value={`$${strategy.provider_cost_finalized}`} />
        <Datum term="Outstanding provider reserve" value={`$${strategy.provider_cost_outstanding}`} />
      </dl>
      <footer>
        <span>{strategy.open_positions} open / {strategy.settled_positions} settled</span>
        <span>{strategy.valuation_complete ? "Executable marks complete" : "Incomplete executable marks"}</span>
        <span>{strategy.reconciliation_status === "complete" ? "Components reconcile" : "Partial reconciliation"}</span>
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
