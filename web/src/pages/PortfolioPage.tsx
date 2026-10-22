import { getTradingOrders, getTradingPortfolio } from "../api/client";
import type { OrderListResponse, PositionResponse } from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { useLiveApi } from "../hooks/useApi";
import { isLivePortfolio } from "../utils/campaign";
import { formatDate, sentenceCase } from "../utils/format";

export function PortfolioPage() {
  const portfolio = useLiveApi(getTradingPortfolio, "trading-portfolio", isLivePortfolio);
  const orders = useLiveApi(getTradingOrders, "trading-orders", hasOpenOrders);
  const loading = portfolio.status === "loading" || orders.status === "loading";

  return (
    <>
      <header className="route-header">
        <div>
          <span className="eyebrow">Broker and ledger record</span>
          <h1>Portfolio</h1>
          <p>Open positions of the current campaign, executable marks, order state, and simulated fills.</p>
        </div>
      </header>
      {loading && <LoadingState label="Rebuilding portfolio view" />}
      {portfolio.status === "error" && (
        <ErrorState title="Positions unavailable" error={portfolio.error} />
      )}
      {orders.status === "error" && <ErrorState title="Orders unavailable" error={orders.error} />}
      {portfolio.status === "ready" && <Positions positions={portfolio.data.positions} />}
      {orders.status === "ready" && <Orders orders={orders.data.orders} />}
    </>
  );
}

function hasOpenOrders(orders: OrderListResponse): boolean {
  return orders.orders.some((order) => !["filled", "cancelled", "rejected"].includes(order.latest_state));
}

function Positions({ positions }: { readonly positions: readonly import("../api/contracts").PositionResponse[] }) {
  if (positions.length === 0) {
    return <EmptyState title="No open positions" detail="The current campaign holds no unsettled position." />;
  }
  return (
    <section className="record-panel" aria-labelledby="positions-heading">
      <div className="section-heading"><h2 id="positions-heading">Positions</h2><span>{positions.length} open</span></div>
      <div className="table-scroll"><table className="trading-record-table" aria-label="Positions">
        <thead><tr><th>Contract</th><th>Strategy</th><th>Side</th><th>Quantity</th><th>Cost</th><th>Fees</th><th>Exit mark</th><th>Unrealized</th></tr></thead>
        <tbody>{positions.map((position) => <tr key={position.id}>
          <th scope="row">{position.ticker}</th><td>{position.strategy}</td><td>{position.side.toUpperCase()}</td><td>{position.quantity}</td><td>${position.cost}</td><td>${position.fees}</td><td>{position.executable_exit_price ?? fallbackMark(position.mark_source)}</td><td>{position.unrealized_pnl === null ? "Unvalued" : `$${position.unrealized_pnl}`}</td>
        </tr>)}</tbody>
      </table></div>
    </section>
  );
}

function fallbackMark(source: PositionResponse["mark_source"]): string {
  // The risk engine values an empty book at its last executable mark, else at cost.
  return source === "cost" ? "No depth (at cost)" : "No depth (last mark)";
}

function Orders({ orders }: { readonly orders: readonly import("../api/contracts").OrderResponse[] }) {
  if (orders.length === 0) {
    return <EmptyState title="No order intents" detail="No allocation has reached broker execution." />;
  }
  return (
    <section className="record-panel" aria-labelledby="orders-heading">
      <div className="section-heading"><h2 id="orders-heading">Order lifecycle</h2><span>{orders.length} intents</span></div>
      <div className="table-scroll"><table className="trading-record-table" aria-label="Order lifecycle">
        <thead><tr><th>Created</th><th>Ticker</th><th>Strategy</th><th>Side</th><th>Quantity</th><th>Limit</th><th>Broker</th><th>State</th><th>Fills</th></tr></thead>
        <tbody>{orders.map((order) => <tr key={order.id}>
          <td>{formatDate(order.created_at)}</td><th scope="row">{order.ticker}</th><td>{order.strategy}</td><td>{order.side.toUpperCase()}</td><td>{order.quantity}</td><td>{order.limit_price}</td><td>{sentenceCase(order.broker)}</td><td>{sentenceCase(order.latest_state)}</td><td>{order.fills.length}</td>
        </tr>)}</tbody>
      </table></div>
    </section>
  );
}
