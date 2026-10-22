import { render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { PortfolioPage } from "./PortfolioPage";

it("keeps exact position and order values distinct", async () => {
  vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockImplementation((request) => {
    const url = request instanceof Request ? request.url : request.toString();
    return Promise.resolve(jsonResponse(url.endsWith("/portfolio") ? portfolio() : orders()));
  }));

  render(<PortfolioPage />);

  const positions = await screen.findByRole("table", { name: "Positions" });
  const orderTable = screen.getByRole("table", { name: "Order lifecycle" });
  expect(within(positions).getByText("$0.500000")).toBeVisible();
  expect(within(positions).getByText("$0.061250")).toBeVisible();
  expect(within(orderTable).getByText("Partially filled")).toBeVisible();
  expect(within(orderTable).getByText("2.00")).toBeVisible();
});

afterEach(() => vi.unstubAllGlobals());

function portfolio() {
  return { positions: [{
    id: "position-1", portfolio_id: "portfolio-1", mandate_id: "mandate-1",
    strategy: "blind", ticker: "KX-TEST", event_ticker: "KX-EVENT",
    category: "Economy", side: "yes", quantity: "1.25", cost: "0.500000",
    fees: "0.001250", market_value: "0.562500", unrealized_pnl: "0.061250",
    executable_exit_price: "0.4500", valued_at: "2026-07-31T12:00:00Z", version: 1,
    mark_source: "executable",
  }], units: units() };
}

function orders() {
  return { orders: [{
    id: "order-1", client_order_id: "client-1", mandate_id: "mandate-1",
    strategy: "blind", ticker: "KX-TEST", side: "yes", quantity: "2.00",
    limit_price: "0.4000", broker: "paper", created_at: "2026-07-31T12:00:00Z",
    latest_state: "partially_filled", latest_state_at: "2026-07-31T12:00:02Z", fills: [],
  }], units: units() };
}

function units() {
  return { money: "microdollar", money_scale: 1_000_000, price: "0.0001 USD", quantity: "0.01 contract" };
}

function jsonResponse(payload: object): Response {
  return new Response(JSON.stringify(payload), { status: 200, headers: { "Content-Type": "application/json" } });
}
