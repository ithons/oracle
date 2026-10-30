import { render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { PerformancePage } from "./PerformancePage";

it("keeps strategy economics isolated and labels open snapshots", async () => {
  vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockImplementation(async (input) => {
    expect(String(input)).toMatch(/\/trading\/performance$/);
    const payload = {
      campaign_id: "mandate-1",
      campaign_active: true,
      mandate_expires_at: "2026-08-14T12:00:00Z",
      mandate_ended_at: null,
      generated_at: "2026-07-31T12:00:00Z",
      strategies: [
        strategy("blind", "1.250000%"),
        strategy("price_aware", "0.750000%"),
        { ...strategy("favorite_baseline", "0.400000%"), uses_llm: false, own_cost_all_in_roi: "0.300000%" },
      ],
      units: { money: "microdollar", money_scale: 1_000_000, price: "0.0001 USD", quantity: "0.01 contract" },
    };
    return new Response(JSON.stringify(payload), { status: 200, headers: { "Content-Type": "application/json" } });
  }));

  render(<PerformancePage />);

  const cards = await screen.findAllByRole("article");
  expect(cards).toHaveLength(3);
  expect(within(cards[0]!).getByRole("heading", { name: "Blind" })).toBeVisible();
  expect(within(cards[0]!).getByText("1.250000%")).toBeVisible();
  expect(within(cards[1]!).getByRole("heading", { name: "Price aware" })).toBeVisible();
  expect(screen.getAllByText("Open snapshot")).toHaveLength(3);
  expect(screen.getAllByText("Partial reconciliation")).toHaveLength(3);
  expect(within(cards[0]!).getByText("0.750000%")).toBeVisible();
  expect(within(cards[0]!).getByRole("note")).toHaveTextContent("Provider cost is provisional");
  expect(within(cards[0]!).getByText("Fees exceed edge")).toBeVisible();
  expect(within(cards[0]!).getByRole("table", { name: "blind by research quality" })).toBeVisible();
  expect(screen.getByText("mandate-1 is active and refreshing.")).toBeVisible();
  expect(within(cards[0]!).getByText(/every strategy is charged the whole forecasting bill/)).toBeVisible();
  expect(within(cards[0]!).queryByText("All-in ROI, own cost")).toBeNull();
  const baseline = cards[2]!;
  expect(within(baseline).getByRole("heading", { name: "Favorite baseline" })).toBeVisible();
  expect(within(baseline).getByText(/adds no provider cost/)).toBeVisible();
  expect(within(baseline).getByText("All-in ROI, own cost")).toBeVisible();
  expect(within(baseline).getByText("0.300000%")).toBeVisible();
});

it("shows the maker's fills, fill rate and kill-criterion YES rate", async () => {
  vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockImplementation(async () => {
    const payload = {
      campaign_id: "mandate-1",
      campaign_active: true,
      mandate_expires_at: "2026-08-14T12:00:00Z",
      mandate_ended_at: null,
      generated_at: "2026-07-31T12:00:00Z",
      strategies: [{ ...strategy("mentions_maker", "0.125000%"), uses_llm: false, maker: maker() }],
      units: { money: "microdollar", money_scale: 1_000_000, price: "0.0001 USD", quantity: "0.01 contract" },
    };
    return new Response(JSON.stringify(payload), { status: 200, headers: { "Content-Type": "application/json" } });
  }));

  render(<PerformancePage />);

  const fills = await screen.findByRole("region", { name: "mentions_maker maker fills" });
  expect(within(fills).getByText(/strictly through its price/)).toBeVisible();
  expect(within(fills).getByText("6 on 3 quotes, 1 events")).toBeVisible();
  expect(within(fills).getByText("75.00%")).toBeVisible();
  expect(within(fills).getByText("60.00%")).toBeVisible();
  expect(within(fills).getByText("$0.010000")).toBeVisible();
  expect(within(fills).getByText("$0.4166")).toBeVisible();
  expect(within(fills).getByText("Waiting for its sample")).toBeVisible();
});

afterEach(() => vi.unstubAllGlobals());

function maker() {
  return {
    fill_model: "paper maker upper bound: strictly-through prints, last in queue",
    posted_orders: 4, rejected_posts: 0, resting_orders: 0, cancelled_orders: 2,
    orders_with_fills: 3, fills: 6, filled_events: 1,
    posted_contracts: "40.00", filled_contracts: "24.00",
    order_fill_rate_bps: 7_500, contract_fill_rate_bps: 6_000, maker_fees: "0.010000",
    average_fill_yes_price: "0.4691", settled_contracts: "24.00", settled_events: 1,
    fill_conditional_yes_rate: "0.4166", settled_average_fill_yes_price: "0.4691",
    kill_rule_armed: false, kill_rule_tripped: false,
  };
}

function strategy(name: string, roi: string) {
  return {
    mandate_id: "mandate-1", strategy: name, starting_bankroll: "1000.000000",
    cash: "900.000000", reserved_cash: "0.000000", open_exposure: "100.000000",
    equity: "1010.000000", gross_realized_pnl: "0.000000", realized_pnl: "0.000000",
    unrealized_pnl: "10.000000", fees: "1.000000", provider_cost_finalized: "2.000000",
    provider_cost_outstanding: "0.500000", provider_cost_status: "provisional",
    provider_cost_overrun: "0.000000", provider_overrun_jobs: 0,
    trading_pnl: "10.000000", all_in_pnl: "8.000000", conservative_all_in_pnl: "7.500000",
    trading_roi: roi, all_in_roi: "0.800000%", conservative_all_in_roi: "0.750000%",
    provider_cost_shared: true, uses_llm: true, own_cost_all_in_pnl: "8.000000", own_cost_all_in_roi: "0.800000%",
    valuation_complete: true, reconciliation_status: "partial", terminal: false,
    open_positions: 1, settled_positions: 0, drawdown_bps: 0, peak_equity: "1010.000000",
    equity_marked_at: "2026-07-31T12:00:00Z", fallback_marked_positions: 0,
    risk_halted: false, risk_halted_at: null,
    provider_cost_credit: "1.000000", provider_cost_net: "1.000000",
    risk_violations: [{ code: "fees_exceed_edge", label: "Fees exceed edge", count: 1 }],
    by_research_quality: [{ research_quality: "pass", open_positions: 1, settled_positions: 0, realized_pnl: "0.000000", unrealized_pnl: "10.000000", fees: "1.000000" }],
  };
}
