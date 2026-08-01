import { render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { PerformancePage } from "./PerformancePage";

it("keeps strategy economics isolated and labels open snapshots", async () => {
  vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockImplementation(async (input) => {
    const url = String(input);
    const payload = url.endsWith("/trading/promotion") ? { cohorts: [] } : {
      campaign_id: "mandate-1",
      generated_at: "2026-07-31T12:00:00Z",
      strategies: [strategy("blind", "1.250000%"), strategy("price_aware", "0.750000%")],
      units: { money: "microdollar", money_scale: 1_000_000, price: "0.0001 USD", quantity: "0.01 contract" },
    };
    return new Response(JSON.stringify(payload), { status: 200, headers: { "Content-Type": "application/json" } });
  }));

  render(<PerformancePage />);

  const cards = await screen.findAllByRole("article");
  expect(cards).toHaveLength(2);
  expect(within(cards[0]!).getByRole("heading", { name: "Blind" })).toBeVisible();
  expect(within(cards[0]!).getByText("1.250000%")).toBeVisible();
  expect(within(cards[1]!).getByRole("heading", { name: "Price aware" })).toBeVisible();
  expect(screen.getAllByText("Open snapshot")).toHaveLength(2);
  expect(screen.getAllByText("Partial reconciliation")).toHaveLength(2);
  expect(await screen.findByRole("heading", { name: "No registered cohorts" })).toBeVisible();
});

afterEach(() => vi.unstubAllGlobals());

function strategy(name: string, roi: string) {
  return {
    mandate_id: "mandate-1", strategy: name, starting_bankroll: "1000.000000",
    cash: "900.000000", reserved_cash: "0.000000", open_exposure: "100.000000",
    equity: "1010.000000", gross_realized_pnl: "0.000000", realized_pnl: "0.000000",
    unrealized_pnl: "10.000000", fees: "1.000000", provider_cost_finalized: "2.000000",
    provider_cost_outstanding: "0.500000", provider_cost_status: "provisional",
    trading_pnl: "10.000000", all_in_pnl: "8.000000", conservative_all_in_pnl: "7.500000",
    trading_roi: roi, all_in_roi: "0.800000%", conservative_all_in_roi: "0.750000%",
    valuation_complete: true, reconciliation_status: "partial", terminal: false,
    open_positions: 1, settled_positions: 0,
  };
}
