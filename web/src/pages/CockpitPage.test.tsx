import { render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { RouterProvider } from "../utils/router";
import { CockpitPage } from "./CockpitPage";

function stubTrading(status: object, performance: object) {
  vi.stubGlobal(
    "fetch",
    vi.fn<typeof fetch>().mockImplementation(async (input) => {
      const url = input instanceof Request ? input.url : input.toString();
      const payload = url.endsWith("/trading/performance") ? performance : status;
      return new Response(JSON.stringify(payload), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    }),
  );
}

it("presents exact capital state and the provenance path", async () => {
  stubTrading(tradingStatus(), noPerformance());

  render(<RouterProvider><CockpitPage /></RouterProvider>);

  expect(await screen.findByRole("heading", { name: "No active mandate" })).toBeVisible();
  expect(screen.getByText("$1000.000000")).toBeVisible();
  expect(screen.getByText("$125.250000")).toBeVisible();
  const path = screen.getByRole("list", { name: "Capital provenance path" });
  expect(within(path).getAllByRole("listitem")).toHaveLength(10);
  expect(within(path).getByText("Price reveal")).toBeVisible();
  expect(screen.getByText("Latest completed scan is 12 seconds old.")).toBeVisible();
  expect(screen.getByText("0.00%")).toBeVisible();
});

it("faults a stale scanner and shows conservative returns with provisional cost", async () => {
  stubTrading(
    { ...tradingStatus(), campaign_id: "campaign-1", campaign_active: true, feed_stale: true, drawdown_bps: "250" },
    {
      ...noPerformance(),
      campaign_id: "campaign-1",
      campaign_active: true,
      strategies: [{ strategy: "blind_aggregate", trading_roi: "1.000000%", conservative_all_in_roi: "-0.500000%", provider_cost_status: "provisional", terminal: false }],
    },
  );

  render(<RouterProvider><CockpitPage /></RouterProvider>);

  const returns = await screen.findByRole("table", { name: "Campaign returns" });
  expect(within(returns).getByText("-0.500000%")).toBeVisible();
  expect(within(returns).getByText("Provisional")).toBeVisible();
  expect(screen.getByText("2.50%")).toBeVisible();
  expect(screen.getByText(/The campaign scanner is stale/)).toBeVisible();
  const feed = screen.getByText("Market feed").closest("li");
  expect(feed).toHaveClass("safety-fault");
});

afterEach(() => {
  vi.unstubAllGlobals();
});

function noPerformance() {
  return {
    campaign_id: null, campaign_active: false, mandate_expires_at: null, mandate_ended_at: null,
    generated_at: "2026-07-31T12:00:00Z", strategies: [],
    units: { money: "microdollar", money_scale: 1_000_000, price: "0.0001 USD", quantity: "0.01 contract" },
  };
}

function tradingStatus() {
  return {
    version: 3,
    forecast_mode: "deterministic",
    trading_mode: "PAPER",
    account_environment: "none",
    campaign_id: null,
    campaign_active: false,
    strategy: null,
    feed_observed_at: "2026-07-31T05:00:00Z",
    feed_age_seconds: "12",
    feed_stale: false,
    cash: "1000.000000",
    reserved_cash: "10.000000",
    open_exposure: "125.250000",
    equity: "1125.250000",
    drawdown_bps: "0",
    risk_halted: false,
    halted_strategies: [],
    emergency_stopped: false,
    open_alerts: 0,
    units: {
      money: "microdollar",
      money_scale: 1_000_000,
      price: "0.0001 USD",
      quantity: "0.01 contract",
    },
  };
}
