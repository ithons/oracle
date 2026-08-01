import { render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { RouterProvider } from "../utils/router";
import { CockpitPage } from "./CockpitPage";

it("presents exact capital state and the provenance path", async () => {
  vi.stubGlobal(
    "fetch",
    vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify(tradingStatus()), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    ),
  );

  render(<RouterProvider><CockpitPage /></RouterProvider>);

  expect(await screen.findByRole("heading", { name: "No active mandate" })).toBeVisible();
  expect(screen.getByText("$1000.000000")).toBeVisible();
  expect(screen.getByText("$125.250000")).toBeVisible();
  const path = screen.getByRole("list", { name: "Capital provenance path" });
  expect(within(path).getAllByRole("listitem")).toHaveLength(10);
  expect(within(path).getByText("Price reveal")).toBeVisible();
  expect(screen.getByText("Latest completed scan is 12 seconds old.")).toBeVisible();
});

afterEach(() => {
  vi.unstubAllGlobals();
});

function tradingStatus() {
  return {
    version: 3,
    forecast_mode: "deterministic",
    trading_mode: "PAPER",
    account_environment: "none",
    campaign_id: null,
    strategy: null,
    feed_observed_at: "2026-07-31T05:00:00Z",
    feed_age_seconds: "12",
    cash: "1000.000000",
    reserved_cash: "10.000000",
    open_exposure: "125.250000",
    equity: "1125.250000",
    drawdown_bps: "0",
    risk_halted: false,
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
