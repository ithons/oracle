import { render, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { RouterProvider } from "../utils/router";
import { TradingSystemPage } from "./TradingSystemPage";

it("shows distinct source clocks and explicit never-run states", async () => {
  vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockResolvedValue(new Response(JSON.stringify({
    runtime_version: 2, runtime_updated_at: "2026-07-31T12:00:00Z",
    campaign_id: "mandate-1", mandate_hash: "m".repeat(64),
    mandate_starts_at: "2026-07-31T11:00:00Z", mandate_expires_at: "2026-08-07T11:00:00Z",
    latest_scan_at: "2026-07-31T11:55:00Z", latest_contract_at: "2026-07-31T11:56:00Z",
    latest_valuation_at: null, forecast_jobs: { scheduled: 2 }, reconciliations: [], alerts: [],
  }), { status: 200, headers: { "Content-Type": "application/json" } })));
  window.history.replaceState(null, "", "/system/trading");

  render(<RouterProvider><TradingSystemPage /></RouterProvider>);

  expect(await screen.findByRole("heading", { name: "Authority" })).toBeVisible();
  expect(screen.getByText("Never reconciled")).toBeVisible();
  expect(screen.getByText("No unresolved alerts")).toBeVisible();
  expect(screen.getByText("Not yet")).toBeVisible();
  expect(screen.getByText("Scheduled")).toBeVisible();
});

afterEach(() => {
  window.history.replaceState(null, "", "/");
  vi.unstubAllGlobals();
});
