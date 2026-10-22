import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, expect, it, vi } from "vitest";

import type { TradingStatusResponse } from "../api/contracts";
import { TradingStatusBar } from "./TradingStatusBar";

it("sends a versioned emergency stop and refreshes after success", async () => {
  const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse(status(true)));
  const stopped = vi.fn();
  vi.stubGlobal("fetch", fetchMock);
  render(<TradingStatusBar status={status(false)} csrfToken="csrf-token" onStopped={stopped} />);

  await userEvent.setup().click(screen.getByRole("button", { name: "Emergency stop" }));

  await waitFor(() => expect(stopped).toHaveBeenCalledOnce());
  const [path, request] = fetchMock.mock.calls[0]!;
  expect(path).toBe("/api/v1/trading/emergency-stop");
  expect(new Headers(request?.headers).get("X-CSRF-Token")).toBe("csrf-token");
  const body = JSON.parse(String(request?.body)) as Record<string, unknown>;
  expect(body.expected_version).toBe(4);
  expect(body.idempotency_key).toMatch(/^oracle-[0-9a-f]{64}$/);
});

it("keeps the emergency control available when the result is uncertain", async () => {
  vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockRejectedValue(new Error("Local timeout")));
  render(<TradingStatusBar status={status(false)} csrfToken="csrf-token" onStopped={vi.fn()} />);

  await userEvent.setup().click(screen.getByRole("button", { name: "Emergency stop" }));

  expect(await screen.findByRole("alert")).toHaveTextContent(
    "Oracle could not reach its local service.",
  );
  expect(screen.getByRole("button", { name: "Emergency stop" })).toBeEnabled();
});

it("shows unavailable and latched states without relying on color", () => {
  const { rerender } = render(
    <TradingStatusBar status={null} csrfToken={null} onStopped={vi.fn()} />,
  );
  expect(screen.getByText("Trading state unavailable")).toBeVisible();
  rerender(<TradingStatusBar status={status(true)} csrfToken="csrf-token" onStopped={vi.fn()} />);
  expect(screen.getByText("PAPER")).toBeVisible();
  expect(screen.getByRole("button", { name: "Emergency stop latched" })).toBeDisabled();
});

it("names the one strategy a drawdown halted while its sibling keeps trading", () => {
  const halted = { ...status(false), risk_halted: true, halted_strategies: ["blind_aggregate"] };
  render(<TradingStatusBar status={halted} csrfToken="csrf-token" onStopped={vi.fn()} />);
  expect(screen.getByText("HALTED: blind_aggregate")).toBeVisible();
  expect(screen.getByRole("button", { name: "Emergency stop" })).toBeEnabled();
});

afterEach(() => vi.unstubAllGlobals());

function status(stopped: boolean): TradingStatusResponse {
  return {
    version: 4, forecast_mode: "provider_backed", trading_mode: "PAPER",
    account_environment: "none", campaign_id: "campaign-1", campaign_active: true,
    strategy: "blind", feed_observed_at: "2026-07-31T12:00:00Z", feed_age_seconds: "12",
    feed_stale: false,
    cash: "900.000000", reserved_cash: "0.000000", open_exposure: "100.000000",
    equity: "1000.000000", drawdown_bps: null, risk_halted: stopped,
    halted_strategies: [], emergency_stopped: stopped, open_alerts: 0,
    units: { money: "microdollar", money_scale: 1_000_000, price: "0.0001 USD", quantity: "0.01 contract" },
  };
}

function jsonResponse(payload: object): Response {
  return new Response(JSON.stringify(payload), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}
