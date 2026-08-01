import { render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { MarketsPage } from "./MarketsPage";

it("shows included and excluded market decisions from one scan", async () => {
  vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({
    scan_id: "scan-1",
    status: "completed",
    started_at: "2026-07-31T11:59:00Z",
    completed_at: "2026-07-31T12:00:00Z",
    page_count: 2,
    included_count: 1,
    excluded_count: 1,
    decisions: [
      decision("KX-IN", true, "selected", "81.25%"),
      decision("KX-OUT", false, "ambiguous_rules", null),
    ],
  })));

  render(<MarketsPage />);

  const table = await screen.findByRole("table");
  expect(within(table).getByText("KX-IN")).toBeVisible();
  expect(within(table).getByText("Included")).toBeVisible();
  expect(within(table).getByText("Ambiguous rules")).toBeVisible();
  expect(screen.getByLabelText("Latest discovery funnel")).toHaveTextContent("Excluded1");
});

afterEach(() => vi.unstubAllGlobals());

function decision(ticker: string, included: boolean, reason: string, score: string | null) {
  return {
    id: `decision-${ticker}`,
    ticker,
    event_ticker: "KX-EVENT",
    category: "Economy",
    close_time: "2026-08-01T12:00:00Z",
    included,
    reason_code: reason,
    reason_detail: null,
    score,
    decided_at: "2026-07-31T12:00:00Z",
    contract_hash: "c".repeat(64),
  };
}

function jsonResponse(payload: object): Response {
  return new Response(JSON.stringify(payload), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}
