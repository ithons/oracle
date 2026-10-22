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
    funnel: null,
  })));

  render(<MarketsPage />);

  const table = await screen.findByRole("table");
  expect(within(table).getByText("KX-IN")).toBeVisible();
  expect(within(table).getByText("Included")).toBeVisible();
  expect(within(table).getByText("Ambiguous rules")).toBeVisible();
  expect(screen.getByLabelText("Latest discovery funnel")).toHaveTextContent("Excluded1");
});

it("shows the scan funnel when the daily cap left nothing to schedule", async () => {
  vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({
    scan_id: "scan-2",
    status: "completed",
    started_at: "2026-07-31T12:14:00Z",
    completed_at: "2026-07-31T12:15:00Z",
    page_count: 1,
    included_count: 2,
    excluded_count: 1,
    decisions: [],
    funnel: {
      observed: 3,
      eligible: 2,
      scheduled: 0,
      already_scheduled: 1,
      budget_exhausted: true,
      market_reasons: { included: 2, in_play: 1 },
      event_counts: { listed: 3, expanded: 3 },
      sample: [
        sample("KX-NEXT", true, "included", "71.00%"),
        sample("KX-GAME", false, "in_play", null),
      ],
    },
  })));

  render(<MarketsPage />);

  expect(await screen.findByText("KX-GAME")).toBeVisible();
  expect(screen.getByLabelText("Latest discovery funnel")).toHaveTextContent("Observed3");
  expect(screen.getByLabelText("Latest discovery funnel")).toHaveTextContent("Scheduled0");
  expect(screen.getByText(/Daily forecast cap reached/)).toBeVisible();
  expect(screen.getAllByText("In play")).toHaveLength(2);
  expect(screen.getByText("Eligible")).toBeVisible();
});

function sample(ticker: string, included: boolean, reason: string, score: string | null) {
  return {
    ticker,
    event_ticker: `EVENT-${ticker}`,
    category: "Sports",
    included,
    scheduled: false,
    reason_code: reason,
    reason_detail: null,
    score,
    horizon_time: "2026-08-01T02:00:00Z",
  };
}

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
