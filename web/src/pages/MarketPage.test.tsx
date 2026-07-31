import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, expect, it, vi } from "vitest";

import type { RunSummary } from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { MarketPage } from "./MarketPage";

afterEach(() => {
  vi.unstubAllGlobals();
  window.history.replaceState(null, "", "/");
});

it("paginates the complete market cohort without relabeling older runs as latest", async () => {
  window.history.replaceState(null, "", "/markets/KXTEST-YES");
  const firstPage = Array.from({ length: 25 }, (_, index) => run(`run-${index}`));
  const secondPage = Array.from({ length: 5 }, (_, index) => run(`run-${index + 25}`));
  const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (input) => {
    const url = String(input);
    const runs = url.includes("offset=25") ? secondPage : firstPage;
    return new Response(
      JSON.stringify({
        market_ticker: "KXTEST-YES",
        runs,
        total: 30,
        limit: 25,
        offset: url.includes("offset=25") ? 25 : 0,
      }),
      { status: 200, headers: { "Content-Type": "application/json" } },
    );
  });
  vi.stubGlobal("fetch", fetchMock);
  render(
    <RouterProvider>
      <MarketPage ticker="KXTEST-YES" />
    </RouterProvider>,
  );

  expect(await screen.findByText("30 runs")).toBeInTheDocument();
  expect(screen.getByRole("heading", { name: "Latest belief trace" })).toBeInTheDocument();

  await userEvent.setup().click(screen.getByRole("button", { name: "Next" }));

  await waitFor(() => expect(window.location.search).toBe("?offset=25"));
  await waitFor(() =>
    expect(fetchMock).toHaveBeenLastCalledWith(
      "/api/v1/markets/KXTEST-YES/runs?limit=25&offset=25",
      expect.any(Object),
    ),
  );
  expect(screen.queryByRole("heading", { name: "Latest belief trace" })).not.toBeInTheDocument();
  expect(screen.getByText("26 to 30 of 30")).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Next" })).toBeDisabled();
});

function run(id: string): RunSummary {
  return {
    id,
    requested_market: "KXTEST-YES",
    market_ticker: "KXTEST-YES",
    title: "Will the test event happen?",
    status: "completed",
    error_type: null,
    created_at: "2026-07-31T00:00:00Z",
    completed_at: "2026-07-31T00:01:00Z",
    config_hash: "a".repeat(64),
    raw_blind_probability: 0.4,
    final_probability: 0.5,
    recommendation: "NO EDGE",
    recommendation_rejection_reason: "below_threshold",
    research_failure_count: 0,
    research_degraded_count: 0,
    research_incomplete_count: 0,
    research_task_count: 2,
    evidence_claim_count: 2,
    tool_call_count: 2,
    tool_failure_count: 0,
    outcome_available: false,
    outcome: null,
    evaluation_available: false,
    evaluation_count: 0,
  };
}
