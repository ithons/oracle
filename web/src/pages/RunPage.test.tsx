import { render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { RouterProvider } from "../utils/router";
import { RunPage } from "./RunPage";

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("RunPage", () => {
  it("renders research coverage and resolved scores without inline styles", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockResolvedValue(
        new Response(JSON.stringify(runDetail), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
      ),
    );

    const { container } = render(
      <RouterProvider>
        <RunPage runId="run-test" />
      </RouterProvider>,
    );

    expect(await screen.findByText("What changed before resolution?")).toBeInTheDocument();
    expect(screen.getByText("3 documents from 1 tool")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Resolved forecast scores" })).toBeInTheDocument();
    expect(screen.getByText("0.040")).toBeInTheDocument();
    expect(container.querySelector("[style]")).toBeNull();
  });
});

const runDetail = {
  id: "run-test",
  requested_market: "KXTEST-YES",
  market_ticker: "KXTEST-YES",
  status: "completed",
  error_type: null,
  error_message: null,
  config_hash: "a".repeat(64),
  config_snapshot: null,
  created_at: "2026-07-30T20:00:00Z",
  completed_at: "2026-07-30T20:05:00Z",
  market: {
    ticker: "KXTEST-YES",
    event_ticker: null,
    title: "Will the test resolve yes?",
    rules: "Resolves from the official source.",
    settlement_sources: ["Official source"],
    category: "test",
    close_time: null,
    expected_expiration_time: null,
  },
  stages: [],
  aggregations: [],
  recommendation: null,
  market_reveals: [],
  forecasts: [],
  evidence_claims: [],
  research_tasks: [
    {
      id: "task-1",
      question: "What changed before resolution?",
      tool_policy: {},
      status: "completed",
      coverage: {
        task_id: "task-1",
        status: "completed",
        attempted_tool_ids: ["web_search"],
        successful_tool_ids: ["web_search"],
        document_count: 3,
        errors: [],
        bootstrap_used: false,
      },
      result_artifact_hash: null,
    },
  ],
  tool_calls: [],
  llm_calls: [],
  policy_decisions: [],
  outcome: {
    market_ticker: "KXTEST-YES",
    outcome: true,
    resolved_at: "2026-07-31T20:00:00Z",
    settlement_payload: {},
  },
  evaluations: [
    {
      phase: "market_aware",
      brier_score: 0.04,
      log_loss: 0.223,
      calibration_bucket: 8,
      payload: {},
    },
  ],
  counts: {
    research_tasks: 1,
    research_failures: 0,
    research_degraded: 0,
    research_incomplete: 0,
    forecasts: 0,
    evidence_claims: 0,
    tool_calls: 0,
    tool_failures: 0,
    llm_calls: 0,
    llm_failures: 0,
    policy_decisions: 0,
    evaluations: 1,
  },
} as const;
