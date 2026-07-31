import { act, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { RunDetail } from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { RunPage } from "./RunPage";

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("RunPage", () => {
  it("renders real scored and excluded evaluation records without crashing", async () => {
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
    const evaluations = screen.getByRole("table", { name: "Resolved forecast evaluations" });
    expect(within(evaluations).getByRole("row", { name: /Blind aggregate Not applicable Scored/ }))
      .toHaveTextContent("0.040");
    expect(within(evaluations).getByRole("row", { name: /Market baseline Not applicable Scored/ }))
      .toHaveTextContent("0.122");
    expect(within(evaluations).getByRole("row", { name: /Agent: Base rate Blind revision Scored/ }))
      .toHaveTextContent("0.063");
    const excluded = within(evaluations).getByRole("row", {
      name: /Final price-exposed aggregate Not applicable Excluded/,
    });
    expect(within(excluded).getAllByText("Not scored")).toHaveLength(3);
    expect(within(excluded).getByText("Missing target timestamp")).toBeVisible();
    expect(within(excluded).getByText(/could not be verified/)).toBeVisible();
    expect(container.querySelector("[style]")).toBeNull();
  });

  it("does not relabel a blind-only checkpoint as a final forecast", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockResolvedValue(
        jsonResponse({
          ...runDetail,
          status: "failed",
          error_type: "MarketRevealError",
          error_message: "Market reveal failed.",
          aggregations: [blindAggregation],
        }),
      ),
    );

    render(
      <RouterProvider>
        <RunPage runId="run-test" />
      </RouterProvider>,
    );

    const trace = await screen.findByRole("table", { name: "Belief trace values" });
    const values = within(trace).getAllByRole("cell");
    expect(values.map((cell) => cell.textContent)).toEqual(["40%", "Not reached", "Not reached", "Yes"]);
    expect(screen.getByText("Belief shift").parentElement).toHaveTextContent(
      "Belief shiftNot reached",
    );
  });

  it("polls an active run until it reaches a terminal state", async () => {
    let poll: (() => void) | undefined;
    vi.spyOn(window, "setInterval").mockImplementation((handler, timeout) => {
      if (typeof handler === "function" && timeout === 2_000) poll = () => handler();
      return 1;
    });
    vi.spyOn(window, "clearInterval").mockImplementation(() => undefined);
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(
        jsonResponse({ ...runDetail, status: "running", completed_at: null }),
      )
      .mockResolvedValueOnce(jsonResponse(runDetail));
    vi.stubGlobal("fetch", fetchMock);

    render(
      <RouterProvider>
        <RunPage runId="run-test" />
      </RouterProvider>,
    );

    expect(await screen.findByText("Running")).toBeVisible();
    await waitFor(() => expect(poll).toBeDefined());
    await act(async () => {
      poll?.();
      await Promise.resolve();
    });
    await waitFor(() =>
      expect(screen.getByText("Completed", { selector: ".run-status .status-pill" })).toBeVisible(),
    );
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });
});

const blindAggregation = {
  phase: "blind_revision",
  method: "weighted_logit_pool",
  probability: 0.4,
  interval_lower: 0.3,
  interval_upper: 0.5,
  weights: {},
  diagnostics: {},
} as const;

const evaluationCohort = {
  manifest_hash: "1".repeat(64),
  config_hash: "a".repeat(64),
  actual_model_fingerprint: "2".repeat(64),
  research_quality_status: "PASS",
  research_quality_version: 1,
  execution_mode: "live",
  domain: "test",
} as const;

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
      evaluator_version: 2,
      evaluation_id: "3".repeat(64),
      run_id: "run-test",
      market_ticker: "KXTEST-YES",
      target_kind: "blind_aggregate",
      target_id: "aggregate:blind",
      agent_id: null,
      phase: null,
      outcome_observation_id: "observation-1",
      evaluated_at: "2026-07-31T20:01:00Z",
      cohort: evaluationCohort,
      status: "scored",
      probability: 0.8,
      outcome: true,
      target_timestamp: "2026-07-30T20:04:00Z",
      resolved_at: "2026-07-31T20:00:00Z",
      brier_score: 0.04,
      log_loss: 0.223,
      calibration_bucket: 8,
    },
    {
      evaluator_version: 2,
      evaluation_id: "4".repeat(64),
      run_id: "run-test",
      market_ticker: "KXTEST-YES",
      target_kind: "market_baseline",
      target_id: "baseline:market",
      agent_id: null,
      phase: null,
      outcome_observation_id: "observation-1",
      evaluated_at: "2026-07-31T20:01:00Z",
      cohort: evaluationCohort,
      status: "scored",
      probability: 0.65,
      outcome: true,
      target_timestamp: "2026-07-30T20:04:00Z",
      resolved_at: "2026-07-31T20:00:00Z",
      brier_score: 0.1225,
      log_loss: 0.431,
      calibration_bucket: 6,
    },
    {
      evaluator_version: 2,
      evaluation_id: "5".repeat(64),
      run_id: "run-test",
      market_ticker: "KXTEST-YES",
      target_kind: "agent",
      target_id: "agent:base_rate:blind_revision",
      agent_id: "base_rate",
      phase: "blind_revision",
      outcome_observation_id: "observation-1",
      evaluated_at: "2026-07-31T20:01:00Z",
      cohort: evaluationCohort,
      status: "scored",
      probability: 0.75,
      outcome: true,
      target_timestamp: "2026-07-30T20:03:00Z",
      resolved_at: "2026-07-31T20:00:00Z",
      brier_score: 0.0625,
      log_loss: 0.288,
      calibration_bucket: 7,
    },
    {
      evaluator_version: 2,
      evaluation_id: "6".repeat(64),
      run_id: "run-test",
      market_ticker: "KXTEST-YES",
      target_kind: "final_price_exposed_aggregate",
      target_id: "aggregate:final_price_exposed",
      agent_id: null,
      phase: null,
      outcome_observation_id: "observation-1",
      evaluated_at: "2026-07-31T20:01:00Z",
      cohort: evaluationCohort,
      status: "excluded",
      probability: 0.72,
      outcome: true,
      target_timestamp: null,
      resolved_at: "2026-07-31T20:00:00Z",
      reason: "missing_target_timestamp",
      detail: "The final aggregate timestamp could not be verified before resolution.",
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
    evaluations: 4,
  },
} as const satisfies RunDetail;

function jsonResponse(payload: object): Response {
  return new Response(JSON.stringify(payload), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}
