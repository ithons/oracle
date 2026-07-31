import { render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import type { RunSummary } from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { RunTable } from "./RunTable";

describe("RunTable", () => {
  it("keeps terminal state, rejection reason, and research gaps visible together", () => {
    render(
      <RouterProvider>
        <RunTable runs={[attentionRun()]} caption="Attention runs" />
      </RouterProvider>,
    );

    const link = screen.getByRole("link", { name: "run-attentio" });
    const row = link.closest("tr");
    expect(row).not.toBeNull();
    const record = within(row as HTMLTableRowElement);
    expect(record.getByText("Failed")).toBeVisible();
    expect(record.getByText("NO EDGE")).toBeVisible();
    expect(record.getByText("Data quality blocked")).toBeVisible();
    expect(record.getByText("2 tasks not complete")).toBeVisible();
    expect(record.getByText("1 failed task, 1 degraded task, 1 tool failure")).toBeVisible();
  });

  it("surfaces degraded research even when every task completed", () => {
    const run: RunSummary = {
      ...attentionRun(),
      id: "run-degraded-test",
      status: "completed",
      recommendation: null,
      recommendation_rejection_reason: null,
      research_failure_count: 0,
      research_degraded_count: 1,
      research_incomplete_count: 0,
      tool_failure_count: 0,
    };
    render(
      <RouterProvider>
        <RunTable runs={[run]} caption="Degraded runs" />
      </RouterProvider>,
    );

    const row = screen.getByRole("link", { name: "run-degraded" }).closest("tr");
    expect(row).not.toBeNull();
    const record = within(row as HTMLTableRowElement);
    expect(record.getByText("4 claims")).toHaveClass("text-fault");
    expect(record.getByText("1 degraded task")).toBeVisible();
  });
});

function attentionRun(): RunSummary {
  return {
    id: "run-attention-test",
    requested_market: "KXTEST",
    market_ticker: "KXTEST",
    title: "Attention run",
    status: "failed",
    error_type: "ResearchQualityError",
    created_at: "2026-07-31T12:00:00Z",
    completed_at: "2026-07-31T12:01:00Z",
    config_hash: "a".repeat(64),
    raw_blind_probability: 0.4,
    final_probability: 0.45,
    recommendation: "NO EDGE",
    recommendation_rejection_reason: "DATA_QUALITY_BLOCKED",
    research_failure_count: 1,
    research_degraded_count: 1,
    research_incomplete_count: 2,
    research_task_count: 3,
    evidence_claim_count: 4,
    tool_call_count: 3,
    tool_failure_count: 1,
    outcome_available: false,
    outcome: null,
    evaluation_available: false,
    evaluation_count: 0,
  };
}
