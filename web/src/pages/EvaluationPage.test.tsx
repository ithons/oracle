import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { EvaluationCohortSummary } from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { EvaluationPage } from "./EvaluationPage";

afterEach(() => {
  window.history.replaceState(null, "", "/");
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("EvaluationPage", () => {
  it("shows every denominator, exclusion, metric definition, and accessible calibration table", async () => {
    const summary = cohortSummary();
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockResolvedValue(
        jsonResponse({
          summaries: [summary],
          total: 1,
          limit: 25,
          offset: 0,
          bucket_count: 10,
        }),
      ),
    );

    renderEvaluation();

    const outcomeSections = screen.getByRole("navigation", { name: "Outcome sections" });
    expect(within(outcomeSections).getByRole("link", { name: "Evaluation evidence" })).toHaveAttribute(
      "aria-current",
      "page",
    );
    expect(within(outcomeSections).getByRole("link", { name: "Evaluation debt" })).toBeVisible();

    const card = (await screen.findByRole("heading", { name: summary.target_id })).closest(
      "article",
    );
    expect(card).not.toBeNull();
    const record = within(card as HTMLElement);
    expect(record.getByText("Scored forecasts").parentElement).toHaveTextContent("18");
    expect(record.getByText("Unique markets scored").parentElement).toHaveTextContent("12");
    expect(record.getByText("Excluded records").parentElement).toHaveTextContent("3");
    expect(record.getByText("Paired forecasts").parentElement).toHaveTextContent("14");
    expect(record.getByText("Paired unique markets").parentElement).toHaveTextContent("10");
    expect(record.getByText("Missing outcome").parentElement).toHaveTextContent("2");
    expect(record.getByText("Target not before resolution").parentElement).toHaveTextContent("1");
    expect(record.getByText("-0.0310")).toBeVisible();
    expect(
      record.getByText(/Target minus market baseline, across 14 paired forecasts from 10 unique markets/),
    ).toBeVisible();
    expect(
      screen.getByText(/Negative values favor the target; positive values favor the market/),
    ).toBeVisible();
    expect(
      record.getByRole("img", {
        name: new RegExp(`^Calibration plot for ${summary.target_id}`),
      }),
    ).toBeVisible();
    const calibration = record.getByRole("table", {
      name: `Calibration bins for ${summary.target_id}`,
    });
    expect(calibration).toHaveTextContent("20% to 30%");
    expect(calibration).toHaveTextContent("Empty");
    expect(screen.queryByRole("button", { name: /weight/i })).not.toBeInTheDocument();
  });

  it("keeps filters in the URL and sends the exact cohort query", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      jsonResponse({ summaries: [], total: 0, limit: 25, offset: 0, bucket_count: 10 }),
    );
    vi.stubGlobal("fetch", fetchMock);
    renderEvaluation();
    const user = userEvent.setup();

    await screen.findByRole("heading", { name: "No matching cohorts" });
    await user.selectOptions(screen.getByLabelText("Target"), "agent");
    await user.selectOptions(screen.getByLabelText("Phase"), "blind_revision");
    await user.type(screen.getByLabelText("Agent ID"), "rates/researcher");
    await user.type(screen.getByLabelText("Domain"), "macro policy");
    await user.click(screen.getByRole("button", { name: "Apply filters" }));

    await waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2));
    expect(fetchMock.mock.calls[0]?.[0]).toBe(
      "/api/v1/evaluations/cohorts?limit=25&offset=0",
    );
    expect(fetchMock.mock.calls[1]?.[0]).toBe(
      "/api/v1/evaluations/cohorts?limit=25&offset=0" +
        "&target_kind=agent&agent_id=rates%2Fresearcher" +
        "&phase=blind_revision&domain=macro+policy",
    );
    expect(window.location.pathname).toBe("/outcomes/evaluation");
    expect(window.location.search).toBe(
      "?target_kind=agent&agent_id=rates%2Fresearcher&phase=blind_revision" +
        "&domain=macro+policy",
    );
  });

  it("removes legacy calibration-bin state from the URL", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockResolvedValue(
        jsonResponse({ summaries: [], total: 0, limit: 25, offset: 0, bucket_count: 10 }),
      ),
    );

    renderEvaluation("/outcomes/evaluation?bucket_count=20&domain=macro");

    await screen.findByRole("heading", { name: "No matching cohorts" });
    await waitFor(() => expect(window.location.search).toBe("?domain=macro"));
  });

  it("reports service failures without fabricating an empty result", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockResolvedValue(
        jsonResponse({ detail: "Stored evaluation records violate cohort summary invariants." }, 409),
      ),
    );

    renderEvaluation();

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Stored evaluation records violate cohort summary invariants.",
    );
    expect(screen.queryByRole("heading", { name: "No matching cohorts" })).not.toBeInTheDocument();
  });
});

function renderEvaluation(path = "/outcomes/evaluation") {
  window.history.replaceState(null, "", path);
  return render(
    <RouterProvider>
      <EvaluationPage />
    </RouterProvider>,
  );
}

function cohortSummary(): EvaluationCohortSummary {
  return {
    evaluator_version: 2,
    cohort_id: "a".repeat(64),
    cohort: {
      manifest_hash: "b".repeat(64),
      config_hash: "c".repeat(64),
      actual_model_fingerprint: "d".repeat(64),
      research_quality_status: "PASS",
      research_quality_version: 3,
      execution_mode: "live",
      domain: "economics",
    },
    target_kind: "agent",
    target_id: "agent:base-rate:blind",
    agent_id: "base-rate",
    phase: "blind",
    forecast_count: 18,
    unique_market_count: 12,
    excluded_count: 3,
    exclusion_counts: [
      { reason: "missing_outcome", count: 2 },
      { reason: "target_not_before_resolution", count: 1 },
    ],
    mean_brier_score: 0.1824,
    mean_log_loss: 0.5381,
    calibration_bins: [
      {
        bin_index: 0,
        lower_bound: 0.2,
        upper_bound: 0.3,
        includes_upper_bound: false,
        forecast_count: 8,
        unique_market_count: 7,
        mean_probability: 0.24,
        empirical_outcome_rate: 0.25,
        mean_brier_score: 0.178,
      },
      {
        bin_index: 1,
        lower_bound: 0.3,
        upper_bound: 0.4,
        includes_upper_bound: false,
        forecast_count: 0,
        unique_market_count: 0,
        mean_probability: null,
        empirical_outcome_rate: null,
        mean_brier_score: null,
      },
    ],
    paired_market_baseline_count: 14,
    paired_market_baseline_unique_market_count: 10,
    mean_paired_brier_delta_vs_market: -0.031,
    paired_brier_delta_definition: "target_minus_market_baseline",
  };
}

function jsonResponse(payload: object, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}
