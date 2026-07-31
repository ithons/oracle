import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import type {
  EvaluationDebtReport,
  EvaluationRunCoverage,
} from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { EvaluationDebtPage } from "./EvaluationDebtPage";

afterEach(() => {
  window.history.replaceState(null, "", "/");
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("EvaluationDebtPage", () => {
  it("separates waiting, durable completion, retryable debt, and blocked provenance", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockResolvedValue(jsonResponse(debtReport())),
    );
    renderDebt();

    const outcomeSections = screen.getByRole("navigation", { name: "Outcome sections" });
    expect(within(outcomeSections).getByRole("link", { name: "Evaluation debt" })).toHaveAttribute(
      "aria-current",
      "page",
    );
    expect(screen.getByText("Waiting is not debt.")).toBeVisible();
    expect(screen.getByText("Exclusion can be complete.")).toBeVisible();
    expect(screen.getByText("Broken provenance blocks repair.")).toBeVisible();

    const debtRecord = (await screen.findByText("run-debt-one")).closest("li");
    expect(debtRecord).not.toBeNull();
    const debt = within(debtRecord as HTMLElement);
    expect(debt.getByText("Partial target coverage")).toBeVisible();
    expect(debt.getByText("Scoring failed")).toBeVisible();
    expect(debt.getByText("Retryable now")).toBeVisible();
    expect(debt.getByText("Expected targets").parentElement).toHaveTextContent("4");
    expect(debt.getByText("Stored targets").parentElement).toHaveTextContent("3");
    expect(debt.getByText("Scored").parentElement).toHaveTextContent("2");
    expect(debt.getByText("Excluded").parentElement).toHaveTextContent("1");
    expect(debt.getByText("Missing targets").parentElement).toHaveTextContent("1");
    expect(debt.getByText("Eligible for scoring").parentElement).not.toHaveTextContent("Not yet");
    expect(debt.getByRole("link", { name: "Run run-debt-one" })).toHaveAttribute(
      "href",
      "/runs/run-debt-one",
    );
    expect(debt.getByRole("link", { name: "Market KXDEBT-YES" })).toHaveAttribute(
      "href",
      "/markets/KXDEBT-YES",
    );
    expect(debt.getByRole("link", { name: /Last operation operation-fa/ })).toHaveAttribute(
      "href",
      "/operations/operation-failed-one",
    );

    const blockedRecord = screen.getByText("run-blocked").closest("li");
    expect(blockedRecord).not.toBeNull();
    expect(within(blockedRecord as HTMLElement).getByText("Not retryable now")).toBeVisible();
    expect(within(blockedRecord as HTMLElement).getByText("Invalid source graph")).toBeVisible();
    expect(within(blockedRecord as HTMLElement).getAllByText("Unavailable")).toHaveLength(4);

    const waitingRecord = screen.getByText("run-waiting").closest("li");
    expect(waitingRecord).not.toBeNull();
    expect(within(waitingRecord as HTMLElement).getByText("Awaiting accepted outcome")).toBeVisible();
    expect(within(waitingRecord as HTMLElement).getByText(/not yet eligible and is not debt/i)).toBeVisible();

    const excludedRecord = screen.getByText("run-excluded").closest("li");
    expect(excludedRecord).not.toBeNull();
    expect(
      within(excludedRecord as HTMLElement).getByText("Complete with durable exclusions"),
    ).toBeVisible();
    expect(screen.queryByRole("button", { name: /retry/i })).not.toBeInTheDocument();
  });

  it("requests one complete filtered view and persists filters in the URL", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async () => {
      return jsonResponse(
        debtReport({
          runs: [debtRun()],
          total_run_count: 51,
          filtered_run_count: 1,
        }),
      );
    });
    vi.stubGlobal("fetch", fetchMock);
    vi.spyOn(window, "scrollTo").mockImplementation(() => undefined);
    renderDebt();
    const user = userEvent.setup();

    await screen.findByText("run-debt-one");
    await user.selectOptions(screen.getByRole("combobox", { name: "Coverage state" }), "debt");
    await user.type(screen.getByRole("textbox", { name: "Exact market ticker" }), "KXDEBT-YES");
    await user.selectOptions(screen.getByRole("combobox", { name: "Retryability" }), "true");
    await user.click(screen.getByRole("button", { name: "Apply filters" }));

    await waitFor(() =>
      expect(fetchMock.mock.calls.some(([input]) =>
        String(input).endsWith(
          "/evaluations/debt?limit=500&offset=0&status=debt&market=KXDEBT-YES&retryable=true",
        ),
      )).toBe(true),
    );
    expect(window.location.search).toBe("?status=debt&market=KXDEBT-YES&retryable=true");
    expect(screen.queryByRole("navigation", { name: "Evaluation debt pages" })).not.toBeInTheDocument();
    expect(screen.getByText(/Showing all 1 matching completed runs/)).toBeVisible();

    await user.click(screen.getByRole("button", { name: "Clear" }));
    await waitFor(() => expect(window.location.search).toBe(""));
  });

  it("keeps global totals visible when an actionable filter has no records", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockResolvedValue(
        jsonResponse(debtReport({ runs: [], filtered_run_count: 0 })),
      ),
    );
    renderDebt("/outcomes/debt?status=debt&market=KXNONE-YES");

    expect(await screen.findByRole("heading", { name: "No runs match these filters" })).toBeVisible();
    expect(screen.getByRole("heading", { name: "Global truth balance" })).toBeVisible();
    expect(screen.getByText(/4 completed runs exist globally/)).toBeVisible();
    expect(screen.getByRole("button", { name: "Clear all filters" })).toBeVisible();
  });

  it("distinguishes a pending read from a server request to narrow filters", async () => {
    let resolveRequest: ((response: Response) => void) | undefined;
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(
        () => new Promise<Response>((resolve) => {
          resolveRequest = resolve;
        }),
      ),
    );
    renderDebt();

    expect(screen.getByText("Reading evaluation coverage")).toBeVisible();
    resolveRequest?.(
      jsonResponse(
        { detail: "More than 500 completed runs match. Narrow the evaluation debt filters." },
        409,
      ),
    );

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "More than 500 completed runs match. Narrow the evaluation debt filters.",
    );
    expect(screen.queryByRole("heading", { name: /No .*runs/i })).not.toBeInTheDocument();
  });
});

function renderDebt(path = "/outcomes/debt") {
  window.history.replaceState(null, "", path);
  return render(
    <RouterProvider>
      <EvaluationDebtPage />
    </RouterProvider>,
  );
}

function debtReport(overrides: Partial<EvaluationDebtReport> = {}): EvaluationDebtReport {
  return {
    observed_at: "2026-07-31T20:00:00Z",
    summary: {
      completed_run_count: 4,
      market_count: 3,
      debt_run_count: 2,
      debt_market_count: 2,
      retryable_debt_run_count: 1,
      blocked_run_count: 1,
      no_accepted_outcome_run_count: 1,
      complete_run_count: 0,
      complete_with_exclusions_run_count: 1,
      scored_target_count: 4,
      excluded_target_count: 2,
      missing_target_count: 1,
      missing_policy_evaluation_count: 1,
      failed_scoring_run_count: 1,
      interrupted_scoring_run_count: 0,
    },
    markets: [
      {
        market_ticker: "KXDEBT-YES",
        completed_run_count: 2,
        debt_run_count: 1,
        retryable_debt_run_count: 1,
        blocked_run_count: 0,
        no_accepted_outcome_run_count: 0,
        excluded_target_count: 1,
        reasons: ["partial_target_coverage", "failed_scoring"],
        earliest_eligible_at: "2026-07-30T20:00:00Z",
        first_attempted_at: "2026-07-30T20:10:00Z",
        last_attempted_at: "2026-07-30T20:11:00Z",
      },
    ],
    runs: [debtRun(), blockedRun(), waitingRun(), excludedRun()],
    total_run_count: 4,
    filtered_run_count: 4,
    limit: 25,
    offset: 0,
    ...overrides,
  };
}

function debtRun(): EvaluationRunCoverage {
  return runCoverage({
    run_id: "run-debt-one",
    market_ticker: "KXDEBT-YES",
    status: "debt",
    is_debt: true,
    reasons: ["partial_target_coverage", "failed_scoring"],
    retryable: true,
    accepted_outcome_at: "2026-07-30T19:00:00Z",
    eligible_at: "2026-07-30T20:00:00Z",
    first_attempted_at: "2026-07-30T20:10:00Z",
    last_attempted_at: "2026-07-30T20:11:00Z",
    expected_target_count: 4,
    stored_target_count: 3,
    scored_target_count: 2,
    excluded_target_count: 1,
    missing_target_ids: ["target-missing"],
    expected_policy_count: 2,
    stored_policy_count: 1,
    missing_policy_decision_ids: ["policy-missing"],
    scoring_attempt_count: 1,
    last_operation_id: "operation-failed-one",
    last_operation_status: "failed",
  });
}

function blockedRun(): EvaluationRunCoverage {
  return runCoverage({
    run_id: "run-blocked",
    market_ticker: "KXBLOCKED-YES",
    status: "blocked",
    is_debt: true,
    reasons: ["invalid_source_graph"],
    retryable: false,
    accepted_outcome_at: "2026-07-30T19:00:00Z",
    eligible_at: "2026-07-30T20:00:00Z",
    expected_target_count: null,
    blocking_error_type: "EvaluationProvenanceError",
  });
}

function waitingRun(): EvaluationRunCoverage {
  return runCoverage({
    run_id: "run-waiting",
    market_ticker: "KXWAITING-YES",
    status: "no_accepted_outcome",
  });
}

function excludedRun(): EvaluationRunCoverage {
  return runCoverage({
    run_id: "run-excluded",
    market_ticker: "KXEXCLUDED-YES",
    status: "complete_with_exclusions",
    accepted_outcome_at: "2026-07-30T19:00:00Z",
    eligible_at: "2026-07-30T20:00:00Z",
    expected_target_count: 2,
    stored_target_count: 2,
    scored_target_count: 1,
    excluded_target_count: 1,
  });
}

function runCoverage(
  overrides: Partial<EvaluationRunCoverage> = {},
): EvaluationRunCoverage {
  return {
    run_id: "run-one",
    market_ticker: "KXONE-YES",
    status: "no_accepted_outcome",
    is_debt: false,
    reasons: [],
    retryable: false,
    accepted_outcome_at: null,
    eligible_at: null,
    first_attempted_at: null,
    last_attempted_at: null,
    expected_target_count: null,
    stored_target_count: 0,
    scored_target_count: 0,
    excluded_target_count: 0,
    missing_target_ids: [],
    expected_policy_count: null,
    stored_policy_count: 0,
    missing_policy_decision_ids: [],
    scoring_attempt_count: 0,
    last_operation_id: null,
    last_operation_status: null,
    blocking_error_type: null,
    ...overrides,
  };
}

function jsonResponse(payload: object, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}
