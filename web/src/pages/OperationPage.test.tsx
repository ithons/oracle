import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import type {
  ExperimentPreflight,
  ExperimentSummaryResponse,
  OperationDetail,
  OperationKind,
  OperationSummary,
  ReadinessResponse,
  ReplaySummaryResponse,
} from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { OperationPage } from "./OperationPage";

const CONFIRMATION =
  "This stored run called live Gemini under its recorded Firecrawl ceiling.";

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("OperationPage", () => {
  it("renders ordered events, lineage, errors, and sanitized audit payloads", async () => {
    const detail = operationDetail({
      retry_of_operation_id: "source-operation",
      retried_by_operation_id: "child-operation",
      root_operation_id: "root-operation",
      attempt: 2,
    });
    vi.stubGlobal("fetch", operationFetch(detail));

    renderOperation(detail.id);

    expect(await screen.findByRole("heading", { name: detail.market ?? "" })).toBeVisible();
    expect(screen.getByText("ProviderFailure")).toBeVisible();
    expect(screen.getByText("Gemini provider stopped before completion.")).toBeVisible();
    expect(screen.getByRole("link", { name: "source-opera" })).toHaveAttribute(
      "href",
      "/operations/source-operation",
    );
    for (const childLink of screen.getAllByRole("link", { name: "child-operat" })) {
      expect(childLink).toHaveAttribute("href", "/operations/child-operation");
    }

    const timeline = screen.getByRole("list", { name: "Persisted operation events" });
    const events = within(timeline).getAllByRole("listitem");
    expect(events).toHaveLength(2);
    expect(events[0]).toHaveTextContent("Queued");
    expect(events[1]).toHaveTextContent("Research");
    expect(events[1]).toHaveTextContent("Completed");

    expect(screen.getByText(/"api_key": "<redacted>"/)).toBeVisible();
    expect(screen.getByText(/"run_id": "run-result"/)).toBeVisible();
  });

  it("requires explicit forecast authorization, acknowledges, and creates a fresh retry", async () => {
    const detail = operationDetail();
    const acknowledged: OperationDetail = {
      ...detail,
      acknowledged_at: "2026-07-30T20:06:00Z",
      acknowledgement: {
        acknowledged: true,
        acknowledged_at: "2026-07-30T20:06:00Z",
      },
    };
    const retry = operationSummary({ id: "retry-operation", retry_of_operation_id: detail.id });
    const fetchMock = operationFetch(detail, { acknowledged, retry });
    vi.stubGlobal("fetch", fetchMock);
    vi.spyOn(crypto, "randomUUID").mockReturnValue("fresh-idempotency-key" as `${string}-${string}-${string}-${string}-${string}`);

    renderOperation(detail.id);
    const user = userEvent.setup();

    const acknowledge = await screen.findByRole("button", {
      name: "Acknowledge terminal state",
    });
    await waitFor(() => expect(acknowledge).toBeEnabled());
    await user.click(acknowledge);
    expect(await screen.findByRole("status")).toHaveTextContent("Terminal state acknowledged.");
    expect(screen.getByText(/Acknowledged/)).toBeVisible();

    const retryButton = screen.getByRole("button", { name: "Retry operation" });
    const confirmation = screen.getByRole("checkbox", { name: CONFIRMATION });
    expect(retryButton).toBeDisabled();
    await user.click(confirmation);
    expect(retryButton).toBeEnabled();
    await user.click(retryButton);

    expect(await screen.findByRole("link", { name: "Open retry" })).toHaveAttribute(
      "href",
      "/operations/retry-operation",
    );
    const acknowledgeCall = fetchMock.mock.calls.find(([input]) =>
      String(input).endsWith(`/${detail.id}/acknowledge`),
    );
    expect(new Headers(acknowledgeCall?.[1]?.headers).get("X-CSRF-Token")).toBe("csrf-test");
    const retryCall = fetchMock.mock.calls.find(([input]) =>
      String(input).endsWith(`/${detail.id}/retry`),
    );
    expect(JSON.parse(String(retryCall?.[1]?.body))).toEqual({
      idempotency_key: "fresh-idempotency-key",
      confirm_live_cost: true,
    });
    expect(new Headers(retryCall?.[1]?.headers).get("X-CSRF-Token")).toBe("csrf-test");
  });

  it("retries non-forecast work without a paid-provider claim", async () => {
    const detail = operationDetail({ kind: "replay" });
    const retry = operationSummary({
      id: "replay-retry",
      kind: "replay",
      retry_of_operation_id: detail.id,
    });
    const fetchMock = operationFetch(detail, {
      retry,
      readiness: readinessResponse({
        status: "blocked",
        checks: [
          {
            id: "vertex_ai",
            label: "Vertex AI",
            status: "blocked",
            detail: "Vertex AI is unavailable.",
            action: null,
          },
        ],
      }),
    });
    vi.stubGlobal("fetch", fetchMock);
    vi.spyOn(crypto, "randomUUID").mockReturnValue("replay-idempotency-key" as `${string}-${string}-${string}-${string}-${string}`);

    renderOperation(detail.id);
    const user = userEvent.setup();
    const retryButton = await screen.findByRole("button", { name: "Retry operation" });
    await waitFor(() => expect(retryButton).toBeEnabled());

    const manualRetry = screen.getByRole("heading", { name: "Manual retry" }).parentElement;
    expect(manualRetry).not.toBeNull();
    expect(within(manualRetry as HTMLElement).queryByRole("checkbox")).not.toBeInTheDocument();
    expect(
      within(manualRetry as HTMLElement).queryByText(/Gemini|Firecrawl|provider cost/i),
    ).not.toBeInTheDocument();
    expect(
      within(manualRetry as HTMLElement).getByText(
        "Start a new attempt from the same sanitized request.",
      ),
    ).toBeVisible();
    await user.click(retryButton);

    const retryCall = fetchMock.mock.calls.find(([input]) =>
      String(input).endsWith(`/${detail.id}/retry`),
    );
    expect(JSON.parse(String(retryCall?.[1]?.body))).toEqual({
      idempotency_key: "replay-idempotency-key",
      confirm_live_cost: false,
    });
    expect(
      fetchMock.mock.calls.some(
        ([input]) =>
          String(input).includes("/replays/") && String(input).endsWith("/summary"),
      ),
    ).toBe(false);
  });

  it("loads a verified summary only for a successful replay operation", async () => {
    const detail: OperationDetail = {
      ...operationDetail({ kind: "replay" }),
      status: "succeeded",
      market: null,
      run_id: null,
      error_type: null,
      error_message: null,
    };
    const fetchMock = operationFetch(detail, { replaySummary: replaySummaryResponse(detail.id) });
    vi.stubGlobal("fetch", fetchMock);

    renderOperation(detail.id);

    expect(await screen.findByRole("heading", { name: "Deterministic replay" })).toBeVisible();
    expect(screen.getByRole("link", { name: "Replay lab" })).toHaveAttribute("href", "/lab");
    expect(
      await screen.findByRole("heading", { name: "Verified replay result" }),
    ).toBeVisible();
    expect(screen.getByRole("table", { name: "Mean replay scores by forecast target" }))
      .toHaveTextContent("0.1800");
    expect(screen.getByText("c".repeat(64))).toBeVisible();
    expect(
      fetchMock.mock.calls.some(([input]) =>
        String(input).endsWith(`/replays/${detail.id}/summary`),
      ),
    ).toBe(true);
  });

  it("requires a fresh server-bound authorization for an experiment retry", async () => {
    const detail = operationDetail({ kind: "experiment" });
    const retry = operationSummary({
      id: "experiment-retry",
      kind: "experiment",
      retry_of_operation_id: detail.id,
      market: null,
      run_id: null,
    });
    const fetchMock = operationFetch(detail, {
      retry,
      experimentPreflight: experimentPreflight(),
    });
    vi.stubGlobal("fetch", fetchMock);
    vi.spyOn(crypto, "randomUUID").mockReturnValue(
      "experiment-retry-key" as ReturnType<typeof crypto.randomUUID>,
    );
    renderOperation(detail.id);
    const user = userEvent.setup();

    const retryButton = await screen.findByRole("button", { name: "Retry operation" });
    expect(retryButton).toBeDisabled();
    expect(screen.queryByRole("checkbox")).not.toBeInTheDocument();
    await user.click(
      screen.getByRole("button", { name: "Refresh experiment authorization" }),
    );

    const confirmation = await screen.findByRole("checkbox", {
      name: /This basket can make 26 Gemini generation calls/,
    });
    const authorization = screen.getByRole("region", {
      name: "Fresh experiment authorization",
    });
    expect(within(authorization).getByText("1 of 1 markets verified.")).toBeVisible();
    expect(within(authorization).getByText("KXRATE-26DEC-T4.5")).toBeVisible();
    expect(within(authorization).getByText("c".repeat(64))).toBeVisible();
    expect(within(authorization).getByText("b".repeat(64))).toBeVisible();
    expect(within(authorization).getByText("28")).toBeVisible();
    await user.click(confirmation);
    expect(retryButton).toBeEnabled();
    await user.click(retryButton);

    const preflightCall = fetchMock.mock.calls.find(([input]) =>
      String(input).endsWith("/experiments/preflight"),
    );
    expect(JSON.parse(String(preflightCall?.[1]?.body))).toEqual({
      catalog_id: "experiment_edge_audit",
    });
    const retryCall = fetchMock.mock.calls.find(([input]) =>
      String(input).endsWith(`/${detail.id}/retry`),
    );
    expect(JSON.parse(String(retryCall?.[1]?.body))).toEqual({
      idempotency_key: "experiment-retry-key",
      confirm_live_cost: true,
      config_fingerprint: "a".repeat(64),
      authorization_fingerprint: "b".repeat(64),
      preflight_hash: "c".repeat(64),
    });
  });

  it("loads verified usage and records only for a successful experiment", async () => {
    const detail: OperationDetail = {
      ...operationDetail({ kind: "experiment" }),
      status: "succeeded",
      market: null,
      run_id: null,
      error_type: null,
      error_message: null,
    };
    const fetchMock = operationFetch(detail, {
      experimentSummary: experimentSummaryResponse(detail.id),
    });
    vi.stubGlobal("fetch", fetchMock);

    renderOperation(detail.id);
    const user = userEvent.setup();

    expect(await screen.findByRole("heading", { name: "Edge audit experiment" })).toBeVisible();
    expect(screen.getByRole("link", { name: "Experiment workbench" })).toHaveAttribute(
      "href",
      "/experiments",
    );
    expect(
      await screen.findByRole("heading", { name: "Verified experiment artifact" }),
    ).toBeVisible();
    expect(screen.getByText("Observed usage against authorization")).toBeVisible();
    const usage = screen
      .getByRole("heading", { name: "Observed usage against authorization" })
      .closest("section");
    expect(usage).not.toBeNull();
    expect(within(usage as HTMLElement).getByText("Gemini calls").parentElement)
      .toHaveTextContent("3 / 26 ceiling");
    expect(screen.getByRole("table", { name: "Experiment result records by market" }))
      .toHaveTextContent("KXRATE-26DEC-T4.5");
    await user.click(screen.getByText("Verified authorization identity"));
    expect(screen.getByText("e".repeat(64))).toBeVisible();
    expect(
      fetchMock.mock.calls.some(([input]) =>
        String(input).endsWith(`/experiments/${detail.id}/summary`),
      ),
    ).toBe(true);
  });

  it.each(["forecast", "replay"] as const)(
    "disables %s retry when the operation worker is blocked",
    async (kind: OperationKind) => {
      const detail = operationDetail({ kind });
      vi.stubGlobal(
        "fetch",
        operationFetch(detail, {
          readiness: readinessResponse({
            status: "blocked",
            checks: [
              {
                id: "operation_worker",
                label: "Operation worker",
                status: "blocked",
                detail: "No operation worker is available.",
                action: null,
              },
            ],
          }),
        }),
      );

      renderOperation(detail.id);

      const retryButton = await screen.findByRole("button", { name: "Retry operation" });
      expect(retryButton).toBeDisabled();
      expect(
        screen.getByText(/operation worker check is blocked/i),
      ).toBeVisible();
    },
  );

  it("requests active cancellation with protected pending and feedback states", async () => {
    const detail = activeOperationDetail();
    const cancellation = deferred<Response>();
    const fetchMock = operationFetch(detail, { cancelResponse: cancellation.promise });
    vi.stubGlobal("fetch", fetchMock);
    vi.stubGlobal("EventSource", QuietEventSource);

    renderOperation(detail.id);
    const user = userEvent.setup();
    const cancel = await screen.findByRole("button", { name: "Request cancellation" });
    await waitFor(() => expect(cancel).toBeEnabled());
    await user.click(cancel);

    const pending = screen.getByRole("button", { name: "Requesting cancellation" });
    expect(pending).toBeDisabled();
    const cancelCall = fetchMock.mock.calls.find(([input]) =>
      String(input).endsWith(`/${detail.id}/cancel`),
    );
    expect(cancelCall?.[1]?.method).toBe("POST");
    expect(new Headers(cancelCall?.[1]?.headers).get("X-CSRF-Token")).toBe("csrf-test");

    await act(async () => {
      cancellation.resolve(
        jsonResponse({ ...operationSummary(), status: "cancel_requested" }),
      );
    });

    expect(
      await screen.findByText("Cancellation requested. The worker will stop at a safe boundary."),
    ).toBeVisible();
    expect(screen.getByText("Cancellation is pending. The worker will stop at a safe boundary."))
      .toBeVisible();
    expect(screen.queryByRole("button", { name: "Request cancellation" }))
      .not.toBeInTheDocument();
  });

  it("keeps active cancellation available after a request error", async () => {
    const detail = activeOperationDetail();
    vi.stubGlobal("EventSource", QuietEventSource);
    vi.stubGlobal(
      "fetch",
      operationFetch(detail, {
        cancelResponse: Promise.resolve(
          new Response(JSON.stringify({ detail: "The operation cannot be cancelled now." }), {
            status: 409,
            headers: { "Content-Type": "application/json" },
          }),
        ),
      }),
    );

    renderOperation(detail.id);
    const user = userEvent.setup();
    const cancel = await screen.findByRole("button", { name: "Request cancellation" });
    await waitFor(() => expect(cancel).toBeEnabled());
    await user.click(cancel);

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "The operation cannot be cancelled now.",
    );
    expect(screen.getByRole("button", { name: "Request cancellation" })).toBeEnabled();
  });

  it("fails closed when a forecast has no stored cost confirmation", async () => {
    const base = operationDetail();
    const detail: OperationDetail = {
      ...base,
      request: { market: "KXTEST-YES", api_key: "<redacted>" },
    };
    vi.stubGlobal("fetch", operationFetch(detail));

    renderOperation(detail.id);

    const retryButton = await screen.findByRole("button", { name: "Retry operation" });
    expect(retryButton).toBeDisabled();
    expect(screen.queryByRole("checkbox")).not.toBeInTheDocument();
    expect(
      screen.getByText(
        /historical cost record is incomplete because its stored confirmation is missing/i,
      ),
    ).toBeVisible();
  });
});

function renderOperation(operationId: string) {
  return render(
    <RouterProvider>
      <OperationPage operationId={operationId} />
    </RouterProvider>,
  );
}

function operationFetch(
  detail: OperationDetail,
  actions: {
    readonly acknowledged?: OperationDetail;
    readonly cancelResponse?: Promise<Response>;
    readonly readiness?: ReadinessResponse;
    readonly experimentPreflight?: ExperimentPreflight;
    readonly experimentSummary?: ExperimentSummaryResponse;
    readonly replaySummary?: ReplaySummaryResponse;
    readonly retry?: OperationSummary;
  } = {},
) {
  return vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
    const url = String(input);
    if (url.endsWith("/system/readiness")) {
      return jsonResponse(actions.readiness ?? readinessResponse());
    }
    if (url.endsWith(`/${detail.id}/acknowledge`) && init?.method === "POST") {
      return jsonResponse(actions.acknowledged ?? detail);
    }
    if (url.endsWith(`/${detail.id}/retry`) && init?.method === "POST") {
      return jsonResponse({ operation: actions.retry ?? operationSummary() }, 202);
    }
    if (url.endsWith(`/${detail.id}/cancel`) && init?.method === "POST") {
      return actions.cancelResponse ?? jsonResponse(operationSummary({ status: "cancel_requested" }));
    }
    if (url.endsWith(`/replays/${detail.id}/summary`)) {
      return jsonResponse(actions.replaySummary ?? replaySummaryResponse(detail.id));
    }
    if (url.endsWith("/experiments/preflight") && init?.method === "POST") {
      return jsonResponse({
        preflight: actions.experimentPreflight ?? experimentPreflight(),
        preflight_hash: "c".repeat(64),
      });
    }
    if (url.endsWith(`/experiments/${detail.id}/summary`)) {
      return jsonResponse(
        actions.experimentSummary ?? experimentSummaryResponse(detail.id),
      );
    }
    if (url.endsWith(`/operations/${detail.id}`)) return jsonResponse(detail);
    return new Response(JSON.stringify({ detail: "unknown test request" }), {
      status: 404,
      headers: { "Content-Type": "application/json" },
    });
  });
}

function replaySummaryResponse(operationId: string): ReplaySummaryResponse {
  return {
    operation_id: operationId,
    summary_artifact_hash: "c".repeat(64),
    summary: {
      mode: "deterministic_pipeline_replay",
      dataset: {
        dataset_id: "synthetic-v1",
        content_hash: "b".repeat(64),
        source_path: "examples/backtests/synthetic.toml",
        name: "Synthetic replay",
        description: null,
        source: "Fixture",
        temporal_policy: "Snapshots precede resolution.",
        tags: ["synthetic"],
        record_files: ["examples/backtests/synthetic.jsonl"],
      },
      total_cases: 8,
      scored_cases: 6,
      mean_market_brier: 0.2,
      mean_raw_brier: 0.19,
      mean_final_brier: 0.18,
      mean_raw_brier_improvement: 0.01,
      mean_final_brier_improvement: 0.02,
      mean_market_log_loss: 0.6,
      mean_raw_log_loss: 0.58,
      mean_final_log_loss: 0.55,
      agent_scores: [
        {
          agent_id: "base-rate",
          phase: "blind",
          count: 6,
          mean_brier: 0.21,
          mean_log_loss: 0.63,
        },
      ],
      cases: [],
    },
  };
}

function experimentPreflight(): ExperimentPreflight {
  const experiment = {
    catalog_id: "experiment_edge_audit",
    source_path: "config/experiments/edge_audit.toml",
    experiment_id: "edge_audit_v1",
    config_fingerprint: "a".repeat(64),
    basket_size: 1,
    tickers: ["KXRATE-26DEC-T4.5"],
    min_valid_markets: 1,
    valid: true,
    validation_issues: [],
  } as const;
  return {
    experiment,
    markets: [
      {
        ticker: "KXRATE-26DEC-T4.5",
        label: "December policy rate",
        domain: "economics",
        series_ticker: "KXRATE",
      },
    ],
    availability_checked: true,
    market_availability: [
      { ticker: "KXRATE-26DEC-T4.5", available: true, blocker: null },
    ],
    verified_market_count: 1,
    ready: true,
    blockers: [],
    authorization_fingerprint: "b".repeat(64),
    provider: "vertex",
    model: "gemini-3.6-flash",
    thinking_level: "high",
    agent_count: 6,
    agent_roster_fingerprint: "d".repeat(64),
    gemini_calls_per_market: 26,
    gemini_call_ceiling: 26,
    gemini_provider_request_ceiling: 52,
    firecrawl_search_request_ceiling: 4,
    firecrawl_scrape_request_ceiling: 12,
    firecrawl_credit_ceiling: 28,
    confirmation_text:
      "This basket can make 26 Gemini generation calls and use at most 28 Firecrawl credits.",
  };
}

function experimentSummaryResponse(operationId: string): ExperimentSummaryResponse {
  const preflight = experimentPreflight();
  const basket = preflight.markets;
  return {
    operation_id: operationId,
    summary_artifact_hash: "e".repeat(64),
    summary: {
      schema_version: "oracle.edge_audit.summary.v1",
      catalog_id: preflight.experiment.catalog_id,
      config_fingerprint: "a".repeat(64),
      model: "gemini-3.6-flash",
      thinking_level: "high",
      authorized_preflight: preflight,
      basket,
      records: [
        {
          experiment_id: "edge_audit_v1",
          requested_ticker: "KXRATE-26DEC-T4.5",
          market_ticker: "KXRATE-26DEC-T4.5",
          run_id: "run-experiment-one",
          label: "December policy rate",
          domain: "economics",
          created_at: "2026-07-31T04:00:00Z",
          raw_probability: 0.57,
          final_probability: 0.54,
          market_probability: 0.51,
          production_action: "NO EDGE",
          primary_rejection_reason: "UNCERTAINTY_BLOCKED",
          shadow_policies: [],
          trade_candidate: null,
        },
      ],
      failures: [],
      summary: {
        experiment_id: "edge_audit_v1",
        output_path: null,
        valid_records: 1,
        failures: [],
        rejection_reason_counts: { UNCERTAINTY_BLOCKED: 1 },
        production_action_counts: { "NO EDGE": 1 },
        shadow_action_counts: {},
        trade_candidate_count: 0,
        trade_candidate_action_counts: {},
        cohort_complete: true,
      },
      observed_usage: {
        complete: true,
        gemini_calls: 3,
        gemini_provider_requests: 3,
        firecrawl_search_requests: 1,
        firecrawl_scrape_requests: 2,
        firecrawl_reported_or_estimated_credits: 5,
      },
    },
  };
}

function activeOperationDetail(): OperationDetail {
  const detail = operationDetail();
  return {
    ...detail,
    status: "running",
    completed_at: null,
    error_type: null,
    error_message: null,
  };
}

function operationDetail(
  overrides: Partial<OperationDetail["lineage"]> & { readonly kind?: OperationDetail["kind"] } = {},
): OperationDetail {
  const { kind = "forecast", ...lineage } = overrides;
  return {
    ...operationSummary({ kind }),
    error_type: "ProviderFailure",
    error_message: "Gemini provider stopped before completion.",
    request:
      kind === "forecast"
        ? {
            market: "KXTEST-YES",
            api_key: "<redacted>",
            live_cost_confirmation: CONFIRMATION,
          }
        : kind === "experiment"
          ? {
              catalog_id: "experiment_edge_audit",
              config_fingerprint: "a".repeat(64),
              authorization_fingerprint: "b".repeat(64),
              preflight_hash: "0".repeat(64),
              live_cost_confirmation: "Historical experiment authorization.",
            }
          : { replay_manifest: "fixtures/replay.jsonl" },
    result: { run_id: "run-result" },
    events: [
      {
        sequence: 2,
        operation_id: "operation-terminal",
        kind: "operation.stage",
        status: null,
        stage: "research",
        stage_status: "completed",
        payload: { document_count: 2 },
        message: "completed",
        created_at: "2026-07-30T20:02:00Z",
      },
      {
        sequence: 1,
        operation_id: "operation-terminal",
        kind: "operation.status",
        status: "queued",
        stage: null,
        stage_status: null,
        payload: {},
        message: "queued",
        created_at: "2026-07-30T20:00:00Z",
      },
    ],
    acknowledgement: { acknowledged: false, acknowledged_at: null },
    lineage: {
      root_operation_id: "operation-terminal",
      retry_of_operation_id: null,
      retried_by_operation_id: null,
      attempt: 1,
      ...lineage,
    },
  };
}

function operationSummary(overrides: Partial<OperationSummary> = {}): OperationSummary {
  return {
    id: "operation-terminal",
    kind: "forecast",
    status: "failed",
    current_stage: "research",
    run_id: "run-result",
    market: "KXTEST-YES",
    created_at: "2026-07-30T20:00:00Z",
    started_at: "2026-07-30T20:00:01Z",
    completed_at: "2026-07-30T20:05:00Z",
    error_type: null,
    error_message: null,
    acknowledged_at: null,
    retry_of_operation_id: null,
    ...overrides,
  };
}

function jsonResponse(payload: object, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function readinessResponse(
  overrides: Partial<ReadinessResponse> = {},
): ReadinessResponse {
  return {
    status: "degraded",
    version: "test",
    checked_at: "2026-07-30T20:00:00Z",
    checks: [],
    csrf_token: "csrf-test",
    ...overrides,
  };
}

function deferred<T>() {
  let resolvePromise: (value: T) => void = () => undefined;
  const promise = new Promise<T>((resolve) => {
    resolvePromise = resolve;
  });
  return { promise, resolve: resolvePromise };
}

class QuietEventSource {
  onopen: (() => void) | null = null;
  onmessage: ((event: MessageEvent<string>) => void) | null = null;
  onerror: (() => void) | null = null;

  close() {}
}
