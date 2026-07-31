import { afterEach, describe, expect, it, vi } from "vitest";

import {
  acknowledgeOperation,
  ApiError,
  cancelOperation,
  createVerifiedBackup,
  getEvaluationCohorts,
  getEvaluationDebt,
  getExperimentCatalog,
  getExperimentSummary,
  getMarketRuns,
  getProviderAttempts,
  getOperations,
  getOutcomeHistory,
  getOutcomeStatuses,
  getReplayCatalog,
  getReplaySummary,
  getRuns,
  preflightReplay,
  preflightExperiment,
  preflightForecast,
  retryOperation,
  startForecast,
  startOutcomeSync,
  startExperiment,
  startReplay,
} from "./client";

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("API client", () => {
  it("sends market preflight through the protected JSON endpoint", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify({ market_ticker: "KXTEST-YES" }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await preflightForecast(
      { market: "https://kalshi.com/markets/test?ref=local" },
      "preflight-token",
    );

    const [url, request] = fetchMock.mock.calls[0] ?? [];
    expect(url).toBe("/api/v1/forecasts/preflight");
    expect(request?.method).toBe("POST");
    expect(JSON.parse(String(request?.body))).toEqual({
      market: "https://kalshi.com/markets/test?ref=local",
    });
    expect(new Headers(request?.headers).get("X-CSRF-Token")).toBe(
      "preflight-token",
    );
  });

  it("sends the complete forecast authorization contract", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify({ operation: { id: "forecast-operation" } }), {
        status: 202,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await startForecast(
      {
        market: "https://kalshi.com/markets/test",
        config_fingerprint: "a".repeat(64),
        authorization_fingerprint: "b".repeat(64),
        preflight_hash: "c".repeat(64),
        idempotency_key: "forecast-start-key",
        confirm_live_cost: true,
      },
      "forecast-token",
    );

    const [url, request] = fetchMock.mock.calls[0] ?? [];
    expect(url).toBe("/api/v1/forecasts");
    expect(request?.method).toBe("POST");
    expect(JSON.parse(String(request?.body))).toEqual({
      market: "https://kalshi.com/markets/test",
      config_fingerprint: "a".repeat(64),
      authorization_fingerprint: "b".repeat(64),
      preflight_hash: "c".repeat(64),
      idempotency_key: "forecast-start-key",
      confirm_live_cost: true,
    });
    expect(new Headers(request?.headers).get("X-CSRF-Token")).toBe("forecast-token");
  });

  it("encodes ledger filters in the request URL", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify({ runs: [], total: 0, limit: 25, offset: 0 }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await getRuns({ query: "inflation > 3%", view: "attention", limit: 25, offset: 0 });

    expect(fetchMock).toHaveBeenCalledOnce();
    const [url] = fetchMock.mock.calls[0] ?? [];
    expect(url).toBe(
      "/api/v1/runs?query=inflation+%3E+3%25&view=attention&limit=25&offset=0",
    );
  });

  it("requests an exact market cohort page", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(
        JSON.stringify({
          market_ticker: "KX RATE/YES",
          runs: [],
          total: 0,
          limit: 25,
          offset: 50,
        }),
        {
          status: 200,
          headers: { "Content-Type": "application/json" },
        },
      ),
    );
    vi.stubGlobal("fetch", fetchMock);

    await getMarketRuns("KX RATE/YES", { limit: 25, offset: 50 });

    expect(fetchMock.mock.calls[0]?.[0]).toBe(
      "/api/v1/markets/KX%20RATE%2FYES/runs?limit=25&offset=50",
    );
  });

  it("requests an exact operation history page", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(
        JSON.stringify({
          operations: [],
          total: 0,
          limit: 25,
          offset: 50,
          snapshot_at: "2026-07-31T05:00:00Z",
        }),
        {
          status: 200,
          headers: { "Content-Type": "application/json" },
        },
      ),
    );
    vi.stubGlobal("fetch", fetchMock);

    await getOperations({
      kind: "outcome_sync",
      status: "interrupted",
      limit: 25,
      offset: 50,
      snapshotAt: "2026-07-31T05:00:00Z",
    });

    expect(fetchMock).toHaveBeenCalledOnce();
    expect(fetchMock.mock.calls[0]?.[0]).toBe(
      "/api/v1/operations?limit=25&offset=50&kind=outcome_sync&status=interrupted" +
        "&snapshot_at=2026-07-31T05%3A00%3A00Z",
    );
  });

  it("sends the CSRF token on cancellation", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify({ id: "op-1", status: "cancel_requested" }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await cancelOperation("op-1", "token-123");

    const [, request] = fetchMock.mock.calls[0] ?? [];
    expect(request?.method).toBe("POST");
    expect(new Headers(request?.headers).get("X-CSRF-Token")).toBe("token-123");
  });

  it("encodes provider receipt filters and protects backup creation", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async () =>
      new Response(JSON.stringify({}), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await getProviderAttempts({
      provider: "firecrawl",
      terminalStatus: "open",
      usageStatus: "incomplete",
      breachStatus: "possible",
      limit: 25,
      offset: 50,
      snapshotAt: "2026-07-31T05:00:00Z",
    });
    await createVerifiedBackup("custody-token");

    expect(fetchMock.mock.calls[0]?.[0]).toBe(
      "/api/v1/providers/attempts?limit=25&offset=50&provider=firecrawl" +
        "&terminal_status=open&usage_status=incomplete&breach_status=possible" +
        "&snapshot_at=2026-07-31T05%3A00%3A00Z",
    );
    const [backupUrl, backupRequest] = fetchMock.mock.calls[1] ?? [];
    expect(backupUrl).toBe("/api/v1/system/backups");
    expect(backupRequest?.method).toBe("POST");
    expect(JSON.parse(String(backupRequest?.body))).toEqual({});
    expect(new Headers(backupRequest?.headers).get("Content-Type")).toBe(
      "application/json",
    );
    expect(new Headers(backupRequest?.headers).get("X-CSRF-Token")).toBe(
      "custody-token",
    );
  });

  it("uses protected operation acknowledgement and retry endpoints", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async () =>
      new Response(JSON.stringify({ operation: { id: "retry-1" } }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await acknowledgeOperation("operation/one", "action-token");
    await retryOperation(
      "operation/one",
      { idempotency_key: "fresh-retry-key", confirm_live_cost: false },
      "action-token",
    );

    const [acknowledgeUrl, acknowledgeRequest] = fetchMock.mock.calls[0] ?? [];
    expect(acknowledgeUrl).toBe("/api/v1/operations/operation%2Fone/acknowledge");
    expect(acknowledgeRequest?.method).toBe("POST");
    expect(new Headers(acknowledgeRequest?.headers).get("X-CSRF-Token")).toBe("action-token");

    const [retryUrl, retryRequest] = fetchMock.mock.calls[1] ?? [];
    expect(retryUrl).toBe("/api/v1/operations/operation%2Fone/retry");
    expect(retryRequest?.method).toBe("POST");
    expect(JSON.parse(String(retryRequest?.body))).toEqual({
      idempotency_key: "fresh-retry-key",
      confirm_live_cost: false,
    });
    expect(new Headers(retryRequest?.headers).get("X-CSRF-Token")).toBe("action-token");
  });

  it("uses exact outcome query and protected sync contracts", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async () =>
      new Response(JSON.stringify({}), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await getOutcomeStatuses({ limit: 20, offset: 40 });
    await getOutcomeHistory({
      marketTicker: "KX RATE/YES",
      operationId: "operation/one",
      limit: 15,
      offset: 30,
    });
    await startOutcomeSync(
      { idempotency_key: "outcome-sync-key", limit: 75 },
      "outcome-token",
    );

    expect(fetchMock.mock.calls[0]?.[0]).toBe(
      "/api/v1/outcomes/status?limit=20&offset=40",
    );
    expect(fetchMock.mock.calls[1]?.[0]).toBe(
      "/api/v1/outcomes/history?limit=15&offset=30" +
        "&market_ticker=KX+RATE%2FYES&operation_id=operation%2Fone",
    );
    const [syncUrl, syncRequest] = fetchMock.mock.calls[2] ?? [];
    expect(syncUrl).toBe("/api/v1/outcomes/sync");
    expect(JSON.parse(String(syncRequest?.body))).toEqual({
      idempotency_key: "outcome-sync-key",
      limit: 75,
    });
    expect(new Headers(syncRequest?.headers).get("X-CSRF-Token")).toBe("outcome-token");
  });

  it("uses bounded replay preflight, launch, and verified summary endpoints", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async () =>
      new Response(JSON.stringify({}), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await getReplayCatalog();
    await preflightReplay({ catalog_id: "examples:rates/2026" }, "replay-token");
    await startReplay(
      {
        catalog_id: "examples:rates/2026",
        content_hash: "a".repeat(64),
        idempotency_key: "replay-start-key",
      },
      "replay-token",
    );
    await getReplaySummary("operation/one");

    expect(fetchMock.mock.calls[0]?.[0]).toBe("/api/v1/replays/catalog");
    const [preflightUrl, preflightRequest] = fetchMock.mock.calls[1] ?? [];
    expect(preflightUrl).toBe("/api/v1/replays/preflight");
    expect(JSON.parse(String(preflightRequest?.body))).toEqual({
      catalog_id: "examples:rates/2026",
    });
    expect(new Headers(preflightRequest?.headers).get("X-CSRF-Token")).toBe("replay-token");
    const [startUrl, startRequest] = fetchMock.mock.calls[2] ?? [];
    expect(startUrl).toBe("/api/v1/replays");
    expect(JSON.parse(String(startRequest?.body))).toEqual({
      catalog_id: "examples:rates/2026",
      content_hash: "a".repeat(64),
      idempotency_key: "replay-start-key",
    });
    expect(new Headers(startRequest?.headers).get("X-CSRF-Token")).toBe("replay-token");
    expect(fetchMock.mock.calls[3]?.[0]).toBe(
      "/api/v1/replays/operation%2Fone/summary",
    );
  });

  it("encodes every evaluation cohort filter without changing enum values", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify({ summaries: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await getEvaluationCohorts({
      cohortId: "a".repeat(64),
      targetKind: "agent",
      agentId: "rates/researcher",
      phase: "blind_revision",
      domain: "macro policy",
      limit: 25,
      offset: 50,
    });

    expect(fetchMock.mock.calls[0]?.[0]).toBe(
      "/api/v1/evaluations/cohorts?limit=25&offset=50" +
        `&cohort_id=${"a".repeat(64)}&target_kind=agent&agent_id=rates%2Fresearcher` +
        "&phase=blind_revision&domain=macro+policy",
    );
  });

  it("encodes repeated evaluation debt states and exact repair filters", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify({ runs: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await getEvaluationDebt({
      statuses: ["debt", "blocked"],
      market: "KX RATE/YES",
      retryable: false,
    });

    expect(fetchMock.mock.calls[0]?.[0]).toBe(
      "/api/v1/evaluations/debt?limit=500&offset=0&status=debt&status=blocked" +
        "&market=KX+RATE%2FYES&retryable=false",
    );
  });

  it("binds experiment launch and summary retrieval to server fingerprints", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async () =>
      new Response(JSON.stringify({}), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await getExperimentCatalog();
    await preflightExperiment({ catalog_id: "experiment:edge" }, "experiment-token");
    await startExperiment(
      {
        catalog_id: "experiment:edge",
        config_fingerprint: "a".repeat(64),
        authorization_fingerprint: "b".repeat(64),
        preflight_hash: "c".repeat(64),
        idempotency_key: "experiment-start-key",
        confirm_live_cost: true,
      },
      "experiment-token",
    );
    await getExperimentSummary("operation/edge");

    expect(fetchMock.mock.calls[0]?.[0]).toBe("/api/v1/experiments/catalog");
    const [preflightUrl, preflightRequest] = fetchMock.mock.calls[1] ?? [];
    expect(preflightUrl).toBe("/api/v1/experiments/preflight");
    expect(JSON.parse(String(preflightRequest?.body))).toEqual({
      catalog_id: "experiment:edge",
    });
    expect(new Headers(preflightRequest?.headers).get("X-CSRF-Token")).toBe(
      "experiment-token",
    );
    const [startUrl, startRequest] = fetchMock.mock.calls[2] ?? [];
    expect(startUrl).toBe("/api/v1/experiments");
    expect(JSON.parse(String(startRequest?.body))).toEqual({
      catalog_id: "experiment:edge",
      config_fingerprint: "a".repeat(64),
      authorization_fingerprint: "b".repeat(64),
      preflight_hash: "c".repeat(64),
      idempotency_key: "experiment-start-key",
      confirm_live_cost: true,
    });
    expect(new Headers(startRequest?.headers).get("X-CSRF-Token")).toBe(
      "experiment-token",
    );
    expect(fetchMock.mock.calls[3]?.[0]).toBe(
      "/api/v1/experiments/operation%2Fedge/summary",
    );
  });

  it("surfaces precise API detail", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockResolvedValue(
        new Response(JSON.stringify({ detail: "General search is not configured." }), {
          status: 503,
          headers: { "Content-Type": "application/json" },
        }),
      ),
    );

    await expect(getRuns({ query: "", view: "all", limit: 25, offset: 0 })).rejects.toEqual(
      new ApiError("General search is not configured.", 503),
    );
  });
});
