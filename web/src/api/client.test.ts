import { afterEach, describe, expect, it, vi } from "vitest";

import {
  acknowledgeOperation,
  ApiError,
  cancelOperation,
  getRuns,
  preflightForecast,
  retryOperation,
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
