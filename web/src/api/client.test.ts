import { afterEach, describe, expect, it, vi } from "vitest";

import { ApiError, cancelOperation, getRuns, parseMarket } from "./client";

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("API client", () => {
  it("encodes market validation input", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify({ status: "ok", ticker: "KXTEST-YES", source: "url" }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    vi.stubGlobal("fetch", fetchMock);

    await parseMarket("https://kalshi.com/markets/test?ref=local");

    const [url] = fetchMock.mock.calls[0] ?? [];
    expect(url).toBe(
      "/api/v1/markets/parse?value=https%3A%2F%2Fkalshi.com%2Fmarkets%2Ftest%3Fref%3Dlocal",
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
