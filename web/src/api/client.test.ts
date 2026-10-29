import { afterEach, describe, expect, it, vi } from "vitest";

import {
  ApiError,
  createVerifiedBackup,
  getMarketRuns,
  getProviderAttempts,
} from "./client";

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("API client", () => {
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

    await expect(getMarketRuns("KXTEST-YES", { limit: 25, offset: 0 })).rejects.toEqual(
      new ApiError("General search is not configured.", 503),
    );
  });
});
