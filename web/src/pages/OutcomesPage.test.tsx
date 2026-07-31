import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { OutcomeObservation, OperationSummary, ReadinessResponse } from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { OutcomesPage } from "./OutcomesPage";

const ARTIFACT_HASH = "a".repeat(64);

afterEach(() => {
  window.history.replaceState(null, "", "/");
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("OutcomesPage", () => {
  it("shows immutable outcomes and starts a bounded sync despite paid-provider blockers", async () => {
    vi.spyOn(window, "scrollTo").mockImplementation(() => undefined);
    const latest = observation();
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/system/readiness")) {
        return jsonResponse(
          readinessResponse({
            status: "blocked",
            checks: [
              blockedCheck("credentials", "Google credentials are missing."),
              blockedCheck("firecrawl", "Firecrawl is not configured."),
            ],
          }),
        );
      }
      if (url.includes("/outcomes/status?")) {
        return jsonResponse({
          markets: [
            {
              market_ticker: "KXTRUTH-YES",
              accepted: {
                market_ticker: "KXTRUTH-YES",
                outcome: true,
                resolved_at: "2026-07-30T18:00:00Z",
                accepted_at: "2026-07-30T20:00:00Z",
                accepted_observation_id: latest.id,
              },
              latest_observation: latest,
              observation_count: 2,
            },
          ],
          limit: 20,
          offset: 0,
        });
      }
      if (url.includes("/outcomes/history?")) {
        return jsonResponse({
          observations: [latest],
          market_ticker: null,
          operation_id: null,
          limit: 20,
          offset: 0,
        });
      }
      if (url.endsWith("/outcomes/sync") && init?.method === "POST") {
        return jsonResponse({ operation: operationSummary() }, 202);
      }
      return jsonResponse({ detail: "unknown test request" }, 404);
    });
    vi.stubGlobal("fetch", fetchMock);
    window.history.replaceState(null, "", "/outcomes");
    render(
      <RouterProvider>
        <OutcomesPage />
      </RouterProvider>,
    );
    const user = userEvent.setup();

    const outcomeSections = screen.getByRole("navigation", { name: "Outcome sections" });
    expect(within(outcomeSections).getByRole("link", { name: "Outcome register" })).toHaveAttribute(
      "aria-current",
      "page",
    );
    expect(within(outcomeSections).getByRole("link", { name: "Evaluation debt" })).toBeVisible();

    expect(await screen.findByRole("link", { name: "KXTRUTH-YES" })).toHaveAttribute(
      "href",
      "/markets/KXTRUTH-YES",
    );
    expect(screen.getByText("YES")).toBeVisible();
    expect(screen.getAllByText(ARTIFACT_HASH)).toHaveLength(2);
    expect(document.querySelectorAll("pre")).toHaveLength(0);

    const start = screen.getByRole("button", { name: "Start outcome sync" });
    await waitFor(() => expect(start).toBeEnabled());
    await user.click(start);

    expect(
      await screen.findByRole("link", { name: /Open operation outcome-oper/i }),
    ).toHaveAttribute("href", "/operations/outcome-operation");
    const syncCall = fetchMock.mock.calls.find(([input]) =>
      String(input).endsWith("/outcomes/sync"),
    );
    expect(JSON.parse(String(syncCall?.[1]?.body))).toEqual({
      idempotency_key: expect.stringMatching(/^oracle-[0-9a-f]{64}$/),
      limit: 100,
    });
    expect(new Headers(syncCall?.[1]?.headers).get("X-CSRF-Token")).toBe("csrf-outcomes");

    await user.click(screen.getByRole("button", { name: "Filter observation history" }));
    await waitFor(() =>
      expect(
        fetchMock.mock.calls.some(([input]) =>
          String(input).includes("market_ticker=KXTRUTH-YES"),
        ),
      ).toBe(true),
    );
  });

  it("blocks sync only when the operation worker is blocked", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(async (input) => {
        const url = String(input);
        if (url.endsWith("/system/readiness")) {
          return jsonResponse(
            readinessResponse({
              status: "blocked",
              checks: [blockedCheck("operation_worker", "The worker did not start.")],
            }),
          );
        }
        if (url.includes("/outcomes/status?")) {
          return jsonResponse({ markets: [], limit: 20, offset: 0 });
        }
        if (url.includes("/outcomes/history?")) {
          return jsonResponse({
            observations: [],
            market_ticker: null,
            operation_id: null,
            limit: 20,
            offset: 0,
          });
        }
        return jsonResponse({ detail: "unknown test request" }, 404);
      }),
    );

    render(
      <RouterProvider>
        <OutcomesPage />
      </RouterProvider>,
    );

    const start = await screen.findByRole("button", { name: "Start outcome sync" });
    expect(start).toBeDisabled();
    expect(screen.getByText(/operation worker is blocked/i)).toBeVisible();
  });

  it("keeps previous-page recovery visible for empty outcome offsets", async () => {
    vi.spyOn(window, "scrollTo").mockImplementation(() => undefined);
    window.history.replaceState(
      null,
      "",
      "/outcomes?status_offset=20&history_offset=20",
    );
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(async (input) => {
        const url = String(input);
        if (url.endsWith("/system/readiness")) {
          return jsonResponse(readinessResponse());
        }
        if (url.includes("/outcomes/status?")) {
          return jsonResponse({ markets: [], limit: 20, offset: 20 });
        }
        if (url.includes("/outcomes/history?")) {
          return jsonResponse({
            observations: [],
            market_ticker: null,
            operation_id: null,
            limit: 20,
            offset: 20,
          });
        }
        return jsonResponse({ detail: "unknown test request" }, 404);
      }),
    );

    render(
      <RouterProvider>
        <OutcomesPage />
      </RouterProvider>,
    );

    expect(
      await screen.findByRole("heading", { name: "This outcome status page is empty" }),
    ).toBeVisible();
    expect(
      screen.getByRole("heading", { name: "This observation history page is empty" }),
    ).toBeVisible();
    const statusPages = screen.getByRole("navigation", { name: "Outcome status pages" });
    const historyPages = screen.getByRole("navigation", { name: "Outcome history pages" });
    expect(within(statusPages).getByRole("button", { name: "Previous" })).toBeEnabled();
    expect(within(historyPages).getByRole("button", { name: "Previous" })).toBeEnabled();
    expect(within(statusPages).getByText("No records on this page")).toBeVisible();
    expect(within(historyPages).getByText("No records on this page")).toBeVisible();
  });
});

function observation(overrides: Partial<OutcomeObservation> = {}): OutcomeObservation {
  return {
    id: "observation-accepted",
    operation_id: "outcome-operation",
    market_ticker: "KXTRUTH-YES",
    payload_ticker: "KXTRUTH-YES",
    provider: "kalshi",
    endpoint_tier: "historical",
    attempted_at: "2026-07-30T19:59:00Z",
    fetched_at: "2026-07-30T19:59:01Z",
    http_status: 200,
    fetch_status: "fetched",
    provider_status: "finalized",
    observed_outcome: true,
    provider_resolved_at: "2026-07-30T18:00:00Z",
    payload_artifact_hash: ARTIFACT_HASH,
    disposition: "accepted",
    issue: null,
    ...overrides,
  };
}

function operationSummary(): OperationSummary {
  return {
    id: "outcome-operation",
    kind: "outcome_sync",
    status: "queued",
    current_stage: null,
    run_id: null,
    market: null,
    created_at: "2026-07-30T20:00:00Z",
    started_at: null,
    completed_at: null,
    error_type: null,
    error_message: null,
    acknowledged_at: null,
    retry_of_operation_id: null,
  };
}

function readinessResponse(overrides: Partial<ReadinessResponse> = {}): ReadinessResponse {
  return {
    status: "degraded",
    version: "test",
    checked_at: "2026-07-30T20:00:00Z",
    checks: [],
    csrf_token: "csrf-outcomes",
    runtime: null,
    ...overrides,
  };
}

function blockedCheck(id: string, detail: string): ReadinessResponse["checks"][number] {
  return { id, label: id, status: "blocked", detail, action: null };
}

function jsonResponse(payload: object, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}
