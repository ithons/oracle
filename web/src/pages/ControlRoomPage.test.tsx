import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { ForecastPreflightResponse } from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { ControlRoomPage } from "./ControlRoomPage";

const CONFIRMATION =
  "Authorize this request and credit envelope: up to 26 Gemini logical calls, 28 provider HTTP attempts, and 14 Firecrawl credits.";

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("ControlRoomPage", () => {
  it("shows the complete preflight and submits its exact authorization", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/system/readiness")) {
        return jsonResponse(readinessResponse("degraded"));
      }
      if (url.includes("/operations?")) {
        return jsonResponse({ operations: [] });
      }
      if (url.endsWith("/forecasts/preflight") && init?.method === "POST") {
        return jsonResponse(preflightResponse());
      }
      if (url.endsWith("/forecasts") && init?.method === "POST") {
        return jsonResponse({
          operation: {
            id: "op-test",
            kind: "forecast",
            status: "queued",
            current_stage: null,
            run_id: null,
            market: "KXTEST-26DEC31-T1",
            created_at: "2026-07-30T20:00:00Z",
            started_at: null,
            completed_at: null,
            error_type: null,
            error_message: null,
          },
        });
      }
      return new Response(null, { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);
    render(
      <RouterProvider>
        <ControlRoomPage />
      </RouterProvider>,
    );
    const user = userEvent.setup();
    const start = await screen.findByRole("button", { name: "Start forecast" });
    const preflightButton = screen.getByRole("button", { name: "Run preflight" });
    const pendingConfirmation = screen.getByRole("checkbox", {
      name: "Run preflight to reveal the request and credit envelope.",
    });
    expect(start).toBeDisabled();
    expect(pendingConfirmation).toBeDisabled();

    await user.type(screen.getByLabelText("Kalshi ticker or URL"), "kx-test-url");
    await waitFor(() => expect(preflightButton).toBeEnabled());
    await user.click(preflightButton);

    expect(
      await screen.findByRole("heading", { name: "Official condition market" }),
    ).toBeVisible();
    expect(screen.getAllByText("KXTEST-26DEC31-T1")).toHaveLength(2);
    expect(
      screen.getByText("Will the official condition be met by December 31, 2026?"),
    ).toBeVisible();
    expect(screen.getByText("Resolves Yes only if the official condition is met.")).toBeVisible();
    expect(screen.getByText("Official publication")).toBeVisible();
    expect(screen.getByText("The source may revise preliminary values.")).toBeVisible();
    expect(screen.getByText("Gemini 3.8 Flash")).toBeVisible();
    expect(screen.getByText("High thinking")).toBeVisible();
    const envelope = screen.getByRole("heading", { name: "Execution envelope" }).parentElement;
    expect(envelope).not.toBeNull();
    expect(within(envelope as HTMLElement).getByText("Agents").parentElement).toHaveTextContent("2");
    expect(within(envelope as HTMLElement).getByText("Gemini logical calls").parentElement)
      .toHaveTextContent("26");
    expect(within(envelope as HTMLElement).getByText("Provider HTTP attempts").parentElement)
      .toHaveTextContent("28");
    expect(within(envelope as HTMLElement).getByText("Config fingerprint").parentElement)
      .toHaveTextContent("a".repeat(64));
    expect(within(envelope as HTMLElement).getByText("Agent roster fingerprint").parentElement)
      .toHaveTextContent("d".repeat(64));
    expect(within(envelope as HTMLElement).getByText("Authorization fingerprint").parentElement)
      .toHaveTextContent("b".repeat(64));
    expect(within(envelope as HTMLElement).getByText("Preflight hash").parentElement)
      .toHaveTextContent("c".repeat(64));
    expect(screen.getByText("4 requests")).toBeVisible();
    expect(screen.getByText("6 requests")).toBeVisible();
    expect(screen.getByText("14 credits")).toBeVisible();

    const costConfirmation = screen.getByRole("checkbox", { name: CONFIRMATION });
    expect(costConfirmation).toBeEnabled();
    await user.click(costConfirmation);
    expect(start).toBeEnabled();
    await user.click(start);

    await waitFor(() => {
      const preflightCall = fetchMock.mock.calls.find(([url]) =>
        String(url).endsWith("/forecasts/preflight"),
      );
      expect(preflightCall).toBeDefined();
      const [, preflightRequest] = preflightCall ?? [];
      expect(JSON.parse(String(preflightRequest?.body))).toEqual({ market: "kx-test-url" });
      expect(new Headers(preflightRequest?.headers).get("X-CSRF-Token")).toBe("csrf-test");

      const startCall = fetchMock.mock.calls.find(([url]) => String(url).endsWith("/forecasts"));
      expect(startCall).toBeDefined();
      const [, startRequest] = startCall ?? [];
      const body: unknown = JSON.parse(String(startRequest?.body));
      expect(body).toEqual({
        market: "kx-test-url",
        config_fingerprint: "a".repeat(64),
        authorization_fingerprint: "b".repeat(64),
        preflight_hash: "c".repeat(64),
        idempotency_key: expect.stringMatching(/^oracle-[0-9a-f]{64}$/),
        confirm_live_cost: true,
      });
      expect(new Headers(startRequest?.headers).get("X-CSRF-Token")).toBe("csrf-test");
    });
    expect(fetchMock.mock.calls.some(([url]) => String(url).includes("/markets/parse"))).toBe(false);
  });

  it("resends the exact forecast request after an ambiguous failure", async () => {
    let startAttempt = 0;
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/system/readiness")) {
        return jsonResponse(readinessResponse("degraded"));
      }
      if (url.includes("/operations?")) {
        return jsonResponse({ operations: [] });
      }
      if (url.endsWith("/forecasts/preflight") && init?.method === "POST") {
        return jsonResponse(preflightResponse());
      }
      if (url.endsWith("/forecasts") && init?.method === "POST") {
        startAttempt += 1;
        return startAttempt === 1
          ? new Response(JSON.stringify({ detail: "The gateway response was lost." }), {
              status: 503,
              headers: { "Content-Type": "application/json" },
            })
          : jsonResponse({ operation: { run_id: null } });
      }
      return new Response(null, { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);
    render(
      <RouterProvider>
        <ControlRoomPage />
      </RouterProvider>,
    );
    const user = userEvent.setup();
    await user.type(screen.getByLabelText("Kalshi ticker or URL"), "kx-test-url");
    const preflightButton = await screen.findByRole("button", { name: "Run preflight" });
    await waitFor(() => expect(preflightButton).toBeEnabled());
    await user.click(preflightButton);
    await user.click(await screen.findByRole("checkbox", { name: CONFIRMATION }));
    const start = screen.getByRole("button", { name: "Start forecast" });
    await user.click(start);
    expect(await screen.findByRole("alert")).toHaveTextContent("gateway response was lost");
    await user.click(start);

    await waitFor(() => {
      const startCalls = fetchMock.mock.calls.filter(([input]) =>
        String(input).endsWith("/forecasts"),
      );
      expect(startCalls).toHaveLength(2);
      expect(startCalls[0]?.[1]?.body).toBe(startCalls[1]?.[1]?.body);
      expect(JSON.parse(String(startCalls[0]?.[1]?.body)).idempotency_key).toMatch(
        /^oracle-[0-9a-f]{64}$/,
      );
    });
  });

  it("shows preflight blockers and keeps live controls disabled", async () => {
    vi.stubGlobal("EventSource", QuietEventSource);
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
        const url = String(input);
        if (url.endsWith("/system/readiness")) {
          return jsonResponse(readinessResponse("blocked"));
        }
        if (url.includes("/operations?")) {
          return jsonResponse({
            operations: [
              {
                id: "op-active",
                kind: "forecast",
                status: "running",
                current_stage: "research",
                run_id: null,
                market: "KXTEST-YES",
                created_at: "2026-07-30T20:00:00Z",
                started_at: "2026-07-30T20:00:01Z",
                completed_at: null,
                error_type: null,
                error_message: null,
              },
            ],
          });
        }
        if (url.endsWith("/forecasts/preflight") && init?.method === "POST") {
          return jsonResponse(
            preflightResponse({
              ready: false,
              blockers: ["Vertex AI project is not configured."],
            }),
          );
        }
        return new Response(null, { status: 404 });
      }),
    );

    render(
      <RouterProvider>
        <ControlRoomPage />
      </RouterProvider>,
    );
    const user = userEvent.setup();
    await user.type(screen.getByLabelText("Kalshi ticker or URL"), "KXTEST-26DEC31-T1");
    const preflightButton = await screen.findByRole("button", { name: "Run preflight" });
    await waitFor(() => expect(preflightButton).toBeEnabled());
    await user.click(preflightButton);

    expect(await screen.findByText("Vertex AI project is not configured.")).toBeVisible();
    expect(screen.getByRole("checkbox", { name: CONFIRMATION })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Start forecast" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Request cancel" })).toBeEnabled();
  });

  it("ignores a stale preflight response after the market changes", async () => {
    const first = deferred<Response>();
    const second = deferred<Response>();
    const fetchMock = vi.fn<typeof fetch>().mockImplementation((input, init) => {
      const url = String(input);
      if (url.endsWith("/system/readiness")) {
        return Promise.resolve(jsonResponse(readinessResponse("degraded")));
      }
      if (url.includes("/operations?")) {
        return Promise.resolve(jsonResponse({ operations: [] }));
      }
      if (url.endsWith("/forecasts/preflight") && init?.method === "POST") {
        const body = JSON.parse(String(init.body)) as { readonly market: string };
        return body.market === "KXFIRST" ? first.promise : second.promise;
      }
      return Promise.resolve(new Response(null, { status: 404 }));
    });
    vi.stubGlobal("fetch", fetchMock);

    render(
      <RouterProvider>
        <ControlRoomPage />
      </RouterProvider>,
    );
    const user = userEvent.setup();
    const input = screen.getByLabelText("Kalshi ticker or URL");
    const preflightButton = screen.getByRole("button", { name: "Run preflight" });
    await waitFor(() => expect(preflightButton).toBeEnabled());

    await user.type(input, "KXFIRST");
    await user.click(preflightButton);
    await user.clear(input);
    await user.type(input, "KXSECOND");
    await user.click(preflightButton);

    await act(async () => {
      second.resolve(
        jsonResponse(
          preflightResponse({
            market_ticker: "KXSECOND-26DEC31-T1",
            title: "Second market record",
          }),
        ),
      );
    });
    expect(await screen.findByRole("heading", { name: "Second market record" })).toBeVisible();

    await act(async () => {
      first.resolve(
        jsonResponse(
          preflightResponse({
            market_ticker: "KXFIRST-26DEC31-T1",
            title: "Stale market record",
          }),
        ),
      );
    });
    expect(screen.queryByRole("heading", { name: "Stale market record" })).not.toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Second market record" })).toBeVisible();
  });

  it("keeps authorization disabled when preflight fails", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
        const url = String(input);
        if (url.endsWith("/system/readiness")) {
          return jsonResponse(readinessResponse("degraded"));
        }
        if (url.includes("/operations?")) {
          return jsonResponse({ operations: [] });
        }
        if (url.endsWith("/forecasts/preflight") && init?.method === "POST") {
          return new Response(JSON.stringify({ detail: "Kalshi market was not found." }), {
            status: 404,
            headers: { "Content-Type": "application/json" },
          });
        }
        return new Response(null, { status: 404 });
      }),
    );

    render(
      <RouterProvider>
        <ControlRoomPage />
      </RouterProvider>,
    );
    const user = userEvent.setup();
    await user.type(screen.getByLabelText("Kalshi ticker or URL"), "KXMISSING");
    const preflightButton = screen.getByRole("button", { name: "Run preflight" });
    await waitFor(() => expect(preflightButton).toBeEnabled());
    await user.click(preflightButton);

    expect(await screen.findByRole("alert")).toHaveTextContent("Kalshi market was not found.");
    expect(screen.getByRole("checkbox")).toBeDisabled();
    expect(screen.getByRole("button", { name: "Start forecast" })).toBeDisabled();
  });
});

class QuietEventSource {
  onopen: (() => void) | null = null;
  onmessage: ((event: MessageEvent<string>) => void) | null = null;
  onerror: (() => void) | null = null;

  close() {}
}

function readinessResponse(status: "degraded" | "blocked") {
  return {
    status,
    version: "test",
    checked_at: "2026-07-30T20:00:00Z",
    csrf_token: "csrf-test",
    checks: [],
  };
}

function preflightResponse(
  overrides: Partial<ForecastPreflightResponse> = {},
): ForecastPreflightResponse {
  return {
    requested_market: "kx-test-url",
    market_ticker: "KXTEST-26DEC31-T1",
    event_ticker: "KXTEST-26DEC31",
    title: "Official condition market",
    proposition: "Will the official condition be met by December 31, 2026?",
    resolution_criteria: "Resolves Yes only if the official condition is met.",
    settlement_sources: ["Official publication"],
    close_time: "2026-12-31T23:00:00Z",
    expected_expiration_time: "2027-01-01T00:00:00Z",
    category: "Economics",
    domain_tags: ["economics"],
    sibling_markets: [],
    ambiguity_notes: ["The source may revise preliminary values."],
    execution_mode: "live",
    config_fingerprint: "a".repeat(64),
    authorization_fingerprint: "b".repeat(64),
    provider: "vertex",
    model: "gemini-3.8-flash",
    thinking_level: "high",
    agent_count: 2,
    agent_roster_fingerprint: "d".repeat(64),
    max_retries: 1,
    gemini_call_ceiling: 26,
    gemini_provider_request_ceiling: 28,
    ready: true,
    blockers: [],
    firecrawl_search_request_ceiling: 4,
    firecrawl_scrape_request_ceiling: 6,
    firecrawl_credit_ceiling: 14,
    uses_live_gemini: true,
    uses_firecrawl: true,
    uses_network: true,
    confirmation_text: CONFIRMATION,
    preflight_hash: "c".repeat(64),
    ...overrides,
  };
}

function deferred<T>(): {
  readonly promise: Promise<T>;
  readonly resolve: (value: T) => void;
} {
  let resolvePromise: ((value: T) => void) | undefined;
  const promise = new Promise<T>((resolve) => {
    resolvePromise = resolve;
  });
  return {
    promise,
    resolve(value: T) {
      if (resolvePromise === undefined) {
        throw new Error("Deferred promise was not initialized.");
      }
      resolvePromise(value);
    },
  };
}

function jsonResponse(value: unknown): Response {
  return new Response(JSON.stringify(value), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}
