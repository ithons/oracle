import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import { RouterProvider } from "../utils/router";
import { ControlRoomPage } from "./ControlRoomPage";

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("ControlRoomPage", () => {
  it("requires cost confirmation and submits only the live forecast contract", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/system/readiness")) {
        return jsonResponse({
          status: "degraded",
          version: "test",
          checked_at: "2026-07-30T20:00:00Z",
          csrf_token: "csrf-test",
          checks: [
            {
              id: "credentials",
              label: "Credentials",
              status: "warning",
              detail: "ADC token retrieval is deferred until execution.",
              action: null,
            },
          ],
        });
      }
      if (url.endsWith("/operations")) {
        return jsonResponse({ operations: [] });
      }
      if (url.includes("/markets/parse?")) {
        return jsonResponse({ status: "ok", ticker: "KXTEST-YES", source: "ticker" });
      }
      if (url.endsWith("/forecasts") && init?.method === "POST") {
        return jsonResponse({
          operation: {
            id: "op-test",
            kind: "forecast",
            status: "queued",
            current_stage: null,
            run_id: null,
            market: "KXTEST-YES",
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
    expect(start).toBeDisabled();

    await user.type(screen.getByLabelText("Kalshi ticker or URL"), "KXTEST-YES");
    const costConfirmation = screen.getByRole("checkbox", {
      name: "This run calls live Gemini and may incur provider cost.",
    });
    expect(costConfirmation).toBeDisabled();
    await user.click(screen.getByRole("button", { name: "Validate market" }));
    expect(await screen.findByText("KXTEST-YES")).toBeInTheDocument();
    expect(costConfirmation).toBeEnabled();
    await user.click(
      costConfirmation,
    );
    expect(start).toBeEnabled();
    await user.click(start);

    await waitFor(() => {
      const call = fetchMock.mock.calls.find(([url]) => String(url).endsWith("/forecasts"));
      expect(call).toBeDefined();
      const [, request] = call ?? [];
      const body: unknown = JSON.parse(String(request?.body));
      expect(body).toMatchObject({
        market: "KXTEST-YES",
        confirm_live_cost: true,
      });
      expect(body).not.toHaveProperty("mode");
      expect(new Headers(request?.headers).get("X-CSRF-Token")).toBe("csrf-test");
    });
    expect(fetchMock.mock.calls.some(([url]) => String(url).includes("/runs?"))).toBe(false);
  });

  it("disables start and cancellation when this process is read-only", async () => {
    vi.stubGlobal("EventSource", QuietEventSource);
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(async (input) => {
        const url = String(input);
        if (url.endsWith("/system/readiness")) {
          return jsonResponse({
            status: "blocked",
            version: "test",
            checked_at: "2026-07-30T20:00:00Z",
            csrf_token: "read-only-token",
            checks: [
              {
                id: "operation_worker",
                label: "Operation worker",
                status: "blocked",
                detail: "Another Oracle process owns forecasting work.",
                action: "Use the other browser window.",
              },
            ],
          });
        }
        if (url.endsWith("/operations")) {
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
        if (url.includes("/runs?")) {
          return jsonResponse({ runs: [], total: 0, limit: 5, offset: 0 });
        }
        return new Response(null, { status: 404 });
      }),
    );

    render(
      <RouterProvider>
        <ControlRoomPage />
      </RouterProvider>,
    );

    expect(await screen.findByRole("button", { name: "Start forecast" })).toBeDisabled();
    expect(await screen.findByRole("button", { name: "Request cancel" })).toBeDisabled();
  });
});

class QuietEventSource {
  onopen: (() => void) | null = null;
  onmessage: ((event: MessageEvent<string>) => void) | null = null;
  onerror: (() => void) | null = null;

  close() {}
}

function jsonResponse(value: unknown): Response {
  return new Response(JSON.stringify(value), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}
