import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { OperationSummary } from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { OperationsPage } from "./OperationsPage";

describe("OperationsPage", () => {
  it("renders every status on a complete paginated ledger", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (input) => {
      const url = String(input);
      if (url.endsWith("/system/readiness")) {
        return jsonResponse(readinessResponse());
      }
      if (url.includes("/operations?")) {
        const query = new URL(url, "http://oracle.local").searchParams;
        const offset = Number(query.get("offset"));
        return jsonResponse({
          operations:
            offset === 25
              ? [
                  operation({ id: "operation-failed", status: "failed" }),
                  operation({ id: "operation-cancelled", status: "cancelled" }),
                ]
              : [operation({ id: "operation-final", status: "succeeded" })],
          total: 51,
          limit: 25,
          offset,
          snapshot_at: "2026-07-31T05:00:00Z",
        });
      }
      return jsonResponse({ detail: "unknown request" }, 404);
    });
    vi.stubGlobal("fetch", fetchMock);
    window.history.replaceState(null, "", "/operations?offset=25");
    render(
      <RouterProvider>
        <OperationsPage />
      </RouterProvider>,
    );

    expect(await screen.findByText("Showing 26 to 27 of 51 operations.")).toBeVisible();
    expect(screen.getByText("Failed")).toBeVisible();
    expect(screen.getByText("Cancelled")).toBeVisible();
    expect(screen.getAllByRole("link", { name: "Open operation" })).toHaveLength(2);
    expect(screen.getByRole("button", { name: "Previous" })).toBeEnabled();
    expect(screen.getByRole("button", { name: "Next" })).toBeEnabled();
    await waitFor(() =>
      expect(window.location.search).toBe(
        "?offset=25&snapshot_at=2026-07-31T05%3A00%3A00Z",
      ),
    );

    await userEvent.setup().click(screen.getByRole("button", { name: "Next" }));

    await waitFor(() =>
      expect(window.location.search).toBe(
        "?offset=50&snapshot_at=2026-07-31T05%3A00%3A00Z",
      ),
    );
    expect(await screen.findByText("Showing 51 to 51 of 51 operations.")).toBeVisible();
    expect(screen.getByText("Succeeded")).toBeVisible();
    expect(screen.getByRole("button", { name: "Next" })).toBeDisabled();
    expect(
      fetchMock.mock.calls.some(([input]) =>
        String(input).includes(
          "offset=50&snapshot_at=2026-07-31T05%3A00%3A00Z",
        ),
      ),
    ).toBe(true);
  });
});

afterEach(() => {
  window.history.replaceState(null, "", "/");
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

function operation(overrides: Partial<OperationSummary> = {}): OperationSummary {
  return {
    id: "operation-one",
    kind: "replay",
    status: "succeeded",
    current_stage: "replay_cases",
    run_id: null,
    market: null,
    created_at: "2026-07-31T04:00:00Z",
    started_at: "2026-07-31T04:00:01Z",
    completed_at: "2026-07-31T04:01:00Z",
    error_type: null,
    error_message: null,
    acknowledged_at: null,
    retry_of_operation_id: null,
    ...overrides,
  };
}

function readinessResponse() {
  return {
    status: "ready",
    version: "test",
    checked_at: "2026-07-31T05:00:00Z",
    checks: [],
    csrf_token: "operation-ledger-token",
  };
}

function jsonResponse(payload: object, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}
