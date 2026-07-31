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
    window.history.replaceState(
      null,
      "",
      "/operations?status=failed&kind=replay&offset=25",
    );
    render(
      <RouterProvider>
        <OperationsPage />
      </RouterProvider>,
    );

    expect(await screen.findByText("Showing 26 to 27 of 51 matching operations.")).toBeVisible();
    expect(screen.getByText("Failed", { selector: ".status-pill" })).toBeVisible();
    expect(screen.getByText("Cancelled", { selector: ".status-pill" })).toBeVisible();
    expect(screen.getAllByRole("link", { name: "Open operation" })).toHaveLength(2);
    expect(screen.getByRole("button", { name: "Previous" })).toBeEnabled();
    expect(screen.getByRole("button", { name: "Next" })).toBeEnabled();
    await waitFor(() =>
      expect(window.location.search).toBe(
        "?kind=replay&status=failed&offset=25&snapshot_at=2026-07-31T05%3A00%3A00Z",
      ),
    );

    await userEvent.setup().click(await screen.findByRole("button", { name: "Next" }));

    await waitFor(() =>
      expect(window.location.search).toBe(
        "?kind=replay&status=failed&offset=50&snapshot_at=2026-07-31T05%3A00%3A00Z",
      ),
    );
    expect(await screen.findByText("Showing 51 to 51 of 51 matching operations.")).toBeVisible();
    expect(screen.getByText("Succeeded", { selector: ".status-pill" })).toBeVisible();
    expect(screen.getByRole("button", { name: "Next" })).toBeDisabled();
    expect(
      fetchMock.mock.calls.some(([input]) =>
        String(input).includes(
          "offset=50&kind=replay&status=failed" +
            "&snapshot_at=2026-07-31T05%3A00%3A00Z",
        ),
      ),
    ).toBe(true);

    await userEvent.setup().click(screen.getByRole("button", { name: "Refresh" }));
    await waitFor(() =>
      expect(
        fetchMock.mock.calls.some(([input]) =>
          String(input).endsWith(
            "/operations?limit=25&offset=0&kind=replay&status=failed",
          ),
        ),
      ).toBe(true),
    );
    const refreshedQuery = new URLSearchParams(window.location.search);
    expect(refreshedQuery.get("kind")).toBe("replay");
    expect(refreshedQuery.get("status")).toBe("failed");
    expect(refreshedQuery.get("offset")).toBeNull();
  });

  it("canonicalizes filters and clears a filtered empty ledger", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (input) => {
      const url = String(input);
      if (url.endsWith("/system/readiness")) return jsonResponse(readinessResponse());
      if (url.includes("/operations?")) {
        const query = new URL(url, "http://oracle.local").searchParams;
        return jsonResponse({
          operations: [],
          total: 0,
          limit: 25,
          offset: 0,
          snapshot_at: "2026-07-31T05:00:00Z",
          kind: query.get("kind"),
          status: query.get("status"),
        });
      }
      return jsonResponse({ detail: "unknown request" }, 404);
    });
    vi.stubGlobal("fetch", fetchMock);
    vi.spyOn(window, "scrollTo").mockImplementation(() => undefined);
    window.history.replaceState(
      null,
      "",
      "/operations?kind=unknown&status=finished&offset=bad&ignored=value",
    );
    render(
      <RouterProvider>
        <OperationsPage />
      </RouterProvider>,
    );
    const user = userEvent.setup();

    expect(await screen.findByRole("heading", { name: "No operations yet" })).toBeVisible();
    await waitFor(() => {
      const query = new URLSearchParams(window.location.search);
      expect(query.get("kind")).toBeNull();
      expect(query.get("status")).toBeNull();
      expect(query.get("offset")).toBeNull();
      expect(query.get("ignored")).toBeNull();
    });

    await user.selectOptions(screen.getByRole("combobox", { name: "Operation kind" }), "forecast");
    await user.selectOptions(screen.getByRole("combobox", { name: "Status" }), "failed");
    await user.click(screen.getByRole("button", { name: "Apply filters" }));

    expect(await screen.findByRole("heading", { name: "No matching operations" })).toBeVisible();
    expect(
      fetchMock.mock.calls.some(([input]) =>
        String(input).endsWith(
          "/operations?limit=25&offset=0&kind=forecast&status=failed",
        ),
      ),
    ).toBe(true);
    const filteredQuery = new URLSearchParams(window.location.search);
    expect(filteredQuery.get("kind")).toBe("forecast");
    expect(filteredQuery.get("status")).toBe("failed");

    await user.click(screen.getByRole("button", { name: "Clear all filters" }));

    expect(await screen.findByRole("heading", { name: "No operations yet" })).toBeVisible();
    await waitFor(() => {
      const query = new URLSearchParams(window.location.search);
      expect(query.get("kind")).toBeNull();
      expect(query.get("status")).toBeNull();
      expect(query.get("offset")).toBeNull();
    });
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
