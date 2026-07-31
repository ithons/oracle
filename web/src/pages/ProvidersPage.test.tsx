import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { ProviderAttemptSummary, ProviderAttemptsResponse } from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { ProvidersPage } from "./ProvidersPage";

afterEach(() => {
  window.history.replaceState(null, "", "/");
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("ProvidersPage", () => {
  it("makes journal balance, uncertainty, breaches, and owner links legible", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (input) => {
      const url = String(input);
      if (url === "/api/v1/providers/summary") return jsonResponse(providerSummary());
      if (url.startsWith("/api/v1/providers/attempts?")) {
        return jsonResponse(providerAttempts());
      }
      return new Response(null, { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);
    vi.spyOn(window, "scrollTo").mockImplementation(() => undefined);
    window.history.replaceState(null, "", "/system/providers");

    render(
      <RouterProvider>
        <ProvidersPage />
      </RouterProvider>,
    );

    expect(await screen.findByRole("heading", { name: "Provider truth" })).toBeVisible();
    expect(screen.getByText("2 open attempts")).toBeVisible();
    expect(screen.getByText("Terminal receipts")).toBeVisible();
    expect(screen.getByText("Incomplete usage")).toBeVisible();
    expect(screen.getByText("0 to 1")).toBeVisible();
    expect(screen.getByText(/2 estimated/)).toBeVisible();
    expect(screen.getByText("Possible usage ceiling overrun")).toBeVisible();
    expect(screen.getByText("Unresolved")).toBeVisible();
    expect(screen.getByRole("link", { name: "Operation op_firecrawl" })).toHaveAttribute(
      "href",
      "/operations/op_firecrawl",
    );
    expect(screen.getByRole("link", { name: "Run run_firecraw" })).toHaveAttribute(
      "href",
      "/runs/run_firecrawl",
    );

    await waitFor(() =>
      expect(window.location.search).toBe("?snapshot_at=2026-07-31T20%3A00%3A00Z"),
    );
    const user = userEvent.setup();
    await user.selectOptions(screen.getByRole("combobox", { name: "Provider" }), "firecrawl");
    await user.selectOptions(screen.getByRole("combobox", { name: "Usage certainty" }), "exact");
    await user.selectOptions(screen.getByRole("combobox", { name: "Terminal state" }), "open");
    expect(screen.getByRole("combobox", { name: "Usage certainty" })).toBeDisabled();
    expect(screen.getByRole("combobox", { name: "Usage certainty" })).toHaveValue("");
    await user.click(screen.getByRole("button", { name: "Apply filters" }));

    await waitFor(() => {
      const query = new URLSearchParams(window.location.search);
      expect(query.get("provider")).toBe("firecrawl");
      expect(query.get("terminal_status")).toBe("open");
      expect(query.get("usage_status")).toBeNull();
      expect(query.get("snapshot_at")).toBe("2026-07-31T20:00:00Z");
    });
    await waitFor(() =>
      expect(fetchMock).toHaveBeenCalledWith(
        "/api/v1/providers/attempts?limit=25&offset=0&provider=firecrawl&terminal_status=open",
        expect.objectContaining({ signal: expect.any(AbortSignal) }),
      ),
    );
  });

  it("directs the owner when a filtered journal is empty and a summary fails", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(async (input) => {
        if (String(input) === "/api/v1/providers/summary") {
          return jsonResponse({ detail: "summary audit failed" }, 500);
        }
        return jsonResponse({
          attempts: [],
          total: 0,
          limit: 25,
          offset: 0,
          snapshot_at: "2026-07-31T20:00:00Z",
        });
      }),
    );
    window.history.replaceState(null, "", "/system/providers?usage_status=exact");

    render(
      <RouterProvider>
        <ProvidersPage />
      </RouterProvider>,
    );

    expect(await screen.findByText("Provider totals are unavailable")).toBeVisible();
    expect(screen.getByText("summary audit failed")).toBeVisible();
    expect(await screen.findByText("No attempts match these filters")).toBeVisible();
    expect(screen.getByText("Clear a filter to inspect the complete provider journal.")).toBeVisible();
    expect(screen.getByRole("button", { name: "Clear all filters" })).toBeVisible();
  });

  it("distinguishes requested, served, pending, and unavailable Vertex models", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(async (input) => {
        if (String(input) === "/api/v1/providers/summary") {
          return jsonResponse(providerSummary());
        }
        return jsonResponse(vertexAttempts());
      }),
    );
    window.history.replaceState(null, "", "/system/providers");

    render(
      <RouterProvider>
        <ProvidersPage />
      </RouterProvider>,
    );

    const served = (await screen.findByText("attempt-served")).closest("li");
    expect(served).not.toBeNull();
    const servedRecord = within(served as HTMLElement);
    expect(servedRecord.getByText("Requested model").parentElement).toHaveTextContent(
      "gemini-3.6-flash",
    );
    expect(servedRecord.getByText("Served model").parentElement).toHaveTextContent(
      "unexpected-model",
    );
    expect(servedRecord.getByText("Model mismatch")).toBeVisible();
    expect(servedRecord.getByText("No usage ceiling overrun")).toBeVisible();

    const open = screen.getByText("attempt-open").closest("li");
    expect(open).not.toBeNull();
    expect(within(open as HTMLElement).getByText("Served model").parentElement).toHaveTextContent(
      "Pending",
    );

    const failed = screen.getByText("attempt-failed").closest("li");
    expect(failed).not.toBeNull();
    expect(
      within(failed as HTMLElement).getByText("Served model").parentElement,
    ).toHaveTextContent("Unavailable");
  });

  it("announces both loading regions while provider evidence is pending", () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(() => new Promise<Response>(() => undefined)),
    );
    window.history.replaceState(null, "", "/system/providers");

    render(
      <RouterProvider>
        <ProvidersPage />
      </RouterProvider>,
    );

    expect(screen.getByText("Balancing provider receipts")).toBeVisible();
    expect(screen.getByText("Loading provider attempts")).toBeVisible();
  });

  it("starts a refreshed provider snapshot from the first page", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (input) => {
      const url = String(input);
      if (url === "/api/v1/providers/summary") return jsonResponse(providerSummary());
      const query = new URL(url, "http://oracle.local").searchParams;
      const offset = Number(query.get("offset"));
      return jsonResponse({
        ...providerAttempts(),
        total: 51,
        offset,
        snapshot_at: "2026-07-31T20:00:00Z",
      });
    });
    vi.stubGlobal("fetch", fetchMock);
    vi.spyOn(window, "scrollTo").mockImplementation(() => undefined);
    window.history.replaceState(
      null,
      "",
      "/system/providers?provider=firecrawl&offset=25&snapshot_at=2026-07-31T19%3A00%3A00Z",
    );

    render(
      <RouterProvider>
        <ProvidersPage />
      </RouterProvider>,
    );

    await screen.findByText("Showing 26 to 26 of 51 attempts.");
    await userEvent.setup().click(screen.getByRole("button", { name: "Refresh journal" }));

    await waitFor(() =>
      expect(fetchMock).toHaveBeenCalledWith(
        "/api/v1/providers/attempts?limit=25&offset=0&provider=firecrawl",
        expect.objectContaining({ signal: expect.any(AbortSignal) }),
      ),
    );
    expect(new URLSearchParams(window.location.search).get("offset")).toBeNull();
  });
});

function providerSummary() {
  return {
    generated_at: "2026-07-31T20:00:00Z",
    total_attempts: 10,
    open_attempts: 2,
    terminal_attempts: 8,
    usage: { exact: 5, estimated: 2, incomplete: 1 },
    breaches: { possible: 1, confirmed: 0 },
    requests: { minimum: 8, maximum: 10 },
    gemini_total_tokens: 12450,
    firecrawl: {
      reported_credits: 4,
      estimated_credits: 2,
      unresolved_credits_min: 0,
      unresolved_credits_max: 2,
    },
  };
}

function providerAttempts(): ProviderAttemptsResponse {
  return {
    attempts: [
      {
        id: "pat_1234567890abcdef1234567890abcdef12345678",
        operation_id: "op_firecrawl",
        run_id: "run_firecrawl",
        provider: "firecrawl",
        model: null,
        served_model: null,
        provider_operation: "search",
        started_at: "2026-07-31T19:59:00Z",
        terminal_status: null,
        finished_at: null,
        usage_status: null,
        breach_status: "possible",
        request_count_min: 0,
        request_count_max: 1,
        gemini_total_tokens: null,
        firecrawl_reported_credits: null,
        firecrawl_estimated_credits: 2,
        firecrawl_unresolved_credits_min: 0,
        firecrawl_unresolved_credits_max: 2,
        terminal_error_code: null,
      },
    ],
    total: 1,
    limit: 25,
    offset: 0,
    snapshot_at: "2026-07-31T20:00:00Z",
  };
}

function vertexAttempts(): ProviderAttemptsResponse {
  return {
    attempts: [
      vertexAttempt({
        id: "attempt-served",
        terminal_status: "error",
        served_model: "unexpected-model",
        terminal_error_code: "invalid_response",
      }),
      vertexAttempt({
        id: "attempt-open",
        terminal_status: null,
        finished_at: null,
        usage_status: null,
        served_model: null,
      }),
      vertexAttempt({
        id: "attempt-failed",
        terminal_status: "error",
        served_model: null,
        terminal_error_code: "provider_http_error",
      }),
    ],
    total: 3,
    limit: 25,
    offset: 0,
    snapshot_at: "2026-07-31T20:00:00Z",
  };
}

function vertexAttempt(
  overrides: Partial<ProviderAttemptSummary> = {},
): ProviderAttemptSummary {
  return {
    id: "attempt-vertex",
    operation_id: "operation-vertex",
    run_id: "run-vertex",
    provider: "vertex",
    model: "gemini-3.6-flash",
    served_model: "gemini-3.6-flash",
    provider_operation: "generate_content",
    started_at: "2026-07-31T19:59:00Z",
    terminal_status: "succeeded",
    finished_at: "2026-07-31T19:59:01Z",
    usage_status: "exact",
    breach_status: "none",
    request_count_min: 1,
    request_count_max: 1,
    gemini_total_tokens: 120,
    firecrawl_reported_credits: null,
    firecrawl_estimated_credits: null,
    firecrawl_unresolved_credits_min: null,
    firecrawl_unresolved_credits_max: null,
    terminal_error_code: null,
    ...overrides,
  };
}

function jsonResponse(payload: object, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}
