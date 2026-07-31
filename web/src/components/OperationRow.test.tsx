import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { OperationSummary } from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { OperationRow } from "./OperationRow";

describe("OperationRow", () => {
  it("links every operation to its durable detail record", () => {
    render(
      <RouterProvider>
        <OperationRow operation={operation} mode="snapshot" onChanged={vi.fn()} />
      </RouterProvider>,
    );

    expect(screen.getByRole("link", { name: "Open operation" })).toHaveAttribute(
      "href",
      "/operations/operation%2Fone",
    );
  });

  it("announces cancellation failures and keeps the action available", async () => {
    vi.stubGlobal("EventSource", QuietEventSource);
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockResolvedValue(
        new Response(JSON.stringify({ detail: "Cancellation reached a terminal operation." }), {
          status: 409,
          headers: { "Content-Type": "application/json" },
        }),
      ),
    );
    render(
      <RouterProvider>
        <OperationRow
          operation={{ ...operation, status: "running", completed_at: null }}
          mode="live"
          csrfToken="csrf-token"
          onChanged={vi.fn()}
        />
      </RouterProvider>,
    );

    const user = userEvent.setup();
    await user.click(screen.getByRole("button", { name: "Request cancel" }));

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Cancellation reached a terminal operation.",
    );
    expect(screen.getByRole("button", { name: "Request cancel" })).toBeEnabled();
  });

  it("keeps historical snapshot rows immutable and non-actionable", () => {
    const eventSource = vi.fn();
    vi.stubGlobal("EventSource", eventSource);

    render(
      <RouterProvider>
        <OperationRow
          operation={{ ...operation, status: "running", completed_at: null }}
          mode="snapshot"
          csrfToken="csrf-token"
          onChanged={vi.fn()}
        />
      </RouterProvider>,
    );

    expect(eventSource).not.toHaveBeenCalled();
    expect(screen.getByText("Running", { selector: ".status-pill" })).toBeVisible();
    expect(screen.queryByRole("button", { name: "Request cancel" })).not.toBeInTheDocument();
    expect(screen.queryByText(/stage feed/i)).not.toBeInTheDocument();
  });
});

afterEach(() => {
  vi.unstubAllGlobals();
});

class QuietEventSource {
  onopen: (() => void) | null = null;
  onmessage: ((event: MessageEvent<string>) => void) | null = null;
  onerror: (() => void) | null = null;

  close() {}
}

const operation: OperationSummary = {
  id: "operation/one",
  kind: "replay",
  status: "succeeded",
  current_stage: null,
  run_id: null,
  market: null,
  created_at: "2026-07-30T20:00:00Z",
  started_at: "2026-07-30T20:00:01Z",
  completed_at: "2026-07-30T20:01:00Z",
  error_type: null,
  error_message: null,
  acknowledged_at: null,
  retry_of_operation_id: null,
};
