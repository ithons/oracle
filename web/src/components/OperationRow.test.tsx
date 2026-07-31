import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import type { OperationSummary } from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { OperationRow } from "./OperationRow";

describe("OperationRow", () => {
  it("links every operation to its durable detail record", () => {
    render(
      <RouterProvider>
        <OperationRow operation={operation} onChanged={vi.fn()} />
      </RouterProvider>,
    );

    expect(screen.getByRole("link", { name: "Open operation" })).toHaveAttribute(
      "href",
      "/operations/operation%2Fone",
    );
  });
});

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
