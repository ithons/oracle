import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, expect, it, vi } from "vitest";

import { RouterProvider } from "../utils/router";
import { LedgerPage } from "./LedgerPage";

afterEach(() => {
  vi.unstubAllGlobals();
  window.history.replaceState(null, "", "/");
});

it("synchronizes visible filters with browser navigation", async () => {
  window.history.replaceState(null, "", "/forecasts/runs?query=first&view=attention");
  vi.stubGlobal(
    "fetch",
    vi.fn<typeof fetch>().mockResolvedValue(
      new Response(
        JSON.stringify({ runs: [], total: 0, limit: 25, offset: 0 }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      ),
    ),
  );
  render(
    <RouterProvider>
      <LedgerPage />
    </RouterProvider>,
  );
  const user = userEvent.setup();
  const query = screen.getByLabelText("Market or question");
  const view = screen.getByLabelText("Ledger view");

  expect(query).toHaveValue("first");
  expect(view).toHaveValue("attention");
  await user.clear(query);
  await user.type(query, "second");
  await user.selectOptions(view, "resolved");
  await user.click(screen.getByRole("button", { name: "Apply filters" }));
  expect(window.location.search).toBe("?query=second&view=resolved");

  window.history.replaceState(null, "", "/forecasts/runs?query=first&view=attention");
  window.dispatchEvent(new PopStateEvent("popstate"));

  await waitFor(() => expect(query).toHaveValue("first"));
  expect(view).toHaveValue("attention");
});
