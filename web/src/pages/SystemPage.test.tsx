import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import { SystemPage } from "./SystemPage";
import { RouterProvider } from "../utils/router";

afterEach(() => {
  window.history.replaceState(null, "", "/");
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("SystemPage", () => {
  it("shows readiness without loading operation history", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(
        JSON.stringify({
          status: "blocked",
          version: "test",
          checked_at: "2026-07-31T20:00:00Z",
          csrf_token: "csrf-test",
          runtime: {
            workspace: "/tmp/oracle-workspace",
            state_paths: [
              {
                id: "database",
                label: "SQLite database",
                path: "/tmp/oracle-workspace/data/oracle.sqlite3",
                origin: "workspace",
              },
            ],
            config_sources: [
              {
                id: "settings",
                label: "Settings",
                path: "/opt/oracle/config/default.toml",
                origin: "packaged",
              },
            ],
          },
          checks: [
            {
              id: "credentials",
              label: "Google credentials",
              status: "blocked",
              detail: "Application Default Credentials are missing.",
              action: "Run gcloud auth application-default login.",
            },
          ],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      ),
    );
    vi.stubGlobal("fetch", fetchMock);

    window.history.replaceState(null, "", "/system");
    render(
      <RouterProvider>
        <SystemPage />
      </RouterProvider>,
    );

    expect(await screen.findByRole("heading", { name: "System readiness", level: 1 })).toBeVisible();
    expect(screen.getByRole("navigation", { name: "System sections" })).toBeVisible();
    expect(await screen.findByText("Google credentials")).toBeVisible();
    expect(screen.getByRole("heading", { name: "Effective workspace" })).toBeVisible();
    expect(screen.getByText("/tmp/oracle-workspace")).toBeVisible();
    expect(screen.getByText("/tmp/oracle-workspace/data/oracle.sqlite3")).toBeVisible();
    expect(screen.getByText("/opt/oracle/config/default.toml")).toBeVisible();
    expect(screen.queryByText(/FIRECRAWL_API_KEY/)).not.toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Operation history" })).not.toBeInTheDocument();
    await waitFor(() => expect(fetchMock).toHaveBeenCalledOnce());
    expect(fetchMock.mock.calls[0]?.[0]).toBe("/api/v1/system/readiness");

    await userEvent.setup().click(screen.getByRole("button", { name: "Refresh readiness" }));
    await waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2));
  });
});
