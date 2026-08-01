import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import { AppLink, RouterProvider, useRouter } from "../utils/router";
import { AppShell } from "./AppShell";

describe("AppShell", () => {
  it("names, announces, and focuses a newly selected route", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockResolvedValue(
        new Response(JSON.stringify(readinessResponse()), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
      ),
    );
    vi.spyOn(window, "scrollTo").mockImplementation(() => undefined);
    window.history.replaceState(null, "", "/");
    render(
      <RouterProvider>
        <AppShell>
          <RouteHeading />
        </AppShell>
      </RouterProvider>,
    );

    await waitFor(() => expect(document.title).toBe("Cockpit | Oracle"));
    await userEvent.setup().click(screen.getByRole("link", { name: "Portfolio" }));

    const main = screen.getByRole("main");
    await waitFor(() => expect(main).toHaveFocus());
    expect(document.title).toBe("Portfolio | Oracle");
    expect(screen.getByRole("status")).toHaveTextContent("Portfolio loaded.");
    expect(screen.getByRole("heading", { name: "Forecast route" })).toBeVisible();
  });

  it("presents the cockpit and forecast lifecycle destinations", async () => {
    vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockResolvedValue(jsonResponse(readinessResponse())));
    window.history.replaceState(null, "", "/outcomes/evaluation");
    render(
      <RouterProvider>
        <AppShell>
          <h1>Evaluation route</h1>
        </AppShell>
      </RouterProvider>,
    );

    const lifecycle = screen.getByRole("complementary", { name: "Forecast lifecycle" });
    const navigation = within(lifecycle).getByRole("navigation", { name: "Primary navigation" });
    expect(within(navigation).getByRole("link", { name: "Cockpit" })).toBeVisible();
    expect(within(navigation).getByRole("link", { name: "Markets" })).toBeVisible();
    expect(within(navigation).getByRole("link", { name: "Portfolio" })).toBeVisible();
    expect(within(navigation).getByRole("link", { name: "Performance" })).toHaveAttribute(
      "aria-current",
      "location",
    );
    expect(within(navigation).getByRole("link", { name: "Evaluation debt" })).toBeVisible();
    expect(within(navigation).getByRole("link", { name: "Forecast evidence" })).toBeVisible();
    expect(await within(navigation).findByRole("link", { name: /System ready/i })).toBeVisible();
  });

  it("exposes readiness, provider truth, and custody within the System station", async () => {
    vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockResolvedValue(jsonResponse(readinessResponse())));
    window.history.replaceState(null, "", "/system/providers");
    render(
      <RouterProvider>
        <AppShell>
          <h1>Provider route</h1>
        </AppShell>
      </RouterProvider>,
    );

    const navigation = screen.getByRole("navigation", { name: "Primary navigation" });
    expect(within(navigation).getByRole("link", { name: "Readiness" })).toBeVisible();
    expect(within(navigation).getByRole("link", { name: "Trading supervisor" })).toBeVisible();
    expect(within(navigation).getByRole("link", { name: "Provider truth" })).toHaveAttribute(
      "aria-current",
      "page",
    );
    expect(within(navigation).getByRole("link", { name: "Data custody" })).toBeVisible();
  });

  it("keeps Forecast evidence sections available outside the desktop rail", async () => {
    vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockResolvedValue(jsonResponse(readinessResponse())));
    vi.spyOn(window, "scrollTo").mockImplementation(() => undefined);
    window.history.replaceState(null, "", "/forecasts/runs");
    render(
      <RouterProvider>
        <AppShell>
          <h1>Station route</h1>
        </AppShell>
      </RouterProvider>,
    );

    const forecastSections = screen.getByRole("navigation", {
      name: "Forecast evidence sections",
    });
    expect(within(forecastSections).getByRole("link", { name: "New forecast" })).toBeVisible();
    expect(within(forecastSections).getByRole("link", { name: "Run history" })).toHaveAttribute(
      "aria-current",
      "page",
    );

    await userEvent.setup().click(within(forecastSections).getByRole("link", { name: "Replay" }));

    const replaySections = screen.getByRole("navigation", { name: "Forecast evidence sections" });
    expect(within(replaySections).getByRole("link", { name: "Replay" })).toHaveAttribute(
      "aria-current",
      "page",
    );
    expect(within(replaySections).getByRole("link", { name: "Campaigns" })).toBeVisible();
  });

  it("replaces legacy locations while preserving query and fragment", () => {
    vi.stubGlobal("fetch", vi.fn<typeof fetch>().mockResolvedValue(jsonResponse(readinessResponse())));
    window.history.replaceState(null, "", "/ledger?offset=25#history");
    render(
      <RouterProvider>
        <AppShell>
          <h1>Forecast history</h1>
        </AppShell>
      </RouterProvider>,
    );

    expect(window.location.pathname).toBe("/forecasts/runs");
    expect(window.location.search).toBe("?offset=25");
    expect(window.location.hash).toBe("#history");
  });

  it("announces and restores focus when only the query changes", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockResolvedValue(
        new Response(JSON.stringify(readinessResponse()), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
      ),
    );
    vi.spyOn(window, "scrollTo").mockImplementation(() => undefined);
    window.history.replaceState(null, "", "/operations");
    render(
      <RouterProvider>
        <AppShell>
          <QueryNavigation />
        </AppShell>
      </RouterProvider>,
    );

    await userEvent.setup().click(screen.getByRole("link", { name: "Next operation page" }));

    await waitFor(() => expect(screen.getByRole("main")).toHaveFocus());
    expect(window.location.search).toBe("?offset=25");
    expect(screen.getByRole("status")).toHaveTextContent("Activity page 2 loaded.");
  });

  it("rechecks the global readiness signal when the browser regains focus", async () => {
    let now = 1_000;
    vi.spyOn(Date, "now").mockImplementation(() => now);
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(jsonResponse(readinessResponse()))
      .mockResolvedValueOnce(
        jsonResponse({
          ...readinessResponse(),
          status: "blocked",
          checks: [
            {
              id: "operation_worker",
              label: "Operation worker",
              status: "blocked",
              detail: "Another process owns the worker lease.",
              action: null,
            },
          ],
        }),
      );
    vi.stubGlobal("fetch", fetchMock);
    render(
      <RouterProvider>
        <AppShell>
          <h1>Forecast route</h1>
        </AppShell>
      </RouterProvider>,
    );

    const systemLink = await screen.findByRole("link", { name: /System/i });
    await waitFor(() => expect(systemLink).toHaveTextContent(/System\s*ready/i));
    now += 251;
    act(() => window.dispatchEvent(new Event("focus")));
    await waitFor(() => expect(systemLink).toHaveTextContent(/System\s*blocked/i));
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });
});

afterEach(() => {
  window.history.replaceState(null, "", "/");
  document.title = "Oracle Workbench";
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

function RouteHeading() {
  const { pathname } = useRouter();
  return <h1>{pathname === "/operations" ? "Operations route" : "Forecast route"}</h1>;
}

function QueryNavigation() {
  return <AppLink to="/operations?offset=25">Next operation page</AppLink>;
}

function readinessResponse() {
  return {
    status: "ready",
    version: "test",
    checked_at: "2026-07-31T05:00:00Z",
    checks: [],
    csrf_token: "shell-test-token",
  };
}

function jsonResponse(payload: object): Response {
  return new Response(JSON.stringify(payload), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}
