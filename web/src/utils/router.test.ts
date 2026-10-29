import { describe, expect, it } from "vitest";

import { matchRoute, routeLabel } from "./router";

describe("matchRoute", () => {
  it("matches every workbench route", () => {
    expect(matchRoute("/")).toEqual({ page: "cockpit" });
    expect(matchRoute("/markets")).toEqual({ page: "markets" });
    expect(matchRoute("/portfolio")).toEqual({ page: "portfolio" });
    expect(matchRoute("/performance")).toEqual({ page: "performance" });
    expect(matchRoute("/system")).toEqual({ page: "system" });
    expect(matchRoute("/system/trading")).toEqual({ page: "trading-system" });
    expect(matchRoute("/system/providers")).toEqual({ page: "providers" });
    expect(matchRoute("/system/custody")).toEqual({ page: "custody" });
    expect(matchRoute("/runs/run%2Fone")).toEqual({ page: "run", runId: "run/one" });
    expect(matchRoute("/markets/KXTEST-YES")).toEqual({
      page: "market",
      ticker: "KXTEST-YES",
    });
  });

  it("does not silently redirect an unknown path", () => {
    expect(matchRoute("/missing")).toEqual({ page: "not-found" });
  });

  it.each([
    "/forecast-evidence/new",
    "/forecasts/runs",
    "/operations",
    "/outcomes",
    "/lab",
    "/lab/campaigns",
  ])("treats the retired research route %s as not found", (pathname) => {
    expect(matchRoute(pathname)).toEqual({ page: "not-found" });
  });

  it.each(["/runs/%", "/markets/%ZZ"])(
    "treats a malformed encoded segment as not found",
    (pathname) => {
      expect(matchRoute(pathname)).toEqual({ page: "not-found" });
    },
  );

  it("provides a specific accessible label for static and record routes", () => {
    expect(routeLabel({ page: "providers" })).toBe("Provider truth");
    expect(routeLabel({ page: "custody" })).toBe("Data custody");
    expect(routeLabel({ page: "run", runId: "run-one" })).toBe("Run run-one");
  });
});
