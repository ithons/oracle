import { describe, expect, it } from "vitest";

import { canonicalPathname, matchRoute, routeLabel } from "./router";

describe("matchRoute", () => {
  it("matches every workbench route", () => {
    expect(matchRoute("/")).toEqual({ page: "cockpit" });
    expect(matchRoute("/forecast-evidence/new")).toEqual({ page: "control" });
    expect(matchRoute("/markets")).toEqual({ page: "markets" });
    expect(matchRoute("/portfolio")).toEqual({ page: "portfolio" });
    expect(matchRoute("/performance")).toEqual({ page: "performance" });
    expect(matchRoute("/forecasts/runs")).toEqual({ page: "ledger" });
    expect(matchRoute("/operations")).toEqual({ page: "operations" });
    expect(matchRoute("/outcomes")).toEqual({ page: "outcomes" });
    expect(matchRoute("/lab")).toEqual({ page: "lab" });
    expect(matchRoute("/outcomes/evaluation")).toEqual({ page: "evaluation" });
    expect(matchRoute("/outcomes/debt")).toEqual({ page: "evaluation-debt" });
    expect(matchRoute("/lab/campaigns")).toEqual({ page: "experiments" });
    expect(matchRoute("/system")).toEqual({ page: "system" });
    expect(matchRoute("/system/trading")).toEqual({ page: "trading-system" });
    expect(matchRoute("/system/providers")).toEqual({ page: "providers" });
    expect(matchRoute("/system/custody")).toEqual({ page: "custody" });
    expect(matchRoute("/runs/run%2Fone")).toEqual({ page: "run", runId: "run/one" });
    expect(matchRoute("/operations/operation%2Fone")).toEqual({
      page: "operation",
      operationId: "operation/one",
    });
    expect(matchRoute("/markets/KXTEST-YES")).toEqual({
      page: "market",
      ticker: "KXTEST-YES",
    });
  });

  it("does not silently redirect an unknown path", () => {
    expect(matchRoute("/missing")).toEqual({ page: "not-found" });
  });

  it.each([
    ["/ledger", "/forecasts/runs"],
    ["/evaluation", "/outcomes/evaluation"],
    ["/experiments", "/lab/campaigns"],
  ])("canonicalizes the legacy route %s", (legacy, canonical) => {
    expect(canonicalPathname(legacy)).toBe(canonical);
  });

  it.each([
    "/runs/%",
    "/operations/%E0%A4%A",
    "/markets/%ZZ",
  ])("treats a malformed encoded segment as not found", (pathname) => {
    expect(matchRoute(pathname)).toEqual({ page: "not-found" });
  });

  it("provides a specific accessible label for static and record routes", () => {
    expect(routeLabel({ page: "operations" })).toBe("Activity");
    expect(routeLabel({ page: "providers" })).toBe("Provider truth");
    expect(routeLabel({ page: "custody" })).toBe("Data custody");
    expect(routeLabel({ page: "evaluation-debt" })).toBe("Evaluation debt");
    expect(routeLabel({ page: "operation", operationId: "operation-one" })).toBe(
      "Operation operation-one",
    );
  });
});
