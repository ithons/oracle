import { describe, expect, it } from "vitest";

import { matchRoute } from "./router";

describe("matchRoute", () => {
  it("matches every workbench route", () => {
    expect(matchRoute("/")).toEqual({ page: "control" });
    expect(matchRoute("/ledger")).toEqual({ page: "ledger" });
    expect(matchRoute("/outcomes")).toEqual({ page: "outcomes" });
    expect(matchRoute("/lab")).toEqual({ page: "lab" });
    expect(matchRoute("/evaluation")).toEqual({ page: "evaluation" });
    expect(matchRoute("/experiments")).toEqual({ page: "experiments" });
    expect(matchRoute("/system")).toEqual({ page: "system" });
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
});
