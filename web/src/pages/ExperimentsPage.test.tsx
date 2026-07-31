import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import type {
  ExperimentCatalogEntry,
  ExperimentPreflight,
  OperationSummary,
  ReadinessResponse,
} from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { ExperimentsPage } from "./ExperimentsPage";

const CONFIG_FINGERPRINT = "a".repeat(64);
const AUTHORIZATION_FINGERPRINT = "b".repeat(64);
const PREFLIGHT_HASH = "c".repeat(64);
const CONFIRMATION =
  "This campaign can make 52 Gemini logical generation calls (156 provider HTTP attempts including retries), 8 Firecrawl searches, and 12 Firecrawl scrapes, using at most 28 Firecrawl credits before cache hits.";

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("ExperimentsPage", () => {
  it("binds an explicit launch to the exact market set and server preflight hash", async () => {
    const entry = experimentEntry();
    const preflight = experimentPreflight(entry);
    const fetchMock = experimentFetch(entry, preflight);
    vi.stubGlobal("fetch", fetchMock);
    renderExperiment();
    const user = userEvent.setup();

    await user.click(await screen.findByRole("radio", { name: /edge_audit_v1/ }));
    expect(screen.getByText(CONFIG_FINGERPRINT)).toBeVisible();
    await user.click(screen.getByRole("button", { name: "Run live preflight" }));

    expect(await screen.findByRole("heading", { name: "Ready for confirmation" })).toBeVisible();
    const seal = screen.getByRole("heading", { name: "Ready for confirmation" }).closest("section");
    expect(seal).not.toBeNull();
    expect(within(seal as HTMLElement).getByText("Gemini logical calls").parentElement).toHaveTextContent("52");
    expect(within(seal as HTMLElement).getByText("Provider HTTP attempts").parentElement).toHaveTextContent("156");
    expect(within(seal as HTMLElement).getByText("Firecrawl credits").parentElement).toHaveTextContent("28");
    expect(within(seal as HTMLElement).getByText("9".repeat(64))).toBeVisible();
    expect(within(seal as HTMLElement).getByText(PREFLIGHT_HASH)).toBeVisible();
    const basket = screen.getByRole("heading", { name: "Authorized market set" }).closest("section");
    expect(basket).not.toBeNull();
    expect(within(basket as HTMLElement).getByText("KXRATE-26DEC-T4.5")).toBeVisible();
    expect(within(basket as HTMLElement).getByText("KXGDP-26-Q3-T2.0")).toBeVisible();
    expect(within(basket as HTMLElement).getByText("e".repeat(64))).toBeVisible();

    const launch = screen.getByRole("button", { name: "Launch confirmed campaign" });
    expect(launch).toBeDisabled();
    await user.click(screen.getByRole("checkbox", { name: /Authorize this exact live ceiling/ }));
    expect(launch).toBeEnabled();
    await user.click(launch);

    expect(await screen.findByRole("link", { name: /Open operation experiment-o/i })).toHaveAttribute(
      "href",
      "/operations/experiment-operation",
    );
    const preflightCall = fetchMock.mock.calls.find(([input]) =>
      String(input).endsWith("/experiments/preflight"),
    );
    expect(JSON.parse(String(preflightCall?.[1]?.body))).toEqual({
      catalog_id: entry.catalog_id,
    });
    expect(new Headers(preflightCall?.[1]?.headers).get("X-CSRF-Token")).toBe(
      "csrf-experiment",
    );
    const startCall = fetchMock.mock.calls.find(
      ([input, init]) => String(input).endsWith("/experiments") && init?.method === "POST",
    );
    expect(JSON.parse(String(startCall?.[1]?.body))).toEqual({
      catalog_id: entry.catalog_id,
      config_fingerprint: CONFIG_FINGERPRINT,
      authorization_fingerprint: AUTHORIZATION_FINGERPRINT,
      preflight_hash: PREFLIGHT_HASH,
      idempotency_key: expect.stringMatching(/^oracle-[0-9a-f]{64}$/),
      confirm_live_cost: true,
    });
  });

  it("expires confirmation when the server rejects a stale authorization", async () => {
    const entry = experimentEntry();
    const preflight = experimentPreflight(entry);
    vi.stubGlobal(
      "fetch",
      experimentFetch(entry, preflight, {
        start: jsonResponse(
          {
            detail:
              `experiment '${entry.catalog_id}' exact preflight changed after confirmation`,
          },
          409,
        ),
      }),
    );
    renderExperiment();
    const user = userEvent.setup();

    await user.click(await screen.findByRole("radio", { name: /edge_audit_v1/ }));
    await user.click(screen.getByRole("button", { name: "Run live preflight" }));
    const confirmation = await screen.findByRole("checkbox", {
      name: /Authorize this exact live ceiling/,
    });
    await user.click(confirmation);
    await user.click(screen.getByRole("button", { name: "Launch confirmed campaign" }));

    expect(await screen.findByText(/Authorization expired/)).toBeVisible();
    expect(screen.getByText(/preflight changed after confirmation/i)).toBeVisible();
    expect(screen.getByRole("checkbox", { name: /Authorize this exact live ceiling/ })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Launch confirmed campaign" })).toBeDisabled();
  });

  it("reuses its idempotency key after an ambiguous launch failure", async () => {
    const entry = experimentEntry();
    const preflight = experimentPreflight(entry);
    const baseFetch = experimentFetch(entry, preflight);
    const startBodies: unknown[] = [];
    let startAttempts = 0;
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
      if (String(input).endsWith("/experiments") && init?.method === "POST") {
        startBodies.push(JSON.parse(String(init.body)) as unknown);
        startAttempts += 1;
        if (startAttempts === 1) throw new TypeError("response lost");
        return jsonResponse({ operation: experimentOperation() }, 202);
      }
      return baseFetch(input, init);
    });
    vi.stubGlobal("fetch", fetchMock);
    renderExperiment();
    const user = userEvent.setup();

    await user.click(await screen.findByRole("radio", { name: /edge_audit_v1/ }));
    await user.click(screen.getByRole("button", { name: "Run live preflight" }));
    await user.click(
      await screen.findByRole("checkbox", { name: /Authorize this exact live ceiling/ }),
    );
    const launch = screen.getByRole("button", { name: "Launch confirmed campaign" });
    await user.click(launch);
    expect(await screen.findByText("Oracle could not reach its local service.")).toBeVisible();
    await user.click(launch);

    expect(await screen.findByRole("link", { name: /Open operation experiment-o/i })).toBeVisible();
    expect(startBodies).toHaveLength(2);
    expect(startBodies[1]).toEqual(startBodies[0]);
    expect(startBodies[0]).toEqual(
      expect.objectContaining({
        idempotency_key: expect.stringMatching(/^oracle-[0-9a-f]{64}$/),
      }),
    );
  });

  it("shows readiness and campaign blockers without offering confirmation", async () => {
    const entry = experimentEntry();
    const blocked = experimentPreflight(entry, {
      ready: false,
      blockers: ["KXGDP-26-Q3-T2.0: market is unavailable"],
      verifiedMarketCount: 1,
    });
    vi.stubGlobal(
      "fetch",
      experimentFetch(entry, blocked, {
        readiness: readinessResponse({
          status: "blocked",
          checks: [
            {
              id: "operation_worker",
              label: "Operation worker",
              status: "blocked",
              detail: "No operation worker is available.",
              action: null,
            },
          ],
        }),
      }),
    );
    renderExperiment();
    const user = userEvent.setup();

    await user.click(await screen.findByRole("radio", { name: /edge_audit_v1/ }));
    await user.click(screen.getByRole("button", { name: "Run live preflight" }));

    expect(await screen.findByRole("heading", { name: "Preflight blocked" })).toBeVisible();
    expect(screen.getAllByText(/market is unavailable/i).length).toBeGreaterThan(0);
    expect(screen.getByText("No operation worker is available.")).toBeVisible();
    expect(screen.getByRole("checkbox", { name: /Authorize this exact live ceiling/ })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Launch confirmed campaign" })).toBeDisabled();
  });
});

function renderExperiment() {
  window.history.replaceState(null, "", "/lab/campaigns");
  return render(
    <RouterProvider>
      <ExperimentsPage />
    </RouterProvider>,
  );
}

function experimentFetch(
  entry: ExperimentCatalogEntry,
  preflight: ExperimentPreflight,
  options: {
    readonly readiness?: ReadinessResponse;
    readonly start?: Response;
  } = {},
) {
  return vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
    const url = String(input);
    if (url.endsWith("/system/readiness")) {
      return jsonResponse(options.readiness ?? readinessResponse());
    }
    if (url.endsWith("/experiments/catalog")) {
      return jsonResponse({ experiments: [entry] });
    }
    if (url.endsWith("/experiments/preflight") && init?.method === "POST") {
      return jsonResponse({ preflight, preflight_hash: PREFLIGHT_HASH });
    }
    if (url.endsWith("/experiments") && init?.method === "POST") {
      return options.start ?? jsonResponse({ operation: experimentOperation() }, 202);
    }
    return jsonResponse({ detail: "unknown test request" }, 404);
  });
}

function experimentEntry(): ExperimentCatalogEntry {
  return {
    catalog_id: "experiment_edge_audit",
    source_path: "config/experiments/edge_audit_v1.toml",
    experiment_id: "edge_audit_v1",
    config_fingerprint: CONFIG_FINGERPRINT,
    basket_size: 2,
    tickers: ["KXRATE-26DEC-T4.5", "KXGDP-26-Q3-T2.0"],
    min_valid_markets: 2,
    valid: true,
    validation_issues: [],
  };
}

function experimentPreflight(
  entry: ExperimentCatalogEntry,
  options: {
    readonly ready?: boolean;
    readonly blockers?: readonly string[];
    readonly verifiedMarketCount?: number;
  } = {},
): ExperimentPreflight {
  const ready = options.ready ?? true;
  return {
    experiment: entry,
    markets: [
      {
        ticker: "KXRATE-26DEC-T4.5",
        label: "December policy rate",
        domain: "economics",
        series_ticker: "KXRATE",
      },
      {
        ticker: "KXGDP-26-Q3-T2.0",
        label: "Third-quarter growth",
        domain: "economics",
        series_ticker: "KXGDP",
      },
    ],
    availability_checked: true,
    market_availability: [
      {
        ticker: "KXRATE-26DEC-T4.5",
        available: true,
        blocker: null,
        contract_fingerprint: "e".repeat(64),
      },
      {
        ticker: "KXGDP-26-Q3-T2.0",
        available: ready,
        blocker: ready ? null : "market is unavailable",
        contract_fingerprint: ready ? "f".repeat(64) : null,
      },
    ],
    verified_market_count: options.verifiedMarketCount ?? 2,
    ready,
    blockers: options.blockers ?? [],
    authorization_fingerprint: ready ? AUTHORIZATION_FINGERPRINT : null,
    runtime_config_fingerprint: "9".repeat(64),
    provider: "vertex",
    model: "gemini-3.6-flash",
    thinking_level: "high",
    agent_count: 6,
    agent_roster_fingerprint: "d".repeat(64),
    gemini_calls_per_market: 26,
    gemini_call_ceiling: ready ? 52 : 0,
    gemini_provider_request_ceiling: ready ? 156 : 0,
    firecrawl_search_request_ceiling: ready ? 8 : 0,
    firecrawl_scrape_request_ceiling: ready ? 12 : 0,
    firecrawl_credit_ceiling: ready ? 28 : 0,
    confirmation_text: CONFIRMATION,
  };
}

function experimentOperation(): OperationSummary {
  return {
    id: "experiment-operation",
    kind: "experiment",
    status: "queued",
    current_stage: null,
    run_id: null,
    market: null,
    created_at: "2026-07-31T04:00:00Z",
    started_at: null,
    completed_at: null,
    error_type: null,
    error_message: null,
    acknowledged_at: null,
    retry_of_operation_id: null,
  };
}

function readinessResponse(overrides: Partial<ReadinessResponse> = {}): ReadinessResponse {
  return {
    status: "ready",
    version: "test",
    checked_at: "2026-07-31T04:00:00Z",
    checks: [],
    csrf_token: "csrf-experiment",
    runtime: null,
    ...overrides,
  };
}

function jsonResponse(payload: object, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}
