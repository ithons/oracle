import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import type {
  OperationSummary,
  ReadinessResponse,
  ReplayCatalogEntry,
  ReplayPreflight,
} from "../api/contracts";
import { RouterProvider } from "../utils/router";
import { ReplayLabPage } from "./ReplayLabPage";

const CONTENT_HASH = "b".repeat(64);

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("ReplayLabPage", () => {
  it("binds launch to an exact no-spend preflight despite Gemini blockers", async () => {
    const entry = replayDataset();
    const fetchMock = replayFetch(entry, {
      readiness: readinessResponse({
        status: "blocked",
        checks: [blockedCheck("credentials", "Google credentials are missing.")],
      }),
      start: jsonResponse({ operation: replayOperation() }, 202),
    });
    vi.stubGlobal("fetch", fetchMock);
    vi.spyOn(crypto, "randomUUID").mockReturnValue(
      "replay-idempotency-key" as ReturnType<typeof crypto.randomUUID>,
    );

    render(
      <RouterProvider>
        <ReplayLabPage />
      </RouterProvider>,
    );
    const user = userEvent.setup();

    const choice = await screen.findByRole("radio", { name: /Synthetic edge cases/ });
    await user.click(choice);
    expect(screen.getByText(CONTENT_HASH)).toBeVisible();
    await user.click(screen.getByRole("button", { name: "Run replay preflight" }));

    const sealHeading = await screen.findByRole("heading", { name: "Ready and no-spend" });
    const seal = sealHeading.closest("section");
    expect(seal).not.toBeNull();
    expect(within(seal as HTMLElement).getByText("Gemini calls")).toBeVisible();
    expect(within(seal as HTMLElement).getByText("Firecrawl calls")).toBeVisible();
    expect(within(seal as HTMLElement).getByText("Network calls")).toBeVisible();
    expect(within(seal as HTMLElement).getAllByText("0")).toHaveLength(4);
    expect(within(seal as HTMLElement).queryByRole("checkbox")).not.toBeInTheDocument();

    const launch = screen.getByRole("button", { name: "Launch exact preflight" });
    expect(launch).toBeEnabled();
    await user.click(launch);

    expect(
      await screen.findByRole("link", { name: /Open operation replay-opera/i }),
    ).toHaveAttribute("href", "/operations/replay-operation");
    const preflightCall = fetchMock.mock.calls.find(([input]) =>
      String(input).endsWith("/replays/preflight"),
    );
    expect(JSON.parse(String(preflightCall?.[1]?.body))).toEqual({
      catalog_id: entry.catalog_id,
    });
    expect(new Headers(preflightCall?.[1]?.headers).get("X-CSRF-Token")).toBe("csrf-replay");
    const startCall = fetchMock.mock.calls.find(([input]) =>
      String(input).endsWith("/replays"),
    );
    expect(JSON.parse(String(startCall?.[1]?.body))).toEqual({
      catalog_id: entry.catalog_id,
      content_hash: CONTENT_HASH,
      idempotency_key: "replay-idempotency-key",
    });
    expect(new Headers(startCall?.[1]?.headers).get("X-CSRF-Token")).toBe("csrf-replay");
  });

  it("expires the preflight when the backend detects changed content", async () => {
    const entry = replayDataset();
    vi.stubGlobal(
      "fetch",
      replayFetch(entry, {
        start: jsonResponse({ detail: "replay dataset changed after preflight" }, 409),
      }),
    );

    render(
      <RouterProvider>
        <ReplayLabPage />
      </RouterProvider>,
    );
    const user = userEvent.setup();
    await user.click(await screen.findByRole("radio", { name: /Synthetic edge cases/ }));
    await user.click(screen.getByRole("button", { name: "Run replay preflight" }));
    const launch = await screen.findByRole("button", { name: "Launch exact preflight" });
    await waitFor(() => expect(launch).toBeEnabled());
    await user.click(launch);

    expect(await screen.findByRole("heading", { name: "Preflight expired" })).toBeVisible();
    expect(screen.getByText(/dataset changed after preflight/i)).toBeVisible();
    expect(screen.getByRole("button", { name: "Launch exact preflight" })).toBeDisabled();
  });

  it("shows dataset validation issues and blocks invalid replay", async () => {
    const entry = replayDataset({
      valid: false,
      contentHash: null,
      issues: [
        {
          severity: "error",
          message: "Case has no pre-resolution snapshot.",
          record_index: 4,
          case_id: "case-4",
        },
      ],
    });
    vi.stubGlobal(
      "fetch",
      replayFetch(entry, {
        preflight: replayPreflight(entry, {
          ready: false,
          blockers: ["Case has no pre-resolution snapshot."],
        }),
      }),
    );

    render(
      <RouterProvider>
        <ReplayLabPage />
      </RouterProvider>,
    );
    const user = userEvent.setup();
    await user.click(await screen.findByRole("radio", { name: /Synthetic edge cases/ }));
    expect(screen.getByText("Case has no pre-resolution snapshot.")).toBeVisible();
    expect(screen.getByText(/Case case-4/)).toBeVisible();
    await user.click(screen.getByRole("button", { name: "Run replay preflight" }));

    expect(await screen.findByRole("heading", { name: "Preflight blocked" })).toBeVisible();
    expect(screen.getByRole("button", { name: "Launch exact preflight" })).toBeDisabled();
  });

  it("invalidates preflight on catalog refresh and honors the worker blocker", async () => {
    const entry = replayDataset();
    const fetchMock = replayFetch(entry, {
      readiness: readinessResponse({
        status: "blocked",
        checks: [blockedCheck("operation_worker", "The worker did not start.")],
      }),
    });
    vi.stubGlobal("fetch", fetchMock);

    render(
      <RouterProvider>
        <ReplayLabPage />
      </RouterProvider>,
    );
    const user = userEvent.setup();
    await user.click(await screen.findByRole("radio", { name: /Synthetic edge cases/ }));
    await user.click(screen.getByRole("button", { name: "Run replay preflight" }));
    expect(await screen.findByRole("heading", { name: "Ready and no-spend" })).toBeVisible();
    expect(screen.getByRole("button", { name: "Launch exact preflight" })).toBeDisabled();
    expect(screen.getByText(/operation worker is blocked/i)).toBeVisible();

    await user.click(screen.getByRole("button", { name: "Refresh" }));
    await waitFor(() =>
      expect(
        fetchMock.mock.calls.filter(([input]) => String(input).endsWith("/replays/catalog")),
      ).toHaveLength(2),
    );
    expect(screen.queryByRole("heading", { name: "Ready and no-spend" })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Launch exact preflight" })).toBeDisabled();
  });
});

function replayFetch(
  entry: ReplayCatalogEntry,
  options: {
    readonly readiness?: ReadinessResponse;
    readonly preflight?: ReplayPreflight;
    readonly start?: Response;
  } = {},
) {
  return vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
    const url = String(input);
    if (url.endsWith("/system/readiness")) {
      return jsonResponse(options.readiness ?? readinessResponse());
    }
    if (url.endsWith("/replays/catalog")) {
      return jsonResponse({ datasets: [entry] });
    }
    if (url.endsWith("/replays/preflight") && init?.method === "POST") {
      return jsonResponse({ preflight: options.preflight ?? replayPreflight(entry) });
    }
    if (url.endsWith("/replays") && init?.method === "POST") {
      return options.start ?? jsonResponse({ operation: replayOperation() }, 202);
    }
    return jsonResponse({ detail: "unknown test request" }, 404);
  });
}

function replayDataset(
  options: {
    readonly valid?: boolean;
    readonly contentHash?: string | null;
    readonly issues?: ReplayCatalogEntry["validation"]["issues"];
  } = {},
): ReplayCatalogEntry {
  return {
    catalog_id: "examples:synthetic",
    source_kind: "manifest",
    source_path: "examples/backtests/synthetic.toml",
    dataset_id: "synthetic-v1",
    content_hash: options.contentHash === undefined ? CONTENT_HASH : options.contentHash,
    name: "Synthetic edge cases",
    description: "A fixed collection of resolved forecast cases.",
    source: "Oracle fixtures",
    temporal_policy: "Snapshots precede resolution.",
    tags: ["synthetic"],
    validation: {
      valid: options.valid ?? true,
      total_records: 8,
      scored_records: 6,
      byte_count: 4096,
      issues: options.issues ?? [],
    },
    dataset_byte_limit: 268_435_456,
    dataset_record_limit: 10_000,
    shard_byte_limit: 67_108_864,
    record_byte_limit: 1_048_576,
    manifest_byte_limit: 1_048_576,
  };
}

function replayPreflight(
  entry: ReplayCatalogEntry,
  overrides: Partial<ReplayPreflight> = {},
): ReplayPreflight {
  return {
    dataset: entry,
    ready: true,
    blockers: [],
    mode: "deterministic_pipeline_replay",
    execution_notice:
      "Deterministic pipeline replay only. No live Gemini, Firecrawl, or network calls.",
    uses_live_gemini: false,
    uses_firecrawl: false,
    uses_network: false,
    firecrawl_credit_ceiling: 0,
    ...overrides,
  };
}

function replayOperation(): OperationSummary {
  return {
    id: "replay-operation",
    kind: "replay",
    status: "queued",
    current_stage: null,
    run_id: null,
    market: null,
    created_at: "2026-07-30T20:00:00Z",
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
    status: "degraded",
    version: "test",
    checked_at: "2026-07-30T20:00:00Z",
    checks: [],
    csrf_token: "csrf-replay",
    ...overrides,
  };
}

function blockedCheck(id: string, detail: string): ReadinessResponse["checks"][number] {
  return { id, label: id, status: "blocked", detail, action: null };
}

function jsonResponse(payload: object, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}
