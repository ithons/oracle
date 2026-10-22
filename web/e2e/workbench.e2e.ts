import AxeBuilder from "@axe-core/playwright";
import { expect, type Page, test } from "@playwright/test";

import type { TradingStatusResponse } from "../src/api/contracts";

const SEEDED_RUN_ID = "run-e2e-seeded";
const PREFLIGHT_CONFIRMATION =
  "This run can make 26 Gemini logical generation calls (78 provider HTTP attempts including retries), 4 Firecrawl searches, and 6 Firecrawl scrapes, using at most 14 Firecrawl credits before cache hits.";
const REPLAY_CONTENT_HASH = "b".repeat(64);
const OUTCOME_ARTIFACT_HASH = "a".repeat(64);
const WCAG_2_2_AA_TAGS = [
  "wcag2a",
  "wcag2aa",
  "wcag21a",
  "wcag21aa",
  "wcag22aa",
] as const;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function captureExternalRequests(page: Page): string[] {
  const externalRequests: string[] = [];
  page.on("request", (request) => {
    const url = new URL(request.url());
    if (url.hostname !== "127.0.0.1" && url.hostname !== "localhost") {
      externalRequests.push(request.url());
    }
  });
  return externalRequests;
}

async function expectNoWcagViolations(page: Page): Promise<void> {
  const scan = await new AxeBuilder({ page }).withTags([...WCAG_2_2_AA_TAGS]).analyze();
  expect(scan.violations).toEqual([]);
}

async function stubBlockedPreflight(page: Page): Promise<void> {
  await page.route("**/api/v1/forecasts/preflight", async (route) => {
    expect(route.request().method()).toBe("POST");
    expect(route.request().postDataJSON()).toEqual({ market: "KXHERMETIC-26DEC31-T1" });
    expect(route.request().headers()["x-csrf-token"]).toBe("e2e-csrf-token");
    await route.fulfill({
      json: {
        requested_market: "KXHERMETIC-26DEC31-T1",
        market_ticker: "KXHERMETIC-26DEC31-T1",
        event_ticker: "KXHERMETIC-26DEC31",
        title: "Hermetic forecast contract",
        proposition: "Will the hermetic forecast resolve yes?",
        resolution_criteria: "Resolves Yes only if the local fixture condition is met.",
        settlement_sources: ["Hermetic fixture"],
        close_time: "2026-12-31T23:00:00Z",
        expected_expiration_time: "2027-01-01T00:00:00Z",
        category: "E2E",
        domain_tags: ["e2e"],
        sibling_markets: [],
        ambiguity_notes: ["The local fixture has no external settlement record."],
        execution_mode: "live",
        config_fingerprint: "a".repeat(64),
        authorization_fingerprint: null,
        provider: "vertex",
        model: "gemini-3.8-flash",
        thinking_level: "high",
        agent_count: 6,
        agent_roster_fingerprint: "b".repeat(64),
        max_retries: 2,
        gemini_call_ceiling: 26,
        gemini_provider_request_ceiling: 78,
        ready: false,
        blockers: ["Vertex AI project is not configured."],
        firecrawl_search_request_ceiling: 4,
        firecrawl_scrape_request_ceiling: 6,
        firecrawl_credit_ceiling: 14,
        uses_live_gemini: true,
        uses_firecrawl: true,
        uses_network: true,
        confirmation_text: PREFLIGHT_CONFIRMATION,
        preflight_hash: "c".repeat(64),
      },
    });
  });
}

async function stubTradingShell(
  page: Page,
  currentStatus: () => ReturnType<typeof tradingStatusFixture>,
): Promise<void> {
  await page.route("**/api/v1/system/readiness", async (route) => {
    await route.fulfill({
      json: {
        status: "ready",
        version: "e2e",
        checked_at: "2026-07-31T12:00:00Z",
        checks: [],
        csrf_token: "e2e-csrf-token",
        runtime: null,
        trading: currentStatus(),
      },
    });
  });
  await page.route("**/api/v1/trading/status", async (route) => {
    await route.fulfill({ json: currentStatus() });
  });
}

function tradingStatusFixture(stopped = false): TradingStatusResponse {
  return {
    version: stopped ? 2 : 1,
    forecast_mode: "provider_backed",
    trading_mode: stopped ? "DISABLED" : "PAPER",
    account_environment: "none",
    campaign_id: "campaign-e2e",
    campaign_active: true,
    strategy: "blind",
    feed_observed_at: "2026-07-31T11:59:48Z",
    feed_age_seconds: "12",
    feed_stale: false,
    cash: "900.000000",
    reserved_cash: "0.000000",
    open_exposure: "100.000000",
    equity: "1000.000000",
    drawdown_bps: null,
    risk_halted: stopped,
    halted_strategies: [],
    emergency_stopped: stopped,
    open_alerts: 0,
    units: {
      money: "microdollar",
      money_scale: 1_000_000,
      price: "0.0001 USD",
      quantity: "0.01 contract",
    },
  };
}

test("serves a seeded run at a direct browser route", async ({ page }) => {
  const externalRequests = captureExternalRequests(page);

  const response = await page.goto(`/runs/${SEEDED_RUN_ID}`, { waitUntil: "networkidle" });

  expect(response?.ok()).toBe(true);
  await expect(page).toHaveURL(new RegExp(`/runs/${SEEDED_RUN_ID}$`));
  await expect(
    page.getByRole("heading", { name: "Will the hermetic forecast resolve yes?", level: 1 }),
  ).toBeVisible();
  await expect(
    page.getByRole("img", { name: "Belief trace across the price seal" }),
  ).toBeVisible();
  await expect(page.getByRole("table", { name: "Belief trace values" })).toBeVisible();
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});

test("keeps live work disabled when readiness is blocked", async ({ page }) => {
  const externalRequests = captureExternalRequests(page);
  await stubBlockedPreflight(page);

  await page.goto("/forecast-evidence/new", { waitUntil: "networkidle" });
  const start = page.getByRole("button", { name: "Start forecast" });
  await expect(page.getByRole("heading", { name: "New forecast", level: 1 })).toBeVisible();
  await expect(page.getByRole("navigation", { name: "Primary navigation" })).toBeVisible();
  await expect(page.getByText("Recent conclusions")).toHaveCount(0);
  await page.getByLabel("Kalshi ticker or URL").fill("KXHERMETIC-26DEC31-T1");
  await page.getByRole("button", { name: "Run preflight" }).click();
  const preflightRecord = page.getByLabel("Hermetic forecast contract");
  await expect(preflightRecord).toBeVisible();
  await expect(
    preflightRecord.getByText("KXHERMETIC-26DEC31-T1", { exact: true }),
  ).toBeVisible();
  await expect(page.getByText("Gemini 3.8 Flash")).toBeVisible();
  await expect(page.getByText("High thinking")).toBeVisible();
  await expect(page.getByText("4 requests")).toBeVisible();
  await expect(page.getByText("6 requests")).toBeVisible();
  await expect(page.getByText("14 credits")).toBeVisible();
  await expect(page.getByText("Vertex AI project is not configured.")).toBeVisible();
  await expect(page.getByRole("checkbox", { name: PREFLIGHT_CONFIRMATION })).toBeDisabled();

  await expect(page.getByRole("link", { name: /System blocked/i })).toBeVisible();
  await expect(start).toBeDisabled();
  await expect(
    page.getByText(
      "Live forecasts are blocked until the System page reports every required check ready.",
    ),
  ).toBeVisible();
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});

test("keeps the preflight record within a mobile viewport", async ({ page }) => {
  const externalRequests = captureExternalRequests(page);
  await page.setViewportSize({ width: 390, height: 844 });
  await stubBlockedPreflight(page);

  await page.goto("/forecast-evidence/new", { waitUntil: "networkidle" });
  await page.getByLabel("Kalshi ticker or URL").fill("KXHERMETIC-26DEC31-T1");
  await page.getByRole("button", { name: "Run preflight" }).click();

  const record = page.locator(".preflight-record");
  await expect(record).toBeVisible();
  const bounds = await record.evaluate((element) => {
    const rectangle = element.getBoundingClientRect();
    return { left: rectangle.left, right: rectangle.right };
  });
  expect(bounds.left).toBeGreaterThanOrEqual(0);
  expect(bounds.right).toBeLessThanOrEqual(390);
  await expect(page.getByRole("checkbox", { name: PREFLIGHT_CONFIRMATION })).toBeDisabled();
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});

test("reflows the complete lifecycle navigation at 320 pixels", async ({ page }) => {
  const externalRequests = captureExternalRequests(page);
  await page.setViewportSize({ width: 320, height: 720 });

  await page.goto("/", { waitUntil: "networkidle" });

  const navigation = page.getByRole("navigation", { name: "Primary navigation" });
  await expect(navigation).toBeVisible();
  await expect(navigation.getByRole("link", { name: "Cockpit" })).toBeVisible();
  await expect(navigation.getByRole("link", { name: "Markets" })).toBeVisible();
  await expect(navigation.getByRole("link", { name: "Portfolio" })).toBeVisible();
  await expect(navigation.getByRole("link", { name: "Performance" })).toBeVisible();
  await expect(navigation.getByRole("link", { name: "Forecast evidence" })).toBeVisible();
  await expect(
    navigation.getByRole("link", { name: /System (ready|blocked|degraded)/i }),
  ).toBeVisible();
  await navigation.getByRole("link", { name: "Forecast evidence" }).click();
  const forecastSections = page.getByRole("navigation", {
    name: "Forecast evidence sections",
  });
  await expect(forecastSections).toBeVisible();
  await expect(forecastSections.getByRole("link", { name: "Run history" })).toBeVisible();
  const bounds = await navigation.evaluate((element) => {
    const rectangle = element.getBoundingClientRect();
    return { bottom: rectangle.bottom, left: rectangle.left, right: rectangle.right };
  });
  expect(bounds.left).toBeGreaterThanOrEqual(0);
  expect(bounds.right).toBeLessThanOrEqual(320);
  expect(bounds.bottom).toBeLessThanOrEqual(720);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);

  await forecastSections.getByRole("link", { name: "Replay" }).click();
  await expect(forecastSections.getByRole("link", { name: "Campaigns" })).toBeVisible();

  await navigation.getByRole("link", { name: "Portfolio" }).click();
  await expect(page).toHaveURL(/\/portfolio$/);
  await expect(navigation.getByRole("link", { name: "Portfolio" })).toHaveAttribute(
    "aria-current",
    "page",
  );
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});

test("keeps the safety strip persistent and operable at 320 pixels", async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 720 });
  await stubTradingShell(page, () => tradingStatusFixture());
  const routes = ["/", "/markets", "/portfolio", "/performance", "/forecast-evidence/new", "/system"];

  for (const route of routes) {
    await page.goto(route, { waitUntil: "networkidle" });
    const safety = page.getByRole("region", { name: "Trading safety status" });
    await expect(safety).toBeVisible();
    await expect(safety.getByText("PAPER", { exact: true })).toBeVisible();
    const emergency = safety.getByRole("button", { name: "Emergency stop" });
    const bounds = await emergency.boundingBox();
    expect(bounds?.width).toBeGreaterThanOrEqual(44);
    expect(bounds?.height).toBeGreaterThanOrEqual(44);
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
  }

  await page.evaluate(() => {
    const spacer = document.createElement("div");
    spacer.style.height = "2000px";
    document.querySelector("main")?.append(spacer);
    window.scrollTo(0, document.body.scrollHeight);
  });
  await expect(page.getByRole("region", { name: "Trading safety status" })).toBeInViewport();
});

test("latches emergency stop from the keyboard and preserves it on reload", async ({ page }) => {
  let stopped = false;
  await stubTradingShell(page, () => tradingStatusFixture(stopped));
  await page.route("**/api/v1/trading/emergency-stop", async (route) => {
    expect(route.request().method()).toBe("POST");
    expect(route.request().headers()["x-csrf-token"]).toBe("e2e-csrf-token");
    const body: unknown = route.request().postDataJSON();
    expect(isRecord(body) && body.expected_version).toBe(1);
    expect(isRecord(body) && body.idempotency_key).toMatch(/^oracle-[0-9a-f]{64}$/);
    stopped = true;
    await route.fulfill({ json: tradingStatusFixture(true) });
  });
  await page.goto("/", { waitUntil: "networkidle" });
  const emergency = page.getByRole("button", { name: "Emergency stop" });
  await emergency.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("button", { name: "Emergency stop latched" })).toBeDisabled();
  await page.reload({ waitUntil: "networkidle" });
  await expect(page.getByRole("button", { name: "Emergency stop latched" })).toBeDisabled();
});

test("honors reduced motion", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.goto("/", { waitUntil: "networkidle" });
  const motion = await page.evaluate(() => {
    const mark = document.createElement("span");
    mark.className = "activity-mark";
    document.body.append(mark);
    const style = getComputedStyle(mark);
    return { duration: style.animationDuration, iterations: style.animationIterationCount };
  });
  const durationMilliseconds = motion.duration.endsWith("ms")
    ? Number.parseFloat(motion.duration)
    : Number.parseFloat(motion.duration) * 1000;
  expect(durationMilliseconds).toBeLessThanOrEqual(0.01);
  expect(motion.iterations).toBe("1");
});

test("keeps the system route focused on readiness", async ({ page }) => {
  const externalRequests = captureExternalRequests(page);

  await page.goto("/system", { waitUntil: "networkidle" });

  await expect(page.getByRole("heading", { name: "System readiness", level: 1 })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Preflight checks", level: 2 })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Operation history" })).toHaveCount(0);
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});

test("keeps the complete operation ledger contained on mobile", async ({ page }) => {
  const externalRequests = captureExternalRequests(page);
  await page.setViewportSize({ width: 390, height: 844 });

  await page.goto("/operations", { waitUntil: "networkidle" });

  await expect(page.getByRole("heading", { name: "Operation ledger", level: 1 })).toBeVisible();
  await expect(page.getByRole("heading", { name: "No operations yet" })).toBeVisible();
  await expect(page.getByRole("link", { name: "Portfolio" })).toHaveAttribute(
    "aria-current",
    "location",
  );
  const documentWidth = await page.evaluate(() => document.documentElement.scrollWidth);
  expect(documentWidth).toBeLessThanOrEqual(390);
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});

test("presents accepted outcomes and provider provenance on mobile", async ({ page }) => {
  const externalRequests = captureExternalRequests(page);
  await page.setViewportSize({ width: 390, height: 844 });
  const observation = outcomeObservationFixture();
  await page.route("**/api/v1/outcomes/status**", async (route) => {
    await route.fulfill({
      json: {
        markets: [
          {
            market_ticker: "KXHERMETIC-26DEC31-T1",
            accepted: {
              market_ticker: "KXHERMETIC-26DEC31-T1",
              outcome: true,
              resolved_at: "2027-01-01T00:00:00Z",
              accepted_at: "2027-01-01T00:01:00Z",
              accepted_observation_id: observation.id,
            },
            latest_observation: observation,
            observation_count: 1,
          },
        ],
        limit: 20,
        offset: 0,
      },
    });
  });
  await page.route("**/api/v1/outcomes/history**", async (route) => {
    await route.fulfill({
      json: {
        observations: [observation],
        market_ticker: null,
        operation_id: null,
        limit: 20,
        offset: 0,
      },
    });
  });

  await page.goto("/outcomes", { waitUntil: "networkidle" });

  await expect(page.getByRole("heading", { name: "Outcome register", level: 1 })).toBeVisible();
  await expect(page.getByText("YES", { exact: true })).toBeVisible();
  await expect(page.getByText(OUTCOME_ARTIFACT_HASH).first()).toBeVisible();
  await expect(page.getByRole("button", { name: "Start outcome sync" })).toBeEnabled();
  await expect(page.getByRole("link", { name: "Performance" })).toHaveAttribute(
    "aria-current",
    "location",
  );
  const recordBounds = await page.locator(".outcome-market-record").evaluate((element) => {
    const rectangle = element.getBoundingClientRect();
    return { left: rectangle.left, right: rectangle.right };
  });
  expect(recordBounds.left).toBeGreaterThanOrEqual(0);
  expect(recordBounds.right).toBeLessThanOrEqual(390);
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});

test("uses a keyboard-operable exact replay preflight with a zero-spend seal", async ({ page }) => {
  const externalRequests = captureExternalRequests(page);
  await page.setViewportSize({ width: 390, height: 844 });
  const dataset = replayDatasetFixture();
  await page.route("**/api/v1/replays/catalog", async (route) => {
    await route.fulfill({ json: { datasets: [dataset] } });
  });
  await page.route("**/api/v1/replays/preflight", async (route) => {
    expect(route.request().method()).toBe("POST");
    expect(route.request().postDataJSON()).toEqual({ catalog_id: dataset.catalog_id });
    expect(route.request().headers()["x-csrf-token"]).toBe("e2e-csrf-token");
    await route.fulfill({
      json: {
        preflight: {
          dataset,
          ready: true,
          blockers: [],
          mode: "deterministic_pipeline_replay",
          execution_notice:
            "Deterministic pipeline replay only. No live Gemini, Firecrawl, or network calls.",
          uses_live_gemini: false,
          uses_firecrawl: false,
          uses_network: false,
          firecrawl_credit_ceiling: 0,
        },
      },
    });
  });

  await page.goto("/lab", { waitUntil: "networkidle" });
  const datasetChoice = page.getByRole("radio", { name: /Hermetic replay set/ });
  await datasetChoice.focus();
  await page.keyboard.press("Space");
  await expect(datasetChoice).toBeChecked();
  await page.getByRole("button", { name: "Run replay preflight" }).click();

  await expect(page.getByRole("heading", { name: "Ready and no-spend" })).toBeVisible();
  await expect(page.getByRole("button", { name: "Launch exact preflight" })).toBeEnabled();
  await expect(page.getByText("Gemini calls")).toBeVisible();
  await expect(page.getByText("Firecrawl credits")).toBeVisible();
  const specimenBounds = await page.locator(".dataset-specimen").evaluate((element) => {
    const rectangle = element.getBoundingClientRect();
    return { left: rectangle.left, right: rectangle.right };
  });
  expect(specimenBounds.left).toBeGreaterThanOrEqual(0);
  expect(specimenBounds.right).toBeLessThanOrEqual(390);
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});

test("presents evaluation evidence as an accessible chart and table on mobile", async ({
  page,
}) => {
  const externalRequests = captureExternalRequests(page);
  await page.setViewportSize({ width: 390, height: 844 });
  const summary = evaluationSummaryFixture();
  await page.route("**/api/v1/evaluations/cohorts**", async (route) => {
    const url = new URL(route.request().url());
    expect(url.searchParams.has("bucket_count")).toBe(false);
    expect(url.searchParams.get("limit")).toBe("25");
    expect(url.searchParams.get("offset")).toBe("0");
    await route.fulfill({
      json: {
        summaries: [summary],
        total: 1,
        limit: 25,
        offset: 0,
        bucket_count: 10,
      },
    });
  });

  await page.goto("/outcomes/evaluation", { waitUntil: "networkidle" });

  await expect(page.getByRole("heading", { name: "Evaluation evidence", level: 1 })).toBeVisible();
  await expect(page.getByRole("link", { name: "Performance" })).toHaveAttribute(
    "aria-current",
    "location",
  );
  await expect(
    page.getByRole("img", { name: /Calibration plot for agent:base-rate:blind/ }),
  ).toBeVisible();
  await expect(
    page.getByRole("table", { name: "Calibration bins for agent:base-rate:blind" }),
  ).toBeVisible();
  await expect(page.getByText("Paired unique markets")).toBeVisible();
  await expect(page.getByText(/Negative values favor the target/)).toBeVisible();
  const cardBounds = await page.locator(".cohort-card").evaluate((element) => {
    const rectangle = element.getBoundingClientRect();
    return { left: rectangle.left, right: rectangle.right };
  });
  expect(cardBounds.left).toBeGreaterThanOrEqual(0);
  expect(cardBounds.right).toBeLessThanOrEqual(390);
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});

test("keeps evaluation debt truthful and reachable at 320 pixels", async ({ page }) => {
  const externalRequests = captureExternalRequests(page);
  await page.setViewportSize({ width: 320, height: 720 });
  await page.route("**/api/v1/evaluations/debt**", async (route) => {
    const url = new URL(route.request().url());
    expect(url.searchParams.get("limit")).toBe("500");
    expect(url.searchParams.get("offset")).toBe("0");
    expect(url.searchParams.get("status")).toBe("blocked");
    await route.fulfill({
      json: {
        observed_at: "2026-07-31T20:00:00Z",
        summary: {
          completed_run_count: 2,
          market_count: 2,
          debt_run_count: 1,
          debt_market_count: 1,
          retryable_debt_run_count: 1,
          blocked_run_count: 0,
          no_accepted_outcome_run_count: 1,
          complete_run_count: 0,
          complete_with_exclusions_run_count: 0,
          scored_target_count: 2,
          excluded_target_count: 0,
          missing_target_count: 1,
          missing_policy_evaluation_count: 0,
          failed_scoring_run_count: 0,
          interrupted_scoring_run_count: 0,
        },
        markets: [],
        runs: [],
        total_run_count: 2,
        filtered_run_count: 0,
        limit: 25,
        offset: 0,
      },
    });
  });

  await page.goto("/outcomes/debt?status=blocked", { waitUntil: "networkidle" });

  await expect(page.getByRole("heading", { name: "Evaluation debt", level: 1 })).toBeVisible();
  const outcomeSections = page.getByRole("navigation", { name: "Outcome sections" });
  await expect(outcomeSections).toBeVisible();
  await expect(outcomeSections.getByRole("link", { name: "Outcome register" })).toBeVisible();
  await expect(outcomeSections.getByRole("link", { name: "Evaluation evidence" })).toBeVisible();
  await expect(outcomeSections.getByRole("link", { name: "Evaluation debt" })).toHaveAttribute(
    "aria-current",
    "page",
  );
  await expect(page.getByRole("heading", { name: "No runs match these filters" })).toBeVisible();
  await expect(page.getByText("Waiting is not debt.")).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});

test("uses keyboard confirmation for an exact hash-bound experiment campaign on mobile", async ({
  page,
}) => {
  const externalRequests = captureExternalRequests(page);
  await page.setViewportSize({ width: 390, height: 844 });
  const entry = experimentCatalogFixture();
  const preflight = experimentPreflightFixture(entry);
  await page.route("**/api/v1/system/readiness", async (route) => {
    await route.fulfill({
      json: {
        status: "ready",
        version: "e2e",
        checked_at: "2026-07-31T04:00:00Z",
        checks: [],
        csrf_token: "e2e-csrf-token",
      },
    });
  });
  await page.route("**/api/v1/experiments/catalog", async (route) => {
    await route.fulfill({ json: { experiments: [entry] } });
  });
  await page.route("**/api/v1/experiments/preflight", async (route) => {
    expect(route.request().method()).toBe("POST");
    expect(route.request().postDataJSON()).toEqual({ catalog_id: entry.catalog_id });
    expect(route.request().headers()["x-csrf-token"]).toBe("e2e-csrf-token");
    await route.fulfill({
      json: { preflight, preflight_hash: "c".repeat(64) },
    });
  });
  await page.route("**/api/v1/experiments", async (route) => {
    if (route.request().method() !== "POST") {
      await route.fallback();
      return;
    }
    const body: unknown = route.request().postDataJSON();
    expect(body).toMatchObject({
      catalog_id: entry.catalog_id,
      config_fingerprint: "a".repeat(64),
      authorization_fingerprint: "b".repeat(64),
      preflight_hash: "c".repeat(64),
      confirm_live_cost: true,
    });
    expect(isRecord(body) && typeof body.idempotency_key === "string").toBe(true);
    await route.fulfill({
      status: 202,
      json: {
        operation: {
          id: "experiment-e2e-operation",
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
        },
      },
    });
  });

  await page.goto("/lab/campaigns", { waitUntil: "networkidle" });
  const choice = page.getByRole("radio", { name: /edge_audit_e2e/ });
  await choice.focus();
  await page.keyboard.press("Space");
  await expect(choice).toBeChecked();
  const inspect = page.getByRole("button", { name: "Run live preflight" });
  await inspect.focus();
  await page.keyboard.press("Enter");

  await expect(page.getByRole("heading", { name: "Ready for confirmation" })).toBeVisible();
  await expect(page.getByText("KXHERMETIC-26DEC31-T1", { exact: true }).last()).toBeVisible();
  const confirmation = page.getByRole("checkbox", {
    name: /Authorize this exact live ceiling/,
  });
  await confirmation.focus();
  await page.keyboard.press("Space");
  await expect(confirmation).toBeChecked();
  const launch = page.getByRole("button", { name: "Launch confirmed campaign" });
  await expect(launch).toBeEnabled();
  await launch.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("link", { name: /Open operation experiment-/ })).toBeVisible();
  const specimenBounds = await page.locator(".experiment-authorization").evaluate((element) => {
    const rectangle = element.getBoundingClientRect();
    return { left: rectangle.left, right: rectangle.right };
  });
  expect(specimenBounds.left).toBeGreaterThanOrEqual(0);
  expect(specimenBounds.right).toBeLessThanOrEqual(390);
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});

function outcomeObservationFixture() {
  return {
    id: "observation-e2e",
    operation_id: null,
    market_ticker: "KXHERMETIC-26DEC31-T1",
    payload_ticker: "KXHERMETIC-26DEC31-T1",
    provider: "kalshi",
    endpoint_tier: "historical",
    attempted_at: "2027-01-01T00:00:30Z",
    fetched_at: "2027-01-01T00:00:31Z",
    http_status: 200,
    fetch_status: "fetched",
    provider_status: "finalized",
    observed_outcome: true,
    provider_resolved_at: "2027-01-01T00:00:00Z",
    payload_artifact_hash: OUTCOME_ARTIFACT_HASH,
    disposition: "accepted",
    issue: null,
  } as const;
}

function replayDatasetFixture() {
  return {
    catalog_id: "examples:hermetic",
    source_kind: "manifest",
    source_path: "examples/backtests/hermetic.toml",
    dataset_id: "hermetic-v1",
    content_hash: REPLAY_CONTENT_HASH,
    name: "Hermetic replay set",
    description: "Local resolved cases for browser verification.",
    source: "E2E fixture",
    temporal_policy: "Snapshots precede outcomes.",
    tags: ["hermetic"],
    validation: {
      valid: true,
      total_records: 3,
      scored_records: 3,
      byte_count: 4096,
      issues: [],
    },
    dataset_byte_limit: 268_435_456,
    dataset_record_limit: 10_000,
    shard_byte_limit: 67_108_864,
    record_byte_limit: 1_048_576,
    manifest_byte_limit: 1_048_576,
  } as const;
}

function evaluationSummaryFixture() {
  return {
    evaluator_version: 2,
    cohort_id: "a".repeat(64),
    cohort: {
      manifest_hash: "b".repeat(64),
      config_hash: "c".repeat(64),
      actual_model_fingerprint: "d".repeat(64),
      research_quality_status: "PASS",
      research_quality_version: 2,
      execution_mode: "live",
      domain: "economics",
    },
    target_kind: "agent",
    target_id: "agent:base-rate:blind",
    agent_id: "base-rate",
    phase: "blind",
    forecast_count: 12,
    unique_market_count: 10,
    excluded_count: 1,
    exclusion_counts: [{ reason: "missing_outcome", count: 1 }],
    mean_brier_score: 0.18,
    mean_log_loss: 0.54,
    calibration_bins: [
      {
        bin_index: 0,
        lower_bound: 0.2,
        upper_bound: 0.3,
        includes_upper_bound: false,
        forecast_count: 12,
        unique_market_count: 10,
        mean_probability: 0.24,
        empirical_outcome_rate: 0.25,
        mean_brier_score: 0.18,
      },
    ],
    paired_market_baseline_count: 11,
    paired_market_baseline_unique_market_count: 9,
    mean_paired_brier_delta_vs_market: -0.02,
    paired_brier_delta_definition: "target_minus_market_baseline",
  } as const;
}

function experimentCatalogFixture() {
  return {
    catalog_id: "experiment_e2e",
    source_path: "config/experiments/edge_audit_e2e.toml",
    experiment_id: "edge_audit_e2e",
    config_fingerprint: "a".repeat(64),
    basket_size: 1,
    tickers: ["KXHERMETIC-26DEC31-T1"],
    min_valid_markets: 1,
    valid: true,
    validation_issues: [],
  } as const;
}

function experimentPreflightFixture(entry: ReturnType<typeof experimentCatalogFixture>) {
  return {
    experiment: entry,
    markets: [
      {
        ticker: "KXHERMETIC-26DEC31-T1",
        label: "Hermetic experiment market",
        domain: "e2e",
        series_ticker: "KXHERMETIC",
      },
    ],
    availability_checked: true,
    market_availability: [
      {
        ticker: "KXHERMETIC-26DEC31-T1",
        available: true,
        blocker: null,
        contract_fingerprint: "e".repeat(64),
      },
    ],
    verified_market_count: 1,
    ready: true,
    blockers: [],
    authorization_fingerprint: "b".repeat(64),
    runtime_config_fingerprint: "9".repeat(64),
    provider: "vertex",
    model: "gemini-3.8-flash",
    thinking_level: "high",
    agent_count: 6,
    agent_roster_fingerprint: "d".repeat(64),
    gemini_calls_per_market: 26,
    gemini_call_ceiling: 26,
    gemini_provider_request_ceiling: 78,
    firecrawl_search_request_ceiling: 4,
    firecrawl_scrape_request_ceiling: 6,
    firecrawl_credit_ceiling: 14,
    confirmation_text:
      "This campaign can make 26 Gemini logical generation calls (78 provider HTTP attempts including retries), 4 Firecrawl searches, and 6 Firecrawl scrapes, using at most 14 Firecrawl credits before cache hits.",
  } as const;
}
