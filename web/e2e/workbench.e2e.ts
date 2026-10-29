import AxeBuilder from "@axe-core/playwright";
import { expect, type Page, test } from "@playwright/test";

import type { TradingStatusResponse } from "../src/api/contracts";

const SEEDED_RUN_ID = "run-e2e-seeded";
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
  await expect(navigation.getByRole("link", { name: "Forecast evidence" })).toHaveCount(0);
  const system = navigation.getByRole("link", { name: /System (ready|blocked|degraded)/i });
  await expect(system).toBeVisible();
  await system.click();
  // The System page renders its own "System sections" nav too; this checks the mobile one.
  const systemSections = page
    .locator(".mobile-station-navigation")
    .and(page.getByRole("navigation", { name: "System sections" }));
  await expect(systemSections).toBeVisible();
  await expect(systemSections.getByRole("link", { name: "Data custody" })).toBeVisible();
  const bounds = await navigation.evaluate((element) => {
    const rectangle = element.getBoundingClientRect();
    return { bottom: rectangle.bottom, left: rectangle.left, right: rectangle.right };
  });
  expect(bounds.left).toBeGreaterThanOrEqual(0);
  expect(bounds.right).toBeLessThanOrEqual(320);
  expect(bounds.bottom).toBeLessThanOrEqual(720);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);

  await systemSections.getByRole("link", { name: "Provider truth" }).click();
  await expect(page).toHaveURL(/\/system\/providers$/);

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
  const routes = ["/", "/markets", "/portfolio", "/performance", "/system"];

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
