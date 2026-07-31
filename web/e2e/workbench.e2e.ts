import AxeBuilder from "@axe-core/playwright";
import { expect, type Page, test } from "@playwright/test";

const SEEDED_RUN_ID = "run-e2e-seeded";
const PREFLIGHT_CONFIRMATION =
  "This run calls live Gemini and may use up to 14 Firecrawl credits before cache hits.";
const WCAG_2_2_AA_TAGS = [
  "wcag2a",
  "wcag2aa",
  "wcag21a",
  "wcag21aa",
  "wcag22aa",
] as const;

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
        title: "Hermetic forecast contract",
        proposition: "Will the hermetic forecast resolve yes?",
        resolution_criteria: "Resolves Yes only if the local fixture condition is met.",
        settlement_sources: ["Hermetic fixture"],
        close_time: "2026-12-31T23:00:00Z",
        expected_expiration_time: "2027-01-01T00:00:00Z",
        ambiguity_notes: ["The local fixture has no external settlement record."],
        execution_mode: "live",
        model: "gemini-3.6-flash",
        thinking_level: "high",
        ready: false,
        blockers: ["Vertex AI project is not configured."],
        firecrawl_search_request_ceiling: 4,
        firecrawl_scrape_request_ceiling: 6,
        firecrawl_credit_ceiling: 14,
        confirmation_text: PREFLIGHT_CONFIRMATION,
      },
    });
  });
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

  await page.goto("/", { waitUntil: "networkidle" });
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
  await expect(page.getByText("Gemini 3.6 Flash")).toBeVisible();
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

  await page.goto("/", { waitUntil: "networkidle" });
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

test("keeps the system route focused on readiness", async ({ page }) => {
  const externalRequests = captureExternalRequests(page);

  await page.goto("/system", { waitUntil: "networkidle" });

  await expect(page.getByRole("heading", { name: "System readiness", level: 1 })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Preflight checks", level: 2 })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Operation history" })).toHaveCount(0);
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});
