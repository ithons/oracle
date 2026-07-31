import AxeBuilder from "@axe-core/playwright";
import { expect, type Page, test } from "@playwright/test";

const SEEDED_RUN_ID = "run-e2e-seeded";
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

  await page.goto("/", { waitUntil: "networkidle" });
  const start = page.getByRole("button", { name: "Start forecast" });
  await expect(page.getByRole("heading", { name: "New forecast", level: 1 })).toBeVisible();
  await expect(page.getByRole("navigation", { name: "Primary navigation" })).toBeVisible();
  await expect(page.getByText("Recent conclusions")).toHaveCount(0);
  await page.getByLabel("Kalshi ticker or URL").fill("KXHERMETIC-26DEC31-T1");
  await page.getByRole("button", { name: "Validate market" }).click();
  await expect(page.getByText("KXHERMETIC-26DEC31-T1", { exact: true })).toBeVisible();
  await page
    .getByRole("checkbox", {
      name: "This run calls live Gemini and may incur provider cost.",
    })
    .check();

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

test("keeps the system route focused on readiness", async ({ page }) => {
  const externalRequests = captureExternalRequests(page);

  await page.goto("/system", { waitUntil: "networkidle" });

  await expect(page.getByRole("heading", { name: "System readiness", level: 1 })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Preflight checks", level: 2 })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Operation history" })).toHaveCount(0);
  await expectNoWcagViolations(page);
  expect(externalRequests).toEqual([]);
});
