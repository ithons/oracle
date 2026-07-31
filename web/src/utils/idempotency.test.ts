import { expect, it } from "vitest";

import { releaseIdempotencyKey, reserveIdempotencyKey } from "./idempotency";

it("converges concurrent reservations for the same exact action", async () => {
  const [first, concurrent] = await Promise.all([
    reserveIdempotencyKey("forecast", "preflight-a"),
    reserveIdempotencyKey("forecast", "preflight-a"),
  ]);
  const retry = await reserveIdempotencyKey("forecast", "preflight-a");

  expect(first).toMatch(/^oracle-[0-9a-f]{64}$/);
  expect(concurrent).toBe(first);
  expect(retry).toBe(first);
});

it("releases only the exact completed reservation", async () => {
  const first = await reserveIdempotencyKey("replay", "dataset-a");

  releaseIdempotencyKey("replay", "dataset-b", first);
  expect(await reserveIdempotencyKey("replay", "dataset-a")).toBe(first);
  releaseIdempotencyKey("replay", "dataset-a", first);
  expect(await reserveIdempotencyKey("replay", "dataset-a")).not.toBe(first);
});

it("keeps reservations for different actions in the same scope", async () => {
  const first = await reserveIdempotencyKey("forecast", "preflight-a");
  const second = await reserveIdempotencyKey("forecast", "preflight-b");

  expect(second).not.toBe(first);
  expect(await reserveIdempotencyKey("forecast", "preflight-a")).toBe(first);
  expect(await reserveIdempotencyKey("forecast", "preflight-b")).toBe(second);
});

it("survives tab-scoped storage being cleared", async () => {
  const first = await reserveIdempotencyKey("experiment", "authorization-a");

  window.sessionStorage.clear();

  expect(await reserveIdempotencyKey("experiment", "authorization-a")).toBe(first);
});
