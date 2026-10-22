import { act, renderHook, waitFor } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { useApi, useLiveApi, useRevalidationKey } from "./useApi";

it("does not expose a ready payload under a new request key", async () => {
  const { result, rerender } = renderHook(
    ({ requestKey }: { readonly requestKey: string }) =>
      useApi(async () => requestKey, requestKey),
    { initialProps: { requestKey: "page-one" } },
  );

  await waitFor(() => expect(result.current).toEqual({ status: "ready", data: "page-one" }));

  rerender({ requestKey: "page-two" });

  expect(result.current).toEqual({ status: "loading" });
  await waitFor(() => expect(result.current).toEqual({ status: "ready", data: "page-two" }));
});

it("advances a revalidation key on focus and explicit refresh", () => {
  let now = 1_000;
  vi.spyOn(Date, "now").mockImplementation(() => now);
  const { result } = renderHook(() => useRevalidationKey("readiness"));
  expect(result.current.key).toBe("readiness-0");

  act(() => window.dispatchEvent(new Event("focus")));
  expect(result.current.key).toBe("readiness-0");

  now += 251;
  act(() => window.dispatchEvent(new Event("focus")));
  expect(result.current.key).toBe("readiness-1");

  act(() => result.current.revalidate());
  expect(result.current.key).toBe("readiness-2");
});

it("refreshes only while the payload is live and keeps it on screen meanwhile", async () => {
  let calls = 0;
  const loader = vi.fn(async () => {
    calls += 1;
    return { live: calls < 3, calls };
  });
  const { result } = renderHook(() =>
    useLiveApi(loader, "campaign", (data) => data.live, 20),
  );

  await waitFor(() => expect(result.current.status).toBe("ready"));
  // Refreshes never fall back to a loading state between payloads.
  const seen: string[] = [];
  await waitFor(() => {
    seen.push(result.current.status);
    expect(result.current).toEqual({ status: "ready", data: { live: false, calls: 3 } });
  });
  expect(seen).not.toContain("loading");
  await new Promise((resolve) => setTimeout(resolve, 80));

  expect(loader).toHaveBeenCalledTimes(3);
});

it("keeps polling a live payload through a failed refresh", async () => {
  let calls = 0;
  const loader = vi.fn(async () => {
    calls += 1;
    if (calls === 2) throw new Error("supervisor restarting");
    return { live: calls < 4, calls };
  });
  const { result } = renderHook(() =>
    useLiveApi(loader, "campaign-recovery", (data) => data.live, 20),
  );

  await waitFor(() => expect(result.current).toEqual({ status: "ready", data: { live: false, calls: 4 } }));
});

afterEach(() => vi.restoreAllMocks());
