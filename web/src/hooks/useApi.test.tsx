import { act, renderHook, waitFor } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { useApi, useRevalidationKey } from "./useApi";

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

afterEach(() => vi.restoreAllMocks());
