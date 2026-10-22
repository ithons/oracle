import { useCallback, useEffect, useRef, useState } from "react";

export type Loadable<T> =
  | { readonly status: "loading" }
  | { readonly status: "ready"; readonly data: T }
  | { readonly status: "error"; readonly error: Error };

interface KeyedLoadable<T> {
  readonly key: string;
  readonly value: Loadable<T>;
}

interface LiveLoadable<T> extends KeyedLoadable<T> {
  readonly live: boolean;
}

interface RevalidationKey {
  readonly key: string;
  readonly revalidate: () => void;
}

const ATTENTION_EVENT_DEDUPLICATION_MS = 250;

export function useApi<T>(loader: (signal: AbortSignal) => Promise<T>, key: string): Loadable<T> {
  const [state, setState] = useState<KeyedLoadable<T>>({
    key,
    value: { status: "loading" },
  });

  useEffect(() => {
    const controller = new AbortController();
    setState({ key, value: { status: "loading" } });
    void loader(controller.signal)
      .then((data) =>
        setState((current) =>
          current.key === key ? { key, value: { status: "ready", data } } : current,
        ),
      )
      .catch((error: unknown) => {
        if (!(error instanceof DOMException && error.name === "AbortError")) {
          setState((current) =>
            current.key === key
              ? {
                  key,
                  value: {
                    status: "error",
                    error:
                      error instanceof Error
                        ? error
                        : new Error("Unknown local service error."),
                  },
                }
              : current,
          );
        }
      });
    return () => controller.abort();
  }, [key]);

  return state.key === key ? state.value : { status: "loading" };
}

export const LIVE_REFRESH_MS = 30_000;

/**
 * Like useApi, but while `isLive(data)` holds it refetches every `intervalMs`
 * and keeps the last payload on screen until the next one arrives.
 */
export function useLiveApi<T>(
  loader: (signal: AbortSignal) => Promise<T>,
  key: string,
  isLive: (data: T) => boolean,
  intervalMs: number = LIVE_REFRESH_MS,
): Loadable<T> {
  const [generation, setGeneration] = useState(0);
  const [state, setState] = useState<LiveLoadable<T>>({
    key,
    value: { status: "loading" },
    live: false,
  });

  useEffect(() => {
    const controller = new AbortController();
    void loader(controller.signal)
      .then((data) => setState({ key, value: { status: "ready", data }, live: isLive(data) }))
      .catch((error: unknown) => {
        if (error instanceof DOMException && error.name === "AbortError") return;
        // A failed refresh of a live campaign keeps polling so the page recovers.
        setState((current) => ({
          key,
          value: {
            status: "error",
            error: error instanceof Error ? error : new Error("Unknown local service error."),
          },
          live: current.key === key && current.live,
        }));
      });
    return () => controller.abort();
  }, [key, generation]);

  const value: Loadable<T> = state.key === key ? state.value : { status: "loading" };
  const live = state.key === key && state.live;
  useEffect(() => {
    if (!live) return undefined;
    const timer = window.setInterval(() => setGeneration((current) => current + 1), intervalMs);
    return () => window.clearInterval(timer);
  }, [live, intervalMs]);

  return value;
}

export function useRevalidationKey(baseKey: string): RevalidationKey {
  const [generation, setGeneration] = useState(0);
  const lastAttentionRefresh = useRef(Date.now());
  const revalidate = useCallback(() => setGeneration((value) => value + 1), []);

  useEffect(() => {
    function revalidateOnAttention() {
      if (document.visibilityState !== "visible") return;
      const now = Date.now();
      if (now - lastAttentionRefresh.current < ATTENTION_EVENT_DEDUPLICATION_MS) return;
      lastAttentionRefresh.current = now;
      revalidate();
    }

    window.addEventListener("focus", revalidateOnAttention);
    document.addEventListener("visibilitychange", revalidateOnAttention);
    return () => {
      window.removeEventListener("focus", revalidateOnAttention);
      document.removeEventListener("visibilitychange", revalidateOnAttention);
    };
  }, [revalidate]);

  return { key: `${baseKey}-${generation}`, revalidate };
}
