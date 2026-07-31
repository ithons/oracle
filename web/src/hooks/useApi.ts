import { useCallback, useEffect, useRef, useState } from "react";

export type Loadable<T> =
  | { readonly status: "loading" }
  | { readonly status: "ready"; readonly data: T }
  | { readonly status: "error"; readonly error: Error };

interface KeyedLoadable<T> {
  readonly key: string;
  readonly value: Loadable<T>;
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
