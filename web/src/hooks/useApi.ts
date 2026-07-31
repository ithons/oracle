import { useEffect, useState } from "react";

export type Loadable<T> =
  | { readonly status: "loading" }
  | { readonly status: "ready"; readonly data: T }
  | { readonly status: "error"; readonly error: Error };

export function useApi<T>(loader: (signal: AbortSignal) => Promise<T>, key: string): Loadable<T> {
  const [state, setState] = useState<Loadable<T>>({ status: "loading" });

  useEffect(() => {
    const controller = new AbortController();
    setState({ status: "loading" });
    void loader(controller.signal)
      .then((data) => setState({ status: "ready", data }))
      .catch((error: unknown) => {
        if (!(error instanceof DOMException && error.name === "AbortError")) {
          setState({
            status: "error",
            error: error instanceof Error ? error : new Error("Unknown local service error."),
          });
        }
      });
    return () => controller.abort();
  }, [key]);

  return state;
}
