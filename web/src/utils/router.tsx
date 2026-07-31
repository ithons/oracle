import {
  createContext,
  type MouseEvent,
  type ReactNode,
  useContext,
  useEffect,
  useMemo,
  useState,
} from "react";

interface LocationValue {
  readonly pathname: string;
  readonly search: string;
}

interface RouterValue extends LocationValue {
  navigate(to: string, options?: { readonly replace?: boolean }): void;
}

const RouterContext = createContext<RouterValue | null>(null);

function browserLocation(): LocationValue {
  return { pathname: window.location.pathname, search: window.location.search };
}

export function RouterProvider({ children }: { readonly children: ReactNode }) {
  const [location, setLocation] = useState(browserLocation);

  useEffect(() => {
    const update = () => setLocation(browserLocation());
    window.addEventListener("popstate", update);
    return () => window.removeEventListener("popstate", update);
  }, []);

  const value = useMemo<RouterValue>(
    () => ({
      ...location,
      navigate(to, options) {
        if (options?.replace === true) {
          window.history.replaceState(null, "", to);
        } else {
          window.history.pushState(null, "", to);
        }
        setLocation(browserLocation());
        window.scrollTo({ top: 0, behavior: "instant" });
      },
    }),
    [location],
  );

  return <RouterContext.Provider value={value}>{children}</RouterContext.Provider>;
}

export function useRouter(): RouterValue {
  const router = useContext(RouterContext);
  if (router === null) {
    throw new Error("useRouter must be used inside RouterProvider");
  }
  return router;
}

export function AppLink({
  to,
  children,
  className,
  "aria-current": ariaCurrent,
}: {
  readonly to: string;
  readonly children: ReactNode;
  readonly className?: string | undefined;
  readonly "aria-current"?: "page" | undefined;
}) {
  const { navigate } = useRouter();

  function follow(event: MouseEvent<HTMLAnchorElement>) {
    if (
      event.button === 0 &&
      !event.metaKey &&
      !event.ctrlKey &&
      !event.shiftKey &&
      !event.altKey
    ) {
      event.preventDefault();
      navigate(to);
    }
  }

  return (
    <a href={to} className={className} aria-current={ariaCurrent} onClick={follow}>
      {children}
    </a>
  );
}

export type RouteMatch =
  | { readonly page: "control" }
  | { readonly page: "ledger" }
  | { readonly page: "outcomes" }
  | { readonly page: "lab" }
  | { readonly page: "evaluation" }
  | { readonly page: "experiments" }
  | { readonly page: "market"; readonly ticker: string }
  | { readonly page: "run"; readonly runId: string }
  | { readonly page: "operation"; readonly operationId: string }
  | { readonly page: "system" }
  | { readonly page: "not-found" };

export function matchRoute(pathname: string): RouteMatch {
  if (pathname === "/") {
    return { page: "control" };
  }
  if (pathname === "/ledger") {
    return { page: "ledger" };
  }
  if (pathname === "/outcomes") {
    return { page: "outcomes" };
  }
  if (pathname === "/lab") {
    return { page: "lab" };
  }
  if (pathname === "/evaluation") {
    return { page: "evaluation" };
  }
  if (pathname === "/experiments") {
    return { page: "experiments" };
  }
  if (pathname === "/system") {
    return { page: "system" };
  }
  const market = pathname.match(/^\/markets\/([^/]+)$/);
  if (market?.[1] !== undefined) {
    return { page: "market", ticker: decodeURIComponent(market[1]) };
  }
  const run = pathname.match(/^\/runs\/([^/]+)$/);
  if (run?.[1] !== undefined) {
    return { page: "run", runId: decodeURIComponent(run[1]) };
  }
  const operation = pathname.match(/^\/operations\/([^/]+)$/);
  if (operation?.[1] !== undefined) {
    return { page: "operation", operationId: decodeURIComponent(operation[1]) };
  }
  return { page: "not-found" };
}
