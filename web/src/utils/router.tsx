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

const LEGACY_PATHS: Readonly<Record<string, string>> = {
  "/ledger": "/forecasts/runs",
  "/evaluation": "/outcomes/evaluation",
  "/experiments": "/lab/campaigns",
};

export function canonicalPathname(pathname: string): string {
  return LEGACY_PATHS[pathname] ?? pathname;
}

function browserLocation(): LocationValue {
  const pathname = canonicalPathname(window.location.pathname);
  if (pathname !== window.location.pathname) {
    window.history.replaceState(
      window.history.state,
      "",
      `${pathname}${window.location.search}${window.location.hash}`,
    );
  }
  return { pathname, search: window.location.search };
}

function canonicalDestination(to: string): string {
  const destination = new URL(to, window.location.origin);
  return `${canonicalPathname(destination.pathname)}${destination.search}${destination.hash}`;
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
        const destination = canonicalDestination(to);
        if (options?.replace === true) {
          window.history.replaceState(null, "", destination);
        } else {
          window.history.pushState(null, "", destination);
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
  "aria-label": ariaLabel,
  "aria-current": ariaCurrent,
}: {
  readonly to: string;
  readonly children: ReactNode;
  readonly className?: string | undefined;
  readonly "aria-label"?: string | undefined;
  readonly "aria-current"?: "page" | "location" | undefined;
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
    <a
      href={to}
      className={className}
      aria-label={ariaLabel}
      aria-current={ariaCurrent}
      onClick={follow}
    >
      {children}
    </a>
  );
}

export type RouteMatch =
  | { readonly page: "cockpit" }
  | { readonly page: "control" }
  | { readonly page: "markets" }
  | { readonly page: "portfolio" }
  | { readonly page: "performance" }
  | { readonly page: "ledger" }
  | { readonly page: "operations" }
  | { readonly page: "outcomes" }
  | { readonly page: "lab" }
  | { readonly page: "evaluation" }
  | { readonly page: "evaluation-debt" }
  | { readonly page: "experiments" }
  | { readonly page: "market"; readonly ticker: string }
  | { readonly page: "run"; readonly runId: string }
  | { readonly page: "operation"; readonly operationId: string }
  | { readonly page: "system" }
  | { readonly page: "trading-system" }
  | { readonly page: "providers" }
  | { readonly page: "custody" }
  | { readonly page: "not-found" };

export function matchRoute(pathname: string): RouteMatch {
  if (pathname === "/") {
    return { page: "cockpit" };
  }
  if (pathname === "/forecast-evidence/new") {
    return { page: "control" };
  }
  if (pathname === "/markets") {
    return { page: "markets" };
  }
  if (pathname === "/portfolio") {
    return { page: "portfolio" };
  }
  if (pathname === "/performance") {
    return { page: "performance" };
  }
  if (pathname === "/forecasts/runs") {
    return { page: "ledger" };
  }
  if (pathname === "/operations") {
    return { page: "operations" };
  }
  if (pathname === "/outcomes") {
    return { page: "outcomes" };
  }
  if (pathname === "/lab") {
    return { page: "lab" };
  }
  if (pathname === "/outcomes/evaluation") {
    return { page: "evaluation" };
  }
  if (pathname === "/outcomes/debt") {
    return { page: "evaluation-debt" };
  }
  if (pathname === "/lab/campaigns") {
    return { page: "experiments" };
  }
  if (pathname === "/system") {
    return { page: "system" };
  }
  if (pathname === "/system/trading") {
    return { page: "trading-system" };
  }
  if (pathname === "/system/providers") {
    return { page: "providers" };
  }
  if (pathname === "/system/custody") {
    return { page: "custody" };
  }
  const market = pathname.match(/^\/markets\/([^/]+)$/);
  if (market?.[1] !== undefined) {
    const ticker = decodeRouteSegment(market[1]);
    return ticker === null ? { page: "not-found" } : { page: "market", ticker };
  }
  const run = pathname.match(/^\/runs\/([^/]+)$/);
  if (run?.[1] !== undefined) {
    const runId = decodeRouteSegment(run[1]);
    return runId === null ? { page: "not-found" } : { page: "run", runId };
  }
  const operation = pathname.match(/^\/operations\/([^/]+)$/);
  if (operation?.[1] !== undefined) {
    const operationId = decodeRouteSegment(operation[1]);
    return operationId === null
      ? { page: "not-found" }
      : { page: "operation", operationId };
  }
  return { page: "not-found" };
}

export function routeLabel(route: RouteMatch): string {
  switch (route.page) {
    case "cockpit":
      return "Cockpit";
    case "control":
      return "New forecast evidence";
    case "markets":
      return "Markets";
    case "portfolio":
      return "Portfolio";
    case "performance":
      return "Performance";
    case "ledger":
      return "Forecast history";
    case "operations":
      return "Activity";
    case "outcomes":
      return "Outcomes";
    case "lab":
      return "Replay lab";
    case "evaluation":
      return "Evaluation";
    case "evaluation-debt":
      return "Evaluation debt";
    case "experiments":
      return "Campaigns";
    case "market":
      return `Market ${route.ticker}`;
    case "run":
      return `Run ${route.runId}`;
    case "operation":
      return `Operation ${route.operationId}`;
    case "system":
      return "System readiness";
    case "trading-system":
      return "Trading system";
    case "providers":
      return "Provider truth";
    case "custody":
      return "Data custody";
    case "not-found":
      return "Page not found";
  }
}

function decodeRouteSegment(segment: string): string | null {
  try {
    return decodeURIComponent(segment);
  } catch {
    return null;
  }
}
