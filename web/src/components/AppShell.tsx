import { type ReactNode, useEffect, useRef, useState } from "react";

import { getReadiness } from "../api/client";
import { useApi, useRevalidationKey } from "../hooks/useApi";
import { AppLink, matchRoute, routeLabel, useRouter } from "../utils/router";
import { statusTone } from "./StatusPill";

const NAVIGATION = [
  { href: "/", label: "Forecast" },
  { href: "/ledger", label: "Ledger" },
  { href: "/operations", label: "Operations" },
  { href: "/outcomes", label: "Outcomes" },
  { href: "/evaluation", label: "Evaluation" },
  { href: "/experiments", label: "Experiments" },
  { href: "/lab", label: "Lab" },
] as const;

interface RouteAnnouncement {
  readonly locationKey: string;
  readonly text: string;
}

export function AppShell({ children }: { readonly children: ReactNode }) {
  const { pathname, search } = useRouter();
  const main = useRef<HTMLElement | null>(null);
  const locationKey = `${pathname}${search}`;
  const previousLocation = useRef(locationKey);
  const [routeAnnouncement, setRouteAnnouncement] = useState<RouteAnnouncement>({
    locationKey,
    text: "",
  });
  const route = matchRoute(pathname);
  const currentRouteLabel = routeLabel(route);
  const readinessRefresh = useRevalidationKey("shell-readiness");
  const readiness = useApi(getReadiness, readinessRefresh.key);
  const systemStatus =
    readiness.status === "loading"
      ? { label: "Checking", tone: "active" as const }
      : readiness.status === "error"
        ? { label: "Unavailable", tone: "fault" as const }
        : { label: readiness.data.status, tone: statusTone(readiness.data.status) };

  useEffect(() => {
    document.title = `${currentRouteLabel} | Oracle`;
    if (previousLocation.current === locationKey) return;
    previousLocation.current = locationKey;
    setRouteAnnouncement({
      locationKey,
      text: navigationAnnouncement(currentRouteLabel, pathname, search),
    });
    main.current?.focus({ preventScroll: true });
  }, [currentRouteLabel, locationKey]);

  return (
    <div className="app-frame">
      <a className="skip-link" href="#main-content">
        Skip to main content
      </a>
      <header className="instrument-bar">
        <AppLink to="/" className="wordmark">
          <strong>Oracle</strong>
        </AppLink>
        <nav className="primary-navigation" aria-label="Primary navigation">
          {NAVIGATION.map((item) => {
            const isActive =
              route.page !== "not-found" &&
              (item.href === "/"
                ? pathname === "/"
                : pathname === item.href || pathname.startsWith(`${item.href}/`));
            return (
              <AppLink
                key={item.href}
                to={item.href}
                className={isActive ? "instrument-link instrument-link-active" : "instrument-link"}
                aria-current={isActive ? "page" : undefined}
              >
                {item.label}
              </AppLink>
            );
          })}
          <AppLink
            to="/system"
            className={
              route.page === "system"
                ? "instrument-link system-signal instrument-link-active"
                : "instrument-link system-signal"
            }
            aria-current={route.page === "system" ? "page" : undefined}
          >
            <span>System</span>
            <span className={`instrument-state signal-${systemStatus.tone}`}>
              <span aria-hidden="true" />
              {systemStatus.label}
            </span>
          </AppLink>
        </nav>
      </header>
      <div
        key={locationKey}
        className="sr-only"
        role="status"
        aria-live="polite"
        aria-atomic="true"
      >
        {routeAnnouncement.locationKey === locationKey ? routeAnnouncement.text : ""}
      </div>
      <main ref={main} id="main-content" className="work-surface" tabIndex={-1}>
        {children}
      </main>
    </div>
  );
}

function navigationAnnouncement(label: string, pathname: string, search: string): string {
  if (pathname === "/operations") {
    const offset = Number(new URLSearchParams(search).get("offset") ?? "0");
    const page = Number.isInteger(offset) && offset >= 0 ? Math.floor(offset / 25) + 1 : 1;
    return `${label} page ${page} loaded.`;
  }
  return `${label} loaded.`;
}
