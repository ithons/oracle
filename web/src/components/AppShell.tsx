import { type ReactNode, useEffect, useRef, useState } from "react";

import { getReadiness } from "../api/client";
import { useApi, useRevalidationKey } from "../hooks/useApi";
import {
  AppLink,
  matchRoute,
  routeLabel,
  type RouteMatch,
  useRouter,
} from "../utils/router";
import { statusTone } from "./StatusPill";
import { TradingStatusBar } from "./TradingStatusBar";

const DESTINATIONS = [
  {
    id: "cockpit",
    stage: "01",
    verb: "Control",
    label: "Cockpit",
    href: "/",
    description: "See authority, capital, and safety state.",
    routes: [{ href: "/", label: "Overview" }],
  },
  {
    id: "markets",
    stage: "02",
    verb: "Select",
    label: "Markets",
    href: "/markets",
    description: "Audit discovery and contract selection.",
    routes: [{ href: "/markets", label: "Discovery funnel" }],
  },
  {
    id: "portfolio",
    stage: "03",
    verb: "Account",
    label: "Portfolio",
    href: "/portfolio",
    description: "Inspect positions, orders, and fills.",
    routes: [{ href: "/portfolio", label: "Positions and orders" }],
  },
  {
    id: "performance",
    stage: "04",
    verb: "Measure",
    label: "Performance",
    href: "/performance",
    description: "Review strategy profit, fees, and provider cost.",
    routes: [{ href: "/performance", label: "Strategy economics" }],
  },
  {
    id: "system",
    stage: "05",
    verb: "Maintain",
    label: "System",
    href: "/system",
    description: "Verify providers, custody, and readiness.",
    routes: [
      { href: "/system", label: "Readiness" },
      { href: "/system/trading", label: "Trading supervisor" },
      { href: "/system/providers", label: "Provider truth" },
      { href: "/system/custody", label: "Data custody" },
    ],
  },
] as const;

type DestinationId = (typeof DESTINATIONS)[number]["id"];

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
  const destinationId = destinationForRoute(route);
  const currentDestination = DESTINATIONS.find((destination) => destination.id === destinationId);
  const mobileSubroutes =
    currentDestination?.routes !== undefined && currentDestination.routes.length > 1
      ? currentDestination
      : undefined;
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
      text: `${currentRouteLabel} loaded.`,
    });
    main.current?.focus({ preventScroll: true });
  }, [currentRouteLabel, locationKey]);

  return (
    <div className="app-frame">
      <a className="skip-link" href="#main-content">
        Skip to main content
      </a>
      <TradingStatusBar
        status={readiness.status === "ready" ? readiness.data.trading ?? null : null}
        csrfToken={readiness.status === "ready" ? readiness.data.csrf_token : null}
        onStopped={readinessRefresh.revalidate}
      />
      <aside className="lifecycle-rail" aria-label="Forecast lifecycle">
        <div className="rail-identity">
          <AppLink to="/" className="wordmark">
            <span className="wordmark-name">Oracle</span>
            <span className="wordmark-purpose">Forecast evidence</span>
          </AppLink>
          <p>From bounded question to accepted truth.</p>
        </div>
        <nav className="primary-navigation" aria-label="Primary navigation">
          <ol>
            {DESTINATIONS.map((destination) => {
              const isActive = destination.id === destinationId;
              const ariaLabel =
                destination.id === "system"
                  ? `${destination.label} ${systemStatus.label}`
                  : destination.label;
              return (
                <li
                  key={destination.id}
                  className={isActive ? "destination destination-active" : "destination"}
                >
                  <AppLink
                    to={destination.href}
                    className="destination-link"
                    aria-label={ariaLabel}
                    aria-current={
                      pathname === destination.href
                        ? "page"
                        : isActive
                          ? "location"
                          : undefined
                    }
                  >
                    <span className="destination-stage" aria-hidden="true">
                      {destination.stage}
                    </span>
                    <span className="destination-copy">
                      <span className="destination-name">
                        <strong>{destination.label}</strong>
                        {destination.id === "system" && (
                          <span className={`destination-signal signal-${systemStatus.tone}`}>
                            <span aria-hidden="true" />
                            {systemStatus.label}
                          </span>
                        )}
                      </span>
                      <span className="destination-verb">{destination.verb}</span>
                      <small>{destination.description}</small>
                    </span>
                  </AppLink>
                  {isActive && destination.routes.length > 1 && (
                    <ul className="rail-subroutes">
                      {destination.routes.map((child) => (
                        <li key={child.href}>
                          <AppLink
                            to={child.href}
                            aria-current={pathname === child.href ? "page" : undefined}
                          >
                            {child.label}
                          </AppLink>
                        </li>
                      ))}
                    </ul>
                  )}
                </li>
              );
            })}
          </ol>
        </nav>
        <p className="rail-note">Local workspace. Provider spend requires confirmation.</p>
      </aside>
      <header className="context-bar">
        <AppLink to="/" className="mobile-wordmark">
          <span>Oracle</span>
          <small>Forecast evidence</small>
        </AppLink>
        <div className="route-context">
          <span>Current station</span>
          <strong>
            {currentDestination === undefined
              ? "Outside the record"
              : `${currentDestination.stage} / ${currentDestination.verb}`}
          </strong>
        </div>
        <p>{currentRouteLabel}</p>
        <span className={`mobile-system-state signal-${systemStatus.tone}`}>
          <span aria-hidden="true" />
          {systemStatus.label}
        </span>
      </header>
      {mobileSubroutes !== undefined && (
        <nav
          className="mobile-station-navigation"
          aria-label={`${mobileSubroutes.label} sections`}
        >
          {mobileSubroutes.routes.map((child) => (
            <AppLink
              key={child.href}
              to={child.href}
              aria-current={pathname === child.href ? "page" : undefined}
            >
              {child.label}
            </AppLink>
          ))}
        </nav>
      )}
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

function destinationForRoute(route: RouteMatch): DestinationId | null {
  switch (route.page) {
    case "cockpit":
      return "cockpit";
    case "markets":
    case "market":
    case "run":
      return "markets";
    case "portfolio":
      return "portfolio";
    case "performance":
      return "performance";
    case "system":
    case "trading-system":
    case "providers":
    case "custody":
      return "system";
    case "not-found":
      return null;
  }
}
