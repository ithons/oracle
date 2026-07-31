import type { ReactNode } from "react";

import { getReadiness } from "../api/client";
import { useApi } from "../hooks/useApi";
import { AppLink, useRouter } from "../utils/router";
import { statusTone } from "./StatusPill";

const NAVIGATION = [
  { href: "/", label: "Forecast" },
  { href: "/ledger", label: "Ledger" },
  { href: "/outcomes", label: "Outcomes" },
  { href: "/evaluation", label: "Evaluation" },
  { href: "/experiments", label: "Experiments" },
  { href: "/lab", label: "Lab" },
] as const;

export function AppShell({ children }: { readonly children: ReactNode }) {
  const { pathname } = useRouter();
  const readiness = useApi(getReadiness, "shell-readiness");
  const systemStatus =
    readiness.status === "loading"
      ? { label: "Checking", tone: "active" as const }
      : readiness.status === "error"
        ? { label: "Unavailable", tone: "fault" as const }
        : { label: readiness.data.status, tone: statusTone(readiness.data.status) };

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
              item.href === "/"
                ? pathname === "/"
                : pathname === item.href || pathname.startsWith(`${item.href}/`);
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
              pathname === "/system"
                ? "instrument-link system-signal instrument-link-active"
                : "instrument-link system-signal"
            }
            aria-current={pathname === "/system" ? "page" : undefined}
          >
            <span>System</span>
            <span className={`instrument-state signal-${systemStatus.tone}`}>
              <span aria-hidden="true" />
              {systemStatus.label}
            </span>
          </AppLink>
        </nav>
      </header>
      <main id="main-content" className="work-surface">
        {children}
      </main>
    </div>
  );
}
