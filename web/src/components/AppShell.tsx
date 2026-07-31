import type { ReactNode } from "react";

import { AppLink, useRouter } from "../utils/router";

const NAVIGATION = [
  { href: "/", label: "Control room", code: "CR" },
  { href: "/ledger", label: "Ledger", code: "LD" },
  { href: "/system", label: "System", code: "SY" },
] as const;

export function AppShell({ children }: { readonly children: ReactNode }) {
  const { pathname } = useRouter();

  return (
    <div className="app-frame">
      <a className="skip-link" href="#main-content">
        Skip to main content
      </a>
      <aside className="instrument-rail">
        <AppLink to="/" className="wordmark">
          <span aria-hidden="true">O</span>
          <strong>Oracle</strong>
          <small>Local workbench</small>
        </AppLink>
        <nav aria-label="Primary navigation">
          {NAVIGATION.map((item) => {
            const isActive =
              item.href === "/"
                ? pathname === "/"
                : pathname === item.href || pathname.startsWith(`${item.href}/`);
            return (
              <AppLink
                key={item.href}
                to={item.href}
                className={isActive ? "rail-link rail-link-active" : "rail-link"}
                aria-current={isActive ? "page" : undefined}
              >
                <span aria-hidden="true">{item.code}</span>
                {item.label}
              </AppLink>
            );
          })}
        </nav>
        <div className="rail-calibration" aria-hidden="true">
          <span>1.00</span>
          <i />
          <span>0.50</span>
          <i />
          <span>0.00</span>
        </div>
        <p className="local-note">
          <span aria-hidden="true" />
          Bound locally
        </p>
      </aside>
      <main id="main-content" className="work-surface">
        {children}
      </main>
    </div>
  );
}
