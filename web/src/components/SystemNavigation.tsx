import { AppLink, useRouter } from "../utils/router";

const SYSTEM_ROUTES = [
  { href: "/system", label: "Readiness" },
  { href: "/system/trading", label: "Trading supervisor" },
  { href: "/system/providers", label: "Provider truth" },
  { href: "/system/custody", label: "Data custody" },
] as const;

export function SystemNavigation() {
  const { pathname } = useRouter();
  return (
    <nav className="section-nav system-section-nav" aria-label="System sections">
      {SYSTEM_ROUTES.map((route) => (
        <AppLink
          key={route.href}
          to={route.href}
          aria-current={pathname === route.href ? "page" : undefined}
        >
          {route.label}
        </AppLink>
      ))}
    </nav>
  );
}
