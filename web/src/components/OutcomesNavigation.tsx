import { AppLink, useRouter } from "../utils/router";

const OUTCOME_ROUTES = [
  { href: "/outcomes", label: "Outcome register" },
  { href: "/outcomes/evaluation", label: "Evaluation evidence" },
  { href: "/outcomes/debt", label: "Evaluation debt" },
] as const;

export function OutcomesNavigation() {
  const { pathname } = useRouter();
  return (
    <nav className="section-nav outcomes-section-nav" aria-label="Outcome sections">
      {OUTCOME_ROUTES.map((route) => (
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
