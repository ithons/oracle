import { EmptyState } from "../components/AsyncState";
import { AppLink } from "../utils/router";

export function NotFoundPage() {
  return (
    <>
      <header className="route-header">
        <div>
          <h1>Page not found</h1>
          <p>The requested workbench route is invalid or no longer available.</p>
        </div>
      </header>
      <EmptyState
        title="This workbench route does not exist"
        detail="Return to Forecast. No operation or run was changed."
        action={<AppLink to="/" className="button button-secondary">Open Forecast</AppLink>}
      />
    </>
  );
}
