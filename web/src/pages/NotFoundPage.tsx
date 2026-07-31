import { EmptyState } from "../components/AsyncState";
import { AppLink } from "../utils/router";

export function NotFoundPage() {
  return (
    <EmptyState
      title="This workbench route does not exist"
      detail="Return to Forecast. No operation or run was changed."
      action={<AppLink to="/" className="button button-secondary">Open Forecast</AppLink>}
    />
  );
}
