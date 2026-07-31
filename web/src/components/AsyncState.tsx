import type { ReactNode } from "react";

export function LoadingState({ label }: { readonly label: string }) {
  return (
    <div className="state-panel" role="status" aria-live="polite">
      <span className="activity-mark" aria-hidden="true" />
      <div>
        <strong>{label}</strong>
        <p>Waiting for the local Oracle service.</p>
      </div>
    </div>
  );
}

export function ErrorState({
  title,
  error,
  action,
}: {
  readonly title: string;
  readonly error: Error;
  readonly action?: ReactNode;
}) {
  return (
    <div className="state-panel state-panel-error" role="alert">
      <span className="fault-mark" aria-hidden="true">
        !
      </span>
      <div>
        <strong>{title}</strong>
        <p>{error.message}</p>
        {action}
      </div>
    </div>
  );
}

export function EmptyState({
  title,
  detail,
  action,
}: {
  readonly title: string;
  readonly detail: string;
  readonly action?: ReactNode;
}) {
  return (
    <div className="empty-panel">
      <div className="empty-line" aria-hidden="true" />
      <h3>{title}</h3>
      <p>{detail}</p>
      {action}
    </div>
  );
}
