import { sentenceCase } from "../utils/format";

export type StatusTone = "ok" | "active" | "warning" | "fault" | "quiet";

const OK = new Set([
  "ready",
  "completed",
  "succeeded",
  "passed",
  "pass",
  "accepted",
  "valid",
  "checked",
  "complete",
  "exact",
  "sealed",
  "verified",
]);
const ACTIVE = new Set(["queued", "running", "cancel_requested", "in_progress"]);
const WARNING = new Set([
  "degraded",
  "warning",
  "interrupted",
  "unresolved",
  "not_found",
  "stale",
  "incomplete",
  "estimated",
  "possible",
  "open",
]);
const FAULT = new Set([
  "blocked",
  "failed",
  "fail",
  "cancelled",
  "rejected",
  "fetch_failed",
  "error",
  "confirmed",
]);

export function statusTone(status: string): StatusTone {
  const normalized = status.toLowerCase();
  if (OK.has(normalized)) return "ok";
  if (ACTIVE.has(normalized)) return "active";
  if (WARNING.has(normalized)) return "warning";
  if (FAULT.has(normalized)) return "fault";
  return "quiet";
}

export function StatusPill({ status }: { readonly status: string }) {
  const tone = statusTone(status);
  return (
    <span className={`status-pill status-${tone}`}>
      <span className="status-dot" aria-hidden="true" />
      {sentenceCase(status)}
    </span>
  );
}
