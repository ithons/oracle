import type { RunStage } from "../api/contracts";
import { formatDuration, sentenceCase } from "../utils/format";
import { StatusPill } from "./StatusPill";

export function StageTape({ stages }: { readonly stages: readonly RunStage[] }) {
  if (stages.length === 0) {
    return <p className="muted">No stage events have been persisted for this run.</p>;
  }

  return (
    <ol className="stage-tape" aria-label="Run stages">
      {stages.map((stage, index) => (
        <li key={`${stage.name}-${index}`}>
          <span className="stage-index" aria-hidden="true">
            {String(index + 1).padStart(2, "0")}
          </span>
          <div className="stage-copy">
            <strong>{sentenceCase(stage.name)}</strong>
            <span>{formatDuration(stage.duration_ms)}</span>
            {stage.error_message !== null && <p>{stage.error_message}</p>}
          </div>
          <StatusPill status={stage.status} />
        </li>
      ))}
    </ol>
  );
}
