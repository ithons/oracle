import type { RunSummary } from "../api/contracts";
import {
  formatDate,
  formatProbability,
  formatSignedProbability,
  shortId,
} from "../utils/format";
import { AppLink } from "../utils/router";
import { StatusPill } from "./StatusPill";

export function RunTable({ runs, caption }: { readonly runs: readonly RunSummary[]; readonly caption: string }) {
  return (
    <div className="table-shell">
      <table className="data-table run-table">
        <caption className="sr-only">{caption}</caption>
        <thead>
          <tr>
            <th scope="col">Run</th>
            <th scope="col">Blind</th>
            <th scope="col">Final</th>
            <th scope="col">Shift</th>
            <th scope="col">Gate</th>
            <th scope="col">Research</th>
            <th scope="col">Outcome</th>
          </tr>
        </thead>
        <tbody>
          {runs.map((run) => {
            const shift =
              run.raw_blind_probability === null || run.final_probability === null
                ? null
                : run.final_probability - run.raw_blind_probability;
            const researchFailures = run.research_failure_count + run.tool_failure_count;
            return (
              <tr key={run.id}>
                <th scope="row">
                  <AppLink to={`/runs/${encodeURIComponent(run.id)}`}>{shortId(run.id)}</AppLink>
                  <small>{formatDate(run.created_at)}</small>
                </th>
                <td className="number belief-value">{formatProbability(run.raw_blind_probability)}</td>
                <td className="number reveal-value">{formatProbability(run.final_probability)}</td>
                <td className="number">{formatSignedProbability(shift)}</td>
                <td>
                  {run.recommendation === null ? (
                    <StatusPill status={run.status} />
                  ) : (
                    <span className="gate-label">{run.recommendation}</span>
                  )}
                </td>
                <td>
                  <span className={researchFailures > 0 ? "text-fault" : undefined}>
                    {researchFailures > 0
                      ? `${researchFailures} failed`
                      : `${run.evidence_claim_count} claims`}
                  </span>
                </td>
                <td>{run.outcome_available ? (run.outcome ? "Yes" : "No") : "Pending"}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
