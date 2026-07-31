import type { RunSummary } from "../api/contracts";
import {
  formatDate,
  formatProbability,
  formatSignedProbability,
  sentenceCase,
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
            const researchNeedsAttention =
              run.research_failure_count > 0 ||
              run.research_degraded_count > 0 ||
              run.research_incomplete_count > 0 ||
              run.tool_failure_count > 0;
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
                  <div className="run-state-cell">
                    <StatusPill status={run.status} />
                    {run.recommendation !== null && (
                      <span className="gate-label">{run.recommendation}</span>
                    )}
                    {run.recommendation_rejection_reason !== null && (
                      <small className="run-cell-fault">
                        {sentenceCase(run.recommendation_rejection_reason)}
                      </small>
                    )}
                  </div>
                </td>
                <td>
                  <span className={researchNeedsAttention ? "text-fault" : undefined}>
                    {run.research_incomplete_count > 0
                      ? `${run.research_incomplete_count} ${pluralize("task", run.research_incomplete_count)} not complete`
                      : `${run.evidence_claim_count} ${pluralize("claim", run.evidence_claim_count)}`}
                  </span>
                  {researchNeedsAttention && (
                    <small>
                      {researchBreakdown(run)}
                    </small>
                  )}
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

function researchBreakdown(run: RunSummary): string {
  const findings: string[] = [];
  if (run.research_failure_count > 0) {
    findings.push(
      `${run.research_failure_count} failed ${pluralize("task", run.research_failure_count)}`,
    );
  }
  if (run.research_degraded_count > 0) {
    findings.push(
      `${run.research_degraded_count} degraded ${pluralize("task", run.research_degraded_count)}`,
    );
  }
  if (run.tool_failure_count > 0) {
    findings.push(
      `${run.tool_failure_count} tool ${pluralize("failure", run.tool_failure_count)}`,
    );
  }
  return findings.join(", ");
}

function pluralize(noun: string, count: number): string {
  return count === 1 ? noun : `${noun}s`;
}
