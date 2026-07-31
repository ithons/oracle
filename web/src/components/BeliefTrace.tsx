import { useId } from "react";

import { formatProbability } from "../utils/format";

interface BeliefTraceProps {
  readonly blind: number | null;
  readonly market: number | null;
  readonly final: number | null;
  readonly outcome?: boolean | null | undefined;
  readonly compact?: boolean | undefined;
}

const WIDTH = 720;
const HEIGHT = 220;
const TOP = 28;
const BOTTOM = 178;

function yFor(probability: number): number {
  const bounded = Math.max(0, Math.min(1, probability));
  return BOTTOM - bounded * (BOTTOM - TOP);
}

export function BeliefTrace({ blind, market, final, outcome, compact = false }: BeliefTraceProps) {
  const titleId = useId();
  const descriptionId = useId();
  const blindY = blind === null ? null : yFor(blind);
  const marketY = market === null ? null : yFor(market);
  const finalY = final === null ? null : yFor(final);
  const description = [
    `Blind forecast ${formatProbability(blind)}.`,
    `Market price ${formatProbability(market)}.`,
    `Final forecast ${formatProbability(final)}.`,
    outcome === undefined || outcome === null ? "Outcome pending." : `Outcome ${outcome ? "yes" : "no"}.`,
  ].join(" ");

  return (
    <figure className={compact ? "belief-trace belief-trace-compact" : "belief-trace"}>
      <svg
        viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
        role="img"
        aria-labelledby={titleId}
        aria-describedby={descriptionId}
      >
        <title id={titleId}>Belief trace across the price seal</title>
        <desc id={descriptionId}>{description}</desc>
        {[0, 0.5, 1].map((probability) => (
          <g key={probability} className="trace-guide">
            <line x1="34" x2="686" y1={yFor(probability)} y2={yFor(probability)} />
            <text x="6" y={yFor(probability) + 4}>
              {Math.round(probability * 100)}
            </text>
          </g>
        ))}
        <rect className="blind-field" x="42" y="18" width="278" height="170" />
        <rect className="revealed-field" x="400" y="18" width="278" height="170" />
        <line className="price-seal" x1="360" x2="360" y1="8" y2="198" />
        <text className="seal-label" x="360" y="215" textAnchor="middle">
          PRICE SEAL
        </text>

        {blindY !== null && (
          <g className="blind-reading">
            <line x1="86" x2="292" y1={blindY} y2={blindY} />
            <circle cx="292" cy={blindY} r="7" />
            <text x="82" y={blindY - 12}>
              BLIND {formatProbability(blind)}
            </text>
          </g>
        )}
        {marketY !== null && (
          <g className="market-reading">
            <line x1="334" x2="386" y1={marketY} y2={marketY} />
            <circle cx="360" cy={marketY} r="6" />
            <text x="360" y={marketY - 12} textAnchor="middle">
              MARKET {formatProbability(market)}
            </text>
          </g>
        )}
        {finalY !== null && (
          <g className="final-reading">
            <circle cx="428" cy={finalY} r="7" />
            <line x1="428" x2="642" y1={finalY} y2={finalY} />
            <text x="638" y={finalY - 12} textAnchor="end">
              FINAL {formatProbability(final)}
            </text>
          </g>
        )}
        {outcome !== undefined && outcome !== null && (
          <g className="outcome-reading">
            <line x1="664" x2="664" y1={TOP} y2={BOTTOM} />
            <circle cx="664" cy={yFor(outcome ? 1 : 0)} r="8" />
          </g>
        )}
      </svg>
      <table className="trace-table">
        <caption className="sr-only">Belief trace values</caption>
        <thead>
          <tr>
            <th scope="col">Blind</th>
            <th scope="col">Market at reveal</th>
            <th scope="col">Final</th>
            <th scope="col">Outcome</th>
          </tr>
        </thead>
        <tbody>
          <tr>
            <td>{formatProbability(blind)}</td>
            <td>{formatProbability(market)}</td>
            <td>{formatProbability(final)}</td>
            <td>{outcome === undefined || outcome === null ? "Pending" : outcome ? "Yes" : "No"}</td>
          </tr>
        </tbody>
      </table>
    </figure>
  );
}
