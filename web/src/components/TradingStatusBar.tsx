import { useState } from "react";

import { emergencyStop } from "../api/client";
import type { TradingStatusResponse } from "../api/contracts";
import { releaseIdempotencyKey, reserveIdempotencyKey } from "../utils/idempotency";

export function TradingStatusBar({
  status,
  csrfToken,
  onStopped,
}: {
  readonly status: TradingStatusResponse | null;
  readonly csrfToken: string | null;
  readonly onStopped: () => void;
}) {
  const [stopping, setStopping] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);

  async function stopTrading() {
    if (status === null || csrfToken === null || stopping) return;
    setStopping(true);
    setActionError(null);
    const identity = `runtime-${status.version}`;
    let key: string | undefined;
    try {
      key = await reserveIdempotencyKey("emergency-stop", identity);
      await emergencyStop(
        { expected_version: status.version, idempotency_key: key },
        csrfToken,
      );
      releaseIdempotencyKey("emergency-stop", identity, key);
      onStopped();
    } catch (error: unknown) {
      setActionError(
        error instanceof Error ? error.message : "Emergency stop state is uncertain.",
      );
    } finally {
      setStopping(false);
    }
  }

  if (status === null) {
    return <div className="trading-status-bar status-fault">Trading state unavailable</div>;
  }
  const latched = status.emergency_stopped;
  return (
    <section
      className={`trading-status-bar mode-${status.trading_mode.toLowerCase()}`}
      aria-label="Trading safety status"
    >
      <strong className="trading-mode">{status.trading_mode}</strong>
      <StatusDatum
        label="Campaign"
        value={status.campaign_id === null ? "No mandate" : `${status.campaign_id}${status.campaign_active ? "" : " (settling)"}`}
      />
      <StatusDatum label="Strategy" value={status.strategy ?? "None"} />
      <StatusDatum
        label="Feed age"
        value={status.feed_age_seconds === null ? "No feed" : `${status.feed_age_seconds}s${status.feed_stale ? " STALE" : ""}`}
      />
      <StatusDatum label="Cash" value={money(status.cash)} />
      <StatusDatum label="Exposure" value={money(status.open_exposure)} />
      <StatusDatum label="Drawdown" value={status.drawdown_bps === null ? "None" : `${(Number(status.drawdown_bps) / 100).toFixed(2)}%`} />
      <StatusDatum label="Risk" value={riskLabel(status)} />
      <button
        type="button"
        className="emergency-stop-button"
        disabled={latched || stopping || csrfToken === null}
        onClick={() => void stopTrading()}
      >
        {latched ? "Emergency stop latched" : stopping ? "Stopping" : "Emergency stop"}
      </button>
      {actionError !== null && <span className="trading-stop-error" role="alert">{actionError}</span>}
    </section>
  );
}

function riskLabel(status: TradingStatusResponse): string {
  // A drawdown halt stops one strategy; only an emergency stop halts everything.
  if (status.emergency_stopped || (status.risk_halted && status.halted_strategies.length === 0)) {
    return "HALTED";
  }
  if (status.halted_strategies.length > 0) {
    return `HALTED: ${status.halted_strategies.join(", ")}`;
  }
  return "Open";
}

function StatusDatum({ label, value }: { readonly label: string; readonly value: string }) {
  return <span className="trading-status-datum"><small>{label}</small><b>{value}</b></span>;
}

function money(value: string | null): string {
  return value === null ? "Unavailable" : `$${value}`;
}
