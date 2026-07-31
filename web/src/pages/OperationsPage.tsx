import { type FormEvent, useCallback, useEffect, useMemo, useState } from "react";

import { getOperations, getReadiness } from "../api/client";
import type { OperationKind, OperationStatus } from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { OperationRow } from "../components/OperationRow";
import { useApi } from "../hooks/useApi";
import { sentenceCase } from "../utils/format";
import { useRouter } from "../utils/router";

const PAGE_SIZE = 25;
const OPERATION_KINDS = ["forecast", "outcome_sync", "replay", "experiment"] as const satisfies readonly OperationKind[];
const OPERATION_STATUSES = [
  "queued",
  "running",
  "cancel_requested",
  "succeeded",
  "failed",
  "cancelled",
  "interrupted",
] as const satisfies readonly OperationStatus[];

interface OperationFilters {
  readonly kind: OperationKind | "";
  readonly status: OperationStatus | "";
  readonly offset: number;
  readonly snapshotAt?: string | undefined;
}

export function OperationsPage() {
  const { search, navigate } = useRouter();
  const filters = useMemo(() => filtersFromSearch(search), [search]);
  const [draftKind, setDraftKind] = useState<OperationKind | "">(filters.kind);
  const [draftStatus, setDraftStatus] = useState<OperationStatus | "">(filters.status);
  const [refresh, setRefresh] = useState(0);
  const readiness = useApi(getReadiness, "operation-ledger-readiness");
  const operations = useApi(
    (signal) =>
      getOperations(
        {
          ...(filters.kind === "" ? {} : { kind: filters.kind }),
          ...(filters.status === "" ? {} : { status: filters.status }),
          limit: PAGE_SIZE,
          offset: filters.offset,
          ...(filters.snapshotAt === undefined ? {} : { snapshotAt: filters.snapshotAt }),
        },
        signal,
      ),
    `operation-ledger-${filters.kind}-${filters.status}-${filters.offset}-${filters.snapshotAt ?? "new"}-${refresh}`,
  );

  useEffect(() => {
    setDraftKind(filters.kind);
    setDraftStatus(filters.status);
  }, [filters.kind, filters.status]);

  useEffect(() => {
    const canonical = operationSearch(filters).toString();
    if (search === (canonical.length > 0 ? `?${canonical}` : "")) return;
    navigate(`/operations${canonical.length > 0 ? `?${canonical}` : ""}`, { replace: true });
  }, [filters, navigate, search]);

  useEffect(() => {
    if (filters.snapshotAt !== undefined || operations.status !== "ready") return;
    const anchored = operationSearch({
      ...filters,
      snapshotAt: operations.data.snapshot_at,
    });
    window.history.replaceState(null, "", `/operations?${anchored.toString()}`);
  }, [filters, operations]);

  const refreshOperations = useCallback(() => {
    const next = operationSearch({ ...filters, offset: 0, snapshotAt: undefined });
    navigate(`/operations${next.size > 0 ? `?${next.toString()}` : ""}`, { replace: true });
    setRefresh((value) => value + 1);
  }, [filters, navigate]);

  function applyFilters(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const next = operationSearch({ kind: draftKind, status: draftStatus, offset: 0 });
    navigate(`/operations${next.size > 0 ? `?${next.toString()}` : ""}`);
  }

  function clearFilters() {
    navigate("/operations");
  }

  function move(nextOffset: number) {
    const next = operationSearch({
      ...filters,
      offset: nextOffset,
      snapshotAt:
        operations.status === "ready" ? operations.data.snapshot_at : filters.snapshotAt,
    });
    navigate(`/operations?${next.toString()}`);
  }

  const first =
    operations.status === "ready" && operations.data.operations.length > 0
      ? operations.data.offset + 1
      : 0;
  const last =
    operations.status === "ready" && operations.data.operations.length > 0
      ? Math.min(
          operations.data.offset + operations.data.operations.length,
          operations.data.total,
        )
      : 0;
  const hasPrevious = filters.offset > 0;
  const hasNext =
    operations.status === "ready" &&
    operations.data.offset + operations.data.limit < operations.data.total;
  const filtered = filters.kind !== "" || filters.status !== "";
  const csrfToken = readiness.status === "ready" ? readiness.data.csrf_token : undefined;

  return (
    <>
      <header className="route-header">
        <div>
          <h1>Operation ledger</h1>
          <p>
            Inspect every persisted queue attempt, including successful, cancelled, failed, and
            interrupted work.
          </p>
        </div>
        <div className="route-status">
          <span>Record policy</span>
          <strong>Complete attempt history</strong>
        </div>
      </header>

      <section
        className="instrument-section operation-ledger-section"
        aria-labelledby="operation-ledger-heading"
      >
        <div className="section-heading">
          <div>
            <h2 id="operation-ledger-heading">Persisted operations</h2>
            {operations.status === "ready" && (
              <p className="section-description" aria-live="polite">
                Showing {first} to {last} of {operations.data.total} matching operations.
              </p>
            )}
          </div>
          <button type="button" className="text-button" onClick={refreshOperations}>
            Refresh
          </button>
        </div>

        <form
          className="activity-filter-bench"
          aria-label="Filter operations"
          onSubmit={applyFilters}
        >
          <label className="field">
            <span>Operation kind</span>
            <select
              value={draftKind}
              onChange={(event) => setDraftKind(event.target.value as OperationKind | "")}
            >
              <option value="">All kinds</option>
              {OPERATION_KINDS.map((kind) => (
                <option key={kind} value={kind}>{sentenceCase(kind)}</option>
              ))}
            </select>
          </label>
          <label className="field">
            <span>Status</span>
            <select
              value={draftStatus}
              onChange={(event) => setDraftStatus(event.target.value as OperationStatus | "")}
            >
              <option value="">All statuses</option>
              {OPERATION_STATUSES.map((status) => (
                <option key={status} value={status}>{sentenceCase(status)}</option>
              ))}
            </select>
          </label>
          <div className="filter-actions activity-filter-actions">
            <button type="submit" className="button button-primary">Apply filters</button>
            <button type="button" className="button button-quiet" onClick={clearFilters}>
              Clear
            </button>
          </div>
        </form>

        {operations.status === "loading" && <LoadingState label="Loading operation ledger" />}
        {operations.status === "error" && (
          <ErrorState title="The operation ledger is unavailable" error={operations.error} />
        )}
        {operations.status === "ready" && operations.data.total === 0 && (
          <EmptyState
            title={filtered ? "No matching operations" : "No operations yet"}
            detail={
              filtered
                ? "No persisted operation matches the active filters. Clear one or inspect the complete ledger."
                : "Start a forecast, outcome sync, replay, or experiment to create the first durable attempt."
            }
            action={filtered ? (
              <button type="button" className="text-button" onClick={clearFilters}>
                Clear all filters
              </button>
            ) : undefined}
          />
        )}
        {operations.status === "ready" &&
          operations.data.total > 0 &&
          operations.data.operations.length === 0 && (
            <EmptyState
              title="This operation page is empty"
              detail="Move to the previous page. The total still reflects every matching attempt."
            />
          )}
        {operations.status === "ready" && operations.data.operations.length > 0 && (
          <ul className="operation-list operation-ledger-list">
            {operations.data.operations.map((operation) => (
              <OperationRow
                key={operation.id}
                operation={operation}
                csrfToken={csrfToken}
                onChanged={refreshOperations}
              />
            ))}
          </ul>
        )}

        {operations.status === "ready" && operations.data.total > 0 && (
          <nav className="pagination" aria-label="Operation ledger pages">
            <button
              type="button"
              className="button button-quiet"
              disabled={!hasPrevious}
              onClick={() => move(Math.max(0, filters.offset - PAGE_SIZE))}
            >
              Previous
            </button>
            <span>
              {first} to {last} of {operations.data.total}
            </span>
            <button
              type="button"
              className="button button-quiet"
              disabled={!hasNext}
              onClick={() => move(filters.offset + PAGE_SIZE)}
            >
              Next
            </button>
          </nav>
        )}
      </section>
    </>
  );
}

function filtersFromSearch(search: string): OperationFilters {
  const params = new URLSearchParams(search);
  return {
    kind: readEnum(params.get("kind"), OPERATION_KINDS),
    status: readEnum(params.get("status"), OPERATION_STATUSES),
    offset: readOffset(params.get("offset")),
    snapshotAt: cleanValue(params.get("snapshot_at")),
  };
}

function operationSearch(filters: OperationFilters): URLSearchParams {
  const params = new URLSearchParams();
  if (filters.kind !== "") params.set("kind", filters.kind);
  if (filters.status !== "") params.set("status", filters.status);
  if (filters.offset > 0) params.set("offset", String(filters.offset));
  if (filters.snapshotAt !== undefined) params.set("snapshot_at", filters.snapshotAt);
  return params;
}

function readEnum<T extends string>(value: string | null, options: readonly T[]): T | "" {
  return value !== null && options.some((option) => option === value) ? (value as T) : "";
}

function readOffset(value: string | null): number {
  const parsed = Number(value ?? "0");
  return Number.isInteger(parsed) && parsed >= 0 ? parsed : 0;
}

function cleanValue(value: string | null): string | undefined {
  const cleaned = value?.trim();
  return cleaned === undefined || cleaned.length === 0 ? undefined : cleaned;
}
