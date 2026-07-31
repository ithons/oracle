import { useCallback, useEffect, useState } from "react";

import { getOperations, getReadiness } from "../api/client";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { OperationRow } from "../components/OperationRow";
import { useApi } from "../hooks/useApi";
import { useRouter } from "../utils/router";

const PAGE_SIZE = 25;

export function OperationsPage() {
  const { search, navigate } = useRouter();
  const params = new URLSearchParams(search);
  const offset = readOffset(params);
  const snapshotAt = readSnapshot(params);
  const [refresh, setRefresh] = useState(0);
  const readiness = useApi(getReadiness, "operation-ledger-readiness");
  const operations = useApi(
    (signal) =>
      getOperations(
        {
          limit: PAGE_SIZE,
          offset,
          ...(snapshotAt === undefined ? {} : { snapshotAt }),
        },
        signal,
      ),
    `operation-ledger-${offset}-${snapshotAt ?? "new"}-${refresh}`,
  );
  const refreshOperations = useCallback(() => {
    navigate("/operations");
    setRefresh((value) => value + 1);
  }, [navigate]);
  const csrfToken = readiness.status === "ready" ? readiness.data.csrf_token : undefined;

  useEffect(() => {
    if (snapshotAt !== undefined || operations.status !== "ready") return;
    const anchored = new URLSearchParams(search);
    anchored.set("snapshot_at", operations.data.snapshot_at);
    window.history.replaceState(null, "", `/operations?${anchored.toString()}`);
  }, [operations, search, snapshotAt]);

  function move(nextOffset: number) {
    const next = new URLSearchParams(search);
    if (nextOffset === 0) next.delete("offset");
    else next.set("offset", String(nextOffset));
    if (operations.status === "ready") {
      next.set("snapshot_at", operations.data.snapshot_at);
    }
    navigate(`/operations${next.size > 0 ? `?${next.toString()}` : ""}`);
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
  const hasPrevious = offset > 0;
  const hasNext =
    operations.status === "ready" &&
    operations.data.offset + operations.data.limit < operations.data.total;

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
                Showing {first} to {last} of {operations.data.total} operations.
              </p>
            )}
          </div>
          <button type="button" className="text-button" onClick={refreshOperations}>
            Refresh
          </button>
        </div>

        {operations.status === "loading" && <LoadingState label="Loading operation ledger" />}
        {operations.status === "error" && (
          <ErrorState title="The operation ledger is unavailable" error={operations.error} />
        )}
        {operations.status === "ready" && operations.data.total === 0 && (
          <EmptyState
            title="No operations yet"
            detail="Start a forecast, outcome sync, replay, or experiment to create the first durable attempt."
          />
        )}
        {operations.status === "ready" &&
          operations.data.total > 0 &&
          operations.data.operations.length === 0 && (
            <EmptyState
              title="This operation page is empty"
              detail="Move to the previous page. The total still reflects every persisted attempt."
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
              onClick={() => move(Math.max(0, offset - PAGE_SIZE))}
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
              onClick={() => move(offset + PAGE_SIZE)}
            >
              Next
            </button>
          </nav>
        )}
      </section>
    </>
  );
}

function readOffset(params: URLSearchParams): number {
  const value = Number(params.get("offset") ?? "0");
  return Number.isInteger(value) && value >= 0 ? value : 0;
}

function readSnapshot(params: URLSearchParams): string | undefined {
  const value = params.get("snapshot_at")?.trim();
  return value === undefined || value.length === 0 ? undefined : value;
}
