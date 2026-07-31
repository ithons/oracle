import { useEffect, useMemo, useRef, useState } from "react";

import {
  ApiError,
  getReadiness,
  getReplayCatalog,
  preflightReplay,
  startReplay,
} from "../api/client";
import type {
  OperationSummary,
  ReplayCatalogEntry,
  ReplayPreflight,
} from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { StatusPill } from "../components/StatusPill";
import { useApi } from "../hooks/useApi";
import { sentenceCase, shortId } from "../utils/format";
import { releaseIdempotencyKey, reserveIdempotencyKey } from "../utils/idempotency";
import { AppLink } from "../utils/router";

type ReplayInspection =
  | { readonly status: "idle" }
  | { readonly status: "checking" }
  | { readonly status: "complete"; readonly data: ReplayPreflight }
  | { readonly status: "stale"; readonly data: ReplayPreflight; readonly message: string }
  | { readonly status: "error"; readonly message: string };

export function ReplayLabPage() {
  const inspectionAttempt = useRef(0);
  const activeInspection = useRef<AbortController | null>(null);
  const [catalogRefresh, setCatalogRefresh] = useState(0);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [inspection, setInspection] = useState<ReplayInspection>({ status: "idle" });
  const [launching, setLaunching] = useState(false);
  const [launchError, setLaunchError] = useState<string | null>(null);
  const [createdOperation, setCreatedOperation] = useState<OperationSummary | null>(null);
  const readiness = useApi(getReadiness, "replay-readiness");
  const catalog = useApi(getReplayCatalog, `replay-catalog-${catalogRefresh}`);
  const selected = useMemo(
    () =>
      catalog.status === "ready"
        ? catalog.data.datasets.find((dataset) => dataset.catalog_id === selectedId) ?? null
        : null,
    [catalog, selectedId],
  );

  useEffect(() => () => activeInspection.current?.abort(), []);

  useEffect(() => {
    if (
      catalog.status === "ready" &&
      selectedId !== null &&
      !catalog.data.datasets.some((dataset) => dataset.catalog_id === selectedId)
    ) {
      inspectionAttempt.current += 1;
      activeInspection.current?.abort();
      activeInspection.current = null;
      setSelectedId(null);
      setInspection({ status: "idle" });
      setLaunchError("The selected dataset is no longer in the bounded catalog.");
      setCreatedOperation(null);
    }
  }, [catalog, selectedId]);

  const csrfToken = readiness.status === "ready" ? readiness.data.csrf_token : undefined;
  const operationWorkerBlocked =
    readiness.status === "ready" &&
    readiness.data.checks.some(
      (check) => check.id === "operation_worker" && check.status === "blocked",
    );
  const completeInspection =
    inspection.status === "complete" &&
    selected !== null &&
    inspection.data.dataset.catalog_id === selected.catalog_id
      ? inspection.data
      : null;
  const launchReady =
    completeInspection !== null && replayPreflightBlockers(completeInspection).length === 0;

  function selectDataset(catalogId: string) {
    inspectionAttempt.current += 1;
    activeInspection.current?.abort();
    activeInspection.current = null;
    setSelectedId(catalogId);
    setInspection({ status: "idle" });
    setLaunchError(null);
    setCreatedOperation(null);
  }

  function refreshCatalog() {
    inspectionAttempt.current += 1;
    activeInspection.current?.abort();
    activeInspection.current = null;
    setInspection({ status: "idle" });
    setLaunchError(null);
    setCreatedOperation(null);
    setCatalogRefresh((value) => value + 1);
  }

  async function inspectDataset() {
    if (selected === null) {
      setInspection({ status: "error", message: "Select a catalog dataset first." });
      return;
    }
    if (csrfToken === undefined) {
      setInspection({
        status: "error",
        message: "System readiness must finish before Oracle can inspect this dataset.",
      });
      return;
    }

    const catalogId = selected.catalog_id;
    const attempt = inspectionAttempt.current + 1;
    inspectionAttempt.current = attempt;
    activeInspection.current?.abort();
    const controller = new AbortController();
    activeInspection.current = controller;
    setInspection({ status: "checking" });
    setLaunchError(null);
    setCreatedOperation(null);
    try {
      const response = await preflightReplay(
        { catalog_id: catalogId },
        csrfToken,
        controller.signal,
      );
      if (inspectionAttempt.current === attempt && selectedId === catalogId) {
        if (response.preflight.dataset.catalog_id !== catalogId) {
          setInspection({
            status: "error",
            message: "Replay preflight returned a different catalog dataset.",
          });
        } else {
          setInspection({ status: "complete", data: response.preflight });
        }
      }
    } catch (error: unknown) {
      if (inspectionAttempt.current === attempt && !isAbortError(error)) {
        setInspection({
          status: "error",
          message:
            error instanceof Error ? error.message : "Oracle could not inspect this dataset.",
        });
      }
    } finally {
      if (activeInspection.current === controller) activeInspection.current = null;
    }
  }

  async function launchReplay() {
    if (completeInspection === null || !launchReady) {
      setLaunchError("Complete a ready replay preflight before launching.");
      return;
    }
    if (operationWorkerBlocked) {
      setLaunchError("Replay is unavailable until the operation worker is ready.");
      return;
    }
    if (csrfToken === undefined) {
      setLaunchError("System readiness must finish before replay can start.");
      return;
    }
    const contentHash = completeInspection.dataset.content_hash;
    if (contentHash === null) {
      setLaunchError("Replay is blocked because the dataset has no content fingerprint.");
      return;
    }

    setLaunching(true);
    setLaunchError(null);
    setCreatedOperation(null);
    const identity = JSON.stringify({
      catalog_id: completeInspection.dataset.catalog_id,
      content_hash: contentHash,
    });
    let idempotencyKey: string | undefined;
    try {
      idempotencyKey = await reserveIdempotencyKey("replay-start", identity);
      const response = await startReplay(
        {
          catalog_id: completeInspection.dataset.catalog_id,
          content_hash: contentHash,
          idempotency_key: idempotencyKey,
        },
        csrfToken,
      );
      setCreatedOperation(response.operation);
    } catch (error: unknown) {
      if (
        error instanceof ApiError &&
        (error.status === 404 ||
          (error.status === 409 &&
            /dataset.*changed|changed after preflight/i.test(error.message)))
      ) {
        if (idempotencyKey !== undefined) {
          releaseIdempotencyKey("replay-start", identity, idempotencyKey);
        }
        setInspection({
          status: "stale",
          data: completeInspection,
          message: `${error.message} Run replay preflight again before launching.`,
        });
        setLaunchError(null);
      } else {
        setLaunchError(
          error instanceof Error ? error.message : "Oracle could not start this replay.",
        );
      }
    } finally {
      setLaunching(false);
    }
  }

  return (
    <>
      <header className="route-header lab-route-header">
        <div>
          <h1>Replay lab</h1>
          <p>
            Validate a repository dataset, bind execution to its exact fingerprint, then replay
            the deterministic forecasting pipeline without live providers.
          </p>
        </div>
        <div className="route-status">
          <span>Execution mode</span>
          <strong>Deterministic only</strong>
        </div>
      </header>

      <div className="replay-workbench">
        <section className="replay-catalog-panel" aria-labelledby="replay-catalog-heading">
          <div className="section-heading">
            <div>
              <h2 id="replay-catalog-heading">Bounded catalog</h2>
              <p className="section-description">
                Only datasets discovered under Oracle&apos;s configured replay roots can be
                selected.
              </p>
            </div>
            <button
              type="button"
              className="text-button"
              disabled={launching}
              onClick={refreshCatalog}
            >
              Refresh
            </button>
          </div>
          {catalog.status === "loading" && <LoadingState label="Loading replay catalog" />}
          {catalog.status === "error" && (
            <ErrorState title="Replay catalog is unavailable" error={catalog.error} />
          )}
          {catalog.status === "ready" && catalog.data.datasets.length === 0 && (
            <EmptyState
              title="No replay datasets"
              detail={
                "Add a manifest or JSONL dataset to a configured replay catalog root. " +
                "Arbitrary paths are not accepted."
              }
            />
          )}
          {catalog.status === "ready" && catalog.data.datasets.length > 0 && (
            <fieldset className="dataset-selector">
              <legend className="sr-only">Select a replay dataset</legend>
              {catalog.data.datasets.map((dataset) => (
                <label
                  key={dataset.catalog_id}
                  className={
                    selectedId === dataset.catalog_id
                      ? "dataset-option dataset-option-selected"
                      : "dataset-option"
                  }
                >
                  <input
                    type="radio"
                    name="replay-dataset"
                    value={dataset.catalog_id}
                    checked={selectedId === dataset.catalog_id}
                    disabled={launching}
                    onChange={() => selectDataset(dataset.catalog_id)}
                  />
                  <span className="dataset-option-copy">
                    <strong>{dataset.name}</strong>
                    <small>{dataset.catalog_id}</small>
                    <span>
                      {dataset.validation.total_records} records ·{" "}
                      {formatBytes(dataset.validation.byte_count)}
                    </span>
                  </span>
                  <StatusPill status={dataset.validation.valid ? "valid" : "blocked"} />
                </label>
              ))}
            </fieldset>
          )}
        </section>

        <section
          className="replay-specimen-panel"
          aria-label={selected === null ? "Replay dataset details" : undefined}
          aria-labelledby={selected === null ? undefined : "dataset-specimen-heading"}
        >
          {selected === null ? (
            <EmptyState
              title="Select a dataset"
              detail={
                "Its validation record, limits, and exact execution fingerprint will appear " +
                "here."
              }
            />
          ) : (
            <DatasetSpecimen
              dataset={
                inspection.status === "complete" || inspection.status === "stale"
                  ? inspection.data.dataset
                  : selected
              }
              inspection={inspection}
              inspecting={inspection.status === "checking"}
              inspectionDisabled={csrfToken === undefined || launching}
              onInspect={() => void inspectDataset()}
            />
          )}
        </section>
      </div>

      <section className="replay-launch-station" aria-labelledby="replay-launch-heading">
        <div>
          <span className="record-kicker">Exact preflight required</span>
          <h2 id="replay-launch-heading">Launch deterministic replay</h2>
          <p>
            Oracle rechecks the selected content hash before execution. The operation stops if the
            dataset changed after inspection.
          </p>
        </div>
        <button
          type="button"
          className="button button-primary"
          disabled={!launchReady || launching || csrfToken === undefined || operationWorkerBlocked}
          onClick={() => void launchReplay()}
        >
          {launching ? "Launching replay" : "Launch exact preflight"}
        </button>
        {readiness.status === "loading" && (
          <p className="action-readiness" role="status">Checking operation worker readiness.</p>
        )}
        {readiness.status === "error" && (
          <p className="inline-error" role="alert">
            Launch controls are unavailable: {readiness.error.message}
          </p>
        )}
        {operationWorkerBlocked && (
          <p className="inline-error">
            The operation worker is blocked. Gemini and Firecrawl checks do not gate replay.
          </p>
        )}
        {launchError !== null && <p className="inline-error" role="alert">{launchError}</p>}
        {createdOperation !== null && (
          <p className="action-feedback" role="status">
            Operation available ({sentenceCase(createdOperation.status)}).{" "}
            <AppLink to={`/operations/${encodeURIComponent(createdOperation.id)}`}>
              Open operation {shortId(createdOperation.id)}
            </AppLink>
          </p>
        )}
      </section>
    </>
  );
}

function DatasetSpecimen({
  dataset,
  inspection,
  inspecting,
  inspectionDisabled,
  onInspect,
}: {
  readonly dataset: ReplayCatalogEntry;
  readonly inspection: ReplayInspection;
  readonly inspecting: boolean;
  readonly inspectionDisabled: boolean;
  readonly onInspect: () => void;
}) {
  const verified = inspection.status === "complete" || inspection.status === "stale"
    ? inspection.data
    : null;
  return (
    <article className="dataset-specimen" aria-labelledby="dataset-specimen-heading">
      <header>
        <div>
          <span className="record-kicker">{sentenceCase(dataset.source_kind)} dataset</span>
          <h2 id="dataset-specimen-heading">{dataset.name}</h2>
          <p>{dataset.description ?? "No dataset description was provided."}</p>
        </div>
        <StatusPill status={dataset.validation.valid ? "valid" : "blocked"} />
      </header>

      <dl className="dataset-identity">
        <div><dt>Catalog ID</dt><dd>{dataset.catalog_id}</dd></div>
        <div><dt>Dataset ID</dt><dd>{dataset.dataset_id ?? "Unavailable"}</dd></div>
        <div><dt>Catalog path</dt><dd>{dataset.source_path}</dd></div>
        <div><dt>Source</dt><dd>{dataset.source ?? "Not documented"}</dd></div>
        <div><dt>Temporal policy</dt><dd>{dataset.temporal_policy ?? "Not documented"}</dd></div>
        <div>
          <dt>Content fingerprint</dt>
          <dd><code>{dataset.content_hash ?? "Unavailable"}</code></dd>
        </div>
      </dl>

      <section className="dataset-measures" aria-labelledby="dataset-measures-heading">
        <h3 id="dataset-measures-heading">Validation measures</h3>
        <dl>
          <div><dt>Total records</dt><dd>{dataset.validation.total_records}</dd></div>
          <div><dt>Scored records</dt><dd>{dataset.validation.scored_records}</dd></div>
          <div><dt>Dataset size</dt><dd>{formatBytes(dataset.validation.byte_count)}</dd></div>
          <div><dt>Dataset limit</dt><dd>{formatBytes(dataset.dataset_byte_limit)}</dd></div>
          <div><dt>Record limit</dt><dd>{dataset.dataset_record_limit.toLocaleString()}</dd></div>
          <div><dt>Record size limit</dt><dd>{formatBytes(dataset.record_byte_limit)}</dd></div>
          <div><dt>Shard size limit</dt><dd>{formatBytes(dataset.shard_byte_limit)}</dd></div>
          <div><dt>Manifest size limit</dt><dd>{formatBytes(dataset.manifest_byte_limit)}</dd></div>
        </dl>
      </section>

      {dataset.validation.issues.length > 0 && (
        <section className="dataset-issues" aria-labelledby="dataset-issues-heading">
          <h3 id="dataset-issues-heading">Validation issues</h3>
          <ul>
            {dataset.validation.issues.map((issue, index) => (
              <li key={`${issue.message}-${index}`}>
                <StatusPill status={issue.severity} />
                <div>
                  <strong>{issue.message}</strong>
                  {(issue.case_id !== null || issue.record_index !== null) && (
                    <small>
                      {issue.case_id === null ? "" : `Case ${issue.case_id}`}
                      {issue.case_id !== null && issue.record_index !== null ? " · " : ""}
                      {issue.record_index === null ? "" : `Record ${issue.record_index}`}
                    </small>
                  )}
                </div>
              </li>
            ))}
          </ul>
        </section>
      )}

      <div className="dataset-inspection-action">
        <button
          type="button"
          className="button button-secondary"
          disabled={inspecting || inspectionDisabled}
          onClick={onInspect}
        >
          {inspecting ? "Inspecting dataset" : "Run replay preflight"}
        </button>
        {inspection.status === "error" && (
          <p className="inline-error" role="alert">{inspection.message}</p>
        )}
      </div>

      {verified !== null && (
        <ReplayExecutionSeal preflight={verified} stale={inspection.status === "stale"} />
      )}
      {inspection.status === "stale" && (
        <p className="stale-preflight" role="alert">{inspection.message}</p>
      )}
    </article>
  );
}

function ReplayExecutionSeal({
  preflight,
  stale,
}: {
  readonly preflight: ReplayPreflight;
  readonly stale: boolean;
}) {
  const blockers = replayPreflightBlockers(preflight);
  const sealedReady = blockers.length === 0 && !stale;
  return (
    <section
      className={
        sealedReady
          ? "execution-seal"
          : "execution-seal execution-seal-blocked"
      }
      aria-labelledby="execution-seal-heading"
    >
      <header>
        <div>
          <span>Execution seal</span>
          <h3 id="execution-seal-heading">
            {stale
              ? "Preflight expired"
              : sealedReady
                ? "Ready and no-spend"
                : "Preflight blocked"}
          </h3>
        </div>
        <StatusPill status={stale ? "stale" : sealedReady ? "ready" : "blocked"} />
      </header>
      <p>{preflight.execution_notice}</p>
      <dl className="zero-spend-ledger">
        <div><dt>Gemini calls</dt><dd>{preflight.uses_live_gemini ? "Live" : "0"}</dd></div>
        <div><dt>Firecrawl calls</dt><dd>{preflight.uses_firecrawl ? "Live" : "0"}</dd></div>
        <div><dt>Network calls</dt><dd>{preflight.uses_network ? "Live" : "0"}</dd></div>
        <div><dt>Firecrawl credits</dt><dd>{preflight.firecrawl_credit_ceiling}</dd></div>
      </dl>
      {blockers.length > 0 && (
        <div className="execution-blockers">
          <strong>Blocking findings</strong>
          <ul>{blockers.map((blocker) => <li key={blocker}>{blocker}</li>)}</ul>
        </div>
      )}
    </section>
  );
}

function replayPreflightBlockers(preflight: ReplayPreflight): readonly string[] {
  const blockers = [...preflight.blockers];
  if (!preflight.ready && blockers.length === 0) blockers.push("Replay preflight is not ready.");
  if (!preflight.dataset.validation.valid) blockers.push("Dataset validation is not ready.");
  if (preflight.dataset.content_hash === null) blockers.push("Dataset has no content fingerprint.");
  if (
    preflight.uses_live_gemini ||
    preflight.uses_firecrawl ||
    preflight.uses_network ||
    preflight.firecrawl_credit_ceiling !== 0
  ) {
    blockers.push("Replay preflight does not provide a zero-spend execution guarantee.");
  }
  return [...new Set(blockers)];
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  const units = ["KiB", "MiB", "GiB"] as const;
  let value = bytes / 1024;
  let unit: (typeof units)[number] = units[0];
  for (const nextUnit of units.slice(1)) {
    if (value < 1024) break;
    value /= 1024;
    unit = nextUnit;
  }
  return `${value >= 10 ? value.toFixed(0) : value.toFixed(1)} ${unit}`;
}

function isAbortError(error: unknown): boolean {
  return error instanceof DOMException && error.name === "AbortError";
}
