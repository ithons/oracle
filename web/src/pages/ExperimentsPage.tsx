import { useEffect, useMemo, useRef, useState } from "react";

import {
  ApiError,
  getExperimentCatalog,
  getReadiness,
  preflightExperiment,
  startExperiment,
} from "../api/client";
import type {
  ExperimentCatalogEntry,
  ExperimentPreflight,
  OperationSummary,
} from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { StatusPill } from "../components/StatusPill";
import { useApi } from "../hooks/useApi";
import { sentenceCase, shortId } from "../utils/format";
import { releaseIdempotencyKey, reserveIdempotencyKey } from "../utils/idempotency";
import { AppLink } from "../utils/router";

type ExperimentInspection =
  | { readonly status: "idle" }
  | { readonly status: "checking" }
  | { readonly status: "complete"; readonly data: VerifiedExperimentPreflight }
  | { readonly status: "stale"; readonly data: VerifiedExperimentPreflight; readonly message: string }
  | { readonly status: "error"; readonly message: string };

interface VerifiedExperimentPreflight {
  readonly preflight: ExperimentPreflight;
  readonly preflightHash: string;
}

export function ExperimentsPage() {
  const inspectionAttempt = useRef(0);
  const activeInspection = useRef<AbortController | null>(null);
  const [catalogRefresh, setCatalogRefresh] = useState(0);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [inspection, setInspection] = useState<ExperimentInspection>({ status: "idle" });
  const [confirmed, setConfirmed] = useState(false);
  const [launching, setLaunching] = useState(false);
  const [launchError, setLaunchError] = useState<string | null>(null);
  const [createdOperation, setCreatedOperation] = useState<OperationSummary | null>(null);
  const readiness = useApi(getReadiness, "experiment-readiness");
  const catalog = useApi(getExperimentCatalog, `experiment-catalog-${catalogRefresh}`);
  const selected = useMemo(
    () =>
      catalog.status === "ready"
        ? catalog.data.experiments.find((experiment) => experiment.catalog_id === selectedId) ?? null
        : null,
    [catalog, selectedId],
  );

  useEffect(() => () => activeInspection.current?.abort(), []);

  useEffect(() => {
    if (
      catalog.status === "ready" &&
      selectedId !== null &&
      !catalog.data.experiments.some((experiment) => experiment.catalog_id === selectedId)
    ) {
      invalidateInspection();
      setSelectedId(null);
      setLaunchError("The selected experiment is no longer in the bounded catalog.");
    }
  }, [catalog, selectedId]);

  const csrfToken = readiness.status === "ready" ? readiness.data.csrf_token : undefined;
  const readinessBlockers =
    readiness.status === "ready"
      ? readiness.data.checks.filter((check) => check.status === "blocked")
      : [];
  const completeInspection = inspection.status === "complete" ? inspection.data : null;
  const launchReady =
    completeInspection !== null &&
    completeInspection.preflight.ready &&
    completeInspection.preflight.experiment.config_fingerprint !== null &&
    completeInspection.preflight.authorization_fingerprint !== null &&
    readiness.status === "ready" &&
    readinessBlockers.length === 0 &&
    confirmed &&
    !launching;

  function invalidateInspection() {
    inspectionAttempt.current += 1;
    activeInspection.current?.abort();
    activeInspection.current = null;
    setInspection({ status: "idle" });
    setConfirmed(false);
    setCreatedOperation(null);
  }

  function selectExperiment(catalogId: string) {
    invalidateInspection();
    setSelectedId(catalogId);
    setLaunchError(null);
  }

  function refreshCatalog() {
    invalidateInspection();
    setLaunchError(null);
    setCatalogRefresh((value) => value + 1);
  }

  async function inspectExperiment() {
    if (selected === null) {
      setInspection({ status: "error", message: "Select a catalog experiment first." });
      return;
    }
    if (csrfToken === undefined) {
      setInspection({
        status: "error",
        message: "System readiness must finish before Oracle can check this campaign.",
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
    setConfirmed(false);
    setLaunchError(null);
    setCreatedOperation(null);
    try {
      const response = await preflightExperiment(
        { catalog_id: catalogId },
        csrfToken,
        controller.signal,
      );
      if (inspectionAttempt.current === attempt && selectedId === catalogId) {
        if (response.preflight.experiment.catalog_id !== catalogId) {
          setInspection({
            status: "error",
            message: "Experiment preflight returned a different catalog entry.",
          });
        } else {
          setInspection({
            status: "complete",
            data: { preflight: response.preflight, preflightHash: response.preflight_hash },
          });
        }
      }
    } catch (error: unknown) {
      if (inspectionAttempt.current === attempt && !isAbortError(error)) {
        setInspection({
          status: "error",
          message:
            error instanceof Error ? error.message : "Oracle could not check this experiment.",
        });
      }
    } finally {
      if (activeInspection.current === controller) activeInspection.current = null;
    }
  }

  async function launchExperiment() {
    if (completeInspection === null || !launchReady) {
      setLaunchError("Complete and confirm a ready experiment preflight before launching.");
      return;
    }
    const configFingerprint = completeInspection.preflight.experiment.config_fingerprint;
    const authorizationFingerprint = completeInspection.preflight.authorization_fingerprint;
    if (configFingerprint === null || authorizationFingerprint === null) {
      setLaunchError("This preflight has no complete cost authorization.");
      return;
    }
    if (csrfToken === undefined) {
      setLaunchError("System readiness must finish before this experiment can start.");
      return;
    }

    setLaunching(true);
    setLaunchError(null);
    setCreatedOperation(null);
    const identity = JSON.stringify({
      catalog_id: completeInspection.preflight.experiment.catalog_id,
      config_fingerprint: configFingerprint,
      authorization_fingerprint: authorizationFingerprint,
      preflight_hash: completeInspection.preflightHash,
    });
    let idempotencyKey: string | undefined;
    try {
      idempotencyKey = await reserveIdempotencyKey("experiment-start", identity);
      const response = await startExperiment(
        {
          catalog_id: completeInspection.preflight.experiment.catalog_id,
          config_fingerprint: configFingerprint,
          authorization_fingerprint: authorizationFingerprint,
          preflight_hash: completeInspection.preflightHash,
          idempotency_key: idempotencyKey,
          confirm_live_cost: true,
        },
        csrfToken,
      );
      setCreatedOperation(response.operation);
      setConfirmed(false);
    } catch (error: unknown) {
      if (isStaleExperimentError(error)) {
        if (idempotencyKey !== undefined) {
          releaseIdempotencyKey("experiment-start", identity, idempotencyKey);
        }
        setInspection({
          status: "stale",
          data: completeInspection,
          message: `${error.message} Run experiment preflight again before launching.`,
        });
        setConfirmed(false);
        setLaunchError(null);
      } else {
        setLaunchError(
          error instanceof Error ? error.message : "Oracle could not start this experiment.",
        );
      }
    } finally {
      setLaunching(false);
    }
  }

  return (
    <>
      <header className="route-header experiment-route-header">
        <div>
          <h1>Experiment workbench</h1>
          <p>
            Inspect a repository-owned campaign, check every live market, and authorize a fixed
            ceiling for Gemini and Firecrawl before any experiment work is queued.
          </p>
        </div>
        <div className="route-status">
          <span>Execution mode</span>
          <strong>Live, bounded, explicit</strong>
        </div>
      </header>

      <div className="experiment-workbench">
        <section className="experiment-catalog-panel" aria-labelledby="experiment-catalog-heading">
          <div className="section-heading">
            <div>
              <h2 id="experiment-catalog-heading">Read-only catalog</h2>
              <p className="section-description">
                Campaign definitions come only from versioned experiment configuration. This
                interface cannot add markets or alter weights.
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
          {catalog.status === "loading" && <LoadingState label="Loading experiment catalog" />}
          {catalog.status === "error" && (
            <ErrorState title="Experiment catalog is unavailable" error={catalog.error} />
          )}
          {catalog.status === "ready" && catalog.data.experiments.length === 0 && (
            <EmptyState
              title="No catalog experiments"
              detail="Add a validated TOML definition under config/experiments. Arbitrary paths are not accepted."
            />
          )}
          {catalog.status === "ready" && catalog.data.experiments.length > 0 && (
            <fieldset className="experiment-selector">
              <legend className="sr-only">Select an experiment</legend>
              {catalog.data.experiments.map((experiment) => (
                <ExperimentOption
                  key={experiment.catalog_id}
                  experiment={experiment}
                  selected={experiment.catalog_id === selectedId}
                  disabled={launching}
                  onSelect={() => selectExperiment(experiment.catalog_id)}
                />
              ))}
            </fieldset>
          )}
        </section>

        <section className="experiment-inspection-panel" aria-labelledby="experiment-inspection-heading">
          <div className="section-heading">
            <div>
              <h2 id="experiment-inspection-heading">Campaign authorization</h2>
              <p className="section-description">
                Preflight checks current market availability and seals the exact provider budget.
              </p>
            </div>
            {inspection.status === "complete" && (
              <StatusPill status={inspection.data.preflight.ready ? "ready" : "blocked"} />
            )}
            {inspection.status === "stale" && <StatusPill status="stale" />}
          </div>

          {selected === null && (
            <EmptyState
              title="Select a campaign"
              detail="Choose one catalog entry to inspect its immutable market list and cost boundary."
            />
          )}
          {selected !== null && (
            <ExperimentSpecimen
              experiment={selected}
              onInspect={inspectExperiment}
              checking={inspection.status === "checking"}
              disabled={launching}
            />
          )}
          {inspection.status === "checking" && <LoadingState label="Checking live campaign markets" />}
          {inspection.status === "error" && (
            <div className="state-panel state-panel-error" role="alert">
              <span className="fault-mark" aria-hidden="true">!</span>
              <div>
                <strong>Experiment preflight failed</strong>
                <p>{inspection.message}</p>
              </div>
            </div>
          )}
          {(inspection.status === "complete" || inspection.status === "stale") && (
            <ExperimentAuthorization
              preflight={inspection.data.preflight}
              preflightHash={inspection.data.preflightHash}
              staleMessage={inspection.status === "stale" ? inspection.message : null}
              readinessBlockers={readinessBlockers.map((check) => check.detail)}
              confirmed={confirmed}
              onConfirmed={setConfirmed}
            />
          )}
        </section>
      </div>

      <section className="experiment-launch-station" aria-labelledby="experiment-launch-heading">
        <div>
          <span className="eyebrow">Irreversible spend gate</span>
          <h2 id="experiment-launch-heading">Queue exact authorization</h2>
          <p>
            Oracle rechecks the catalog fingerprint, market set, agent roster, and cost
            authorization before execution. A changed boundary expires this approval.
          </p>
        </div>
        <button
          type="button"
          className="button button-primary"
          disabled={!launchReady}
          onClick={() => void launchExperiment()}
        >
          {launching ? "Queuing experiment" : "Launch confirmed campaign"}
        </button>
        {launchError !== null && <p className="inline-error" role="alert">{launchError}</p>}
        {createdOperation !== null && (
          <p className="experiment-created" role="status">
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

function ExperimentOption({
  experiment,
  selected,
  disabled,
  onSelect,
}: {
  readonly experiment: ExperimentCatalogEntry;
  readonly selected: boolean;
  readonly disabled: boolean;
  readonly onSelect: () => void;
}) {
  return (
    <label className={selected ? "experiment-option experiment-option-selected" : "experiment-option"}>
      <input
        type="radio"
        name="experiment-catalog"
        value={experiment.catalog_id}
        checked={selected}
        disabled={disabled}
        onChange={onSelect}
      />
      <span className="experiment-option-copy">
        <strong>{experiment.experiment_id ?? experiment.catalog_id}</strong>
        <small>{experiment.source_path}</small>
        <span>{experiment.basket_size} fixed markets</span>
      </span>
      <StatusPill status={experiment.valid ? "valid" : "blocked"} />
    </label>
  );
}

function ExperimentSpecimen({
  experiment,
  onInspect,
  checking,
  disabled,
}: {
  readonly experiment: ExperimentCatalogEntry;
  readonly onInspect: () => void;
  readonly checking: boolean;
  readonly disabled: boolean;
}) {
  return (
    <article className="experiment-specimen">
      <header>
        <div>
          <span className="eyebrow">Selected definition</span>
          <h3>{experiment.experiment_id ?? "Invalid experiment"}</h3>
          <p>{experiment.source_path}</p>
        </div>
        <code>{experiment.catalog_id}</code>
      </header>
      <dl className="experiment-definition-facts">
        <Fact label="Market count" value={String(experiment.basket_size)} />
        <Fact label="Minimum valid" value={experiment.min_valid_markets === null ? "Not set" : String(experiment.min_valid_markets)} />
        <Fact label="Config fingerprint" value={experiment.config_fingerprint ?? "Unavailable"} code />
      </dl>
      <div className="experiment-ticker-strip" aria-label="Configured market tickers">
        {experiment.tickers.map((ticker, index) => (
          <span key={`${ticker}:${index}`}>{ticker}</span>
        ))}
      </div>
      {experiment.validation_issues.length > 0 && (
        <div className="experiment-validation-issues" role="alert">
          <strong>Definition blockers</strong>
          <ul>{experiment.validation_issues.map((issue) => <li key={issue}>{issue}</li>)}</ul>
        </div>
      )}
      <div className="experiment-inspection-action">
        <button
          type="button"
          className="button button-secondary"
          onClick={onInspect}
          disabled={checking || disabled}
        >
          {checking ? "Checking campaign" : "Run live preflight"}
        </button>
        <p>Preflight reads market availability but does not call Gemini or Firecrawl.</p>
      </div>
    </article>
  );
}

function ExperimentAuthorization({
  preflight,
  preflightHash,
  staleMessage,
  readinessBlockers,
  confirmed,
  onConfirmed,
}: {
  readonly preflight: ExperimentPreflight;
  readonly preflightHash: string;
  readonly staleMessage: string | null;
  readonly readinessBlockers: readonly string[];
  readonly confirmed: boolean;
  readonly onConfirmed: (confirmed: boolean) => void;
}) {
  const launchBlocked = staleMessage !== null || !preflight.ready || readinessBlockers.length > 0;
  const availabilityByTicker = new Map(
    preflight.market_availability.map((availability) => [availability.ticker, availability]),
  );
  return (
    <div className="experiment-authorization">
      {staleMessage !== null && (
        <div className="stale-preflight" role="alert">
          <strong>Authorization expired.</strong> {staleMessage}
        </div>
      )}
      <section className={preflight.ready ? "cost-seal" : "cost-seal cost-seal-blocked"} aria-labelledby="cost-seal-heading">
        <header>
          <div>
            <span>Checked live ceiling</span>
            <h3 id="cost-seal-heading">{preflight.ready ? "Ready for confirmation" : "Preflight blocked"}</h3>
          </div>
          <StatusPill status={preflight.ready ? "ready" : "blocked"} />
        </header>
        <dl className="cost-ledger">
          <Fact label="Markets available" value={`${preflight.verified_market_count}/${preflight.markets.length}`} />
          <Fact label="Gemini logical calls" value={String(preflight.gemini_call_ceiling)} />
          <Fact label="Provider HTTP attempts" value={String(preflight.gemini_provider_request_ceiling)} />
          <Fact label="Firecrawl searches" value={String(preflight.firecrawl_search_request_ceiling)} />
          <Fact label="Firecrawl scrapes" value={String(preflight.firecrawl_scrape_request_ceiling)} />
          <Fact label="Firecrawl credits" value={String(preflight.firecrawl_credit_ceiling)} />
        </dl>
        <dl className="cost-provenance">
          <Fact label="Model" value={`${preflight.model}, ${preflight.thinking_level} thinking`} />
          <Fact label="Provider" value={preflight.provider} />
          <Fact label="Agents" value={String(preflight.agent_count)} />
          <Fact label="Calls per market" value={String(preflight.gemini_calls_per_market)} />
          <Fact label="Agent roster" value={preflight.agent_roster_fingerprint} code />
          <Fact label="Runtime config" value={preflight.runtime_config_fingerprint} code />
          <Fact label="Authorization" value={preflight.authorization_fingerprint ?? "Unavailable"} code />
          <Fact label="Preflight hash" value={preflightHash} code />
        </dl>
        {(preflight.blockers.length > 0 || readinessBlockers.length > 0) && (
          <div className="cost-blockers" role="alert">
            <strong>Launch blockers</strong>
            <ul>
              {preflight.blockers.map((blocker) => <li key={`preflight:${blocker}`}>{blocker}</li>)}
              {readinessBlockers.map((blocker) => <li key={`readiness:${blocker}`}>{blocker}</li>)}
            </ul>
          </div>
        )}
      </section>

      <section className="checked-market-set" aria-labelledby="checked-market-set-heading">
        <div className="section-heading">
          <div>
            <h3 id="checked-market-set-heading">Authorized market set</h3>
            <p className="section-description">Order and ticker identity are part of the authorization.</p>
          </div>
          <span>{preflight.verified_market_count} available</span>
        </div>
        <ol>
          {preflight.markets.map((market, index) => {
            const availability = availabilityByTicker.get(market.ticker);
            const available = availability?.available === true;
            return (
              <li key={market.ticker}>
                <span className="market-set-index" aria-hidden="true">
                  {String(index + 1).padStart(2, "0")}
                </span>
                <div>
                  <strong>{market.ticker}</strong>
                  <span>{market.label ?? "No label"}{market.domain === null ? "" : ` · ${market.domain}`}</span>
                  {availability?.contract_fingerprint !== null &&
                    availability?.contract_fingerprint !== undefined && (
                      <small>Contract <code>{availability.contract_fingerprint}</code></small>
                    )}
                  {availability?.blocker !== null && availability?.blocker !== undefined && <small>{availability.blocker}</small>}
                </div>
                <StatusPill status={available ? "checked" : "blocked"} />
              </li>
            );
          })}
        </ol>
      </section>

      <label className="experiment-confirmation">
        <input
          type="checkbox"
          checked={confirmed}
          disabled={launchBlocked}
          onChange={(event) => onConfirmed(event.target.checked)}
        />
        <span>
          <strong>Authorize this exact live ceiling</strong>
          {preflight.confirmation_text}
        </span>
      </label>
    </div>
  );
}

function Fact({
  label,
  value,
  code = false,
}: {
  readonly label: string;
  readonly value: string;
  readonly code?: boolean;
}) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>{code ? <code>{value}</code> : value}</dd>
    </div>
  );
}

function isAbortError(error: unknown): boolean {
  return error instanceof DOMException && error.name === "AbortError";
}

function isStaleExperimentError(error: unknown): error is ApiError {
  return (
    error instanceof ApiError &&
    (error.status === 404 ||
      (error.status === 409 &&
        /changed after preflight|preflight changed|cost authorization changed|experiment .* is not available/i.test(error.message)))
  );
}
