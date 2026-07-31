import { useState } from "react";

import {
  createVerifiedBackup,
  getBackups,
  getCustody,
  getReadiness,
} from "../api/client";
import type { BackupSummary, CustodyFinding } from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { StatusPill } from "../components/StatusPill";
import { SystemNavigation } from "../components/SystemNavigation";
import { useApi } from "../hooks/useApi";
import { formatDate, sentenceCase } from "../utils/format";

export function CustodyPage() {
  const [generation, setGeneration] = useState(0);
  const [creating, setCreating] = useState(false);
  const [createError, setCreateError] = useState<string | null>(null);
  const [createdBackup, setCreatedBackup] = useState<BackupSummary | null>(null);
  const custody = useApi(getCustody, `custody-audit-${generation}`);
  const backups = useApi(getBackups, `custody-backups-${generation}`);
  const readiness = useApi(getReadiness, "custody-readiness");
  const csrfToken = readiness.status === "ready" ? readiness.data.csrf_token : undefined;
  const auditAllowsBackup = custody.status === "ready" && custody.data.ok;

  async function createBackup() {
    if (csrfToken === undefined) {
      setCreateError("System readiness must finish before a backup can be created.");
      return;
    }
    if (!auditAllowsBackup) {
      setCreateError("Resolve custody errors before creating a verified backup.");
      return;
    }
    setCreating(true);
    setCreateError(null);
    setCreatedBackup(null);
    try {
      const response = await createVerifiedBackup(csrfToken);
      if (!response.backup.audit_ok) {
        throw new Error("Oracle returned a backup without a passing verification receipt.");
      }
      setCreatedBackup(response.backup);
      setGeneration((value) => value + 1);
    } catch (error: unknown) {
      setCreateError(error instanceof Error ? error.message : "Oracle could not create the backup.");
    } finally {
      setCreating(false);
    }
  }

  return (
    <>
      <SystemNavigation />
      <header className="route-header custody-route-header">
        <div>
          <h1>Data custody</h1>
          <p>
            Audit the SQLite record and content-addressed blobs as one store. Backups publish only
            after an independent validation pass.
          </p>
        </div>
        {custody.status === "ready" && (
          <div className="route-status">
            <span>Store integrity</span>
            <StatusPill status={custody.data.ok ? "verified" : "failed"} />
            <strong>
              {custody.data.error_count} errors · {custody.data.warning_count} warnings
            </strong>
          </div>
        )}
      </header>

      <section className="instrument-section" aria-labelledby="custody-audit-heading">
        <div className="section-heading">
          <div>
            <h2 id="custody-audit-heading">Store audit</h2>
            <p className="section-description">
              Schema, row invariants, artifact references, and physical files are checked together.
            </p>
          </div>
          <button
            type="button"
            className="text-button"
            disabled={custody.status === "loading"}
            onClick={() => setGeneration((value) => value + 1)}
          >
            Run audit again
          </button>
        </div>

        {custody.status === "loading" && <LoadingState label="Auditing local custody" />}
        {custody.status === "error" && (
          <ErrorState title="The custody audit is unavailable" error={custody.error} />
        )}
        {custody.status === "ready" && (
          <>
            <div className={`custody-overview ${custody.data.ok ? "custody-ok" : "custody-fault"}`}>
              <div className="custody-seal-panel">
                <div className="custody-seal" aria-label={custody.data.ok ? "Integrity verified" : "Integrity failed"}>
                  <span>Store</span>
                  <strong>{custody.data.ok ? "Verified" : "Failed"}</strong>
                  <small>{custody.data.integrity_checks.length} checks</small>
                </div>
                <p>Audited {formatDate(custody.data.audited_at)}</p>
              </div>
              <div className="custody-inventory">
                <section aria-labelledby="database-inventory-heading">
                  <h3 id="database-inventory-heading">Database inventory</h3>
                  <dl>
                    <InventoryFact
                      label="Schema version"
                      value={custody.data.database.schema_version?.toString() ?? "Unknown"}
                    />
                    <InventoryFact
                      label="Database size"
                      value={formatBytes(custody.data.database.byte_count)}
                    />
                    <InventoryFact
                      label="Tables"
                      value={formatInteger(custody.data.database.table_count)}
                    />
                    <InventoryFact
                      label="Rows"
                      value={formatInteger(custody.data.database.row_count)}
                    />
                  </dl>
                </section>
                <section aria-labelledby="blob-custody-heading">
                  <div className="custody-chain-heading">
                    <h3 id="blob-custody-heading">Blob custody chain</h3>
                    <span>{formatInteger(custody.data.blobs.artifact_records)} artifact records</span>
                  </div>
                  <ol className="custody-chain" aria-label="Blob custody counts">
                    <CustodyChainLink label="Referenced" value={custody.data.blobs.referenced} />
                    <CustodyChainLink
                      label="Verified"
                      value={custody.data.blobs.verified}
                      mismatch={custody.data.blobs.verified !== custody.data.blobs.referenced}
                    />
                    <CustodyChainLink
                      label="Physical"
                      value={custody.data.blobs.physical}
                      mismatch={custody.data.blobs.physical !== custody.data.blobs.verified}
                    />
                  </ol>
                </section>
              </div>
            </div>

            <section className="custody-findings" aria-labelledby="custody-findings-heading">
              <div className="section-heading">
                <div>
                  <h3 id="custody-findings-heading">Audit findings</h3>
                  <p className="section-description">
                    Warnings preserve uncertainty. Errors block verified backup creation.
                  </p>
                </div>
                <span>{custody.data.findings.length} findings</span>
              </div>
              {custody.data.findings.length === 0 ? (
                <EmptyState
                  title="No custody findings"
                  detail="Every configured integrity check completed without errors or warnings."
                />
              ) : (
                <ul className="custody-finding-list">
                  {custody.data.findings.map((finding) => (
                    <FindingRecord key={`${finding.code}:${finding.subject}`} finding={finding} />
                  ))}
                </ul>
              )}
            </section>
          </>
        )}
      </section>

      <section className="instrument-section" aria-labelledby="backup-heading">
        <div className="section-heading backup-heading">
          <div>
            <h2 id="backup-heading">Verified backups</h2>
            <p className="section-description">
              Create a local bundle containing an online SQLite snapshot, referenced blobs, and its
              audit receipt. Browser restore is deliberately unavailable.
            </p>
          </div>
          <button
            type="button"
            className="button button-primary"
            disabled={creating || csrfToken === undefined || !auditAllowsBackup}
            onClick={() => void createBackup()}
          >
            {creating ? "Creating backup" : "Create verified backup"}
          </button>
        </div>
        {readiness.status === "loading" && (
          <p className="action-readiness" role="status">Checking local mutation protection.</p>
        )}
        {readiness.status === "error" && (
          <p className="inline-error" role="alert">
            Backup controls are unavailable: {readiness.error.message}
          </p>
        )}
        {custody.status === "ready" && !custody.data.ok && (
          <p className="inline-error">Backup creation is blocked until every custody error is resolved.</p>
        )}
        {createError !== null && <p className="inline-error" role="alert">{createError}</p>}
        {createdBackup !== null && (
          <p className="action-feedback" role="status">
            Created and independently verified <code>{createdBackup.name}</code>.
          </p>
        )}

        {backups.status === "loading" && <LoadingState label="Loading backup receipts" />}
        {backups.status === "error" && (
          <ErrorState title="Backup receipts are unavailable" error={backups.error} />
        )}
        {backups.status === "ready" && backups.data.backups.length === 0 && (
          <EmptyState
            title="No verified backups yet"
            detail="Run a clean custody audit, then create the first independently validated bundle."
          />
        )}
        {backups.status === "ready" && backups.data.backups.length > 0 && (
          <ol className="backup-list" aria-label="Latest backup receipts">
            {backups.data.backups.map((backup) => (
              <BackupRecord key={backup.name} backup={backup} />
            ))}
          </ol>
        )}
      </section>
    </>
  );
}

function InventoryFact({ label, value }: { readonly label: string; readonly value: string }) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>{value}</dd>
    </div>
  );
}

function CustodyChainLink({
  label,
  value,
  mismatch = false,
}: {
  readonly label: string;
  readonly value: number;
  readonly mismatch?: boolean;
}) {
  return (
    <li className={mismatch ? "custody-chain-mismatch" : undefined}>
      <span>{label}</span>
      <strong>{formatInteger(value)}</strong>
    </li>
  );
}

function FindingRecord({ finding }: { readonly finding: CustodyFinding }) {
  return (
    <li>
      <StatusPill status={finding.severity} />
      <div>
        <strong>{sentenceCase(finding.code)}</strong>
        <code>{finding.subject}</code>
        <p>{finding.detail}</p>
      </div>
    </li>
  );
}

function BackupRecord({ backup }: { readonly backup: BackupSummary }) {
  return (
    <li className={backup.audit_ok ? "backup-record" : "backup-record backup-record-fault"}>
      <header>
        <div>
          <code>{backup.name}</code>
          <span>Created {formatDate(backup.created_at)}</span>
        </div>
        <StatusPill status={backup.audit_ok ? "verified" : "failed"} />
      </header>
      <dl>
        <InventoryFact label="Archive" value={formatBytes(backup.archive_byte_count)} />
        <InventoryFact label="Database" value={formatBytes(backup.database_byte_count)} />
        <InventoryFact label="Blobs" value={formatInteger(backup.artifact_count)} />
        <InventoryFact label="Verified" value={formatDate(backup.verified_at)} />
      </dl>
      <p>
        Database SHA-256 <code>{backup.database_sha256}</code>
      </p>
    </li>
  );
}

function formatInteger(value: number): string {
  return new Intl.NumberFormat().format(value);
}

function formatBytes(value: number): string {
  if (value < 1_024) return `${formatInteger(value)} B`;
  const units = ["KiB", "MiB", "GiB", "TiB"] as const;
  let amount = value / 1_024;
  let unit: (typeof units)[number] = units[0];
  for (const candidate of units.slice(1)) {
    if (amount < 1_024) break;
    amount /= 1_024;
    unit = candidate;
  }
  return `${amount.toFixed(amount >= 10 ? 1 : 2)} ${unit}`;
}
