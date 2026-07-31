import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import { CustodyPage } from "./CustodyPage";
import { RouterProvider } from "../utils/router";

afterEach(() => {
  window.history.replaceState(null, "", "/");
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("CustodyPage", () => {
  it("shows the custody chain and creates a same-origin CSRF-protected backup", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
      const url = String(input);
      if (url === "/api/v1/system/readiness") return jsonResponse(readinessResponse());
      if (url === "/api/v1/system/custody") return jsonResponse(cleanCustody());
      if (url === "/api/v1/system/backups" && init?.method === "POST") {
        return jsonResponse({ backup: createdBackup() }, 201);
      }
      if (url === "/api/v1/system/backups") {
        return jsonResponse({ backups: [existingBackup()], total: 1 });
      }
      return new Response(null, { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);

    renderCustody();

    expect(await screen.findByRole("heading", { name: "Data custody" })).toBeVisible();
    expect(screen.getByLabelText("Integrity verified")).toBeVisible();
    expect(screen.getByRole("heading", { name: "Blob custody chain" })).toBeVisible();
    expect(screen.getByText("23 artifact records")).toBeVisible();
    expect(screen.getByText("No custody findings")).toBeVisible();
    expect(screen.getByText("oracle-20260730.backup.zip")).toBeVisible();
    expect(screen.queryByRole("button", { name: /restore/i })).not.toBeInTheDocument();

    const createButton = screen.getByRole("button", { name: "Create verified backup" });
    await waitFor(() => expect(createButton).toBeEnabled());
    await userEvent.setup().click(createButton);

    expect(await screen.findByText(/Created and independently verified/)).toBeVisible();
    expect(screen.getByText("oracle-20260731.backup.zip")).toBeVisible();
    const postCall = fetchMock.mock.calls.find(([, init]) => init?.method === "POST");
    expect(postCall?.[0]).toBe("/api/v1/system/backups");
    expect(JSON.parse(String(postCall?.[1]?.body))).toEqual({});
    expect(new Headers(postCall?.[1]?.headers).get("X-CSRF-Token")).toBe("csrf-custody");
  });

  it("blocks backup creation and explains a failed custody audit", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(async (input) => {
        const url = String(input);
        if (url === "/api/v1/system/readiness") return jsonResponse(readinessResponse());
        if (url === "/api/v1/system/custody") {
          return jsonResponse({
            ...cleanCustody(),
            ok: false,
            error_count: 1,
            blobs: { artifact_records: 23, referenced: 23, verified: 22, physical: 24 },
            findings: [
              {
                code: "blob_digest_mismatch",
                severity: "error",
                subject: "blob/abc",
                detail: "The physical blob does not match its recorded digest.",
              },
            ],
          });
        }
        return jsonResponse({ backups: [], total: 0 });
      }),
    );

    renderCustody();

    expect(await screen.findByLabelText("Integrity failed")).toBeVisible();
    expect(screen.getByText("The physical blob does not match its recorded digest.")).toBeVisible();
    expect(screen.getByRole("button", { name: "Create verified backup" })).toBeDisabled();
    expect(screen.getByText(/blocked until every custody error is resolved/i)).toBeVisible();
    expect(screen.getByText("No verified backups yet")).toBeVisible();
  });

  it("keeps audit and backup failures distinct", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(async (input) => {
        if (String(input) === "/api/v1/system/readiness") {
          return jsonResponse(readinessResponse());
        }
        if (String(input) === "/api/v1/system/custody") {
          return jsonResponse({ detail: "database is locked" }, 503);
        }
        return jsonResponse({ detail: "backup directory is unreadable" }, 500);
      }),
    );

    renderCustody();

    expect(await screen.findByText("The custody audit is unavailable")).toBeVisible();
    expect(screen.getByText("database is locked")).toBeVisible();
    expect(await screen.findByText("Backup receipts are unavailable")).toBeVisible();
    expect(screen.getByText("backup directory is unreadable")).toBeVisible();
  });

  it("announces pending audit, backup, and mutation protection work", () => {
    vi.stubGlobal(
      "fetch",
      vi.fn<typeof fetch>().mockImplementation(() => new Promise<Response>(() => undefined)),
    );

    renderCustody();

    expect(screen.getByText("Auditing local custody")).toBeVisible();
    expect(screen.getByText("Loading backup receipts")).toBeVisible();
    expect(screen.getByText("Checking local mutation protection.")).toBeVisible();
  });
});

function renderCustody() {
  window.history.replaceState(null, "", "/system/custody");
  render(
    <RouterProvider>
      <CustodyPage />
    </RouterProvider>,
  );
}

function cleanCustody() {
  return {
    audited_at: "2026-07-31T20:00:00Z",
    database: {
      schema_version: 16,
      byte_count: 1048576,
      table_count: 31,
      row_count: 240,
    },
    blobs: { artifact_records: 23, referenced: 23, verified: 23, physical: 23 },
    integrity_checks: ["sqlite", "foreign_keys", "provider_receipts"],
    ok: true,
    error_count: 0,
    warning_count: 0,
    findings: [],
  };
}

function readinessResponse() {
  return {
    status: "ready",
    version: "test",
    checked_at: "2026-07-31T20:00:00Z",
    checks: [],
    csrf_token: "csrf-custody",
    runtime: null,
  };
}

function existingBackup() {
  return {
    name: "oracle-20260730.backup.zip",
    created_at: "2026-07-30T20:00:00Z",
    archive_byte_count: 2100000,
    database_sha256: "a".repeat(64),
    database_byte_count: 1048576,
    artifact_count: 23,
    verified_at: "2026-07-30T20:00:02Z",
    audit_ok: true,
  };
}

function createdBackup() {
  return {
    ...existingBackup(),
    name: "oracle-20260731.backup.zip",
    created_at: "2026-07-31T20:00:00Z",
    verified_at: "2026-07-31T20:00:02Z",
  };
}

function jsonResponse(payload: object, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}
