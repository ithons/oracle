import type {
  BackupCreateResponse,
  BackupsResponse,
  CustodyResponse,
  EmergencyStopRequest,
  MarketRunsResponse,
  OrderListResponse,
  ProviderAttemptsResponse,
  ProviderBreachStatus,
  ProviderName,
  ProviderSummaryResponse,
  ProviderTerminalStatus,
  ProviderUsageStatus,
  PortfolioResponse,
  ReadinessResponse,
  RunDetail,
  TradingStatusResponse,
  TradingPerformanceResponse,
  TradingSystemResponse,
  UniverseResponse,
} from "./contracts";

const API_ROOT = "/api/v1";

export class ApiError extends Error {
  readonly status: number;

  constructor(message: string, status: number) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

interface RequestOptions {
  readonly signal?: AbortSignal | undefined;
  readonly csrfToken?: string | undefined;
}

async function requestJson<T>(
  path: string,
  init: RequestInit = {},
  options: RequestOptions = {},
): Promise<T> {
  const headers = new Headers(init.headers);
  headers.set("Accept", "application/json");
  if (init.body !== undefined) {
    headers.set("Content-Type", "application/json");
  }
  if (options.csrfToken !== undefined) {
    headers.set("X-CSRF-Token", options.csrfToken);
  }

  let response: Response;
  try {
    const request: RequestInit = {
      ...init,
      headers,
    };
    if (options.signal !== undefined) {
      request.signal = options.signal;
    }
    response = await fetch(`${API_ROOT}${path}`, request);
  } catch (error: unknown) {
    if (error instanceof DOMException && error.name === "AbortError") {
      throw error;
    }
    throw new ApiError("Oracle could not reach its local service.", 0);
  }

  if (!response.ok) {
    const detail = await readErrorDetail(response);
    throw new ApiError(detail, response.status);
  }

  if (response.status === 204) {
    return undefined as T;
  }
  return (await response.json()) as T;
}

async function readErrorDetail(response: Response): Promise<string> {
  const fallback = `Oracle returned HTTP ${response.status}.`;
  try {
    const payload: unknown = await response.json();
    if (isRecord(payload) && typeof payload.detail === "string") {
      return payload.detail;
    }
  } catch {
    return fallback;
  }
  return fallback;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

export function getReadiness(signal?: AbortSignal): Promise<ReadinessResponse> {
  return requestJson("/system/readiness", {}, { signal });
}

export function getTradingStatus(signal?: AbortSignal): Promise<TradingStatusResponse> {
  return requestJson("/trading/status", {}, { signal });
}

export function getTradingMarkets(signal?: AbortSignal): Promise<UniverseResponse> {
  return requestJson("/trading/markets", {}, { signal });
}

export function getTradingPortfolio(signal?: AbortSignal): Promise<PortfolioResponse> {
  return requestJson("/trading/portfolio", {}, { signal });
}

export function getTradingOrders(signal?: AbortSignal): Promise<OrderListResponse> {
  return requestJson("/trading/orders", {}, { signal });
}

export function getTradingPerformance(signal?: AbortSignal): Promise<TradingPerformanceResponse> {
  return requestJson("/trading/performance", {}, { signal });
}

export function getTradingSystem(signal?: AbortSignal): Promise<TradingSystemResponse> {
  return requestJson("/trading/system", {}, { signal });
}

export function emergencyStop(
  request: EmergencyStopRequest,
  csrfToken: string,
): Promise<TradingStatusResponse> {
  return requestJson(
    "/trading/emergency-stop",
    { method: "POST", body: JSON.stringify(request) },
    { csrfToken },
  );
}

export function getProviderSummary(signal?: AbortSignal): Promise<ProviderSummaryResponse> {
  return requestJson("/providers/summary", {}, { signal });
}

export interface ProviderAttemptsQuery {
  readonly provider?: ProviderName | undefined;
  readonly terminalStatus?: "open" | ProviderTerminalStatus | undefined;
  readonly usageStatus?: ProviderUsageStatus | undefined;
  readonly breachStatus?: ProviderBreachStatus | undefined;
  readonly limit: number;
  readonly offset: number;
  readonly snapshotAt?: string | undefined;
}

export function getProviderAttempts(
  query: ProviderAttemptsQuery,
  signal?: AbortSignal,
): Promise<ProviderAttemptsResponse> {
  const params = new URLSearchParams({
    limit: String(query.limit),
    offset: String(query.offset),
  });
  if (query.provider !== undefined) params.set("provider", query.provider);
  if (query.terminalStatus !== undefined) {
    params.set("terminal_status", query.terminalStatus);
  }
  if (query.usageStatus !== undefined) params.set("usage_status", query.usageStatus);
  if (query.breachStatus !== undefined) params.set("breach_status", query.breachStatus);
  if (query.snapshotAt !== undefined) params.set("snapshot_at", query.snapshotAt);
  return requestJson(`/providers/attempts?${params.toString()}`, {}, { signal });
}

export function getCustody(signal?: AbortSignal): Promise<CustodyResponse> {
  return requestJson("/system/custody", {}, { signal });
}

export function getBackups(signal?: AbortSignal): Promise<BackupsResponse> {
  return requestJson("/system/backups", {}, { signal });
}

export function createVerifiedBackup(
  csrfToken: string,
): Promise<BackupCreateResponse> {
  return requestJson(
    "/system/backups",
    { method: "POST", body: JSON.stringify({}) },
    { csrfToken },
  );
}

export function getRun(runId: string, signal?: AbortSignal): Promise<RunDetail> {
  return requestJson(`/runs/${encodeURIComponent(runId)}`, {}, { signal });
}

export function getMarketRuns(
  ticker: string,
  query: { readonly limit: number; readonly offset: number },
  signal?: AbortSignal,
): Promise<MarketRunsResponse> {
  const params = new URLSearchParams({
    limit: String(query.limit),
    offset: String(query.offset),
  });
  return requestJson(
    `/markets/${encodeURIComponent(ticker)}/runs?${params.toString()}`,
    {},
    { signal },
  );
}
