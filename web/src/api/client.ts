import type {
  BackupCreateResponse,
  BackupsResponse,
  CustodyResponse,
  EvaluationCohortListResponse,
  EvaluationCoverageStatus,
  EvaluationDebtReport,
  EvaluationTargetKind,
  EmergencyStopRequest,
  ExperimentCatalogResponse,
  ExperimentPreflightRequest,
  ExperimentPreflightResponse,
  ExperimentStartRequest,
  ExperimentStartResponse,
  ExperimentSummaryResponse,
  ForecastPreflightRequest,
  ForecastPreflightResponse,
  ForecastPhase,
  ForecastStartRequest,
  ForecastStartResponse,
  MarketRunsResponse,
  OperationDetail,
  OperationKind,
  OperationListResponse,
  OperationRetryRequest,
  OperationRetryResponse,
  OperationSummary,
  OperationStatus,
  OrderListResponse,
  OutcomeHistoryResponse,
  OutcomeStatusListResponse,
  OutcomeSyncRequest,
  OutcomeSyncResponse,
  ProviderAttemptsResponse,
  ProviderBreachStatus,
  ProviderName,
  ProviderSummaryResponse,
  ProviderTerminalStatus,
  ProviderUsageStatus,
  PortfolioResponse,
  ReadinessResponse,
  ReplayCatalogResponse,
  ReplayPreflightRequest,
  ReplayPreflightResponse,
  ReplayStartRequest,
  ReplayStartResponse,
  ReplaySummaryResponse,
  RunDetail,
  RunListResponse,
  RunView,
  TradingStatusResponse,
  TradingPerformanceResponse,
  TradingPromotionResponse,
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

export function getTradingPromotion(signal?: AbortSignal): Promise<TradingPromotionResponse> {
  return requestJson("/trading/promotion", {}, { signal });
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

export function preflightForecast(
  request: ForecastPreflightRequest,
  csrfToken: string,
  signal?: AbortSignal,
): Promise<ForecastPreflightResponse> {
  return requestJson(
    "/forecasts/preflight",
    { method: "POST", body: JSON.stringify(request) },
    { csrfToken, signal },
  );
}

export interface RunQuery {
  readonly query: string;
  readonly view: RunView;
  readonly limit: number;
  readonly offset: number;
}

export function getRuns(query: RunQuery, signal?: AbortSignal): Promise<RunListResponse> {
  const params = new URLSearchParams({
    query: query.query,
    view: query.view,
    limit: String(query.limit),
    offset: String(query.offset),
  });
  return requestJson(`/runs?${params.toString()}`, {}, { signal });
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

export interface OperationQuery {
  readonly kind?: OperationKind | undefined;
  readonly status?: OperationStatus | undefined;
  readonly limit: number;
  readonly offset: number;
  readonly snapshotAt?: string | undefined;
}

export function getOperations(
  query: OperationQuery,
  signal?: AbortSignal,
): Promise<OperationListResponse> {
  const params = new URLSearchParams({
    limit: String(query.limit),
    offset: String(query.offset),
  });
  if (query.kind !== undefined) {
    params.set("kind", query.kind);
  }
  if (query.status !== undefined) {
    params.set("status", query.status);
  }
  if (query.snapshotAt !== undefined) {
    params.set("snapshot_at", query.snapshotAt);
  }
  return requestJson(`/operations?${params.toString()}`, {}, { signal });
}

export function getOperation(
  operationId: string,
  signal?: AbortSignal,
): Promise<OperationDetail> {
  return requestJson(`/operations/${encodeURIComponent(operationId)}`, {}, { signal });
}

export function acknowledgeOperation(
  operationId: string,
  csrfToken: string,
): Promise<OperationDetail> {
  return requestJson(
    `/operations/${encodeURIComponent(operationId)}/acknowledge`,
    { method: "POST", body: "{}" },
    { csrfToken },
  );
}

export function retryOperation(
  operationId: string,
  retry: OperationRetryRequest,
  csrfToken: string,
): Promise<OperationRetryResponse> {
  return requestJson(
    `/operations/${encodeURIComponent(operationId)}/retry`,
    { method: "POST", body: JSON.stringify(retry) },
    { csrfToken },
  );
}

export function startForecast(
  request: ForecastStartRequest,
  csrfToken?: string,
): Promise<ForecastStartResponse> {
  return requestJson(
    "/forecasts",
    { method: "POST", body: JSON.stringify(request) },
    { csrfToken },
  );
}

export interface OutcomeStatusQuery {
  readonly limit: number;
  readonly offset: number;
}

export function getOutcomeStatuses(
  query: OutcomeStatusQuery,
  signal?: AbortSignal,
): Promise<OutcomeStatusListResponse> {
  const params = new URLSearchParams({
    limit: String(query.limit),
    offset: String(query.offset),
  });
  return requestJson(`/outcomes/status?${params.toString()}`, {}, { signal });
}

export interface OutcomeHistoryQuery {
  readonly marketTicker?: string | undefined;
  readonly operationId?: string | undefined;
  readonly limit: number;
  readonly offset: number;
}

export function getOutcomeHistory(
  query: OutcomeHistoryQuery,
  signal?: AbortSignal,
): Promise<OutcomeHistoryResponse> {
  const params = new URLSearchParams({
    limit: String(query.limit),
    offset: String(query.offset),
  });
  if (query.marketTicker !== undefined) {
    params.set("market_ticker", query.marketTicker);
  }
  if (query.operationId !== undefined) {
    params.set("operation_id", query.operationId);
  }
  return requestJson(`/outcomes/history?${params.toString()}`, {}, { signal });
}

export function startOutcomeSync(
  request: OutcomeSyncRequest,
  csrfToken: string,
): Promise<OutcomeSyncResponse> {
  return requestJson(
    "/outcomes/sync",
    { method: "POST", body: JSON.stringify(request) },
    { csrfToken },
  );
}

export function getReplayCatalog(signal?: AbortSignal): Promise<ReplayCatalogResponse> {
  return requestJson("/replays/catalog", {}, { signal });
}

export function preflightReplay(
  request: ReplayPreflightRequest,
  csrfToken: string,
  signal?: AbortSignal,
): Promise<ReplayPreflightResponse> {
  return requestJson(
    "/replays/preflight",
    { method: "POST", body: JSON.stringify(request) },
    { csrfToken, signal },
  );
}

export function startReplay(
  request: ReplayStartRequest,
  csrfToken: string,
): Promise<ReplayStartResponse> {
  return requestJson(
    "/replays",
    { method: "POST", body: JSON.stringify(request) },
    { csrfToken },
  );
}

export function getReplaySummary(
  operationId: string,
  signal?: AbortSignal,
): Promise<ReplaySummaryResponse> {
  return requestJson(`/replays/${encodeURIComponent(operationId)}/summary`, {}, { signal });
}

export interface EvaluationCohortQuery {
  readonly cohortId?: string | undefined;
  readonly targetKind?: EvaluationTargetKind | undefined;
  readonly agentId?: string | undefined;
  readonly phase?: ForecastPhase | undefined;
  readonly domain?: string | undefined;
  readonly limit: number;
  readonly offset: number;
}

export function getEvaluationCohorts(
  query: EvaluationCohortQuery,
  signal?: AbortSignal,
): Promise<EvaluationCohortListResponse> {
  const params = new URLSearchParams({
    limit: String(query.limit),
    offset: String(query.offset),
  });
  if (query.cohortId !== undefined) params.set("cohort_id", query.cohortId);
  if (query.targetKind !== undefined) params.set("target_kind", query.targetKind);
  if (query.agentId !== undefined) params.set("agent_id", query.agentId);
  if (query.phase !== undefined) params.set("phase", query.phase);
  if (query.domain !== undefined) params.set("domain", query.domain);
  return requestJson(`/evaluations/cohorts?${params.toString()}`, {}, { signal });
}

export interface EvaluationDebtQuery {
  readonly statuses?: readonly EvaluationCoverageStatus[] | undefined;
  readonly market?: string | undefined;
  readonly retryable?: boolean | undefined;
}

export function getEvaluationDebt(
  query: EvaluationDebtQuery,
  signal?: AbortSignal,
): Promise<EvaluationDebtReport> {
  const params = new URLSearchParams({
    limit: "500",
    offset: "0",
  });
  query.statuses?.forEach((status) => params.append("status", status));
  if (query.market !== undefined) params.set("market", query.market);
  if (query.retryable !== undefined) params.set("retryable", String(query.retryable));
  return requestJson(`/evaluations/debt?${params.toString()}`, {}, { signal });
}

export function getExperimentCatalog(signal?: AbortSignal): Promise<ExperimentCatalogResponse> {
  return requestJson("/experiments/catalog", {}, { signal });
}

export function preflightExperiment(
  request: ExperimentPreflightRequest,
  csrfToken: string,
  signal?: AbortSignal,
): Promise<ExperimentPreflightResponse> {
  return requestJson(
    "/experiments/preflight",
    { method: "POST", body: JSON.stringify(request) },
    { csrfToken, signal },
  );
}

export function startExperiment(
  request: ExperimentStartRequest,
  csrfToken: string,
): Promise<ExperimentStartResponse> {
  return requestJson(
    "/experiments",
    { method: "POST", body: JSON.stringify(request) },
    { csrfToken },
  );
}

export function getExperimentSummary(
  operationId: string,
  signal?: AbortSignal,
): Promise<ExperimentSummaryResponse> {
  return requestJson(`/experiments/${encodeURIComponent(operationId)}/summary`, {}, { signal });
}

export function cancelOperation(
  operationId: string,
  csrfToken: string,
): Promise<OperationSummary> {
  return requestJson(
    `/operations/${encodeURIComponent(operationId)}/cancel`,
    { method: "POST", body: "{}" },
    { csrfToken },
  );
}
