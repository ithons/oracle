export type ReadinessStatus = "ready" | "degraded" | "blocked";
export type CheckStatus = "ready" | "warning" | "blocked";
export type OperationStatus =
  | "queued"
  | "running"
  | "cancel_requested"
  | "succeeded"
  | "failed"
  | "cancelled"
  | "interrupted";
export type OperationEventKind = "operation.status" | "operation.stage";
export type OperationStageStatus = "pending" | "running" | "completed" | "failed" | "skipped";
export type RunStatus = "pending" | "running" | "completed" | "failed" | "invalidated";
export type JsonValue =
  | string
  | number
  | boolean
  | null
  | readonly JsonValue[]
  | { readonly [key: string]: JsonValue };
export type JsonObject = Readonly<Record<string, JsonValue>>;

export interface ReadinessCheck {
  readonly id: string;
  readonly label: string;
  readonly status: CheckStatus;
  readonly detail: string;
  readonly action: string | null;
}

export type ConfigOrigin = "workspace" | "packaged" | "explicit";

export interface SystemPath {
  readonly id: string;
  readonly label: string;
  readonly path: string;
  readonly origin: ConfigOrigin;
}

export interface SystemContext {
  readonly workspace: string;
  readonly state_paths: readonly SystemPath[];
  readonly config_sources: readonly SystemPath[];
}

export interface ReadinessResponse {
  readonly status: ReadinessStatus;
  readonly version: string;
  readonly checked_at: string;
  readonly checks: readonly ReadinessCheck[];
  readonly csrf_token: string;
  readonly runtime: SystemContext | null;
  readonly trading?: TradingStatusResponse | null;
}

export type TradingMode = "DISABLED" | "PAPER" | "DEMO" | "LIVE";

export interface TradingStatusResponse {
  readonly version: number;
  readonly forecast_mode: string;
  readonly trading_mode: TradingMode;
  readonly account_environment: string;
  readonly campaign_id: string | null;
  readonly campaign_active: boolean;
  readonly strategy: string | null;
  readonly feed_observed_at: string | null;
  readonly feed_age_seconds: string | null;
  readonly feed_stale: boolean;
  readonly cash: string | null;
  readonly reserved_cash: string;
  readonly open_exposure: string;
  readonly equity: string | null;
  readonly drawdown_bps: string | null;
  readonly risk_halted: boolean;
  readonly halted_strategies: readonly string[];
  readonly emergency_stopped: boolean;
  readonly open_alerts: number;
  readonly units: {
    readonly money: "microdollar";
    readonly money_scale: 1000000;
    readonly price: "0.0001 USD";
    readonly quantity: "0.01 contract";
  };
}

export interface EmergencyStopRequest {
  readonly expected_version: number;
  readonly idempotency_key: string;
}

export interface UniverseDecisionResponse {
  readonly id: string;
  readonly ticker: string;
  readonly event_ticker: string;
  readonly category: string;
  readonly close_time: string;
  readonly included: boolean;
  readonly reason_code: string;
  readonly reason_detail: string | null;
  readonly score: string | null;
  readonly decided_at: string;
  readonly contract_hash: string;
}

export interface UniverseSampleResponse {
  readonly ticker: string;
  readonly event_ticker: string | null;
  readonly category: string | null;
  readonly included: boolean;
  readonly scheduled: boolean;
  readonly reason_code: string;
  readonly reason_detail: string | null;
  readonly score: string | null;
  readonly horizon_time: string | null;
}

export interface UniverseFunnelResponse {
  readonly observed: number;
  readonly eligible: number;
  readonly scheduled: number;
  readonly already_scheduled: number;
  readonly budget_exhausted: boolean;
  readonly market_reasons: Readonly<Record<string, number>>;
  readonly event_counts: Readonly<Record<string, number>>;
  readonly sample: readonly UniverseSampleResponse[];
}

export interface UniverseResponse {
  readonly scan_id: string | null;
  readonly status: string | null;
  readonly started_at: string | null;
  readonly completed_at: string | null;
  readonly page_count: number;
  readonly included_count: number;
  readonly excluded_count: number;
  readonly decisions: readonly UniverseDecisionResponse[];
  readonly funnel: UniverseFunnelResponse | null;
}

export interface PositionResponse {
  readonly id: string;
  readonly portfolio_id: string;
  readonly mandate_id: string;
  readonly strategy: string;
  readonly ticker: string;
  readonly event_ticker: string;
  readonly category: string;
  readonly side: string;
  readonly quantity: string;
  readonly cost: string;
  readonly fees: string;
  readonly market_value: string | null;
  readonly unrealized_pnl: string | null;
  readonly executable_exit_price: string | null;
  readonly valued_at: string | null;
  readonly version: number;
  readonly mark_source: "executable" | "last_executable" | "cost";
}

export interface PortfolioResponse {
  readonly positions: readonly PositionResponse[];
  readonly units: TradingStatusResponse["units"];
}

export interface FillResponse {
  readonly id: string;
  readonly quantity: string;
  readonly price: string;
  readonly principal: string;
  readonly fee: string;
  readonly filled_at: string;
}

export interface OrderResponse {
  readonly id: string;
  readonly client_order_id: string;
  readonly mandate_id: string;
  readonly strategy: string;
  readonly ticker: string;
  readonly side: string;
  readonly quantity: string;
  readonly limit_price: string;
  readonly broker: string;
  readonly created_at: string;
  readonly latest_state: string;
  readonly latest_state_at: string;
  readonly fills: readonly FillResponse[];
}

export interface OrderListResponse {
  readonly orders: readonly OrderResponse[];
  readonly units: TradingStatusResponse["units"];
}

export interface StrategyPerformanceResponse {
  readonly mandate_id: string;
  readonly strategy: string;
  readonly starting_bankroll: string;
  readonly cash: string;
  readonly reserved_cash: string;
  readonly open_exposure: string;
  readonly equity: string;
  readonly gross_realized_pnl: string;
  readonly realized_pnl: string;
  readonly unrealized_pnl: string;
  readonly fees: string;
  readonly provider_cost_finalized: string;
  readonly provider_cost_credit: string;
  readonly provider_cost_net: string;
  readonly provider_cost_outstanding: string;
  readonly provider_cost_status: "finalized" | "provisional";
  readonly provider_cost_overrun: string;
  readonly provider_overrun_jobs: number;
  readonly trading_pnl: string;
  readonly all_in_pnl: string;
  readonly conservative_all_in_pnl: string;
  readonly trading_roi: string;
  readonly all_in_roi: string;
  readonly conservative_all_in_roi: string;
  /** Provider cost is one bill for the mandate; all-in fields charge all of it to each strategy. */
  readonly provider_cost_shared: true;
  /** False for the favorite baseline, which reads only the book and adds no provider cost. */
  readonly uses_llm: boolean;
  readonly own_cost_all_in_pnl: string;
  readonly own_cost_all_in_roi: string;
  readonly valuation_complete: boolean;
  readonly reconciliation_status: "complete" | "partial";
  readonly terminal: boolean;
  readonly open_positions: number;
  readonly settled_positions: number;
  readonly drawdown_bps: number;
  readonly peak_equity: string | null;
  readonly equity_marked_at: string | null;
  readonly fallback_marked_positions: number;
  readonly risk_halted: boolean;
  readonly risk_halted_at: string | null;
  readonly by_research_quality: readonly ResearchQualityPerformanceResponse[];
  readonly risk_violations: readonly RiskViolationCountResponse[];
  /** Present only for the mentions maker portfolio. */
  readonly maker?: MakerPerformanceResponse | null;
}

/** Paper maker fills are an upper bound: only prints strictly through a quote fill it. */
export interface MakerPerformanceResponse {
  readonly fill_model: string;
  readonly posted_orders: number;
  readonly rejected_posts: number;
  readonly resting_orders: number;
  readonly cancelled_orders: number;
  readonly orders_with_fills: number;
  readonly fills: number;
  readonly filled_events: number;
  readonly posted_contracts: string;
  readonly filled_contracts: string;
  readonly order_fill_rate_bps: number | null;
  readonly contract_fill_rate_bps: number | null;
  readonly maker_fees: string;
  readonly average_fill_yes_price: string | null;
  readonly settled_contracts: string;
  readonly settled_events: number;
  readonly fill_conditional_yes_rate: string | null;
  readonly settled_average_fill_yes_price: string | null;
  readonly kill_rule_armed: boolean;
  readonly kill_rule_tripped: boolean;
}

export interface ResearchQualityPerformanceResponse {
  readonly research_quality: string;
  readonly open_positions: number;
  readonly settled_positions: number;
  readonly realized_pnl: string;
  readonly unrealized_pnl: string;
  readonly fees: string;
}

export interface RiskViolationCountResponse {
  readonly code: string;
  readonly label: string;
  readonly count: number;
}

export interface TradingPerformanceResponse {
  readonly campaign_id: string | null;
  readonly campaign_active: boolean;
  readonly mandate_expires_at: string | null;
  readonly mandate_ended_at: string | null;
  readonly generated_at: string;
  readonly strategies: readonly StrategyPerformanceResponse[];
  readonly units: TradingStatusResponse["units"];
}

export interface TradingAlertResponse {
  readonly id: string;
  readonly code: string;
  readonly severity: string;
  readonly status: string;
  readonly created_at: string;
  readonly detail: string;
  readonly related_type: string | null;
  readonly related_id: string | null;
  readonly version: number;
}

export interface MandatePinResponse {
  readonly status: "unchecked" | "match" | "mismatch" | "error";
  readonly blocking: boolean;
  readonly checked_at: string | null;
  readonly detail: string | null;
}

export interface EquityMarkResponse {
  readonly strategy: string;
  readonly marked_at: string;
  readonly equity: string;
  readonly peak_equity: string;
  readonly drawdown_bps: number;
  readonly fallback_marked_positions: number;
  /** Live values, as the other surfaces show; the stored mark above can be old. */
  readonly current_equity: string;
  readonly current_peak_equity: string;
  readonly current_drawdown_bps: number;
}

export interface TradingSystemResponse {
  readonly runtime_version: number;
  readonly runtime_updated_at: string;
  readonly campaign_id: string | null;
  readonly mandate_hash: string | null;
  readonly mandate_starts_at: string | null;
  readonly mandate_expires_at: string | null;
  readonly mandate_active: boolean;
  readonly mandate_ended_at: string | null;
  readonly mandate_pin: MandatePinResponse | null;
  readonly supervisor_last_tick_at: string | null;
  readonly equity_marks: readonly EquityMarkResponse[];
  readonly latest_scan_at: string | null;
  readonly latest_contract_at: string | null;
  readonly latest_valuation_at: string | null;
  readonly forecast_jobs: Readonly<Record<string, number>>;
  readonly reconciliations: readonly {
    readonly broker: string;
    readonly status: string;
    readonly started_at: string;
    readonly completed_at: string | null;
    readonly checked_through: string | null;
  }[];
  readonly alerts: readonly TradingAlertResponse[];
}

export type ProviderName = "vertex" | "firecrawl";
export type ProviderOperation = "generate_content" | "search" | "scrape";
export type ProviderTerminalStatus = "succeeded" | "error" | "cancelled" | "crashed";
export type ProviderUsageStatus = "exact" | "estimated" | "incomplete";
export type ProviderBreachStatus = "none" | "possible" | "confirmed";

export interface ProviderUsageCounts {
  readonly exact: number;
  readonly estimated: number;
  readonly incomplete: number;
}

export interface ProviderBreachCounts {
  readonly possible: number;
  readonly confirmed: number;
}

export interface ProviderRequestRange {
  readonly minimum: number;
  readonly maximum: number | null;
}

export interface FirecrawlUsageSummary {
  readonly reported_credits: number;
  readonly estimated_credits: number;
  readonly unresolved_credits_min: number;
  readonly unresolved_credits_max: number | null;
}

export interface ProviderSummaryResponse {
  readonly generated_at: string;
  readonly total_attempts: number;
  readonly open_attempts: number;
  readonly terminal_attempts: number;
  readonly usage: ProviderUsageCounts;
  readonly breaches: ProviderBreachCounts;
  readonly requests: ProviderRequestRange;
  readonly gemini_total_tokens: number;
  readonly firecrawl: FirecrawlUsageSummary;
}

export interface ProviderAttemptSummary {
  readonly id: string;
  readonly operation_id: string;
  readonly run_id: string;
  readonly provider: ProviderName;
  readonly model: string | null;
  readonly served_model: string | null;
  readonly provider_operation: ProviderOperation;
  readonly started_at: string;
  readonly terminal_status: ProviderTerminalStatus | null;
  readonly finished_at: string | null;
  readonly usage_status: ProviderUsageStatus | null;
  readonly breach_status: ProviderBreachStatus;
  readonly request_count_min: number;
  readonly request_count_max: number | null;
  readonly gemini_total_tokens: number | null;
  readonly firecrawl_reported_credits: number | null;
  readonly firecrawl_estimated_credits: number | null;
  readonly firecrawl_unresolved_credits_min: number | null;
  readonly firecrawl_unresolved_credits_max: number | null;
  readonly terminal_error_code: string | null;
}

export interface ProviderAttemptsResponse {
  readonly attempts: readonly ProviderAttemptSummary[];
  readonly total: number;
  readonly limit: number;
  readonly offset: number;
  readonly snapshot_at: string;
}

export type CustodyFindingSeverity = "error" | "warning";

export interface CustodyDatabaseSummary {
  readonly schema_version: number | null;
  readonly byte_count: number;
  readonly table_count: number;
  readonly row_count: number;
}

export interface CustodyBlobSummary {
  readonly artifact_records: number;
  readonly referenced: number;
  readonly verified: number;
  readonly physical: number;
}

export interface CustodyFinding {
  readonly code: string;
  readonly severity: CustodyFindingSeverity;
  readonly subject: string;
  readonly detail: string;
}

export interface CustodyResponse {
  readonly audited_at: string;
  readonly database: CustodyDatabaseSummary;
  readonly blobs: CustodyBlobSummary;
  readonly integrity_checks: readonly string[];
  readonly ok: boolean;
  readonly error_count: number;
  readonly warning_count: number;
  readonly findings: readonly CustodyFinding[];
}

export interface BackupSummary {
  readonly name: string;
  readonly created_at: string;
  readonly archive_byte_count: number;
  readonly database_sha256: string;
  readonly database_byte_count: number;
  readonly artifact_count: number;
  readonly verified_at: string;
  readonly audit_ok: boolean;
}

export interface BackupsResponse {
  readonly backups: readonly BackupSummary[];
  readonly total: number;
}

export interface BackupCreateResponse {
  readonly backup: BackupSummary;
}

export interface OperationEvent {
  readonly sequence: number;
  readonly operation_id: string;
  readonly kind: OperationEventKind;
  readonly status: OperationStatus | null;
  readonly stage: string | null;
  readonly stage_status: OperationStageStatus | null;
  readonly payload: JsonObject;
  readonly message: string | null;
  readonly created_at: string;
}

export type EvaluationTargetKind =
  | "agent"
  | "blind_aggregate"
  | "final_price_exposed_aggregate"
  | "market_baseline";

export type ForecastPhase =
  | "blind"
  | "blind_revision"
  | "market_reveal"
  | "market_aware"
  | "final";

export type EvaluationExclusionReason =
  | "upstream_excluded"
  | "missing_probability"
  | "invalid_probability"
  | "missing_target_timestamp"
  | "invalid_target_timestamp"
  | "missing_outcome"
  | "missing_outcome_observation_id"
  | "outcome_market_mismatch"
  | "invalid_outcome_timestamp"
  | "target_not_before_resolution";

export interface EvaluationCohortIdentity {
  readonly manifest_hash: string;
  readonly config_hash: string;
  readonly actual_model_fingerprint: string;
  readonly research_quality_status: "PASS" | "DEGRADED" | "FAIL";
  readonly research_quality_version: number;
  readonly execution_mode: "unspecified" | "live" | "smoke" | "replay" | "experiment";
  readonly domain: string | null;
}

export interface RunSummary {
  readonly id: string;
  readonly requested_market: string;
  readonly market_ticker: string | null;
  readonly title: string;
  readonly status: RunStatus;
  readonly error_type: string | null;
  readonly created_at: string;
  readonly completed_at: string | null;
  readonly config_hash: string;
  readonly raw_blind_probability: number | null;
  readonly final_probability: number | null;
  readonly recommendation: string | null;
  readonly recommendation_rejection_reason: string | null;
  readonly research_failure_count: number;
  readonly research_degraded_count: number;
  readonly research_incomplete_count: number;
  readonly research_task_count: number;
  readonly evidence_claim_count: number;
  readonly tool_call_count: number;
  readonly tool_failure_count: number;
  readonly outcome_available: boolean;
  readonly outcome: boolean | null;
  readonly evaluation_available: boolean;
  readonly evaluation_count: number;
}

export interface MarketRunsResponse {
  readonly market_ticker: string;
  readonly runs: readonly RunSummary[];
  readonly total: number;
  readonly limit: number;
  readonly offset: number;
}

export interface MarketDetail {
  readonly ticker: string;
  readonly event_ticker: string | null;
  readonly title: string;
  readonly rules: string | null;
  readonly settlement_sources: readonly string[];
  readonly category: string | null;
  readonly close_time: string | null;
  readonly expected_expiration_time: string | null;
}

export interface Aggregation {
  readonly phase: string;
  readonly method: string;
  readonly probability: number;
  readonly interval_lower: number;
  readonly interval_upper: number;
  readonly weights: Readonly<Record<string, number>>;
  readonly diagnostics: Readonly<Record<string, unknown>>;
}

export interface MarketReveal {
  readonly purpose: string;
  readonly revealed_at: string;
  readonly yes_bid: number | null;
  readonly yes_ask: number | null;
  readonly no_bid: number | null;
  readonly no_ask: number | null;
  readonly depth: number | null;
  readonly spread: number | null;
}

export interface Recommendation {
  readonly action: string;
  readonly executable_price: number | null;
  readonly expected_edge: number;
  readonly conservative_edge: number;
  readonly diagnostics: Readonly<Record<string, unknown>>;
}

export interface RunStage {
  readonly name: string;
  readonly status: string;
  readonly retry_count: number;
  readonly started_at: string | null;
  readonly completed_at: string | null;
  readonly duration_ms: number | null;
  readonly error_type: string | null;
  readonly error_message: string | null;
}

export interface EvidenceClaim {
  readonly id: string;
  readonly text: string;
  readonly stance: string;
  readonly confidence: number;
  readonly credibility: number;
  readonly recency: number;
  readonly importance: number;
  readonly publisher: string | null;
  readonly title: string | null;
  readonly canonical_uri: string | null;
  readonly published_at: string | null;
}

export interface ResearchTaskCoverage {
  readonly task_id: string;
  readonly status: string;
  readonly attempted_tool_ids: readonly string[];
  readonly successful_tool_ids: readonly string[];
  readonly document_count: number;
  readonly errors: readonly string[];
  readonly bootstrap_used: boolean;
}

export interface ResearchTask {
  readonly id: string;
  readonly question: string;
  readonly tool_policy: Readonly<Record<string, unknown>>;
  readonly status: string;
  readonly coverage: ResearchTaskCoverage | null;
  readonly result_artifact_hash: string | null;
}

export interface Forecast {
  readonly id: string;
  readonly agent_run_id: string;
  readonly phase: string;
  readonly probability: number;
  readonly interval_lower: number;
  readonly interval_upper: number;
  readonly confidence: number;
}

export interface ToolCall {
  readonly id: string;
  readonly tool_id: string;
  readonly phase: string;
  readonly input_hash: string;
  readonly output_hash: string | null;
  readonly latency_ms: number | null;
  readonly error: string | null;
}

export interface LlmCall {
  readonly sequence: number;
  readonly prompt_name: string;
  readonly prompt_version: string;
  readonly provider: string;
  readonly model: string;
  readonly latency_ms: number;
  readonly input_tokens: number | null;
  readonly output_tokens: number | null;
  readonly retry_count: number;
  readonly status: string;
  readonly error_type: string | null;
}

export interface RunCounts {
  readonly research_tasks: number;
  readonly research_failures: number;
  readonly research_degraded: number;
  readonly research_incomplete: number;
  readonly forecasts: number;
  readonly evidence_claims: number;
  readonly tool_calls: number;
  readonly tool_failures: number;
  readonly llm_calls: number;
  readonly llm_failures: number;
  readonly policy_decisions: number;
  readonly evaluations: number;
}

export interface Outcome {
  readonly market_ticker: string;
  readonly outcome: boolean;
  readonly resolved_at: string;
  readonly settlement_payload: Readonly<Record<string, unknown>>;
}

export interface EvaluationSubjectV2 {
  readonly evaluator_version: 2;
  readonly evaluation_id: string;
  readonly run_id: string;
  readonly market_ticker: string;
  readonly target_kind: EvaluationTargetKind;
  readonly target_id: string;
  readonly agent_id: string | null;
  readonly phase: ForecastPhase | null;
  readonly outcome_observation_id: string | null;
  readonly evaluated_at: string;
  readonly cohort: EvaluationCohortIdentity;
}

export interface ScoredEvaluationV2 extends EvaluationSubjectV2 {
  readonly status: "scored";
  readonly probability: number;
  readonly outcome: boolean;
  readonly target_timestamp: string;
  readonly resolved_at: string;
  readonly brier_score: number;
  readonly log_loss: number;
  readonly calibration_bucket: number;
}

export interface ExcludedEvaluationV2 extends EvaluationSubjectV2 {
  readonly status: "excluded";
  readonly probability: number | null;
  readonly outcome: boolean | null;
  readonly target_timestamp: string | null;
  readonly resolved_at: string | null;
  readonly reason: EvaluationExclusionReason;
  readonly detail: string;
}

export type EvaluationRecordV2 = ScoredEvaluationV2 | ExcludedEvaluationV2;

export interface ConfigSnapshot {
  readonly hash: string;
  readonly created_at: string;
  readonly payload: Readonly<Record<string, unknown>>;
}

export interface RunDetail {
  readonly id: string;
  readonly requested_market: string;
  readonly market_ticker: string | null;
  readonly status: RunStatus;
  readonly error_type: string | null;
  readonly error_message: string | null;
  readonly config_hash: string;
  readonly config_snapshot: ConfigSnapshot | null;
  readonly created_at: string;
  readonly completed_at: string | null;
  readonly market: MarketDetail | null;
  readonly stages: readonly RunStage[];
  readonly aggregations: readonly Aggregation[];
  readonly recommendation: Recommendation | null;
  readonly market_reveals: readonly MarketReveal[];
  readonly forecasts: readonly Forecast[];
  readonly evidence_claims: readonly EvidenceClaim[];
  readonly research_tasks: readonly ResearchTask[];
  readonly tool_calls: readonly ToolCall[];
  readonly llm_calls: readonly LlmCall[];
  readonly policy_decisions: readonly Readonly<Record<string, unknown>>[];
  readonly outcome: Outcome | null;
  readonly evaluations: readonly EvaluationRecordV2[];
  readonly counts: RunCounts;
}
