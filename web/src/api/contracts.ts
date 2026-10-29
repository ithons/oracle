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
export type OperationKind = "forecast" | "outcome_sync" | "replay" | "experiment";
export type OperationEventKind = "operation.status" | "operation.stage";
export type OperationStageStatus = "pending" | "running" | "completed" | "failed" | "skipped";
export type RunStatus = "pending" | "running" | "completed" | "failed" | "invalidated";
export type RunView = "all" | "attention" | "resolved";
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

export interface PromotionGateResponse {
  readonly code: string;
  readonly passed: boolean;
  readonly observed: string;
  readonly required: string;
}

export interface TradingPromotionResponse {
  readonly cohorts: readonly {
    readonly cohort_hash: string;
    readonly strategy: "blind" | "price_aware";
    readonly campaign_started_at: string;
    readonly latest_snapshot: {
      readonly data_through: string;
      readonly settled_position_count?: number;
      readonly event_groups: readonly unknown[];
      readonly maximum_drawdown_bps: number;
    } | null;
    readonly latest_report: {
      readonly eligible: boolean;
      readonly gates: readonly PromotionGateResponse[];
      readonly report_hash: string;
    } | null;
    readonly certificate: {
      readonly evidence_only: true;
      readonly certificate_hash: string;
    } | null;
  }[];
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

export interface OperationSummary {
  readonly id: string;
  readonly kind: OperationKind;
  readonly status: OperationStatus;
  readonly current_stage: string | null;
  readonly run_id: string | null;
  readonly market: string | null;
  readonly created_at: string;
  readonly started_at: string | null;
  readonly completed_at: string | null;
  readonly error_type: string | null;
  readonly error_message: string | null;
  readonly acknowledged_at: string | null;
  readonly retry_of_operation_id: string | null;
}

export interface OperationListResponse {
  readonly operations: readonly OperationSummary[];
  readonly total: number;
  readonly limit: number;
  readonly offset: number;
  readonly snapshot_at: string;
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

export interface OperationAcknowledgement {
  readonly acknowledged: boolean;
  readonly acknowledged_at: string | null;
}

export interface OperationLineage {
  readonly root_operation_id: string;
  readonly retry_of_operation_id: string | null;
  readonly retried_by_operation_id: string | null;
  readonly attempt: number;
}

export interface OperationDetail extends OperationSummary {
  readonly request: JsonObject;
  readonly result: JsonObject | null;
  readonly events: readonly OperationEvent[];
  readonly acknowledgement: OperationAcknowledgement;
  readonly lineage: OperationLineage;
}

export interface OperationRetryRequest {
  readonly idempotency_key: string;
  readonly confirm_live_cost: boolean;
  readonly config_fingerprint?: string | undefined;
  readonly authorization_fingerprint?: string | undefined;
  readonly preflight_hash?: string | undefined;
}

export interface OperationRetryResponse {
  readonly operation: OperationSummary;
}

export interface ForecastStartRequest {
  readonly market: string;
  readonly config_fingerprint: string;
  readonly authorization_fingerprint: string;
  readonly preflight_hash: string;
  readonly idempotency_key: string;
  readonly confirm_live_cost: true;
}

export interface ForecastStartResponse {
  readonly operation: OperationSummary;
}

export interface OutcomeSyncRequest {
  readonly idempotency_key: string;
  readonly limit: number;
}

export interface OutcomeSyncResponse {
  readonly operation: OperationSummary;
}

export type OutcomeProvider = "kalshi";
export type OutcomeEndpointTier = "live" | "historical";
export type OutcomeFetchStatus = "fetched" | "not_found" | "http_error" | "fetch_error";
export type OutcomeDisposition =
  | "accepted"
  | "unresolved"
  | "not_found"
  | "rejected"
  | "fetch_failed";
export type OutcomeObservationIssue =
  | "not_found"
  | "http_error"
  | "fetch_error"
  | "invalid_payload"
  | "ticker_mismatch"
  | "not_finalized"
  | "invalid_result"
  | "invalid_settlement_time"
  | "settlement_after_fetch";

export interface AcceptedOutcome {
  readonly market_ticker: string;
  readonly outcome: boolean;
  readonly resolved_at: string;
  readonly accepted_at: string;
  readonly accepted_observation_id: string;
}

export interface OutcomeObservation {
  readonly id: string;
  readonly operation_id: string | null;
  readonly market_ticker: string;
  readonly payload_ticker: string | null;
  readonly provider: OutcomeProvider | null;
  readonly endpoint_tier: OutcomeEndpointTier | null;
  readonly attempted_at: string;
  readonly fetched_at: string | null;
  readonly http_status: number | null;
  readonly fetch_status: OutcomeFetchStatus | null;
  readonly provider_status: string | null;
  readonly observed_outcome: boolean | null;
  readonly provider_resolved_at: string | null;
  readonly payload_artifact_hash: string | null;
  readonly disposition: OutcomeDisposition;
  readonly issue: OutcomeObservationIssue | null;
}

export interface OutcomeMarketStatus {
  readonly market_ticker: string;
  readonly accepted: AcceptedOutcome | null;
  readonly latest_observation: OutcomeObservation | null;
  readonly observation_count: number;
}

export interface OutcomeStatusListResponse {
  readonly markets: readonly OutcomeMarketStatus[];
  readonly limit: number;
  readonly offset: number;
}

export interface OutcomeHistoryResponse {
  readonly observations: readonly OutcomeObservation[];
  readonly market_ticker: string | null;
  readonly operation_id: string | null;
  readonly limit: number;
  readonly offset: number;
}

export type ReplaySourceKind = "jsonl" | "manifest" | "directory";

export interface ReplayValidationIssue {
  readonly severity: string;
  readonly message: string;
  readonly record_index: number | null;
  readonly case_id: string | null;
}

export interface ReplayDatasetValidation {
  readonly valid: boolean;
  readonly total_records: number;
  readonly scored_records: number;
  readonly byte_count: number;
  readonly issues: readonly ReplayValidationIssue[];
}

export interface ReplayCatalogEntry {
  readonly catalog_id: string;
  readonly source_kind: ReplaySourceKind;
  readonly source_path: string;
  readonly dataset_id: string | null;
  readonly content_hash: string | null;
  readonly name: string;
  readonly description: string | null;
  readonly source: string | null;
  readonly temporal_policy: string | null;
  readonly tags: readonly string[];
  readonly validation: ReplayDatasetValidation;
  readonly dataset_byte_limit: number;
  readonly dataset_record_limit: number;
  readonly shard_byte_limit: number;
  readonly record_byte_limit: number;
  readonly manifest_byte_limit: number;
}

export interface ReplayCatalogResponse {
  readonly datasets: readonly ReplayCatalogEntry[];
}

export interface ReplayPreflightRequest {
  readonly catalog_id: string;
}

export interface ReplayPreflight {
  readonly dataset: ReplayCatalogEntry;
  readonly ready: boolean;
  readonly blockers: readonly string[];
  readonly mode: "deterministic_pipeline_replay";
  readonly execution_notice: string;
  readonly uses_live_gemini: false;
  readonly uses_firecrawl: false;
  readonly uses_network: false;
  readonly firecrawl_credit_ceiling: 0;
}

export interface ReplayPreflightResponse {
  readonly preflight: ReplayPreflight;
}

export interface ReplayStartRequest {
  readonly catalog_id: string;
  readonly content_hash: string;
  readonly idempotency_key: string;
}

export interface ReplayStartResponse {
  readonly operation: OperationSummary;
}

export interface ReplayDatasetMetadata {
  readonly dataset_id: string;
  readonly content_hash: string | null;
  readonly source_path: string;
  readonly name: string | null;
  readonly description: string | null;
  readonly source: string | null;
  readonly temporal_policy: string | null;
  readonly tags: readonly string[];
  readonly record_files: readonly string[];
}

export interface ReplayForecastEvaluation {
  readonly run_id: string;
  readonly market_ticker: string;
  readonly phase: string;
  readonly probability: number;
  readonly outcome: boolean;
  readonly brier_score: number;
  readonly log_loss: number;
  readonly calibration_bucket: number;
}

export interface ReplayAgentForecastEvaluation extends ReplayForecastEvaluation {
  readonly agent_id: string;
}

export interface ReplayRecommendation {
  readonly action: string;
  readonly executable_price: number | null;
  readonly expected_edge: number;
  readonly conservative_edge: number;
  readonly consensus_level: number;
  readonly liquidity_note: string | null;
  readonly diagnostics: JsonObject;
}

export interface ReplayCaseResult {
  readonly case_id: string;
  readonly run_id: string;
  readonly market_ticker: string;
  readonly raw_probability: number;
  readonly final_probability: number;
  readonly market_probability: number;
  readonly recommendation: ReplayRecommendation;
  readonly market_evaluation: ReplayForecastEvaluation | null;
  readonly raw_evaluation: ReplayForecastEvaluation | null;
  readonly final_evaluation: ReplayForecastEvaluation | null;
  readonly raw_brier_improvement: number | null;
  readonly final_brier_improvement: number | null;
  readonly agent_evaluations: readonly ReplayAgentForecastEvaluation[];
}

export interface ReplayAgentScore {
  readonly agent_id: string;
  readonly phase: string;
  readonly count: number;
  readonly mean_brier: number;
  readonly mean_log_loss: number;
}

export interface ReplaySummary {
  readonly mode: string;
  readonly dataset: ReplayDatasetMetadata | null;
  readonly total_cases: number;
  readonly scored_cases: number;
  readonly mean_market_brier: number | null;
  readonly mean_raw_brier: number | null;
  readonly mean_final_brier: number | null;
  readonly mean_raw_brier_improvement: number | null;
  readonly mean_final_brier_improvement: number | null;
  readonly mean_market_log_loss: number | null;
  readonly mean_raw_log_loss: number | null;
  readonly mean_final_log_loss: number | null;
  readonly agent_scores: readonly ReplayAgentScore[];
  readonly cases: readonly ReplayCaseResult[];
}

export interface ReplaySummaryResponse {
  readonly operation_id: string;
  readonly summary_artifact_hash: string;
  readonly summary: ReplaySummary;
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

export interface CalibrationBinSummary {
  readonly bin_index: number;
  readonly lower_bound: number;
  readonly upper_bound: number;
  readonly includes_upper_bound: boolean;
  readonly forecast_count: number;
  readonly unique_market_count: number;
  readonly mean_probability: number | null;
  readonly empirical_outcome_rate: number | null;
  readonly mean_brier_score: number | null;
}

export interface EvaluationExclusionCount {
  readonly reason: EvaluationExclusionReason;
  readonly count: number;
}

export interface EvaluationCohortSummary {
  readonly evaluator_version: 2;
  readonly cohort_id: string;
  readonly cohort: EvaluationCohortIdentity;
  readonly target_kind: EvaluationTargetKind;
  readonly target_id: string;
  readonly agent_id: string | null;
  readonly phase: ForecastPhase | null;
  readonly forecast_count: number;
  readonly unique_market_count: number;
  readonly excluded_count: number;
  readonly exclusion_counts: readonly EvaluationExclusionCount[];
  readonly mean_brier_score: number | null;
  readonly mean_log_loss: number | null;
  readonly calibration_bins: readonly CalibrationBinSummary[];
  readonly paired_market_baseline_count: number;
  readonly paired_market_baseline_unique_market_count: number;
  readonly mean_paired_brier_delta_vs_market: number | null;
  readonly paired_brier_delta_definition: "target_minus_market_baseline";
}

export interface EvaluationCohortListResponse {
  readonly summaries: readonly EvaluationCohortSummary[];
  readonly total: number;
  readonly limit: number;
  readonly offset: number;
  readonly bucket_count: 10;
}

export type EvaluationCoverageStatus =
  | "no_accepted_outcome"
  | "complete"
  | "complete_with_exclusions"
  | "debt"
  | "blocked";

export type EvaluationDebtReason =
  | "missing_evaluation"
  | "partial_target_coverage"
  | "missing_policy_evaluation"
  | "failed_scoring"
  | "interrupted_scoring"
  | "scoring_in_progress"
  | "invalid_source_graph";

export interface EvaluationRunCoverage {
  readonly run_id: string;
  readonly market_ticker: string;
  readonly status: EvaluationCoverageStatus;
  readonly is_debt: boolean;
  readonly reasons: readonly EvaluationDebtReason[];
  readonly retryable: boolean;
  readonly accepted_outcome_at: string | null;
  readonly eligible_at: string | null;
  readonly first_attempted_at: string | null;
  readonly last_attempted_at: string | null;
  readonly expected_target_count: number | null;
  readonly stored_target_count: number;
  readonly scored_target_count: number;
  readonly excluded_target_count: number;
  readonly missing_target_ids: readonly string[];
  readonly expected_policy_count: number | null;
  readonly stored_policy_count: number;
  readonly missing_policy_decision_ids: readonly string[];
  readonly scoring_attempt_count: number;
  readonly last_operation_id: string | null;
  readonly last_operation_status: OperationStatus | null;
  readonly blocking_error_type: string | null;
}

export interface EvaluationMarketDebt {
  readonly market_ticker: string;
  readonly completed_run_count: number;
  readonly debt_run_count: number;
  readonly retryable_debt_run_count: number;
  readonly blocked_run_count: number;
  readonly no_accepted_outcome_run_count: number;
  readonly excluded_target_count: number;
  readonly reasons: readonly EvaluationDebtReason[];
  readonly earliest_eligible_at: string | null;
  readonly first_attempted_at: string | null;
  readonly last_attempted_at: string | null;
}

export interface EvaluationDebtSummary {
  readonly completed_run_count: number;
  readonly market_count: number;
  readonly debt_run_count: number;
  readonly debt_market_count: number;
  readonly retryable_debt_run_count: number;
  readonly blocked_run_count: number;
  readonly no_accepted_outcome_run_count: number;
  readonly complete_run_count: number;
  readonly complete_with_exclusions_run_count: number;
  readonly scored_target_count: number;
  readonly excluded_target_count: number;
  readonly missing_target_count: number;
  readonly missing_policy_evaluation_count: number;
  readonly failed_scoring_run_count: number;
  readonly interrupted_scoring_run_count: number;
}

export interface EvaluationDebtReport {
  readonly observed_at: string;
  readonly summary: EvaluationDebtSummary;
  readonly markets: readonly EvaluationMarketDebt[];
  readonly runs: readonly EvaluationRunCoverage[];
  readonly total_run_count: number;
  readonly filtered_run_count: number;
  readonly limit: number;
  readonly offset: number;
}

export interface ExperimentCatalogEntry {
  readonly catalog_id: string;
  readonly source_path: string;
  readonly experiment_id: string | null;
  readonly config_fingerprint: string | null;
  readonly basket_size: number;
  readonly tickers: readonly string[];
  readonly min_valid_markets: number | null;
  readonly valid: boolean;
  readonly validation_issues: readonly string[];
}

export interface ExperimentCatalogResponse {
  readonly experiments: readonly ExperimentCatalogEntry[];
}

export interface ExperimentMarketSpec {
  readonly ticker: string;
  readonly label: string | null;
  readonly domain: string | null;
  readonly series_ticker: string | null;
}

export interface ExperimentMarketAvailability {
  readonly ticker: string;
  readonly available: boolean;
  readonly blocker: string | null;
  readonly contract_fingerprint: string | null;
}

/** The model new paid work must use. */
export type GeminiModel = "gemini-3.8-flash";
/** Every model ever authorized, so historical records stay readable. */
export type HistoricalGeminiModel = "gemini-3.6-flash" | GeminiModel;

export interface ExperimentPreflight {
  readonly experiment: ExperimentCatalogEntry;
  readonly markets: readonly ExperimentMarketSpec[];
  readonly availability_checked: boolean;
  readonly market_availability: readonly ExperimentMarketAvailability[];
  readonly verified_market_count: number;
  readonly ready: boolean;
  readonly blockers: readonly string[];
  readonly authorization_fingerprint: string | null;
  readonly runtime_config_fingerprint: string;
  readonly provider: "vertex";
  readonly model: HistoricalGeminiModel;
  readonly thinking_level: "high";
  readonly agent_count: number;
  readonly agent_roster_fingerprint: string;
  readonly gemini_calls_per_market: number;
  readonly gemini_call_ceiling: number;
  readonly gemini_provider_request_ceiling: number;
  readonly firecrawl_search_request_ceiling: number;
  readonly firecrawl_scrape_request_ceiling: number;
  readonly firecrawl_credit_ceiling: number;
  readonly confirmation_text: string;
}

export interface ExperimentPreflightRequest {
  readonly catalog_id: string;
}

export interface ExperimentPreflightResponse {
  readonly preflight: ExperimentPreflight;
  readonly preflight_hash: string;
}

export interface ExperimentStartRequest {
  readonly catalog_id: string;
  readonly config_fingerprint: string;
  readonly authorization_fingerprint: string;
  readonly preflight_hash: string;
  readonly idempotency_key: string;
  readonly confirm_live_cost: true;
}

export interface ExperimentStartResponse {
  readonly operation: OperationSummary;
}

export interface ExperimentObservedUsage {
  readonly complete: boolean;
  readonly gemini_calls: number;
  readonly gemini_provider_requests: number;
  readonly firecrawl_search_requests: number;
  readonly firecrawl_scrape_requests: number;
  readonly firecrawl_reported_or_estimated_credits: number;
}

export type RecommendationAction = "BUY YES" | "BUY NO" | "NO EDGE";
export type RecommendationSide = "YES" | "NO";
export type ExperimentRejectionReason =
  | "DATA_QUALITY_BLOCKED"
  | "NO_BELIEF_EDGE"
  | "UNCERTAINTY_BLOCKED"
  | "SPREAD_FEE_BLOCKED"
  | "MISSING_EXECUTABLE_PRICE"
  | "MARKET_PULL_COLLAPSED_EDGE"
  | "MARKET_NOT_ACTIVE"
  | "STALE_QUOTE"
  | "INSUFFICIENT_QUANTITY";
export type ShadowPolicyId =
  | "current_conservative"
  | "point_edge_only"
  | "half_interval"
  | "raw_blind_only";

export interface ExperimentShadowPolicyResult {
  readonly policy_id: ShadowPolicyId;
  readonly action: RecommendationAction;
  readonly side: RecommendationSide | null;
  readonly executable_price: number | null;
  readonly expected_edge: number | null;
  readonly conservative_edge: number | null;
  readonly primary_rejection_reason: ExperimentRejectionReason | null;
  readonly available: boolean;
  readonly note: string | null;
}

export interface ExperimentTradeCandidate {
  readonly action: RecommendationAction;
  readonly side: RecommendationSide;
  readonly executable_price: number;
  readonly probability: number;
  readonly conservative_probability: number;
  readonly point_edge: number;
  readonly conservative_edge: number;
  readonly conservative_shortfall: number;
  readonly uncertainty_gap: number;
  readonly break_even_probability: number;
  readonly actionable_probability: number;
  readonly uncertainty_rejected_counterfactual: boolean;
  readonly note: string;
}

export interface ExperimentRecord {
  readonly experiment_id: string;
  readonly requested_ticker: string;
  readonly market_ticker: string;
  readonly run_id: string;
  readonly label: string | null;
  readonly domain: string | null;
  readonly created_at: string;
  readonly raw_probability: number;
  readonly final_probability: number;
  readonly market_probability: number | null;
  readonly production_action: RecommendationAction;
  readonly primary_rejection_reason: ExperimentRejectionReason | null;
  readonly shadow_policies: readonly ExperimentShadowPolicyResult[];
  readonly trade_candidate: ExperimentTradeCandidate | null;
}

export interface ExperimentFailure {
  readonly requested_ticker: string;
  readonly resolved_ticker: string | null;
  readonly error_type: string;
  readonly message: string;
}

export interface ExperimentAggregateSummary {
  readonly experiment_id: string;
  readonly output_path: string | null;
  readonly valid_records: number;
  readonly failures: readonly ExperimentFailure[];
  readonly rejection_reason_counts: Readonly<Record<string, number>>;
  readonly production_action_counts: Readonly<Record<string, number>>;
  readonly shadow_action_counts: Readonly<Record<string, Readonly<Record<string, number>>>>;
  readonly trade_candidate_count: number;
  readonly trade_candidate_action_counts: Readonly<Record<string, number>>;
  readonly cohort_complete: boolean;
}

export interface ExperimentSummaryArtifact {
  readonly schema_version: "oracle.edge_audit.summary.v1";
  readonly catalog_id: string;
  readonly config_fingerprint: string;
  readonly model: HistoricalGeminiModel;
  readonly thinking_level: "high";
  readonly authorized_preflight: ExperimentPreflight;
  readonly basket: readonly ExperimentMarketSpec[];
  readonly records: readonly ExperimentRecord[];
  readonly failures: readonly ExperimentFailure[];
  readonly summary: ExperimentAggregateSummary;
  readonly observed_usage: ExperimentObservedUsage;
}

export interface ExperimentSummaryResponse {
  readonly operation_id: string;
  readonly summary_artifact_hash: string;
  readonly summary: ExperimentSummaryArtifact;
}

export interface ForecastPreflightRequest {
  readonly market: string;
}

export interface ForecastSiblingMarket {
  readonly ticker: string;
  readonly title: string;
  readonly close_time: string | null;
}

export interface ForecastPreflightResponse {
  readonly requested_market: string;
  readonly market_ticker: string;
  readonly event_ticker: string | null;
  readonly title: string;
  readonly proposition: string;
  readonly resolution_criteria: string;
  readonly settlement_sources: readonly string[];
  readonly close_time: string | null;
  readonly expected_expiration_time: string | null;
  readonly category: string | null;
  readonly domain_tags: readonly string[];
  readonly sibling_markets: readonly ForecastSiblingMarket[];
  readonly ambiguity_notes: readonly string[];
  readonly execution_mode: "live";
  readonly config_fingerprint: string | null;
  readonly authorization_fingerprint: string | null;
  readonly provider: string;
  readonly model: GeminiModel;
  readonly thinking_level: "high";
  readonly agent_count: number;
  readonly agent_roster_fingerprint: string | null;
  readonly max_retries: number;
  readonly gemini_call_ceiling: number;
  readonly gemini_provider_request_ceiling: number;
  readonly ready: boolean;
  readonly blockers: readonly string[];
  readonly firecrawl_search_request_ceiling: number;
  readonly firecrawl_scrape_request_ceiling: number;
  readonly firecrawl_credit_ceiling: number;
  readonly uses_live_gemini: boolean;
  readonly uses_firecrawl: boolean;
  readonly uses_network: boolean;
  readonly confirmation_text: string;
  readonly preflight_hash: string;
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

export interface RunListResponse {
  readonly runs: readonly RunSummary[];
  readonly total: number;
  readonly limit: number;
  readonly offset: number;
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
