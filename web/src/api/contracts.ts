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

export interface ReadinessResponse {
  readonly status: ReadinessStatus;
  readonly version: string;
  readonly checked_at: string;
  readonly checks: readonly ReadinessCheck[];
  readonly csrf_token: string;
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
}

export interface OperationRetryResponse {
  readonly operation: OperationSummary;
}

export interface ForecastStartRequest {
  readonly market: string;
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

export interface ForecastPreflightRequest {
  readonly market: string;
}

export interface ForecastPreflightResponse {
  readonly requested_market: string;
  readonly market_ticker: string;
  readonly title: string;
  readonly proposition: string;
  readonly resolution_criteria: string;
  readonly settlement_sources: readonly string[];
  readonly close_time: string | null;
  readonly expected_expiration_time: string | null;
  readonly ambiguity_notes: readonly string[];
  readonly execution_mode: "live";
  readonly model: "gemini-3.6-flash";
  readonly thinking_level: "high";
  readonly ready: boolean;
  readonly blockers: readonly string[];
  readonly firecrawl_search_request_ceiling: number;
  readonly firecrawl_scrape_request_ceiling: number;
  readonly firecrawl_credit_ceiling: number;
  readonly confirmation_text: string;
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

export interface Evaluation {
  readonly phase: string;
  readonly brier_score: number;
  readonly log_loss: number;
  readonly calibration_bucket: number;
  readonly payload: Readonly<Record<string, unknown>>;
}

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
  readonly evaluations: readonly Evaluation[];
  readonly counts: RunCounts;
}
