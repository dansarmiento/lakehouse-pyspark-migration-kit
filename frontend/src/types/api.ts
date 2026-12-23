export type CareSetting = "INPATIENT" | "OUTPATIENT" | "ED";

export type BenchmarkScenarioId =
  | "S1_JOIN_SKEW"
  | "S2_DIMENSION_BROADCAST"
  | "S3_DELTA_LIQUID_MERGE"
  | "S4_WINDOW_ANALYTICS";

export type BenchmarkVariant =
  | "baseline"
  | "salted"
  | "aqe_skew"
  | "broadcast"
  | "static_partition"
  | "liquid_merge"
  | "optimized_window";

export type AuditRecordType =
  | "PARITY_RUN"
  | "BENCHMARK_SNAPSHOT"
  | "USER_FILTER_PRESET";

export type MedallionLayer = "BRONZE" | "SILVER" | "GOLD";

export interface HealthResponse {
  status: "ok" | "degraded";
  env: "local" | "databricks";
  lakebase_auth_mode: "password_local" | "oauth_token_pool";
  lakebase_healthy: boolean;
  static_ui_built: boolean;
  parity_workloads_verified: number;
  correlation_id: string;
}

export interface OboPrincipalContext {
  user_email: string;
  user_id: string;
  auth_mode: "DATABRICKS_OBO" | "LOCAL_DEV_MOCK";
  allowed_clinic_ids: string[];
  allowed_payer_ids: string[];
  has_forwarded_access_token: boolean;
  fail_closed_enforced: boolean;
  correlation_id: string;
}

export interface LocalPersonaSummary {
  persona_key: string;
  display_name: string;
  role_label: string;
  description: string;
  user_email: string;
  allowed_clinic_count: number;
  allowed_payer_count: number;
}

export interface PrincipalResponse {
  principal: OboPrincipalContext;
  persona_switching_enabled: boolean;
  active_persona_key: string | null;
  available_personas: LocalPersonaSummary[];
}

export interface ParityVerificationReport {
  workload_id: string;
  reference_engine: "duckdb";
  candidate_engine: "pyspark_delta";
  reference_row_count: number;
  candidate_row_count: number;
  row_count_delta: number;
  max_monetary_abs_delta: string;
  total_billed_delta: string;
  total_paid_delta: string;
  total_co45_delta: string;
  deterministic_content_sha256_match: boolean;
  schema_precision_verified: boolean;
  passed: boolean;
}

export interface LakeflowExpectation {
  name: string;
  sql_predicate: string;
  on_violation: "WARN" | "DROP" | "FAIL";
  description: string;
}

export interface LakeflowTableSpec {
  table_name: string;
  layer: MedallionLayer;
  kind: "STREAMING_TABLE" | "MATERIALIZED_VIEW" | "VIEW";
  description: string;
  source_tables: string[];
  workload_id: string | null;
  transform_callable_name: string | null;
  cluster_by: string[];
  primary_keys: string[];
  expectations: LakeflowExpectation[];
  table_properties: Record<string, string>;
}

export interface LakeflowPipelineSpec {
  pipeline_name: string;
  target_catalog: string;
  target_schema: string;
  spark_conf: Record<string, string>;
  unity_catalog_clustering_policy: string;
  tables: LakeflowTableSpec[];
}

export interface ParityOverviewResponse {
  data_profile: "ci_mini" | "benchmark_1m";
  all_passed: boolean;
  workloads: ParityVerificationReport[];
  lakeflow_pipeline: LakeflowPipelineSpec;
}

export interface OmopRollupRow {
  ancestor_concept_id: number;
  ancestor_concept_name: string;
  matched_descendant_concepts: number;
  distinct_patient_count: number | null;
  suppressed: boolean;
  encounter_count: number;
  total_paid_amount: string;
}

export interface OmopCohortQueryResponse {
  principal_email: string;
  auth_mode: "DATABRICKS_OBO" | "LOCAL_DEV_MOCK";
  vocabulary_version: string;
  min_cell_size: number;
  care_setting_filter: CareSetting | null;
  applied_clinic_ids: string[];
  applied_payer_ids: string[];
  suppressed_cohort_count: number;
  total_encounter_count: number;
  total_paid_amount: string;
  rows: OmopRollupRow[];
}

export interface RcmCloseRow {
  as_of_close_month: string;
  service_month: string;
  clinic_id: string;
  payer_id: string;
  claim_line_count: number;
  total_billed_amount: string;
  total_allowed_amount: string;
  total_paid_amount: string;
  total_contractual_adj_amount: string;
  total_co45_underpayment_amount: string;
}

export interface RcmCloseQueryResponse {
  principal_email: string;
  auth_mode: "DATABRICKS_OBO" | "LOCAL_DEV_MOCK";
  as_of_close_month: string;
  available_close_months: string[];
  available_clinics: string[];
  available_payers: string[];
  applied_clinic_ids: string[];
  applied_payer_ids: string[];
  row_count: number;
  total_claim_lines: number;
  total_billed_amount: string;
  total_allowed_amount: string;
  total_paid_amount: string;
  total_contractual_adj_amount: string;
  total_co45_underpayment_amount: string;
  rows: RcmCloseRow[];
}

export interface Co45UnderpaymentRow {
  close_month: string;
  payer_id: string;
  provider_id: string;
  payer_provider_key: string;
  underpaid_claim_count: number;
  exceeds_tolerance_claim_count: number;
  total_billed_amount: string;
  total_allowed_amount: string;
  total_paid_amount: string;
  total_contractual_adj_amount: string;
  total_co45_underpayment_amount: string;
}

export interface Co45UnderpaymentQueryResponse {
  principal_email: string;
  auth_mode: "DATABRICKS_OBO" | "LOCAL_DEV_MOCK";
  close_month_filter: string | null;
  available_close_months: string[];
  applied_clinic_ids: string[];
  applied_payer_ids: string[];
  row_count: number;
  total_underpaid_claims: number;
  total_exceeds_tolerance_claims: number;
  total_billed_amount: string;
  total_allowed_amount: string;
  total_paid_amount: string;
  total_contractual_adj_amount: string;
  total_co45_underpayment_amount: string;
  rows: Co45UnderpaymentRow[];
}

export interface BenchmarkRunReceipt {
  scenario_id: BenchmarkScenarioId;
  variant: BenchmarkVariant;
  data_profile: "ci_mini" | "benchmark_1m";
  wall_clock_seconds: number;
  shuffle_read_bytes: number;
  shuffle_write_bytes: number;
  disk_spill_bytes: number;
  output_row_count: number;
  output_checksum_sha256: string;
  physical_plan_operators: string[];
  delta_files_scanned: number | null;
  delta_files_skipped: number | null;
  delta_commit_version: number | null;
  speedup_vs_baseline: number | null;
}

export interface BenchmarkSummaryResponse {
  data_profile: "ci_mini" | "benchmark_1m";
  receipt_count: number;
  receipts: BenchmarkRunReceipt[];
  available_plan_ids: string[];
}

export interface SanitizedExplainPlan {
  plan_id: string;
  filename: string;
  scenario_id: BenchmarkScenarioId;
  variant: BenchmarkVariant;
  sanitized_plan_text: string;
  physical_plan_operators: string[];
  is_final_plan: boolean;
  exchange_count: number;
  broadcast_exchange_count: number;
  has_skew_split_marker: boolean;
}

export interface ScenarioExplainPlansResponse {
  scenario_id: BenchmarkScenarioId;
  plan_count: number;
  plans: SanitizedExplainPlan[];
}

export interface LakebaseAuditRecord {
  record_id: string;
  record_type: AuditRecordType;
  owner_email: string;
  created_at_utc: string;
  payload_json: Record<string, unknown>;
  schema_version: string;
}

export interface LakebaseRecordListResponse {
  owner_email: string;
  record_type_filter: AuditRecordType | null;
  record_count: number;
  records: LakebaseAuditRecord[];
}

export interface DeleteLakebaseRecordResponse {
  deleted: boolean;
  record_id: string;
}

export interface ExplorerFilters {
  closeMonth: string;
  clinicId: string;
  payerId: string;
  careSetting: CareSetting | "";
  minCellSize: number;
}
