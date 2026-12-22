# ADR-0003: Exact Decimal DuckDB Parity, Bi-Temporal Delta Merge, and Lakeflow Portability

- **Status:** Accepted — Milestone M1
- **Date:** 2026-12-22

## Context

Milestone M0 established the local OpenJDK 17 + PySpark 3.5.x + Delta Lake 3.2/3.3 runtime, frozen AST-pure contracts (`src/contracts/`), and a deterministic synthetic healthcare Revenue Cycle Management (RCM) and OMOP Common Data Model (CDM) corpus (`src/data_gen/`). Milestone M1 implements the first three canonical analytical migrations—OMOP `concept_ancestor` cohort rollups, bi-temporal RCM monthly financial closes, and `CO-45` contractual underpayment isolation—and must prove numerical and semantic fidelity against standalone single-node DuckDB reference SQL before any downstream optimization or application work begins.

Healthcare finance and clinical cohort migrations fail silently when four engineering hazards are left unguarded:

1. **Cross-Engine Numerical & Temporal Drift:** Implicit floating-point promotion (`FloatType`, `DoubleType`, `REAL`), inconsistent session timezones, or Hive partition-column conflicts produce sub-cent balance drift and boundary mismatches across SQL engines.
2. **Untrusted Parity Verification:** Comparing Delta Lake outputs via raw Parquet directory globbing can silently read superseded or tombstoned data files rather than the active Delta transaction log (`_delta_log`), while row-order instability breaks content hashing.
3. **Domain Accounting & Ontology Defects:** Naive OMOP joins against multi-parent `concept_ancestor` DAGs inflate patient spend (fanout) or leak small cells below the privacy threshold; naive monthly claim merges either duplicate rows on replay, reopen closed SCD-2 versions on out-of-order replays, or retroactively mutate prior closed financial periods.
4. **Tight Coupling to Cloud-Only Pipeline APIs:** Importing Databricks-only runtime modules (`dlt`) or embedding legacy physical-layout directives (`PARTITIONED BY`, `ZORDER BY`) breaks local offline verification and conflicts with Unity Catalog Liquid Clustering.

## Decision

### 1. Exact `$0.00` Penny Precision & Cross-Engine Determinism

We enforce penny-exact currency arithmetic and deterministic execution across both DuckDB and PySpark/Delta:

- **Exact `DECIMAL(18, 2)` Currency Representation:** Every monetary column uses `DecimalType(18, 2)` (`MONEY_DECIMAL_TYPE`) in PySpark/Delta, `DECIMAL(18, 2)` in DuckDB reference SQL, and Arrow `pa.decimal128(18, 2)` in persisted Parquet tables.
- **Strict ANSI SQL & Synchronized UTC Execution:** Every PySpark runtime wrapper calls `ensure_spark_utc_ansi()`, dynamically setting and verifying `spark.sql.ansi.enabled=true` and `spark.sql.session.timeZone=UTC` (with `create_migration_spark_session()` isolating ephemeral Spark warehouse/Derby directories in temporary storage and wrapping self-created sessions in `try: ... finally: spark.stop()` to release driver memory and ephemeral `127.0.0.1:4040` cleanly). Every DuckDB execution opens an in-memory connection via `_open_utc_duckdb_connection()`, runs `SET TimeZone = 'UTC'`, and verifies `current_setting('TimeZone') == 'UTC'`.
- **Direct Partition File Ingestion:** Both engines read `claims_monthly/` Parquet files directly (`hive_partitioning=False` in DuckDB; `recursiveFileLookup=true` over explicit sorted `.parquet` file paths in `read_claims_parquet()`), preventing duplicate-column or type drift on the embedded `close_month` column.
- **Mechanical Zero-Float Enforcement:** `FloatType`, `DoubleType`, and SQL `FLOAT`/`DOUBLE`/`REAL` casts are strictly prohibited across all migration modules and reference SQL, enforced by:
  - AST scans across `src/migrations/*.py` (`test_migrations_zero_float_or_double_spark_types` in `tests/m1/test_lakeflow_pure_transforms.py`).
  - Regex SQL scans across `sql/duckdb_reference/*.sql` (`test_duckdb_reference_sql_files_precision_and_style` in `tests/m1/test_duckdb_pyspark_parity.py`) verifying `DECIMAL(18, 2)`, `ASC NULLS LAST`, CTE structure, and zero `AS FLOAT|DOUBLE|REAL` casts.
  - Runtime schema validators in `src/migrations/parity_harness.py` (`_verify_arrow_output_schema()`, `_read_parquet_dataset()`, `_read_delta_dataset()`) and `src/migrations/rcm_bitemporal.py` (`_normalize_claim_ledger_df()`).
- **Deterministic Ordering & Canonical UTF-8 NDJSON SHA-256 Hashing:** All reference SQL queries emit deterministic `ASC NULLS LAST` ordering on canonical key columns. `compute_canonical_rows_sha256()` independently sorts rows by `key_columns` (with remaining schema columns as tie-breakers) using a total-order key enforcing `NULLS LAST`, normalizes `-0.00` to `0.00`, serializes `Decimal` values as fixed 2-decimal-place strings, UTC timestamps as UTC ISO-8601 strings, and dates as ISO-8601 strings into compact UTF-8 NDJSON (`separators=(",", ":")`, fixed column order), and emits a lowercase 64-character SHA-256 hex digest.

### 2. Automated DuckDB Reference Parity Gate

We pair standalone DuckDB SQL references with a protocol-compliant verification harness in `src/migrations/parity_harness.py`:

- **Standalone Reference SQL (`sql/duckdb_reference/`):** Three versioned SQL reference queries define the single-node ground truth:
  - `sql/duckdb_reference/omop_ancestor_rollup.sql`
  - `sql/duckdb_reference/rcm_bitemporal_close.sql`
  - `sql/duckdb_reference/rcm_co45_underpayment.sql`
- **`MigrationEngineProtocol` Implementations:** `DuckDbReferenceEngine` (`engine_name="duckdb"`) and `PySparkDeltaMigrationEngine` (`engine_name="pyspark_delta"`) both implement the frozen `@runtime_checkable` `MigrationEngineProtocol` (`src/contracts/protocols.py`) across all three canonical workloads (`omop_ancestor_rollup`, `rcm_bitemporal_close`, `rcm_co45_underpayment`), orchestrated end-to-end by `run_all_parity_checks()`.
- **Strict C4 `ParityVerificationReport` Gate:** `verify_workload_parity()` evaluates DuckDB reference output against candidate output and emits a frozen C4 `ParityVerificationReport`, permitting `passed=True` if and only if all seven invariants pass simultaneously:
  - `row_count_delta == 0`
  - `max_monetary_abs_delta == Decimal("0.00")` (evaluated per composite key across every monetary column in the workload)
  - `total_billed_delta == Decimal("0.00")`
  - `total_paid_delta == Decimal("0.00")`
  - `total_co45_delta == Decimal("0.00")`
  - `deterministic_content_sha256_match is True`
  - `schema_precision_verified is True` (exact expected column ordering, zero floating-point columns, and exact `decimal128(18, 2)` / `DecimalType(18, 2)` monetary schemas)
- **`_delta_log`-Aware Candidate Reading:** Whenever `(candidate_dir / "_delta_log").exists()`, `verify_workload_parity()` routes candidate reads through `_read_delta_dataset()`, loading strictly via `SparkSession` (`spark.read.format("delta").load(...)`) rather than raw Parquet globbing so Delta transaction-log commits and tombstoned files are interpreted faithfully, with guaranteed `try: ... finally: active_spark.stop()` teardown when an ephemeral session is created.

### 3. Workload Migration Design

#### A. OMOP CDM `concept_ancestor` Cohort Rollup (`omop_ancestor_rollup`)

Implemented in `transform_omop_ancestor_rollup()` (`src/migrations/transforms.py`), `src/migrations/omop_rollup.py`, and `sql/duckdb_reference/omop_ancestor_rollup.sql`:

- **Vocabulary-Version Anchor Filtering & DAG Edge Deduplication:** Anchors are filtered strictly by requested `ancestor_concept_ids` and `vocabulary_version` (preventing cross-version leakage), and `concept_ancestor` pairs are deduplicated on `(ancestor_concept_id, descendant_concept_id)` so multi-path DAG closures never double-count descendants or encounters.
- **`0`-Match Ancestor Preservation:** `anchors` are `LEFT JOIN`ed to encounter and spend aggregates so valid anchor concepts with zero matched encounters (or zero encounters under an optional `care_setting_filter`) remain present with `0` counts, `suppressed=False`, and `total_paid_amount=Decimal("0.00")`.
- **Zero-Fanout Patient-Level Active-Claim Pre-Aggregation:** Active claims (`valid_to IS NULL`) are first summed to the `synthetic_patient_id` grain (`patient_active_paid`) and joined once against deduplicated `(ancestor_concept_id, synthetic_patient_id)` cohort membership (`cohort_patients`), guaranteeing that patients with multiple encounters or multi-parent descendant matches never multiply paid spend.
- **Privacy-Preserving Small-Cell Suppression:** Enforces C3 `OmopCohortRollupSpec` / `OmopRollupRow` (default `min_cell_size=10`): when `0 < raw_patient_count < min_cell_size`, emits `distinct_patient_count=None` and `suppressed=True`; when `raw_patient_count == 0` or `raw_patient_count >= min_cell_size`, emits the exact count with `suppressed=False`. `dataframe_to_omop_rollup_rows()` validates every returned row against C3 `OmopRollupRow`.

#### B. Bi-Temporal RCM Monthly Close (`rcm_bitemporal_close`)

Implemented in `transform_rcm_bitemporal_close()` (`src/migrations/transforms.py`), `src/migrations/rcm_bitemporal.py`, and `sql/duckdb_reference/rcm_bitemporal_close.sql`:

- **Single-Commit Atomic Delta Lake `MERGE INTO`:** `merge_claims_batch_to_delta()` maintains the Silver claim ledger (`silver_claims_bitemporal`) keyed on `(claim_line_id, valid_from)` in a single atomic Delta commit (advancing Delta history by exactly `+1` `MERGE` version per batch) and returns an immutable `BitemporalMergeReceipt`.
- **Intra-Batch Deduplication & SCD-2 `LEAD(valid_from)` Chaining:** `_prepare_staged_claims()` deduplicates incoming records on `(claim_line_id, valid_from)` retaining the newest `(posting_date DESC, close_month DESC)` row, then chains intra-batch versions of the same `claim_line_id` via `LEAD(valid_from)` ordered by `valid_from ASC`—closing open or overlapping `valid_to` bounds to `_next_valid_from` while preserving strictly earlier explicit `valid_to` timestamps.
- **Key-Disjoint `UPSERT` and `CLOSE` Merge Branches:** To close prior open Silver target rows (`open_target.valid_to IS NULL` where `open_target.valid_from < _incoming_min_valid_from`) within the same atomic `MERGE`, the staged merge frame unions two branches tagged by `merge_action`:
  - `UPSERT`: normalized incoming batch rows (`whenMatchedUpdate` / `whenNotMatchedInsert`).
  - `CLOSE`: matched prior open target rows carrying `valid_to = _incoming_min_valid_from` (`whenMatchedUpdate` updating only `valid_to`).
  Because `open_target.valid_from < _incoming_min_valid_from <= src.valid_from` holds for every `UPSERT` row, both branches are provably disjoint on `(claim_line_id, valid_from)`.
- **Out-of-Order Replay Safety:** Matched `UPSERT` updates assign `valid_to` via `COALESCE(target.valid_to, src.valid_to)`, preserving already-closed historical intervals if an earlier Month `M` batch is replayed after Month `M+1` amendments have closed prior versions.
- **Non-Retroactive Exclusive UTC Month-End Cutoff (`T_M`):** `compute_close_month_cutoff_utc(as_of_close_month)` computes the exclusive UTC first instant of `M+1` (handling December-to-January year rollover and rejecting invalid `YYYY-MM` formats). `transform_rcm_bitemporal_close()` filters `close_month <= as_of_close_month AND valid_from < T_M AND (valid_to IS NULL OR valid_to >= T_M)` and aggregates by `(service_month, clinic_id, payer_id)`, guaranteeing byte-identical as-of Month `M` snapshots before and after Month `M+1` merges and late-arriving prior-month adjustments.

#### C. `CO-45` Contractual Underpayment Isolation (`rcm_co45_underpayment`)

Implemented in `transform_co45_underpayment()` (`src/migrations/transforms.py`), `src/migrations/co45_underpayment.py`, and `sql/duckdb_reference/rcm_co45_underpayment.sql`:

- Filters active claim lines (`valid_to IS NULL`) carrying `carc_code = 'CO-45'` with a strict positive shortfall (`allowed_amount > paid_amount` in `DecimalType(18, 2)`).
- Inner-joins against `fee_schedule` on `payer_provider_key` within inclusive effective date bounds (`service_date BETWEEN effective_from AND effective_to`).
- Groups by `(close_month, payer_id, provider_id, payer_provider_key)`, emitting `underpaid_claim_count`, `exceeds_tolerance_claim_count` (count of claims where `allowed_amount - paid_amount > underpayment_tolerance_amount`), and exact `DecimalType(18, 2)` billed, allowed, paid, contractual adjustment, and `CO-45` underpayment totals.

### 4. Lakeflow Spark Declarative Pipelines (LDP) Pure-Function Portability

We decouple pure transformation logic and declarative medallion metadata from local runtime orchestration so the same business logic runs unmodified locally and in Databricks Lakeflow Spark Declarative Pipelines (LDP):

- **AST-Pure DataFrame Transforms (`src/migrations/transforms.py`):** Exposes pure `DataFrame -> DataFrame` transforms (`transform_omop_ancestor_rollup`, `transform_rcm_bitemporal_close`, `transform_co45_underpayment`) plus `compute_close_month_cutoff_utc()` and canonical schema tuples. Verified offline by `test_transforms_module_ast_purity()` to contain zero `SparkSession`, `Path`, `pathlib`, `os`, `delta`, `duckdb`, `pyarrow`, `FloatType`, `DoubleType`, or DataFrame I/O references (`.read`, `.write`, `.save`, `.saveAsTable`, `.sql`, `.table`) and zero forbidden layer imports (`src.app`, `src.benchmarks`).
- **Zero-`dlt` Pure Pydantic Medallion Catalog (`src/migrations/lakeflow_spec.py`):** Declares the complete 12-table Bronze (`5` streaming tables) -> Silver (`2` streaming tables, `2` materialized views) -> Gold (`3` materialized views) medallion topology (`LakeflowPipelineSpec`, `LakeflowTableSpec`, `LakeflowExpectation`, `build_lakeflow_pipeline_spec()`, `get_lakeflow_table_specs()`) with strict `ConfigDict(extra="forbid", frozen=True)` models and zero `dlt` runtime imports (verified by `test_lakeflow_spec_zero_dlt_import_ast_check()`).
- **Verified Gold Transform Bindings:** `validate_lakeflow_transform_bindings()` resolves all three Gold table declarations directly against callable symbols in `src.migrations.transforms` (`gold_omop_ancestor_rollup -> transform_omop_ancestor_rollup`, `gold_rcm_bitemporal_close -> transform_rcm_bitemporal_close`, `gold_rcm_co45_underpayment -> transform_co45_underpayment`).
- **Liquid Clustering & Unity Catalog `CLUSTER BY AUTO` Target Parity:** `silver_claims_bitemporal` declares `cluster_by=("close_month", "payer_id", "clinic_id")` for OSS Delta Liquid Clustering alongside `lakehouse.clustering.unity_catalog_target="CLUSTER BY AUTO"` (with `delta.enableChangeDataFeed="true"` and `delta.enableDeletionVectors="true"`) targeting Databricks Unity Catalog Managed Delta parity. `LakeflowTableSpec` validation and offline tests explicitly reject legacy `PARTITIONED BY` and `ZORDER BY` directives anywhere in table descriptions or properties.

## Consequences

### Positive

- **Provable Penny-Exact Parity:** Every workload is continuously gated against standalone DuckDB reference SQL on row counts, exact `$0.00` monetary deltas, schema precision, and canonical UTF-8 NDJSON SHA-256 digests—immediately catching even a `$0.01` drift, a missing row, or a floating-point schema leak.
- **Audit-Grade Bi-Temporal Ledger Integrity:** Single-commit atomic Delta `MERGE` with disjoint `UPSERT`/`CLOSE` branches and `COALESCE(target.valid_to, src.valid_to)` preserves historical financial closes identically across Month `M+1` late adjustments and out-of-order replays.
- **Zero-Refactor Lakeflow Portability:** AST-pure transforms and zero-`dlt` Pydantic medallion specs allow direct deployment onto Databricks Lakeflow Spark Declarative Pipelines and Unity Catalog `CLUSTER BY AUTO` without installing Databricks-only packages locally.
- **Preserved Governance & Layer Boundaries:** All five M0 frozen fences remain untouched and `.importlinter` stays `4` kept / `0` broken across all modules.

### Trade-Offs and Constraints

- **Spark-Backed Delta Candidate Verification:** Reading Delta candidates strictly through `_read_delta_dataset()` (via `SparkSession`) incurs JVM overhead compared to raw Parquet reads, but eliminates the correctness risk of reading uncommitted or tombstoned Parquet files; `run_all_parity_checks()` mitigates this by reusing a single `SparkSession` across workloads before guaranteed teardown.
- **Local vs Managed Clustering Execution:** Local OSS Delta specs declare explicit Liquid Clustering keys (`cluster_by`) while targeting Unity Catalog `CLUSTER BY AUTO` parity on Databricks Managed Delta; physical clustering compaction and Delta file-skipping benchmarks are deferred to Milestone M2 (`S3_DELTA_LIQUID_MERGE`).
- **In-Memory Canonical Hashing Envelope:** `compute_canonical_rows_sha256()` collects aggregated Gold outputs to compute canonical NDJSON hashes; this fits comfortably within local memory for all Gold analytical workloads (`ci_mini` and `benchmark_1m` aggregates) while keeping hashing logic engine-neutral.

## Verification Evidence

- **Offline Unit, AST Purity, SQL Precision & Fault-Injection Suite (`53` passed in `0.98s`):** Verifies `transforms.py` AST purity, zero `FloatType`/`DoubleType` across `src/migrations/`, zero `dlt` imports and legacy-layout rejection in `lakeflow_spec.py`, `validate_lakeflow_transform_bindings()`, DuckDB reference SQL precision/style checks, `compute_canonical_rows_sha256()` permutation invariance and `NULLS LAST` semantics, DuckDB micro-fixture outputs, and offline parity fault-injection rejections (`+$0.01` penny drift, missing row, and `float64` schema injection), alongside all M0 offline contract/generator checks.
- **Full Live OpenJDK 17 PySpark/Delta/DuckDB & Smoke Suite (`15` passed in `97.36s`):** Exercises all `13` M1 live tests—in-memory pure transforms, multi-parent OMOP DAG zero-fanout and 0/1/9/10 small-cell boundaries, single-commit atomic Delta `MERGE`, Month 1 replay idempotency, Month 2 late-adjustment non-retroactivity, out-of-order Month 1 replay preserving closed `valid_to`, `CO-45` effective-dated fee-schedule joins, ephemeral `spark=None` JVM teardown, and full `ci_mini` `3/3` DuckDB-vs-PySpark/Delta parity—plus both M0 Spark/Delta and PostgreSQL 17 `127.0.0.1:5434/lakehouse_apps` smoke probes.
- **Independent Cold-Start Audit & Fault-Injection Proof:** A distinct high-reasoning auditor model in a fresh session issued `VERDICT: APPROVED` (`0` blocking defects, `0` non-blocking notes), independently confirming unseen live `ci_mini` parity (`omop_ancestor_rollup`: `4` rows, `rcm_bitemporal_close`: `2,712` rows, `rcm_co45_underpayment`: `559` rows—all `$0.00` delta, SHA-256 match, `passed=True`) and `+$0.01` Delta mutation fault-injection rejection (`max_monetary_abs_delta=0.01`, `sha256_match=False`, `passed=False`).
- **Milestone Receipt:** Complete 9-point red-gate evidence and artifact inventory are recorded in [M1_receipt.md](../milestone_receipts/M1_receipt.md).
