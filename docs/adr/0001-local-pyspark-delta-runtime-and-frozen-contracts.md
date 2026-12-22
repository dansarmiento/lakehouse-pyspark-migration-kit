# ADR-0001: Local PySpark/Delta Runtime, Frozen Domain Contracts, and Registered Port Topology

- **Status:** Accepted — Milestone M0
- **Date:** 2026-12-22

## Context

`lakehouse-pyspark-migration-kit` validates deterministic migrations from single-node DuckDB reference pipelines to distributed PySpark and Delta Lake workloads targeting Databricks Runtime (DBR) 15.4 LTS semantics, while exposing interactive migration parity and benchmark telemetry backed by a local Lakebase PostgreSQL mirror.

Relying on cloud clusters for inner-loop development introduces recurring compute cost, slows test-driven feedback, and creates subtle divergence around SQL overflow rules, floating-point currency coercion, and schema evolution. At the same time, parallel milestone execution across data generation (`src/data_gen/`), migration engines (`src/migrations/`), performance benchmarks (`src/benchmarks/`), and the web/Lakebase layer (`src/app/`) requires:

1. A local-first Spark and Delta Lake runtime with deterministic teardown and zero local cloud spend.
2. An immutable, zero-framework-dependency contract core (`src/contracts/`) enforced by both static architecture linting and automated tool guards.
3. A conflict-free loopback port and database topology isolating Project 2 from host services and sibling repositories.

## Decision

### 1. Local Host OpenJDK 17 + PySpark 3.5.x + Delta Lake 3.2/3.3 Runtime

We standardize local execution on the workstation host runtime with optional container parity:

- **Host Toolchain (DBR 15.4 LTS Parity):** Homebrew OpenJDK 17 (resolved via `JAVA_HOME` or standard OpenJDK 17 system install paths in `tests/conftest.py`), Python 3.12 (`>=3.12,<3.13`, executed via `uv run` / `uvx`), PySpark 3.5.x (`pyspark>=3.5.3,<3.6`, locked at `3.5.10`), and Delta Lake 3.2/3.3 (`delta-spark>=3.2.1,<3.4`, locked at `3.3.3`) wired through `io.delta.sql.DeltaSparkSessionExtension` and `org.apache.spark.sql.delta.catalog.DeltaCatalog`.
- **Strict ANSI SQL & Exact Decimal Execution:** Every `SparkSession` sets `spark.sql.ansi.enabled=true` and persists currency values as `DecimalType(18, 2)`, matching DBR 15.4 LTS strict arithmetic and prohibiting silent overflow or float coercion.
- **Mandatory Explicit JVM Teardown:** Every `SparkSession` lifecycle is wrapped in `try: ... finally: spark.stop()` so local driver JVMs terminate cleanly after each run, immediately freeing driver memory (default `spark_driver_memory="8g"`, `spark_shuffle_partitions=32`) and ephemeral port `127.0.0.1:4040`.
- **Zero Local Cloud Spend & Container Parity:** All M0–M6 development, parity validation, and local benchmarking execute at `$0.00` local cloud spend. An optional DBR 15.4 LTS parity container image is provided at `docker/spark-dbr.Dockerfile` (`python:3.12-slim-bookworm`, `openjdk-17-jre-headless`, PySpark 3.5.x, Delta 3.2/3.3, non-root `sparkuser`, exposing ports `4040` and `8000`) for reproducible Linux/CI execution.

### 2. Zero-Dependency AST-Pure Frozen Contracts (`src/contracts/`) & Governance Guards

We isolate all domain schemas and structural interfaces in `src/contracts/` and lock them after Milestone M0:

- **AST Purity Law:** Modules under `src/contracts/` (`__init__.py`, `schemas.py`, `protocols.py`) import exclusively from the Python 3.12 standard library, `pydantic` v2, and relative intra-package modules (`src.contracts.*`). Internal `src.*` imports outside `src.contracts` and all engine/framework libraries (`pyspark`, `delta`, `duckdb`, `fastapi`, `psycopg`, `pydantic_settings`, `numpy`, `pyarrow`) are strictly forbidden.
- **Strict Immutability & Exact 2dp Currency:** Every Pydantic v2 model enforces `ConfigDict(extra="forbid", frozen=True)`. All monetary fields use `MoneyDecimal` (`Annotated[Decimal, BeforeValidator(_validate_money_decimal)]`), quantizing values to exact 2 decimal places (`Decimal("0.01")`) and rejecting `bool`, `float`, non-finite decimals, and inputs with more than 2 fractional digits. `FloatType` and `DoubleType` declarations are forbidden across contract modules.
- **Contracts C1–C8 & Four `@runtime_checkable` Protocols:**
  - **C1 (`ScaleGeneratorSpec`):** Dual-profile synthetic corpus configuration (`ci_mini` / `benchmark_1m`), `seed=202701`, Zipf `alpha`, hot-key share floor, and relative-only `output_dir` rejecting absolute paths, `..` traversal, and user-home markers.
  - **C2 (`ClaimLedgerRecord`, `EncounterRecord`):** Zero-PHI synthetic identifier prefixes (`SYN-CLM-`, `SYN-ENC-`, `SYN-PAT-`, `SYN-CLN-`, `SYN-PAY-`, `SYN-PRV-`), bi-temporal ordering (`posting_date >= service_date`, `valid_to >= valid_from`, `discharge_ts >= admit_ts`), and 2dp `MoneyDecimal` financial fields.
  - **C3 (`OmopCohortRollupSpec`, `OmopRollupRow`):** Non-empty positive OMOP ancestor concept IDs and strict small-cell privacy suppression (default `min_cell_size=10`; `suppressed=True` mandates `distinct_patient_count=None`, `suppressed=False` mandates a non-negative integer count).
  - **C4 (`ParityVerificationReport`):** Cross-engine DuckDB vs PySpark/Delta gate permitting `passed=True` only when `row_count_delta == 0`, all monetary deltas equal `Decimal("0.00")`, `deterministic_content_sha256_match is True`, and `schema_precision_verified is True`.
  - **C5 (`BenchmarkScenarioSpec`, `BenchmarkRunReceipt`):** Typed scenarios (`S1_JOIN_SKEW`, `S2_DIMENSION_BROADCAST`, `S3_DELTA_LIQUID_MERGE`, `S4_WINDOW_ANALYTICS`), non-negative latency/shuffle/spill counters, 64-hex SHA-256 output checksums, physical plan operators, and Delta file-skipping metadata.
  - **C6 (`OboPrincipalContext`):** Fail-closed On-Behalf-Of (OBO) identity contract mandating `fail_closed_enforced=True` in `DATABRICKS_OBO` mode and recording only boolean `has_forwarded_access_token` (never raw access tokens).
  - **C7 (`LakebaseAuditRecord`):** UUID-keyed, UTC-aware audit persistence records scoped by `owner_email`.
  - **C8 (`RuntimeEnvironmentConfig`):** Resolved local or Databricks runtime topology rejecting user-home markers on `delta_warehouse_root`, hydrated by `src/config.py` (`AppSettings` and in-memory `SecretStr`-masked `LakebaseCredentials`).
  - **Protocols (`src/contracts/protocols.py`):** Four `@runtime_checkable` protocols — `MigrationEngineProtocol`, `BenchmarkRunnerProtocol`, `IdentityResolverProtocol`, and `LakebaseRepositoryProtocol`.
- **M0 Frozen Fences (`m0-contracts-frozen`):** Five repository fences are locked at tag `m0-contracts-frozen` and require explicit human sign-off prior to any modification: `src/contracts/`, `pyproject.toml`, `uv.lock`, `.importlinter`, and `.agents/hooks.json`.
- **Mechanical Architecture & Safety Enforcement:**
  - **`.importlinter` (4 architecture contracts):**
    1. `contracts_zero_internal_imports`: `src.contracts` cannot import `src.config`, `src.data_gen`, `src.migrations`, `src.benchmarks`, or `src.app`.
    2. `layered_architecture`: strict downward layering `src.app` -> `src.benchmarks : src.migrations` -> `src.data_gen` -> `src.config` -> `src.contracts`.
    3. `benchmarks_isolated_from_app`: `src.benchmarks` cannot import `src.app`.
    4. `migrations_isolated_from_benchmarks`: `src.migrations` cannot import `src.benchmarks`.
  - **`.agents/hooks.json` (3 PreToolUse guards):**
    1. `shell-guard`: blocks privileged system commands, daemon restarts, and sibling-repository access or mutation.
    2. `data-leakage-guard`: blocks concrete local user-home paths, `file://` home URIs, secret token prefixes, and cloud Databricks workspace hostnames in write/edit tool calls.
    3. `contract-immutability-guard`: blocks writes or edits targeting any of the five frozen M0 fence paths.

### 3. Registered Local Loopback Port Topology

Project 2 binds exclusively to four registered local loopback endpoints to isolate it from host services and sibling repositories:

| Service | Local Binding / URI | Isolation & Runtime Policy |
| :-- | :-- | :-- |
| App preview | `127.0.0.1:8120` | Cloud deployments bind via `DATABRICKS_APP_PORT` (default `8000`). |
| Lakebase mirror (OrbStack PostgreSQL 17) | `127.0.0.1:5434` | Exclusively database `lakehouse_apps`; credentials read strictly in memory from `LAKEBASE_POSTGRES_USER` (default `lakebase_admin`) and `LAKEBASE_POSTGRES_PASSWORD`. |
| Shared MLflow 3 tracking | `http://127.0.0.1:5050` | Experiment and benchmark run tracking only via registered URI. |
| Ephemeral Spark Driver UI | `127.0.0.1:4040` | Per-run ephemeral binding released immediately via `try/finally spark.stop()`. |

## Consequences

### Positive

- **Zero-Cost Local Fidelity:** Full PySpark 3.5.x + Delta Lake ACID `MERGE` and ANSI `DecimalType(18, 2)` verification run locally without cloud compute spend.
- **Fast Offline Feedback:** Because `src/contracts/` has zero engine dependencies, contract validation, AST purity checks, static typing, and import-layer linting execute in under one second without starting a JVM.
- **Defense in Depth:** Layered imports (`.importlinter`), AST inspection (`test_ast_purity.py`), and live PreToolUse hooks (`.agents/hooks.json`) prevent accidental drift across downstream milestones.
- **Clean Workstation Coexistence:** Registered loopback ports and strict `lakehouse_apps` database scoping eliminate port collisions and cross-project side effects.

### Trade-Offs and Constraints

- **Human Gate on Frozen Fences:** Any post-M0 change to contracts, dependencies, or guards requires explicit human approval and a deliberate unlock step.
- **Single-JVM Local Execution:** Local `local[*]` Spark validates physical plans, skew mechanics, shuffle/spill volumes, and Delta file skipping, but does not measure multi-node cluster network overhead.
- **Container Lockfile Alignment:** `docker/spark-dbr.Dockerfile` currently installs packages from `pyproject.toml` via `uv pip install --system` and is parked for future alignment to `uv sync --frozen` against `uv.lock`.

## Verification Evidence

- **AST Purity & Contract Suites:** `tests/contracts/test_ast_purity.py` and `tests/contracts/test_schemas_c1_c8.py` pass offline (18 total offline tests in `0.75s` alongside data-generator smoke checks), verifying zero forbidden imports, zero `FloatType`/`DoubleType`/currency `float` declarations, strict C1–C8 invariants, all 4 `@runtime_checkable` protocols, and `src/config.py` local/Databricks port and masked-credential resolution.
- **Static Quality & Layering:** `uv sync --locked --offline` passes, `ruff check` / `ruff format --check` pass cleanly, `basedpyright` (strict mode) reports `0` errors and `0` warnings, and `lint-imports` reports `4` contracts kept and `0` broken.
- **Live Host Runtime Probes:** `tests/smoke/test_pyspark_delta_smoke.py` passes (`2` passed in `11.03s`), proving OpenJDK 17 PySpark/Delta ACID `DecimalType(18, 2)` `MERGE` with `spark.sql.ansi.enabled=true`, exact `$0.00` monetary delta, clean JVM teardown (zero orphaned Spark JVMs; `127.0.0.1:8120` free), and a non-mutating read-only PostgreSQL 17 probe against `127.0.0.1:5434/lakehouse_apps`.
- **Live PreToolUse Hook Proof & Independent Audit:** All `7/7` security and immutability hook probes were blocked, and an independent cold-start audit by a distinct high-reasoning auditor model issued `VERDICT: APPROVED`. Full milestone evidence is recorded in [M0_receipt.md](../milestone_receipts/M0_receipt.md).
