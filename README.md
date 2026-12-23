# Lakehouse PySpark Migration Kit

A local-first healthcare analytics migration, parity verification, Spark performance benchmarking, and Databricks Apps workbench kit built for **Revenue Cycle Management (RCM)** and **OMOP Common Data Model (CDM)** workloads.

Every migration workload is proven numerically against single-node DuckDB reference SQL with a **$0.00 monetary drift tolerance** (`DECIMAL(18, 2)` end-to-end, zero floating-point currency types), benchmarked at **1.2M-row Zipfian skew scale** on local OpenJDK 17 + PySpark `3.5.10` + Delta Lake `3.3.3`, and packaged for **Databricks Apps**, **Lakebase Autoscaling PostgreSQL 17** (with `FORCE ROW LEVEL SECURITY` and OAuth M2M token pooling), and **serverless Lakeflow Spark Declarative Pipelines (SDP)**.

---

## Architecture Overview

### Layered Package Boundaries (`.importlinter`)

All Python packages under `src/` enforce a strict unidirectional dependency graph verified automatically by `import-linter`:

```text
src.app                           (FastAPI API, OBO fail-closed identity, Lakebase PG17 pool & RLS, DuckDB analytics service)
  -> src.benchmarks : src.migrations   (Isolated sibling layers: 4-scenario Spark lab | DuckDB/PySpark parity & Lakeflow catalog)
    -> src.data_gen                    (Deterministic PCG64(202701) Zipfian RCM & 5-level OMOP DAG Parquet generator)
      -> src.config                    (Environment-driven AppSettings & in-memory Lakebase credential loading)
        -> src.contracts               (AST-pure Pydantic v2 C1-C8 schemas & @runtime_checkable protocols; zero runtime imports)
```

### Core Engineering Invariants

- **$0.00 Monetary Precision Law:** All currency values use exact 2-decimal-place `MoneyDecimal` (`Decimal`), PyArrow `decimal128(18, 2)`, DuckDB `DECIMAL(18, 2)`, and PySpark/Delta `DecimalType(18, 2)` under `spark.sql.ansi.enabled=true` and `spark.sql.session.timeZone=UTC`. `FloatType`, `DoubleType`, and SQL float casts are mechanically blocked by AST and SQL guards.
- **Zero-PHI Synthetic Corpus:** Every generated identifier enforces synthetic prefixes (`SYN-PAT-`, `SYN-ENC-`, `SYN-CLM-`, `SYN-PRV-`, `SYN-PAY-`, `SYN-CLN-`). Cohort rollups enforce privacy-preserving small-cell suppression (`min_cell_size=10`, emitting `distinct_patient_count=None` whenever `suppressed=True`).
- **Fail-Closed On-Behalf-Of (OBO) Security & Lakebase RLS:** In `databricks` mode (`DATABRICKS_OBO`), requests without valid forwarded identity headers fail closed, raw forwarded tokens are never persisted, and Lakebase PostgreSQL 17 queries enforce both application-level scope predicates and database-level `ENABLE` / `FORCE ROW LEVEL SECURITY` scoped to transaction-local `app.user`.
- **Zero-Refactor Lakeflow Portability:** Pure `DataFrame -> DataFrame` transforms in `src/migrations/transforms.py` and the 12-table Bronze -> Silver -> Gold catalog in `src/migrations/lakeflow_spec.py` bind directly into `pipelines/rcm_omop_medallion.py` (`pyspark.pipelines` primary, `dlt` fallback, offline dry-run adapter) targeting Unity Catalog `CLUSTER BY AUTO` parity with zero `PARTITIONED BY` or `ZORDER BY`.
- **Explicit JVM Teardown:** Every local `SparkSession` runs inside `try: ... finally: spark.stop()`, releasing memory and ephemeral port `127.0.0.1:4040` deterministically.

---

## Verified Migration Parity (DuckDB vs PySpark / Delta Lake)

The automated parity harness (`src/migrations/parity_harness.py`) compares standalone DuckDB reference SQL (`sql/duckdb_reference/*.sql`) against PySpark/Delta outputs read strictly through `_delta_log` on the deterministic `ci_mini` corpus (`50,000` claims, `10,000` encounters, `5,000` patients, `3` close months):

| Workload ID | Reference & Candidate Rows | Max Monetary Abs Delta | Canonical NDJSON SHA-256 | Verified Invariants |
| :-- | --: | --: | :-- | :-- |
| `omop_ancestor_rollup` | `4` / `4` (`Δ 0`) | `$0.00` | Exact match | Multi-parent OMOP DAG zero-fanout spend, `min_cell_size=10` small-cell suppression, `DECIMAL(18, 2)` |
| `rcm_bitemporal_close` | `2,712` / `2,712` (`Δ 0`) | `$0.00` | Exact match | Single-commit atomic SCD-2 Delta `MERGE`, non-retroactive UTC month-end cutoff, out-of-order replay safety |
| `rcm_co45_underpayment` | `559` / `559` (`Δ 0`) | `$0.00` | Exact match | Active `CO-45` shortfall isolation joined to inclusive effective-dated fee-schedule tolerances |

Injecting even a `+$0.01` monetary mutation into a candidate Delta table fails the C4 `ParityVerificationReport` gate with `max_monetary_abs_delta=0.01`, `deterministic_content_sha256_match=False`, and `passed=False`.

---

## Verified 1.2M-Row Benchmark Results (`benchmark_1m`)

All `9` benchmark variants in [docs/benchmarks/benchmark_1m_receipts.json](docs/benchmarks/benchmark_1m_receipts.json) ran on OpenJDK 17 + PySpark `3.5.10` + Delta Lake `3.3.3` against the `benchmark_1m` corpus (`1,200,000` claim lines, `250,000` encounters, `120,000` patients, `9` close months, `alpha=1.35` Zipfian skew with `42.39%` top-2 hot-key share and `14,032.08x` max-to-median ratio). Every scenario achieved `0` B disk spill (`disk_spill_bytes=0`) and exact cross-variant row-count and SHA-256 parity:

| Scenario | Variant | Output Rows (Exact SHA-256 Parity) | Wall Clock | Speedup vs Baseline | Shuffle Write | Physical Plan & Storage Evidence |
| :-- | :-- | --: | --: | --: | --: | :-- |
| `S1_JOIN_SKEW` | `baseline` | `19,964` | `3.77s` | `1.00x` | `45,076,620` B | Unmitigated skewed `SortMergeJoin` (`88.8 MB` shuffle read) |
| `S1_JOIN_SKEW` | `salted` | `19,964` | `2.41s` | **`1.56x`** (`1.5605x`) | `61,250,889` B | Deterministic `pmod(hash(claim_line_id), 16)` salting (`Generate` + `SortMergeJoin`) |
| `S1_JOIN_SKEW` | `aqe_skew` | `19,964` | `2.19s` | **`1.72x`** (`1.7191x`) | `46,993,274` B | `AdaptiveSparkPlan`, `AQEShuffleRead` (`skewed`), `SortMergeJoin(skew=true)`; `-45.0%` shuffle read (`48.9 MB`) |
| `S2_DIMENSION_BROADCAST` | `baseline` | `4` | `2.26s` | `1.00x` | `33,253,351` B | `SortMergeJoin` shuffles across OMOP edges and cohort bridge |
| `S2_DIMENSION_BROADCAST` | `broadcast` | `4` | `1.41s` | **`1.60x`** (`1.6023x`) | `8,429,095` B (**`-74.7%`**) | `BroadcastHashJoin` + `BroadcastExchange`, zero `SortMergeJoin`, small-cell suppression preserved |
| `S3_DELTA_LIQUID_MERGE` | `static_partition` | `409` | `0.16s` | `1.00x` | `56,534` B | `9` scanned / `207` skipped across `216` active static-partition files (`v10`) |
| `S3_DELTA_LIQUID_MERGE` | `liquid_merge` | `409` | `0.17s` | `0.97x` (`0.9725x`) | `50,618` B (`-10.5%`) | `6` scanned / `15` skipped (**`71.4%` file skipping**) across `21` compacted Liquid Clustered files (`v11`; 10x fewer active files, UC `CLUSTER BY AUTO` parity) |
| `S4_WINDOW_ANALYTICS` | `baseline` | `250,000` | `9.46s` | `1.00x` | `71,175,904` B | `6` shuffle `Exchange` stages with `SortMergeJoin` splitting patient windows |
| `S4_WINDOW_ANALYTICS` | `optimized_window` | `250,000` | `8.86s` | **`1.07x`** (`1.0673x`) | `27,605,687` B (**`-61.2%`**) | `3` shuffle `Exchange` stages (**`-50%`**), single-pass patient window, `BroadcastHashJoin`, zero `SortMergeJoin` |

Sanitized post-execution `EXPLAIN FORMATTED` physical plans for all `9` variants are committed under `docs/benchmarks/plans/`.

---

## Local Runtime Defaults & Quickstart

### Registered Local Services

| Service | Binding / URI | Notes |
| :-- | :-- | :-- |
| Workbench App preview | `127.0.0.1:8120` | Cloud uses `DATABRICKS_APP_PORT` (default `8000`) |
| Local Lakebase mirror (PostgreSQL 17) | `127.0.0.1:5434` (`lakehouse_apps`) | Credentials read strictly from `LAKEBASE_POSTGRES_USER` / `LAKEBASE_POSTGRES_PASSWORD` env vars |
| Shared MLflow 3 tracking | `http://127.0.0.1:5050` | Cloud `app.yaml` switches `MLFLOW_TRACKING_URI` to `databricks` |
| Ephemeral Spark Driver UI | `127.0.0.1:4040` | Bound ephemerally during runs; torn down via `try/finally: spark.stop()` |

### Prerequisites

- **Python 3.12** managed via `uv`
- **Node.js 22 LTS** (`npm`) for the React + TypeScript + Vite workbench frontend
- **OpenJDK 17** (required for `@pytest.mark.live` PySpark/Delta tests and `src.benchmarks.harness`)
- Optional local **PostgreSQL 17** instance on `127.0.0.1:5434` with database `lakehouse_apps` for live Lakebase RLS tests

### Setup & Verification Commands

```bash
# 1. Install locked Python 3.12 environment
uv sync --locked

# 2. Run offline lint, formatting, strict typecheck, architecture contracts, and unit tests
uv run ruff check .
uv run ruff format --check .
uv run basedpyright src tests pipelines
uv run lint-imports
uv run pytest -v -m "not live"

# 3. Build the React frontend bundle into src/app/static/
npm --prefix frontend ci
npm --prefix frontend run typecheck
npm --prefix frontend run build

# 4. Launch the local Migration & Benchmark Workbench on 127.0.0.1:8120
uv run uvicorn src.app.api:app --host 127.0.0.1 --port 8120
```

### Running Benchmarks & Live Runtime Suites

```bash
# Run the 4-scenario PySpark/Delta benchmark suite on ci_mini (or --profile benchmark_1m)
uv run python -m src.benchmarks.harness --profile ci_mini

# Run live OpenJDK 17 PySpark/Delta, PostgreSQL 17 RLS, and Playwright E2E tests
uv run pytest -v -m live
```

---

## Databricks Apps, Lakebase & Lakeflow Deployment

This repository ships production-ready Databricks Asset Bundles (DABs) and Databricks Apps manifests supporting both **$0.00 Databricks Free Edition** (`dev_free_edition`, default) and **enterprise production** (`prod_enterprise`):

- **[app.yaml](app.yaml):** Starts `uvicorn src.app.api:app --host 0.0.0.0 --port ${DATABRICKS_APP_PORT:-8000}` with `LAKEHOUSE_ENV=databricks`, `LAKEBASE_AUTH_MODE=oauth_token_pool`, `LAKEBASE_DB=lakehouse_apps`, and `MLFLOW_TRACKING_URI=databricks`.
- **[databricks.yml](databricks.yml):** Dual-target DABs configuration (`dev_free_edition` with 30-char-safe `lhk-${workspace.current_user.domain_friendly_name}`, and `prod_enterprise` with `lakehouse-migration-kit`), zero hardcoded workspace URLs.
- **[resources/workbench.app.yml](resources/workbench.app.yml):** Databricks App resource binding Lakebase Autoscaling via the modern `postgres` resource key (`CAN_CONNECT_AND_CREATE`).
- **[resources/medallion.pipeline.yml](resources/medallion.pipeline.yml) & [pipelines/rcm_omop_medallion.py](pipelines/rcm_omop_medallion.py):** Serverless triggered (`serverless: true`, `continuous: false`) Lakeflow SDP medallion pipeline registering all `12` Bronze/Silver/Gold tables and expectations directly from `src/migrations/lakeflow_spec.py` and `src/migrations/transforms.py`.
- **[docs/deployment/free_edition_checklist.md](docs/deployment/free_edition_checklist.md):** Step-by-step `$0.00` Databricks Free Edition deployment checklist (Apps `1/3` 24-hour auto-stop, Lakebase `1/1` OAuth rotation, sequential triggered SDP pipelines, AI Search `0/1` untouched, and pre-deploy frontend build verification).

---

## Repository Structure & Design Documentation

- `src/contracts/` — Frozen AST-pure Pydantic v2 domain contracts (C1–C8) and structural protocols
- `src/config.py` — Environment-driven runtime configuration and in-memory Lakebase credential loading
- `src/data_gen/` — Deterministic Zipfian skew, bi-temporal RCM ledger, and 5-level OMOP DAG generator
- `src/migrations/` — Pure DataFrame transforms, DuckDB-vs-PySpark parity harness, and declarative Lakeflow medallion catalog
- `src/benchmarks/` — Four-scenario Spark/Delta optimization harness, task-level event-log telemetry, and fail-closed plan sanitizer
- `src/app/` — FastAPI workbench API, fail-closed OBO identity resolver, Lakebase PG17 pool + RLS repository, and DuckDB analytics service
- `frontend/` — React + TypeScript + Vite workbench SPA (compiles into `src/app/static/`)
- `pipelines/` — Lakeflow SDP runtime entrypoint (`rcm_omop_medallion.py`)
- `sql/` — DuckDB reference SQL (`sql/duckdb_reference/`) and Lakebase PostgreSQL 17 DDL (`sql/lakebase_ddl/`)
- `docs/adr/` — Architecture Decision Records ([ADR-0001](docs/adr/0001-local-pyspark-delta-runtime-and-frozen-contracts.md), [ADR-0002](docs/adr/0002-deterministic-zipfian-skew-and-bitemporal-corpus.md), [ADR-0003](docs/adr/0003-exact-decimal-duckdb-parity-and-lakeflow-portability.md), [ADR-0004](docs/adr/0004-spark-benchmark-telemetry-and-liquid-clustering.md))
- `docs/milestone_receipts/` — Milestone verification receipts ([M0](docs/milestone_receipts/M0_receipt.md), [M1](docs/milestone_receipts/M1_receipt.md), [M2](docs/milestone_receipts/M2_receipt.md))
