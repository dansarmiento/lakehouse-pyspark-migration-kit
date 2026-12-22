# Governance Guide (`AGENTS.md`)

Public-safe, model-neutral engineering rules for `lakehouse-pyspark-migration-kit`.

## 1. Frozen Fences (Post-M0)

The following files and directories are frozen after Milestone M0 and require explicit human approval before any modification:

- `src/contracts/` (AST-pure Pydantic v2 schemas and `@runtime_checkable` protocols)
- `pyproject.toml`
- `uv.lock`
- `.importlinter`
- `.agents/hooks.json`

## 2. Layered Architecture

All code under `src/` must conform to `.importlinter`:

```text
src.app
  -> src.benchmarks : src.migrations
    -> src.data_gen
      -> src.config
        -> src.contracts
```

- `src.contracts` has zero internal `src.*` imports and zero runtime engine/framework imports (`pyspark`, `delta`, `duckdb`, `fastapi`, `psycopg`, `pydantic_settings`).
- `src.benchmarks` is isolated from `src.app`.
- `src.migrations` is isolated from `src.benchmarks`.

## 3. Registered Ports & Runtime Defaults (00A)

| Service | Local Binding / URI | Notes |
| :-- | :-- | :-- |
| App preview | `127.0.0.1:8120` | Cloud uses `DATABRICKS_APP_PORT` (default `8000`); never hardcode `8080`. |
| Lakebase mirror (OrbStack PostgreSQL 17) | `127.0.0.1:5434` (`lakehouse_apps`) | Exclusively `lakehouse_apps`. Never touch `mlflow_db`, `lakebase_sessions`, or `prior_auth`. |
| Shared MLflow 3 tracking | `http://127.0.0.1:5050` | Read/write tracking only via registered URI. |
| Ephemeral Spark Driver UI | `127.0.0.1:4040` | Ephemeral per run; explicit `try/finally spark.stop()` is mandatory. |

- **Untouched sibling services** (zero LLM calls in Project 2): ports `18091`, `4000`, `6007`, `8110`.
- **Database credentials**: read `LAKEBASE_POSTGRES_USER` (default `lakebase_admin`) and `LAKEBASE_POSTGRES_PASSWORD` strictly from environment variables in memory; never hardcode or log secrets.

## 4. Monetary Precision, Parity & Synthetic Data Laws

- **$0.00 Monetary Precision Law**: all currency fields use `Decimal` (2 decimal places, rejecting `float`), Parquet `decimal128(18, 2)`, PySpark/Delta `DecimalType(18, 2)`, and `spark.sql.ansi.enabled=true`.
- **Parity Verification**: DuckDB reference vs PySpark/Delta candidate must achieve zero row-count delta, `$0.00` absolute monetary delta, verified schema precision, and deterministic content SHA-256 match.
- **Small-Cell Suppression**: default `min_cell_size=10`; when `suppressed=True`, `distinct_patient_count` must be `None`.
- **Zero-PHI Synthetic Prefixes**: every identifier must use synthetic prefixes (`SYN-PAT-`, `SYN-ENC-`, `SYN-CLM-`, `SYN-PRV-`, `SYN-PAY-`, `SYN-CLN-`). Real PHI is strictly prohibited.

## 5. Security, JVM Teardown & Workstation Hygiene

- **Fail-Closed OBO RLS**: `DATABRICKS_OBO` mode must enforce `fail_closed_enforced=True`, deny requests with missing or invalid identity headers, scope Lakebase queries by principal (`owner_email`, allowed clinics/payers), and never store raw forwarded access tokens.
- **Explicit JVM Teardown**: every `SparkSession` lifecycle must wrap execution in `try: ... finally: spark.stop()`.
- **Hygiene & Isolation**: zero concrete local home paths, zero `file://` home URIs, zero secrets, zero `*.cloud.databricks.com` workspace URLs, zero sibling repository touches (`databricks-local-platform-mirror`, `databricks-hls-prior-auth-agent`, `ClinicalPrism`, `ClinicalFinanceAnalytics`), and zero `sudo`, `sysctl`, or daemon restarts (`docker restart`, `brew services restart`).
- **Python Execution**: run all Python tooling via `uv run` / `uvx` against Python 3.12.
