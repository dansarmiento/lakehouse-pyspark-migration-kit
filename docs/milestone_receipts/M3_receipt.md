# Milestone M3 Completion Receipt

- **Milestone:** M3 — Databricks Apps OBO Workbench, Lakebase OAuth/RLS Persistence, Free Edition Packaging & v1.0.0 Release Readiness
- **Date:** 2026-12-22
- **Branch:** `feat/m3-databricks-apps-release`
- **Target Release Tag:** `v1.0.0` *(Git commit, merge, and tag authority remains with the human engineer in Native macOS Terminal)*

## 1. Scope & Delivered Artifacts

Milestone M3 delivers `40` application, SQL, frontend, packaging, CI, test, and parity-artifact files plus `3` Phase 8 release governance documents (`ADR-0005`, `ADR-0006`, and this completion receipt) = **`43` files total**:

| Area | Deliverables |
| :-- | :-- |
| FastAPI Workbench, Fail-Closed OBO Identity, Lakebase PG17 Pool & UTC DuckDB Service (`6` files) | `src/app/__init__.py` (application-layer exports), `src/app/identity.py` (`DatabricksOboIdentityResolver` & `LocalDevMockIdentityResolver` implementing frozen `IdentityResolverProtocol`, 3-header OBO fail-closed enforcement, `ScopeRegistry`, `enforce_clinic_payer_scope`), `src/app/lakebase.py` (`LakebasePostgresRepository` & `InMemoryLakebaseRepository` implementing frozen `LakebaseRepositoryProtocol`, `OAuthTokenManager`, `DatabricksOAuthM2MTokenProvider`, transaction-local `app.user` RLS), `src/app/analytics_service.py` (zero-Spark-JVM UTC DuckDB OMOP/RCM/CO-45 service with pre-aggregation RLS & `n < 10` suppression, C4/C5 receipt & sanitized EXPLAIN loaders, `--export-parity-receipts` CLI), `src/app/api.py` (`create_app`, `11` `/api/*` routes, JSON `404` `/api/*` catch-alls, `X-Correlation-ID` middleware, `src/app/static/` SPA serving), `src/app/server.py` (registered-port `uvicorn` entrypoint) |
| Canonical Lakebase DDL & Persisted M1 `ci_mini` Parity Receipts (`2` files) | `sql/lakebase_ddl/001_init_lakehouse_apps.sql` (`workbench.lakebase_audit_records`, JSONB payload, composite index, `ENABLE` + `FORCE ROW LEVEL SECURITY` on `app.user`), `docs/migrations/parity_ci_mini_receipts.json` (`3` verified C4 `ParityVerificationReport` receipts) |
| React 19 + TypeScript 5.8 + Vite 6 Workbench SPA (`16` files) | `frontend/package.json`, `frontend/package-lock.json`, `frontend/tsconfig.json`, `frontend/vite.config.ts` (builds directly to gitignored `src/app/static/`), `frontend/index.html`, `frontend/src/main.tsx`, `frontend/src/App.tsx`, `frontend/src/api/client.ts` (relative `/api/...` fetches only), `frontend/src/components/MigrationParityExplorer.tsx`, `frontend/src/components/SparkPerformanceLab.tsx`, `frontend/src/components/OboAuditDrawer.tsx`, `frontend/src/styles/tokens.css`, `frontend/src/styles/primitives.css`, `frontend/src/styles/workbench.css`, `frontend/src/types/api.ts`, `frontend/src/utils/format.ts` |
| Databricks Apps, Dual-Target DABs, Lakeflow SDP, CI & Deployment Docs (`10` files) | `app.yaml` (`0.0.0.0:${DATABRICKS_APP_PORT:-8000}`), `databricks.yml` (`dev_free_edition` & `prod_enterprise`), `resources/workbench.app.yml` (modern `postgres` Lakebase binding), `resources/medallion.pipeline.yml` (`serverless: true`, `continuous: false`), `pipelines/rcm_omop_medallion.py` (offline-typed 12-table Lakeflow SDP entrypoint), `.databricksignore`, `.gitignore`, `.github/workflows/ci.yml` (Ubuntu/OpenJDK 17/`uv` Python 3.12/Node 22/PostgreSQL 17 on port `5434`), `docs/deployment/free_edition_checklist.md`, `README.md` |
| M3 Offline, Live PostgreSQL 17 RLS & Playwright E2E Suites (`6` files) | `tests/m3/conftest.py`, `tests/m3/test_identity_obo.py`, `tests/m3/test_lakebase_pool_and_rls.py`, `tests/m3/test_api_routes.py`, `tests/m3/test_e2e_playwright.py`, `tests/m3/test_packaging_and_ci.py` |
| Phase 8 Architecture Decision Records & Release Receipt (`3` files) | [0005-databricks-apps-obo-rls-and-zero-secret-boundary.md](../adr/0005-databricks-apps-obo-rls-and-zero-secret-boundary.md), [0006-lakebase-oauth-token-rotation-and-free-edition-packaging.md](../adr/0006-lakebase-oauth-token-rotation-and-free-edition-packaging.md), `docs/milestone_receipts/M3_receipt.md` |

## 2. Frozen Fence & Prior-Milestone Integrity

Zero modifications were made to any frozen Milestone M0 fence or prior M0–M2 implementation, SQL, test, or governance file:

- **Frozen M0 Fences (Untouched):** `src/contracts/`, `pyproject.toml`, `uv.lock`, `.importlinter`, `.agents/hooks.json`
- **Prior M0–M2 Modules, SQL, Tests & Governance Docs (Untouched):** `src/config.py`, `tests/conftest.py`, `src/data_gen/`, `src/migrations/`, `src/benchmarks/`, `sql/duckdb_reference/`, `tests/contracts/`, `tests/smoke/`, `tests/m1/`, `tests/m2/`, `docs/benchmarks/`, `docs/adr/0001-local-pyspark-delta-runtime-and-frozen-contracts.md` through `docs/adr/0004-spark-benchmark-telemetry-and-liquid-clustering.md`, and `docs/milestone_receipts/M0_receipt.md` through `docs/milestone_receipts/M2_receipt.md`

## 3. Verified Parity & Benchmark Artifacts Served

The workbench serves authentic, schema-validated parity and benchmark artifacts produced on OpenJDK 17 + PySpark `3.5.10` + Delta Lake `3.3.3`:

- **Persisted M1 `ci_mini` Parity Receipts (`docs/migrations/parity_ci_mini_receipts.json`, `3/3` Passed):**
  - `omop_ancestor_rollup`: `4` reference / `4` candidate rows (`row_count_delta=0`, `$0.00` monetary deltas, `schema_precision_verified=True`, canonical NDJSON SHA-256 match, `passed=True`)
  - `rcm_bitemporal_close`: `2,712` reference / `2,712` candidate rows (`row_count_delta=0`, `$0.00` monetary deltas, `schema_precision_verified=True`, canonical NDJSON SHA-256 match, `passed=True`)
  - `rcm_co45_underpayment`: `559` reference / `559` candidate rows (`row_count_delta=0`, `$0.00` monetary deltas, `schema_precision_verified=True`, canonical NDJSON SHA-256 match, `passed=True`)
- **Persisted M2 `benchmark_1m` Receipts & Sanitized Physical Plans (`docs/benchmarks/`):** Serves all `9` frozen C5 `BenchmarkRunReceipt` records (`docs/benchmarks/benchmark_1m_receipts.json` at `1,200,000` claim lines, `0` B disk spill, exact cross-variant row and SHA-256 parity) paired with all `9` fail-closed `<REDACTED_PATH>`-sanitized post-execution `EXPLAIN FORMATTED` plans (`docs/benchmarks/plans/*.explain.txt`).

## 4. Independent Cold-Start Audit & Remediation Cycle

- **Initial Cold-Start Adversarial Audit Findings:** Following parallel module implementation in the primary implementation session, an independent cold-start adversarial audit inspected the M3 codebase and identified `4` blocking defects alongside minor `S2` / Delta UI label polish:
  1. Missing HTTP `401` rejection when `X-Forwarded-Access-Token` was absent or blank in `ENV=databricks` (`src/app/identity.py`).
  2. `pytest.approx` usage in a deterministic token-expiration unit test (`tests/m3/test_lakebase_pool_and_rls.py`).
  3. Cross-user or blank `owner_email` on `POST /api/lakebase/records` returning HTTP `422` instead of HTTP `403 Forbidden` (`src/app/api.py`).
  4. Bronze OMOP Parquet filename mismatch in `pipelines/rcm_omop_medallion.py` (`omop_concept*.parquet` vs canonical `concept.parquet` and `concept_ancestor.parquet` under `data/generated/ci_mini/`).
- **Remediation & Independent Cold-Start Re-Audit (`VERDICT: APPROVED`):** All `4` blocking defects and the minor `S2` / Delta label polish were remediated and locked down with explicit regression tests (including on-disk `ci_mini` Bronze subpath verification, missing/blank `X-Forwarded-Access-Token` HTTP `401` assertions, exact deterministic clock checks, and `403` vs `422` `POST /api/lakebase/records` tests). An independent cold-start re-audit executed `13/13` unseen `ENV=databricks` adversarial security probes—all passing—and issued **`VERDICT: APPROVED`** (`0` blocking defects).

## 5. Independent 9-Point Native-Terminal Verification Gate (`9/9 PASS`)

| # | Gate Check | Verified Result |
| :-- | :-- | :-- |
| 1 | Locked Python & frontend static build (`uv` + `npm` / `tsc` / `vite`) | `uv sync --locked --offline` (`47` packages); `npm --prefix frontend ci`, `tsc --noEmit`, `vite build` -> `src/app/static/` (`36` modules) |
| 2 | Lint & formatting (`ruff check .` & `ruff format --check .`) | `All checks passed!`; `65` files formatted |
| 3 | Strict static type checking (`basedpyright src tests pipelines`) | `0` errors, `0` warnings, `0` notes |
| 4 | Layered architecture contracts (`lint-imports`) | `4` contracts kept, `0` broken (`30` files / `78` dependencies) |
| 5 | Full offline test suite (`pytest -m "not live"`) | `148` passed in `2.27s` |
| 6 | Full live M0–M3 test suite (`pytest -m live`) | `27` passed in `151.70s` -> **`175/175` total tests passing** (including live PostgreSQL 17.12 `127.0.0.1:5434/lakehouse_apps` ephemeral-schema RLS CRUD and headless Playwright Chromium E2E on `127.0.0.1:8120` with `0` console errors and `0` page errors) |
| 7 | Monetary precision, zero-PHI & test determinism scan | `0` `FloatType` / `DoubleType` AST hits, `0` SSN hits, `0` `pytest.approx` hits |
| 8 | Public repository & model-neutral hygiene scan | `0` local path, file-URI, secret-prefix, personal-email/username, cloud workspace-URL, legacy-port, or internal model/workflow tone leaks |
| 9 | Host runtime teardown & platform doctor (`doctor-64a2c00df054`) | `0` orphaned Spark JVMs; `127.0.0.1:8120` free; `lakehouse_apps` clean (`0` residual user tables/schemas); Project 0 live doctor (`doctor-64a2c00df054`): `Overall (standard): PASS`, `spark_active=False`, `postgres_17` `HEALTHY`, `port_8120_free` `HEALTHY` |

## 6. Parked Post-v1.0.0 Non-Blocking Notes

1. Upstream `StarletteDeprecationWarning` (`httpx` -> `httpx2` transition internal to `starlette.testclient`) under the frozen post-M0 `uv.lock` dependency graph.
2. `1` dev-toolchain `npm audit` critical advisory in frontend build tooling (build-time dev dependency only; excluded from the runtime `src/app/static/` bundle).
3. Upgrading `pipelines/rcm_omop_medallion.py` Bronze readers from batch `spark.read.parquet` to Auto Loader (`cloudFiles`) / `spark.readStream` for live streaming cloud ingestion.
