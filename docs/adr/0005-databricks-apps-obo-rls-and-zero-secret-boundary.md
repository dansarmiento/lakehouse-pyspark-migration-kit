# ADR-0005: Fail-Closed Databricks Apps OBO Identity, Row-Level Security, and Zero-Secret SPA Boundary

- **Status:** Accepted — Milestone M3
- **Date:** 2026-12-22

## Context

Milestones M0 through M2 established the frozen AST-pure domain contracts (`src/contracts/`), deterministic Zipfian and bi-temporal healthcare Revenue Cycle Management (RCM) and OMOP Common Data Model (CDM) corpus (`src/data_gen/`), penny-exact DuckDB-vs-PySpark migration parity (`src/migrations/`), and four-scenario PySpark/Delta performance telemetry (`src/benchmarks/`). Milestone M3 exposes parity verification artifacts, interactive RCM/OMOP clinical-financial analytics, sanitized Catalyst/AQE `EXPLAIN FORMATTED` plan comparisons, and principal-scoped Lakebase audit persistence through a FastAPI + React/TypeScript workbench (`src/app/` and `frontend/`) deployed to Databricks Apps (`app.yaml`, binding `DATABRICKS_APP_PORT` default `8000`) and previewed locally on `127.0.0.1:8120`.

Interactive healthcare analytics applications deployed behind reverse-proxy identity gateways fail security review when four hazards are left unguarded:

1. **Silent Identity Fallback or Raw Bearer Token Leakage:** Falling back to an ambient Service Principal or default user when Databricks Apps proxy headers are missing or blank breaks On-Behalf-Of (OBO) user attribution, while storing, logging, or echoing raw `X-Forwarded-Access-Token` values creates credential-exfiltration exposure.
2. **Cross-Environment Mock Persona Bleed:** Leaving local development persona headers (`X-Local-Dev-Persona`) or mock-override environment flags (`FORCE_LOCAL_DEV_MOCK`) active or reachable in cloud `ENV=databricks` deployments permits trivial identity spoofing.
3. **Post-Aggregation RLS Leakage, Small-Cell Re-Identification, or HTTP JVM Contention:** Applying Row-Level Security (RLS) clinic/payer predicates after OMOP `concept_ancestor` rollups leaks out-of-scope patient counts and spend; omitting `n < 10` small-cell suppression risks clinical cohort re-identification; floating-point serialization violates the `$0.00` Monetary Precision Law; and starting a `SparkSession` on HTTP request threads contends for memory and ephemeral port `127.0.0.1:4040`.
4. **Browser Secret Exposure & Cloud Static-Directory Stripping:** Embedding tokens, workspace hostnames, or external CDN scripts/fonts inside the browser bundle violates air-gapped zero-secret posture, while compiling frontend assets into `dist/` triggers standard Python and Databricks Apps upload exclusions.

## Decision

### 1. Fail-Closed Databricks Apps OBO Identity Resolution (`src/app/identity.py`)

We implement strict fail-closed request authentication conforming to the frozen `@runtime_checkable` `IdentityResolverProtocol` (`src/contracts/protocols.py`) and emitting immutable C6 `OboPrincipalContext` models (`ConfigDict(extra="forbid", frozen=True)`):

- **Mandatory Three-Header Enforcement in `ENV=databricks`:** `DatabricksOboIdentityResolver.resolve_principal()` normalizes incoming HTTP header names case-insensitively and requires non-blank values for all three Databricks Apps forwarded identity headers:
  1. `X-Forwarded-Email` (stripped and normalized to lowercase)
  2. `X-Forwarded-User` (stripped non-empty workspace user identifier)
  3. `X-Forwarded-Access-Token` (stripped non-empty forwarded OAuth bearer token)
  Missing or whitespace-only values on **any** of the three headers immediately raise `AuthenticationError` (mapped to HTTP `401 Unauthorized` with `error_code="AUTHENTICATION_REQUIRED"`), with **zero silent Service Principal, anonymous, or default-persona fallback**.
- **Immediate Bearer Token Discard:** Inside `resolve_principal()`, `X-Forwarded-Access-Token` is evaluated strictly for boolean non-blank presence and discarded immediately. `OboPrincipalContext` records only `has_forwarded_access_token=True`, `auth_mode="DATABRICKS_OBO"`, and `fail_closed_enforced=True`. Raw forwarded access tokens are never retained on domain objects, persisted to Lakebase, written to logs, interpolated into exception messages, or echoed in HTTP responses.

### 2. Strict Cloud vs Local Environment Isolation

We enforce a hard architectural wall between cloud `DATABRICKS_OBO` authentication and local synthetic preview personas:

- **Zero Mock Code Paths in `DatabricksOboIdentityResolver`:** `DatabricksOboIdentityResolver` contains zero references to `LOCAL_DEV_MOCK` or `X-Local-Dev-Persona`. Any request to `ENV=databricks` carrying a spoofed `X-Local-Dev-Persona` header without valid forwarded Databricks OBO headers fails closed with HTTP `401`.
- **Startup `FORCE_LOCAL_DEV_MOCK` Kill-Switch Rejection:** `build_identity_resolver()` inspects `FORCE_LOCAL_DEV_MOCK` during application startup and raises `RuntimeError` immediately if set to a truthy value (`1`, `true`, `yes`, `on`) while `config.env == "databricks"`.
- **Cloud-Gated Persona Metadata & OpenAPI Surface:** When `config.env == "databricks"`, `GET /api/principal` returns `persona_switching_enabled=False`, `active_persona_key=None`, and `available_personas=[]`, and `create_app()` disables interactive OpenAPI routes (`docs_url=None`, `redoc_url=None`, `openapi_url=None`).
- **Deterministic Synthetic Preview Personas (`ENV=local` Exclusively):** `LocalDevMockIdentityResolver` is constructed solely when `config.env == "local"` (`auth_mode="LOCAL_DEV_MOCK"`, `fail_closed_enforced=False`), resolving `X-Local-Dev-Persona` (defaulting to `regional_director` and rejecting unknown persona keys with HTTP `401`) across three deterministic synthetic presets calibrated on `ci_mini` (`seed=202701`):
  1. `regional_director` (`regional.director@synthetic.lakehouse.local`): full synthetic network access across all `24` clinics (`SYN-CLN-001..SYN-CLN-024`) and all `50` payers (`SYN-PAY-0001..SYN-PAY-0050`).
  2. `clinic_analyst` (`clinic.analyst@synthetic.lakehouse.local`): scoped subset (`SYN-CLN-001`, `SYN-CLN-002` and `SYN-PAY-0001`, `SYN-PAY-0002`), returning `3,483` RCM claim lines, `292` active `CO-45` underpaid lines, and exercising genuine `n < 10` OMOP small-cell suppression (`2` suppressed cohorts: Sepsis `n=8` and Diabetes mellitus `n=9`; `2` visible cohorts: COPD `n=11` and Heart failure `n=12`).
  3. `unscoped_auditor` (`unscoped.auditor@synthetic.lakehouse.local`): empty clinic and payer grants `((), ())`, verifying fail-closed zero-row visibility and HTTP `403` out-of-scope filter rejection locally.

### 3. Defense-in-Depth Row-Level Security & Zero-Spark UTC DuckDB Analytics (`src/app/analytics_service.py`, `src/app/api.py`)

We enforce principal-scoped RLS across both analytical queries and Lakebase audit mutations without ever invoking a Spark JVM on HTTP threads:

- **Fail-Closed Cloud Scope Registry (`OBO_SCOPE_MAP_JSON`):** `ScopeRegistry.from_env()` parses email-to-scope grants into immutable `PrincipalScope(allowed_clinic_ids, allowed_payer_ids)` entries, rejecting malformed JSON or unknown keys at startup. Authenticated cloud principals absent from `OBO_SCOPE_MAP_JSON` resolve fail-closed to empty clinic and payer tuples `((), ())`.
- **Strict `401` Preceding `403` & Explicit Filter Validation (`enforce_clinic_payer_scope()`):** FastAPI dependency injection resolves `PrincipalDep` prior to route execution so missing or invalid credentials always return HTTP `401` before any authorization check runs. Once authenticated, any explicit `clinic_id` or `payer_id` filter outside `principal.allowed_clinic_ids` or `principal.allowed_payer_ids` (including any explicit filter probe by a zero-scope principal) raises `AuthorizationError` -> HTTP `403 Forbidden` (`error_code="FORBIDDEN"`). Unfiltered queries by zero-scope principals short-circuit cleanly to `rows=()` and `$0.00` totals.
- **Zero-Spark-JVM UTC DuckDB HTTP Execution:** In compliance with the Zero-Spark HTTP Law, `LakehouseAnalyticsService` serves `GET /api/analytics/omop`, `GET /api/analytics/rcm-close`, and `GET /api/analytics/co45` exclusively through ephemeral in-memory DuckDB connections enforcing and verifying `SET TimeZone = 'UTC'` over `ci_mini` Parquet artifacts (`hive_partitioning=False`), alongside pre-computed C4 parity receipts (`docs/migrations/parity_ci_mini_receipts.json`), C5 `benchmark_1m` receipts (`docs/benchmarks/benchmark_1m_receipts.json`), and fail-closed sanitized `EXPLAIN FORMATTED` plans (`docs/benchmarks/plans/*.explain.txt`). No `SparkSession` is constructed or imported on any HTTP code path (`SparkSession` execution exists strictly in the offline `python -m src.app.analytics_service --export-parity-receipts` CLI wrapped in `try: ... finally: spark.stop()`).
- **Pre-Aggregation RLS, `n < 10` Small-Cell Suppression & Exact `Decimal(18, 2)`:** Parameterized `clinic_id = ANY($allowed_clinics)` and `payer_id = ANY($allowed_payers)` predicates filter both `encounters` and `claims` *before* OMOP `concept_ancestor` hierarchy joins, bi-temporal UTC month-end cutoff rollups, or `CO-45` fee-schedule joins execute. OMOP cohort queries enforce `min_cell_size >= 10` (default `10`), setting `suppressed=True` and `distinct_patient_count=None` whenever `0 < raw_patient_count < min_cell_size`. Every currency column is computed as `DECIMAL(18, 2)` and validated through `_quantize_money()` and `MoneyDecimal` (rejecting `float` and normalizing `-0.00` to `0.00`).
- **Owner-Scoped Audit Mutation Semantics (`403` vs `422`):** `CreateLakebaseRecordRequest` (`POST /api/lakebase/records`) enforces `ConfigDict(extra="forbid", frozen=True)`. Unknown JSON payload fields fail Pydantic schema validation with HTTP `422 Unprocessable Content` (`error_code="VALIDATION_ERROR"`), whereas authenticated requests supplying a blank `owner_email` or an `owner_email` belonging to another user raise `AuthorizationError` -> HTTP `403 Forbidden`. `DELETE /api/lakebase/records/{record_id}` scopes deletions strictly to `principal.user_email`, returning HTTP `404` when a target UUID does not exist or belongs to a different principal.

### 4. Zero-Secret SPA Boundary & Deterministic API Routing (`frontend/`, `src/app/static/`, `src/app/api.py`)

We isolate the browser frontend as a self-contained, zero-secret static asset bundle served directly by FastAPI:

- **`src/app/static/` Compilation Target:** `frontend/vite.config.ts` compiles the React 19 + TypeScript 5.8 + Vite 6 single-page application into `src/app/static/` (`emptyOutDir: true`, `sourcemap: false`). Targeting `src/app/static/` avoids default Databricks Apps and Python tooling exclusions on `dist/`; `.gitignore` keeps compiled assets out of Git while `.databricksignore` intentionally retains `src/app/static/` for bundle deployment.
- **Relative `/api/...` Fetches & Zero External CDNs:** `frontend/src/api/client.ts` issues strictly relative `/api/...` `fetch()` requests (sending `X-Local-Dev-Persona` only when local persona switching is enabled by `/api/principal`) and stores zero tokens, secrets, or workspace URLs. `frontend/index.html` and `frontend/src/styles/{tokens,primitives,workbench}.css` load zero external CDN scripts, stylesheets, or web fonts.
- **Explicit JSON `404` API Catch-All & `X-Correlation-ID` Propagation:** `src/app/api.py` mounts catch-all routes on `/api` and `/api/{unknown_path:path}` prior to the SPA fallback route (`/{full_path:path}`, which enforces `Path.is_relative_to(resolved_static_dir)` path-traversal protection and returns HTTP `503 FRONTEND_NOT_BUILT` if `src/app/static/index.html` is missing). Unknown `/api/*` paths therefore always return structured `ErrorResponse` JSON (`HTTP 404`, `error_code="NOT_FOUND"`) rather than `index.html`. HTTP middleware validates incoming `X-Correlation-ID` headers (`^[A-Za-z0-9._:-]{1,128}$`) or generates a UUIDv4, echoing `X-Correlation-ID` on every response and attaching it to `OboPrincipalContext`.

## Consequences

### Positive

- **Unbypassable Cloud OBO Accountability:** Requiring all three forwarded proxy headers (`X-Forwarded-Email`, `X-Forwarded-User`, `X-Forwarded-Access-Token`) while immediately discarding raw bearer tokens eliminates both silent privilege fallback and token-persistence risk.
- **Mechanical Cloud/Local Separation:** Startup `FORCE_LOCAL_DEV_MOCK` rejection and zero local-persona code inside `DatabricksOboIdentityResolver` ensure local preview conveniences cannot leak into `ENV=databricks`.
- **Millisecond Zero-JVM Analytics with Exact Privacy & Currency Guarantees:** Pre-aggregation DuckDB RLS predicates preserve `Decimal(18, 2)` `$0.00` precision and dynamic `n < 10` small-cell suppression without spawning Spark JVMs inside the web process.
- **Self-Contained Air-Gapped SPA Deployment:** Relative `/api/...` calls, zero external CDNs, and `src/app/static/` bundling allow identical single-origin serving locally (`127.0.0.1:8120`) and on Databricks Apps (`DATABRICKS_APP_PORT`, default `8000`).

### Trade-Offs, Constraints & Parked Notes

- **Pre-Deploy Static Build Step:** Because `src/app/static/` is excluded from Git via `.gitignore`, operators and CI pipelines run `npm --prefix frontend ci && npm --prefix frontend run typecheck && npm --prefix frontend run build` before `databricks bundle deploy` (documented in `docs/deployment/free_edition_checklist.md`).
- **Explicit Cloud Scope Provisioning:** Authenticated workspace users not listed in `OBO_SCOPE_MAP_JSON` intentionally receive empty clinic/payer scopes (`rows=()`, `$0.00` totals, and HTTP `403` on explicit clinic/payer filter probes) until granted scope entries.

## Verification Evidence

- **Offline Identity, API Route & Adversarial Security Suites:** `tests/m3/test_identity_obo.py` and `tests/m3/test_api_routes.py` (part of `148` passing offline tests in `2.27s`) verify case-insensitive 3-header OBO enforcement, missing/blank `X-Forwarded-Access-Token` HTTP `401` rejection, zero raw token retention, `FORCE_LOCAL_DEV_MOCK` `RuntimeError` in `ENV=databricks`, `401`-before-`403` precedence, pre-aggregation RLS and `n < 10` OMOP suppression across personas, `403` vs `422` `POST /api/lakebase/records` validation, JSON `404` on unknown `/api/*` paths, `X-Correlation-ID` propagation, and AST checks confirming zero `SparkSession` imports in HTTP handlers.
- **Independent Cold-Start Re-Audit Security Probes (`13/13` PASS):** An independent cold-start adversarial re-audit executed `13` unseen `ENV=databricks` security probes covering spoofed persona headers, missing/blank forwarded OBO headers, cross-user audit mutations, and out-of-scope clinic/payer filters, issuing `VERDICT: APPROVED`.
- **Live Headless Playwright Chromium E2E Suite:** `tests/m3/test_e2e_playwright.py` passes against live `uvicorn` on `127.0.0.1:8120` backed by PostgreSQL 17.12 (`127.0.0.1:5434/lakehouse_apps`), verifying all three workbench tabs, local persona switching, OMOP `n < 10` `[SUPPRESSED n<10]` rendering, saved preset persistence across full page reloads, zero raw token leakage, `0` console errors, `0` page errors, and `0` external network requests. Companion Lakebase OAuth token rotation and Free Edition packaging decisions are documented in [0006-lakebase-oauth-token-rotation-and-free-edition-packaging.md](0006-lakebase-oauth-token-rotation-and-free-edition-packaging.md), and full release verification receipts are recorded in [M3_receipt.md](../milestone_receipts/M3_receipt.md).
