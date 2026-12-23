# Databricks Free Edition ($0.00) Deployment Checklist

This checklist governs deploying `lakehouse-pyspark-migration-kit` onto Databricks Free Edition at `$0.00` cloud spend using Databricks Asset Bundles (`databricks.yml`), Databricks Apps (`app.yaml`, `resources/workbench.app.yml`), Lakebase Autoscaling PostgreSQL 17, and serverless Lakeflow Spark Declarative Pipelines (`resources/medallion.pipeline.yml`).

## 1. Free Edition Resource Budget Envelope

| Platform Resource | Free Edition Slot Budget | Repository Configuration & Operational Guardrail |
| :-- | :-- | :-- |
| **Databricks Apps** | **Slot 1 / 3** | `resources/workbench.app.yml` deploys `migration_workbench` (`app_name: lhk-${workspace.current_user.domain_friendly_name}`, staying within the 30-character Databricks Apps limit). Free Edition apps auto-stop after **24 hours** of inactivity and cold-start on the next visit; `app.yaml` binds `0.0.0.0:${DATABRICKS_APP_PORT:-8000}`. |
| **Shared Lakebase Autoscaling (PostgreSQL 17)** | **Slot 1 / 1** | Bound via the modern `postgres` resource key (`CAN_CONNECT_AND_CREATE`) targeting `lakehouse_apps` (`workbench.lakebase_audit_records`). Uses `LAKEBASE_AUTH_MODE=oauth_token_pool` for automatic OAuth M2M token rotation without static database passwords. Never touch sibling databases. |
| **Lakeflow Spark Declarative Pipelines (SDP)** | **1 active per type (Triggered)** | `resources/medallion.pipeline.yml` sets `serverless: true` and `continuous: false` (`edition: ADVANCED`, `channel: CURRENT`), running sequentially as a triggered batch pipeline targeting Unity Catalog `workspace.rcm_omop_dev` in `dev_free_edition` with `CLUSTER BY AUTO` parity. |
| **AI Search / Vector Search** | **Slot 0 / 1 (Untouched)** | Strictly zero LLM endpoints, zero Vector Search indexes, and zero AI Gateway dependencies in this kit. |

## 2. Pre-Deploy Build & Verification Gate

Run all checks locally from the repository root before packaging or deploying:

- [ ] **1. Sync locked Python 3.12 dependencies:**
  ```bash
  uv sync --locked
  ```
- [ ] **2. Run static analysis, architecture contracts, and offline tests:**
  ```bash
  uv run ruff check .
  uv run ruff format --check .
  uv run basedpyright src tests pipelines
  uv run lint-imports
  uv run pytest -v -m "not live"
  ```
- [ ] **3. Build the production React frontend static bundle:**
  ```bash
  npm --prefix frontend ci && npm --prefix frontend run typecheck && npm --prefix frontend run build
  ```
- [ ] **4. Verify the compiled SPA entrypoint exists for Databricks Apps bundling:**
  ```bash
  test -f src/app/static/index.html
  ```
  `src/app/static/` is excluded from Git (`.gitignore`) and intentionally **retained** by `.databricksignore` so `databricks bundle deploy` uploads the compiled frontend alongside `src/` and `app.yaml`.
- [ ] **5. Verify `.databricksignore` hygiene:** confirm `.venv/`, `frontend/node_modules/`, `tests/`, `data/`, `.git/`, `.env`, `mlruns/`, `mlartifacts/`, and `spark-warehouse/` are excluded so bundle uploads remain fast and clean.

## 3. Workspace Authentication & Bundle Validation

Never commit workspace hostnames, personal access tokens, or OAuth client secrets into `databricks.yml` or `app.yaml`.

- [ ] **1. Authenticate the Databricks CLI using an OAuth profile or environment variables:**
  ```bash
  databricks auth login --profile free-edition
  ```
- [ ] **2. Validate the Free Edition bundle target:**
  ```bash
  databricks bundle validate -t dev_free_edition --profile free-edition
  ```
  Confirm the rendered `app_name` (`lhk-<domain-friendly-name>`) is `<= 30` lowercase alphanumeric/hyphen characters and that `resources/workbench.app.yml` binds the Lakebase `postgres` resource (not the retired Provisioned `database` key).

## 4. Free Edition Deployment Sequence

- [ ] **1. Provision or verify the shared Lakebase Autoscaling project (`1/1`):**
  - Confirm project `lakehouse-migration-kit`, branch `dev` (or override `--var="lakebase_project=..." --var="lakebase_branch=..."`), and database `lakehouse_apps` exist in the workspace.
  - Apply `sql/lakebase_ddl/001_init_lakehouse_apps.sql` once against `lakehouse_apps` to create `workbench.lakebase_audit_records`, its composite index, and `ENABLE` / `FORCE ROW LEVEL SECURITY` scoped by `app.user`.
- [ ] **2. Deploy the Databricks Asset Bundle (`dev_free_edition`):**
  ```bash
  databricks bundle deploy -t dev_free_edition --profile free-edition
  ```
- [ ] **3. Trigger the Lakeflow SDP medallion pipeline sequentially (1 active per type):**
  ```bash
  databricks bundle run rcm_omop_medallion -t dev_free_edition --profile free-edition
  ```
  Wait for the triggered run (`continuous: false`) to finish before starting another pipeline update so Free Edition concurrency limits are never exceeded.
- [ ] **4. Start the Databricks App (`Slot 1/3`) and verify OBO fail-closed governance:**
  ```bash
  databricks bundle run migration_workbench -t dev_free_edition --profile free-edition
  ```
  - Configure `OBO_SCOPE_MAP_JSON` in the App runtime environment for authorized workspace users; unmapped users fail closed with empty clinic/payer scopes (`[]`).
  - Confirm `LAKEBASE_AUTH_MODE=oauth_token_pool` rotates short-lived OAuth tokens automatically without any static password environment variables.
  - Note: after **24 hours** of idle time on Free Edition, Databricks automatically stops the app container; reopening the app URL or re-running `databricks bundle run migration_workbench -t dev_free_edition` brings it back online without re-deploying.

## 5. Promoting to Enterprise Production (`prod_enterprise`)

When promoting to a governed enterprise Databricks workspace:

1. Build and verify `src/app/static/index.html` using the exact pre-deploy build command in Section 2.
2. Validate and deploy the production target:
   ```bash
   databricks bundle validate -t prod_enterprise --profile enterprise-prod
   databricks bundle deploy -t prod_enterprise --profile enterprise-prod
   ```
3. `prod_enterprise` switches to `mode: production`, `app_name: lakehouse-migration-kit`, Unity Catalog `healthcare_lakehouse.rcm_omop_medallion`, and Lakebase branch `production` while keeping `serverless: true`, `continuous: false`, ANSI SQL, UTC timezone, and fail-closed `DATABRICKS_OBO` governance unchanged.
