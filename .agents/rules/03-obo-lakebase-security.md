---
description: "Fail-closed On-Behalf-Of (OBO) identity resolution, row-level security, and Lakebase zero-secret database boundaries."
---

# OBO Identity and Lakebase Security

## Fail-Closed OBO Identity
- In `DATABRICKS_OBO` mode, `fail_closed_enforced` MUST be `True`. Missing, malformed, or unverified identity headers must fail closed (HTTP 401/403), never falling back to a default user or mock principal.
- Never persist, return, or log raw forwarded OAuth/OBO access tokens. Record only boolean telemetry (`has_forwarded_access_token`).
- Scope every Lakebase read and write strictly by the resolved `OboPrincipalContext` (`owner_email`, `allowed_clinic_ids`, `allowed_payer_ids`).

## Lakebase Database & Zero-Secret Boundary
- Local Lakebase mirror connects exclusively to `127.0.0.1:5434`, database `lakehouse_apps`.
- Never connect to, query, or mutate `mlflow_db`, `lakebase_sessions`, or `prior_auth`.
- Read `LAKEBASE_POSTGRES_USER` (defaulting to `lakebase_admin`) and `LAKEBASE_POSTGRES_PASSWORD` strictly from runtime environment variables into memory (`SecretStr`).
- Never hardcode credentials, tokens, or workspace URLs (`*.cloud.databricks.com`), and never expose passwords in exceptions, `repr()`, or logs.
