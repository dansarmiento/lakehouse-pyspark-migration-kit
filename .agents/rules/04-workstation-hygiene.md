---
description: "00A registered ports, cross-repo isolation, explicit Spark JVM teardown, and secret/path hygiene."
---

# Workstation Hygiene

## 00A Registered Ports
- App preview (local): `127.0.0.1:8120` (cloud uses `DATABRICKS_APP_PORT`, defaulting to `8000`; never hardcode `8080`).
- Shared OrbStack PostgreSQL 17 (Lakebase mirror): `127.0.0.1:5434`, database `lakehouse_apps` exclusively.
- Shared MLflow 3 tracking URI: `http://127.0.0.1:5050`.
- Ephemeral Spark Driver UI: `127.0.0.1:4040`.
- Untouched sibling services (zero LLM calls in Project 2): `18091`, `4000`, `6007`, `8110`.

## Cross-Repository & System Boundaries
- Never read, mutate, or reference sibling repositories (`databricks-local-platform-mirror`, `databricks-hls-prior-auth-agent`, `ClinicalPrism`, `ClinicalFinanceAnalytics`).
- Never execute `sudo`, `sysctl`, or daemon restarts (`docker restart`, `brew services restart`).

## Explicit Spark JVM Teardown
- Wrap every `SparkSession` usage in `try: ... finally: spark.stop()` so local JVMs exit cleanly and release port `4040` and memory.

## Path, Secret & Python Tooling Hygiene
- Never write concrete local user home paths, `file://` home URIs, secrets (`sk-`, `AIza`, `dapi`), or `*.cloud.databricks.com` URLs into repository files.
- Execute Python scripts, linters, typecheckers, and tests via `uv run` / `uvx`; never install packages into system Python.
