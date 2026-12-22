# Milestone M0 Completion Receipt

- **Milestone:** M0 — Governance, Frozen Contracts, Local Runtime Foundation & Deterministic Corpus
- **Date:** 2026-12-22
- **Branch:** `main`
- **Target Freeze Tag:** `m0-contracts-frozen` *(Git commit and tag authority remains with the human engineer in Native macOS Terminal)*

## 1. Scope & Deliverables Inventory

| Area | Deliverables |
| :-- | :-- |
| Governance & Guardrails | `AGENTS.md`, `.agents/rules/01-contracts-and-fences.md` through `04-workstation-hygiene.md`, `.agents/hooks.json` (`shell-guard`, `data-leakage-guard`, `contract-immutability-guard`), `.importlinter` (4 architecture contracts), `.gitignore` |
| Frozen Contracts & Protocols | `src/contracts/__init__.py`, `src/contracts/schemas.py` (AST-pure Pydantic v2 C1–C8 contracts + exact 2dp `MoneyDecimal`), `src/contracts/protocols.py` (4 `@runtime_checkable` Protocols: `MigrationEngineProtocol`, `BenchmarkRunnerProtocol`, `IdentityResolverProtocol`, `LakebaseRepositoryProtocol`) |
| Runtime Config & Packaging | `src/config.py` (`AppSettings`, `LakebaseCredentials`, `load_runtime_config()`, `load_lakebase_credentials()`), `pyproject.toml`, `uv.lock`, `docker/spark-dbr.Dockerfile`, layered package roots (`src/app/`, `src/benchmarks/`, `src/migrations/`) |
| Deterministic Zipfian & OMOP Generator | `src/data_gen/__init__.py`, `src/data_gen/generator.py`, `src/data_gen/skew_profile.py`, `src/data_gen/omop_vocab.py` (`PCG64(202701)`, `ci_mini` & `benchmark_1m` profiles, integer-cent `decimal128(18, 2)` Parquet output, Zipfian skew, bi-temporal close months, CO-45 underpayment clusters, 7/15/30/31-day readmission chains + overlapping transfers, 5-level OMOP DAG) |
| Contract, AST & Live Smoke Tests | `tests/conftest.py`, `tests/contracts/test_ast_purity.py`, `tests/contracts/test_schemas_c1_c8.py`, `tests/smoke/test_skew_generator.py`, `tests/smoke/test_pyspark_delta_smoke.py` |
| Architecture Decision Records & Receipt | [0001-local-pyspark-delta-runtime-and-frozen-contracts.md](../adr/0001-local-pyspark-delta-runtime-and-frozen-contracts.md), [0002-deterministic-zipfian-skew-and-bitemporal-corpus.md](../adr/0002-deterministic-zipfian-skew-and-bitemporal-corpus.md), `docs/milestone_receipts/M0_receipt.md` |

## 2. Frozen Fences (Locked at Tag `m0-contracts-frozen`)

The following five paths are frozen post-M0, guarded at runtime by `contract-immutability-guard` in `.agents/hooks.json`, and require explicit human approval before modification:

- `src/contracts/`
- `pyproject.toml`
- `uv.lock`
- `.importlinter`
- `.agents/hooks.json`

## 3. Registered Local Runtime Topology

- **App preview:** `127.0.0.1:8120` (cloud deployments use `DATABRICKS_APP_PORT`, default `8000`)
- **Lakebase mirror (OrbStack PostgreSQL 17):** `127.0.0.1:5434`, database `lakehouse_apps` exclusively
- **Shared MLflow 3 tracking:** `http://127.0.0.1:5050`
- **Ephemeral Spark Driver UI:** `127.0.0.1:4040` (released immediately via explicit `try/finally spark.stop()`)

## 4. Verification Summary

### Live PreToolUse Hook Proof (`7/7` Blocked)

- Verified `7/7` probes blocked after widening the `dapi` regex in `.agents/hooks.json` to `da[p]i[0-9A-Za-z_-]{4,}`:
  - `4` `shell-guard` probes blocked
  - `2` `data-leakage-guard` probes blocked
  - `1` `contract-immutability-guard` probe blocked

### Independent Cold-Start Audit

- **Result:** `VERDICT: APPROVED`
- **Reviewer:** Distinct high-reasoning auditor model in a fresh session reviewing the deliverables authored by the primary implementation model.

### 9-Point Native Terminal Red-Gate (`9/9 PASS`)

| # | Gate Check | Verified Result |
| :-- | :-- | :-- |
| 1 | Locked offline dependency sync (`uv sync --locked --offline`) | PASS |
| 2 | Lint & formatting (`ruff check` / `ruff format --check`) | Clean |
| 3 | Strict static type checking (`basedpyright`) | `0` errors, `0` warnings |
| 4 | Layered architecture contracts (`lint-imports`) | `4` kept / `0` broken |
| 5 | Offline contract, AST & generator tests (`pytest`) | `18` passed in `0.75s` |
| 6 | Live host runtime smoke probes (`pytest -m live`) | `2` passed in `11.03s` (OpenJDK 17 PySpark/Delta ACID `DecimalType(18, 2)` `MERGE` roundtrip; non-mutating PostgreSQL 17 `127.0.0.1:5434/lakehouse_apps` probe) |
| 7 | Monetary precision & PHI scan | Zero `FloatType` / `DoubleType` / PHI hits |
| 8 | Public repository hygiene scan | Zero concrete user-home path, secret-prefix, or legacy-port leaks |
| 9 | Host runtime hygiene | Zero orphaned Spark JVMs; `127.0.0.1:8120` free |

### Empirical `benchmark_1m` Skew Calibration Check

- `benchmark_1m` (`1,200,000` claim lines, `2,500` `payer_provider_key` pairs, `PCG64(202701)`, `alpha=1.35`): top-2 hot-key share `0.4239` (within `0.35–0.45` target) and max-to-median frequency ratio `14,032.08x` (`>= 100x` target).

## 5. Parked Non-Blocking Follow-Ups (Zero M0 Freeze Impact)

1. Review the ~1.5% L4 shortcut bucket wrap in `src/data_gen/omop_vocab.py` during M1 if strict transitive-closure assertions are added (unfrozen module).
2. Expand `tests/smoke/test_skew_generator.py` in M1/M2 to assert `CO-45` underpayment invariants on generated Parquet rows and `benchmark_1m` spec dimensions directly.
3. Align `docker/spark-dbr.Dockerfile` to install directly from `uv.lock` via `uv sync --frozen` in a later milestone.
