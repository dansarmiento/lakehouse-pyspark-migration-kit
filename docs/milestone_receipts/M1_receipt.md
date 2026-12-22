# Milestone M1 Completion Receipt

- **Milestone:** M1 — DuckDB Reference Parity, PySpark/Delta Workload Migrations & Lakeflow Portability
- **Date:** 2026-12-22
- **Branch:** `feat/m1-pyspark-migration` *(Git commit, merge, and tag authority remains with the human engineer in Native macOS Terminal)*

## 1. Scope & Delivered Artifacts

| Area | Deliverables |
| :-- | :-- |
| DuckDB Reference SQL (`3` files) | `sql/duckdb_reference/omop_ancestor_rollup.sql`, `sql/duckdb_reference/rcm_bitemporal_close.sql`, `sql/duckdb_reference/rcm_co45_underpayment.sql` |
| PySpark/Delta Migrations & Lakeflow Portability (`7` files) | `src/migrations/__init__.py`, `src/migrations/transforms.py` (AST-pure DataFrame transforms & UTC exclusive cutoff helper), `src/migrations/omop_rollup.py` (OMOP `concept_ancestor` rollup runtime wrapper & Spark UTC/ANSI session lifecycle), `src/migrations/rcm_bitemporal.py` (single-commit atomic SCD-2 Delta `MERGE`, `BitemporalMergeReceipt`, non-retroactive close reader), `src/migrations/co45_underpayment.py` (`CO-45` effective-dated fee-schedule underpayment isolation), `src/migrations/lakeflow_spec.py` (zero-`dlt` Pydantic v2 Bronze/Silver/Gold medallion catalog, Liquid Clustering & Unity Catalog `CLUSTER BY AUTO` parity), `src/migrations/parity_harness.py` (`DuckDbReferenceEngine`, `PySparkDeltaMigrationEngine`, `compute_canonical_rows_sha256`, `_delta_log`-aware `verify_workload_parity`, `run_all_parity_checks`) |
| M1 Offline & Live Verification Suites (`4` files) | `tests/m1/test_lakeflow_pure_transforms.py`, `tests/m1/test_omop_rollup_unit.py`, `tests/m1/test_rcm_bitemporal_and_idempotency.py`, `tests/m1/test_duckdb_pyspark_parity.py` |
| Architecture Decision Record & Receipt (`2` files) | [0003-exact-decimal-duckdb-parity-and-lakeflow-portability.md](../adr/0003-exact-decimal-duckdb-parity-and-lakeflow-portability.md), `docs/milestone_receipts/M1_receipt.md` |

## 2. Frozen Fence Integrity

Zero modifications were made to any frozen Milestone M0 fence or existing baseline artifact:

- **Frozen M0 Fences (Untouched):** `src/contracts/`, `pyproject.toml`, `uv.lock`, `.importlinter`, `.agents/hooks.json`
- **Existing M0 Runtime, Generator, Tests & Docs (Untouched):** `tests/conftest.py`, `src/data_gen/`, `tests/contracts/`, `tests/smoke/`, `docs/adr/0001-local-pyspark-delta-runtime-and-frozen-contracts.md`, `docs/adr/0002-deterministic-zipfian-skew-and-bitemporal-corpus.md`, `docs/milestone_receipts/M0_receipt.md`

## 3. Verification Summary

### Independent Cold-Start Audit

- **Result:** `VERDICT: APPROVED` (`0` blocking defects, `0` non-blocking notes)
- **Reviewer:** Distinct high-reasoning auditor model in a fresh session reviewing the deliverables authored by the primary implementation model.
- **Unseen Live `ci_mini` Parity Proof (`3/3` PASS):**
  - `omop_ancestor_rollup`: `4` rows — `$0.00` delta, SHA-256 match, `passed=True`
  - `rcm_bitemporal_close`: `2,712` rows — `$0.00` delta, SHA-256 match, `passed=True`
  - `rcm_co45_underpayment`: `559` rows — `$0.00` delta, SHA-256 match, `passed=True`
- **Fault-Injection Proof (`+$0.01` Delta Mutation Rejection):**
  - Injecting a `+$0.01` monetary mutation into a candidate Delta output caused parity verification to fail cleanly with `max_monetary_abs_delta=0.01`, `sha256_match=False`, and `passed=False`.

### 9-Point Native Terminal Red-Gate (`9/9 PASS`)

| # | Gate Check | Verified Result |
| :-- | :-- | :-- |
| 1 | Locked offline dependency sync (`uv sync --locked --offline`) | PASS |
| 2 | Lint & formatting (`ruff check` / `ruff format --check`) | Clean (`35` files formatted) |
| 3 | Strict static type checking (`basedpyright`) | `0` errors, `0` warnings, `0` notes |
| 4 | Layered architecture contracts (`lint-imports`) | `4` kept / `0` broken (`18` files / `30` dependencies) |
| 5 | Offline test suite (`pytest`) | `53` passed in `0.98s` |
| 6 | Full live test suite (`pytest -m live`) | `15` passed in `97.36s` (all `13` M1 OpenJDK 17 PySpark/Delta/DuckDB tests + both M0 Spark/Delta and PostgreSQL 17 `127.0.0.1:5434/lakehouse_apps` smoke probes) |
| 7 | Monetary precision, SQL float & PHI scan | Zero `FloatType` / `DoubleType` / SQL float / PHI / `pytest.approx` hits |
| 8 | Public repository hygiene scan | Zero concrete user-home path, secret-prefix, personal-email, or legacy-port leaks |
| 9 | Host runtime hygiene | Zero orphaned Spark JVMs; `127.0.0.1:8120` free |

## 4. Parked Follow-Ups

- None added in Milestone M1.
- Existing non-blocking M0 parked items remain cleanly tracked in [M0_receipt.md](M0_receipt.md) for later milestones as applicable.
