# Milestone M2 Completion Receipt

- **Milestone:** M2 — PySpark & Delta Lake 4-Scenario Performance Benchmark Lab
- **Date:** 2026-12-22
- **Branch:** `feat/m2-spark-benchmark-lab` *(Git commit, merge, and tag authority remains with the human engineer in Native macOS Terminal)*

## 1. Scope & Delivered Artifacts

Milestone M2 delivers `23` implementation, test, and persisted benchmark artifact files under `src/benchmarks/`, `tests/m2/`, and `docs/benchmarks/`, plus ADR-0004 and this completion receipt (`25` files total):

| Area | Deliverables |
| :-- | :-- |
| Benchmark Harness, Telemetry & Plan Inspector (`4` files) | `src/benchmarks/__init__.py` (lazy package exports), `src/benchmarks/harness.py` (`SparkBenchmarkRunner` implementing frozen `BenchmarkRunnerProtocol`, isolated OpenJDK 17 PySpark/Delta session lifecycle, opt-in CLI artifact writer), `src/benchmarks/metrics_collector.py` (`materialize_and_hash`, `compute_canonical_ndjson_sha256`, `SparkListenerTaskEnd`-only event-log parser, `AppStatusStore` fallback delta), `src/benchmarks/plan_inspector.py` (post-execution `SparkListenerSQLAdaptiveExecutionUpdate` / `SparkListenerSQLExecutionStart` extractor, `== Final Plan ==` isolator, fail-closed `<REDACTED_PATH>` sanitizer) |
| Four PySpark/Delta Optimization Scenarios (`4` files) | `src/benchmarks/s1_join_skew.py` (`baseline` vs deterministic `F.pmod(F.hash(...), K)` `salted` vs `aqe_skew`), `src/benchmarks/s2_dimension_broadcast.py` (`baseline` vs explicit `F.broadcast()` OMOP rollup with C3 small-cell suppression), `src/benchmarks/s3_delta_liquid_merge.py` (`static_partition` vs Delta 3.3.3 `CLUSTER BY` `liquid_merge`, idempotent 1-month replay, `OPTIMIZE executeCompaction()`, `_delta_log` replay & `inputFiles()` audit), `src/benchmarks/s4_window_analytics.py` (`baseline` vs unified single-pass patient window framing, `DIV 86400` integer-second readmission gap math, broadcast enrichment) |
| M2 Offline & Live Verification Suites (`5` files) | `tests/m2/test_benchmark_harness.py`, `tests/m2/test_s1_join_skew.py`, `tests/m2/test_s2_dimension_broadcast.py`, `tests/m2/test_s3_delta_liquid_merge.py`, `tests/m2/test_s4_window_analytics.py` |
| Persisted `benchmark_1m` Receipts & Sanitized EXPLAIN Plans (`10` files) | `docs/benchmarks/benchmark_1m_receipts.json` (`9` frozen C5 `BenchmarkRunReceipt` records) and `9` sanitized post-execution `EXPLAIN FORMATTED` plans under `docs/benchmarks/plans/` (`s1_join_skew_{baseline,salted,aqe_skew}.explain.txt`, `s2_dimension_broadcast_{baseline,broadcast}.explain.txt`, `s3_delta_liquid_merge_{static_partition,liquid_merge}.explain.txt`, `s4_window_analytics_{baseline,optimized_window}.explain.txt`) |
| Architecture Decision Record & Receipt (`2` files) | [0004-spark-benchmark-telemetry-and-liquid-clustering.md](../adr/0004-spark-benchmark-telemetry-and-liquid-clustering.md), `docs/milestone_receipts/M2_receipt.md` |

## 2. Frozen Fence & Prior-Milestone Integrity

Zero modifications were made to any frozen Milestone M0 fence or existing M0/M1 artifact:

- **Frozen M0 Fences (Untouched):** `src/contracts/`, `pyproject.toml`, `uv.lock`, `.importlinter`, `.agents/hooks.json`
- **Prior M0/M1 Runtime, Generator, Migrations, SQL, Tests & Docs (Untouched):** `tests/conftest.py`, `src/data_gen/`, `src/migrations/`, `sql/duckdb_reference/`, `tests/contracts/`, `tests/smoke/`, `tests/m1/`, `docs/adr/0001-local-pyspark-delta-runtime-and-frozen-contracts.md`, `docs/adr/0002-deterministic-zipfian-skew-and-bitemporal-corpus.md`, `docs/adr/0003-exact-decimal-duckdb-parity-and-lakeflow-portability.md`, `docs/milestone_receipts/M0_receipt.md`, `docs/milestone_receipts/M1_receipt.md`

## 3. Persisted 1.2M-Row `benchmark_1m` Verification Summary

All `9` variants in `docs/benchmarks/benchmark_1m_receipts.json` executed on OpenJDK 17 + PySpark `3.5.10` + Delta Lake `3.3.3` with exact `Decimal(18, 2)` monetary schemas, `0` B disk spill (`disk_spill_bytes=0`), and exact cross-variant row-count and canonical SHA-256 parity:

| Scenario | Variant | Output Rows & Parity SHA-256 | Wall Clock | Speedup | Shuffle Write | Verified Physical Plan / Delta Evidence |
| :-- | :-- | :-- | --: | --: | --: | :-- |
| `S1_JOIN_SKEW` | `baseline` | `19,964` (`46d8f640d5bd...`, 3-way exact) | `3.7681s` | `1.0000x` | `45,076,620` B | Unmitigated skewed `SortMergeJoin` |
| `S1_JOIN_SKEW` | `salted` | `19,964` (`46d8f640d5bd...`, 3-way exact) | `2.4147s` | `1.5605x` | `61,250,889` B | Deterministic `F.pmod(F.hash(claim_line_id), 16)` salting (`Generate` + `SortMergeJoin`, zero `F.rand()`) |
| `S1_JOIN_SKEW` | `aqe_skew` | `19,964` (`46d8f640d5bd...`, 3-way exact) | `2.1919s` | `1.7191x` | `46,993,274` B | `AdaptiveSparkPlan isFinalPlan=true`, `AQEShuffleRead` `skewed`, `SortMergeJoin(skew=true)`, zero `BroadcastHashJoin` |
| `S2_DIMENSION_BROADCAST` | `baseline` | `4` (`482e7fbf4052...`, 2-way exact) | `2.2593s` | `1.0000x` | `33,253,351` B | `SortMergeJoin` shuffles across OMOP vocabulary and cohort bridge |
| `S2_DIMENSION_BROADCAST` | `broadcast` | `4` (`482e7fbf4052...`, 2-way exact) | `1.4100s` | `1.6023x` | `8,429,095` B (`-74.7%`) | `BroadcastHashJoin` + `BroadcastExchange`, zero `SortMergeJoin`, C3 `n < 10` suppression preserved |
| `S3_DELTA_LIQUID_MERGE` | `static_partition` | `409` (`9475fe8a518d...`, 2-way exact) | `0.1639s` | `1.0000x` | `56,534` B | `9` scanned / `207` skipped at `v10` across `216` active static-partition files |
| `S3_DELTA_LIQUID_MERGE` | `liquid_merge` | `409` (`9475fe8a518d...`, 2-way exact) | `0.1686s` | `0.9725x` | `50,618` B | `6` scanned / `15` skipped (`71.4%` skipped) at `v11` across `21` active clustered files; zero `PARTITIONED BY` / `ZORDER BY`, targeting UC `CLUSTER BY AUTO` |
| `S4_WINDOW_ANALYTICS` | `baseline` | `250,000` (`1ee57f8ce61e...`, 2-way exact) | `9.4553s` | `1.0000x` | `71,175,904` B | `6` shuffle `Exchange` stages with `SortMergeJoin` splitting patient windows |
| `S4_WINDOW_ANALYTICS` | `optimized_window` | `250,000` (`1ee57f8ce61e...`, 2-way exact) | `8.8592s` | `1.0673x` | `27,605,687` B (`-61.2%`) | `3` shuffle `Exchange` stages (`-50%`), unified patient window pass, `BroadcastHashJoin` + `BroadcastExchange`, zero `SortMergeJoin` |

## 4. Audit & Red-Gate Verification Summary

### Independent Cold-Start Audit

- **Result:** `VERDICT: APPROVED` (`0` blocking defects, `3` non-blocking notes)
- **Reviewer:** Distinct high-reasoning auditor model in a fresh session reviewing the deliverables authored by the primary implementation model.
- **Isolated Live `ci_mini` 9-Variant Adversarial Probe:** Independently verified exact 4-scenario row-count and canonical SHA-256 parity, genuine AQE skew splitting (`SortMergeJoin(skew=true)` + `AQEShuffleRead` `skewed`), zero-`SortMergeJoin` broadcast conversion, Delta Liquid Clustering file skipping, window shuffle reduction, and fail-closed path sanitizer rejection.

### 9-Point Native Terminal Red-Gate (`9/9 PASS`)

| # | Gate Check | Verified Result |
| :-- | :-- | :-- |
| 1 | Locked offline dependency sync (`uv sync --locked --offline`) | PASS |
| 2 | Lint & formatting (`ruff check .` & `ruff format --check .`) | Clean (`49` files formatted) |
| 3 | Strict static type checking (`basedpyright`) | `0` errors, `0` warnings, `0` notes |
| 4 | Layered architecture contracts (`lint-imports`) | `4` kept / `0` broken (`25` files / `51` dependencies) |
| 5 | Full offline test suite (`pytest`) | `83` passed in `1.43s` |
| 6 | Full M0+M1+M2 live test suite (`pytest -m live`) | `25` passed in `140.32s` (OpenJDK 17 PySpark `3.5.10` + Delta `3.3.3` + PostgreSQL 17 `127.0.0.1:5434/lakehouse_apps`) |
| 7 | Persisted C5 receipts & EXPLAIN plan sanitization validation | `9/9` C5 receipts & `9/9` EXPLAIN plans validated clean |
| 8 | Public repository hygiene scan | Zero local path, secret-prefix, personal-email, cloud workspace-URL, or legacy-port leaks (`rc=1,1,1`) |
| 9 | Host runtime & platform hygiene | Zero orphaned Spark JVMs (`rc=1`); `127.0.0.1:8120` free (`rc=1`); `lakehouse_apps` clean (`0` relations); Project 0 live doctor (`Overall: PASS`, `spark_active=False`) |

## 5. Non-Blocking Parked Notes (from Cold-Start Audit)

1. `S3_DELTA_LIQUID_MERGE` holds `spark.sql.adaptive.enabled=true` uniformly across `static_partition` and `liquid_merge` to isolate storage layout cleanly without penalizing `static_partition`.
2. Optional future hardening: add a dedicated offline Final-Plan unit fixture with `AQEShuffleRead` (`Arguments: coalesced`) alongside the existing Initial-Plan skew-marker isolation test in `tests/m2/test_benchmark_harness.py`.
3. Existing non-blocking M0 parked items remain cleanly tracked in [M0_receipt.md](M0_receipt.md) for later milestones as applicable.
