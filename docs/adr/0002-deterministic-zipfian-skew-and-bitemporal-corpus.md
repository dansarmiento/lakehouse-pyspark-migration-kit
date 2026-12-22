# ADR-0002: Deterministic Zipfian Join Skew, Bi-Temporal RCM Ledger, and 5-Level OMOP DAG Corpus

- **Status:** Accepted — Milestone M0
- **Date:** 2026-12-22

## Context

Validating DuckDB-to-PySpark/Delta migration parity and benchmarking Spark optimization patterns (`S1_JOIN_SKEW`, `S2_DIMENSION_BROADCAST`, `S3_DELTA_LIQUID_MERGE`, `S4_WINDOW_ANALYTICS`) require a healthcare Revenue Cycle Management (RCM) and clinical encounter dataset that reproduces realistic production hazards without ever touching real Protected Health Information (PHI).

Naive uniform random generators fail to exercise the exact failure modes that break healthcare lakehouse migrations:

1. **Shuffle & Join Skew:** Uniform keys never trigger Spark straggler tasks, skewed shuffle spills, or meaningful gains from salting and Adaptive Query Execution (AQE).
2. **Monetary Drift:** Generating currency amounts via floating-point arithmetic introduces sub-cent rounding discrepancies before DuckDB or Spark engines even execute.
3. **Bi-Temporal Accounting & Adjustment Hazards:** Single-period flat tables omit late-arriving prior-month adjustments, superseding validity windows, and concentrated `CO-45` contractual underpayment clusters.
4. **Clinical Window & Ontology Edge Cases:** Random encounter timestamps rarely hit exact 30-day vs 31-day readmission cutoffs or overlapping acute-to-post-acute transfers, and flat diagnosis codes fail to stress multi-path OMOP `concept_ancestor` DAG rollups.

The corpus must also be fully deterministic across macOS ARM64 and Linux x86_64 while running fast enough for both CI verification and million-row local benchmarking.

## Decision

### 1. Deterministic Dual-Profile Corpus (`PCG64(202701)`)

We implement a vectorized NumPy and PyArrow Parquet generator in `src/data_gen/` (`generator.py`, `skew_profile.py`, `omop_vocab.py`) seeded with `numpy.random.Generator(PCG64(202701))` and fixed per-table stream offsets (`seed`, `seed + 101` for OMOP vocabulary, `seed + 202` for fee schedule, `seed + 303` for encounters, and `seed + 404` for claims).

Two validated `ScaleGeneratorSpec` profiles are exposed via `build_scale_spec()`:

| Dimension / Target | `ci_mini` | `benchmark_1m` |
| :-- | --: | --: |
| Claim lines (`claims_monthly/close_month=*`) | `50,000` | `1,200,000` |
| Close months (`2026-01` onward) | `3` | `9` |
| Clinical encounters (`encounters.parquet`) | `10,000` | `250,000` |
| Synthetic patients | `5,000` | `120,000` |
| Fee-schedule payer-provider pairs (`fee_schedule.parquet`) | `2,500` | `2,500` |
| OMOP concepts (`concept.parquet`) | `5,000` | `50,000` |
| OMOP `concept_ancestor` edges (`concept_ancestor.parquet`) | `18,000` | `180,000` |
| Performance & memory envelope | `< 5s` | Vectorized `< 30s`, `< 6 GiB` RAM |

All tables are written as Snappy-compressed Parquet files using Arrow C++ lookup indexing (`pyarrow.compute.take`) to avoid Python per-row string allocation overhead.

### 2. Calibrated Zipfian Join-Skew Injection (`src/data_gen/skew_profile.py`)

We construct a deterministic catalog of `2,500` distinct `payer_provider_key` combinations (`50` synthetic payers x `50` synthetic providers, formatted `SYN-PAY-XXXX|SYN-PRV-XXXX`), pinning two distinct flagship contracts at ranks 1 and 2 (`SYN-PAY-0001|SYN-PRV-0001` and `SYN-PAY-0002|SYN-PRV-0002`).

- **Cross-Platform Inverse-CDF Sampling:** Each of the `2,500` keys is first seeded with one baseline row (guaranteeing 100% key coverage and a strictly positive median frequency), and remaining rows are sampled via inverse-CDF binary search (`np.searchsorted`) over `Zipf(alpha=1.35)` probabilities followed by a deterministic permutation.
- **Bounded Hot-Key Concentration:** `compute_zipf_probabilities()` calibrates head (ranks 1–2) vs tail (ranks 3–2,500) mass while preserving exact Zipf decay within each segment so that:
  - Combined top-2 hot-key volume lands within `35%–45%` of total claim lines (`hot_key_min_share=Decimal("0.35")`, `max_top2_share=0.45`).
  - Max-to-median key frequency ratio is `>= 100x`.
- **Empirical `benchmark_1m` Calibration:** Verified at `benchmark_1m` scale (`1,200,000` claim lines) with top-2 hot-key share `0.4239` (42.39%) and max-to-median frequency ratio `14,032.08x`.

### 3. Exact Integer-Cent Packing into Parquet `decimal128(18, 2)`

To uphold the `$0.00` Monetary Precision Law from source generation onward:

- All financial calculations (`billed_amount`, `allowed_amount`, `paid_amount`, `contractual_adj_amount`, and fee-schedule `contracted_rate_amount` / `underpayment_tolerance_amount`) execute strictly in `int64` cents using integer basis-point arithmetic (`// 10_000`) with zero floating-point intermediates.
- `_cents_to_decimal128_array()` sign-extends each `int64` cent value into a contiguous 128-bit buffer (respecting `sys.byteorder`) and constructs Arrow `pa.decimal128(18, 2)` arrays directly via `pa.Array.from_buffers()`, guaranteeing Parquet physical `decimal128(18, 2)` storage and exact `Decimal("0.01")` totals in `DatasetGenerationSummary`.

### 4. Bi-Temporal Close Months and Concentrated CO-45 Underpayment Clusters

- **Bi-Temporal Accounting Ledger:** Claims are partitioned into monthly drops (`claims_monthly/close_month=YYYY-MM/part-000.parquet`) enforcing `posting_date >= service_date` and nullable UTC `valid_to >= valid_from` (~10% superseded claim lines carrying 1–19 day validity windows).
- **Late-Arriving Prior-Month Adjustments:** For close months `2..N`, ~12% of claim lines carry a `service_date` from an earlier month while posting in the current `close_month`, exercising non-retroactive close snapshots and Delta `MERGE` upserts.
- **CO-45 Underpayment Clusters:** Underpayment anomalies (`underpayment_flag=True`, forced `carc_code="CO-45"`, and `paid_amount = allowed_amount - shortfall` with a 5%–20% shortfall of at least `$1.00`) are concentrated on the top-2 hot keys (`14%` rate on hot keys vs `5%` baseline), paired with `PR-1` and `OA-23` patient-responsibility deductions (5%–15%) on non-underpaid rows.

### 5. Explicit Clinical Readmission Chains, Overlapping Transfers, and 5-Level OMOP DAG

- **Readmission & Transfer Boundary Cohorts (`_build_encounters_table()`):** Dedicated synthetic patients (isolated from random encounter draws so inter-episode gaps remain exact) form five deterministic inpatient boundary cohorts (40 patient pairs each): exact **7-day**, **15-day**, **30-day**, and **31-day** readmission chains (testing `<= 30d` inclusive vs `> 30d` exclusive window cutoffs) plus **overlapping acute-to-post-acute transfer episodes** (`admit_2 = discharge_1 - 1 day`).
- **5-Level OMOP `concept_ancestor` DAG (`src/data_gen/omop_vocab.py`):** Generates vocabulary `v2027.01-SYN` across depths `0..4` rooted in four canonical OMOP Condition hierarchies:
  - `201820` — Diabetes mellitus (`Diabetes`)
  - `316139` — Heart failure (`Heart Failure`)
  - `255573` — Chronic obstructive lung disease (`COPD`)
  - `132797` — Sepsis (`Sepsis`)
  Secondary multi-parent DAG shortcut edges (`L4 -> L2_alt`: `200` in `ci_mini`, `2,000` in `benchmark_1m`) produce genuine `min_levels_of_separation < max_levels_of_separation` rows while hitting exact edge counts (`18,000` / `180,000`).

### 6. Strict Zero-PHI Synthetic Identifier Prefixes

Every entity identifier across all generated Parquet tables enforces approved synthetic prefixes (`SYN-PAT-`, `SYN-ENC-`, `SYN-CLM-`, `SYN-PRV-`, `SYN-PAY-`, `SYN-CLN-`, plus `SYN-OMOP-` concept codes), validated by C2 Pydantic schemas and smoke tests.

## Consequences

### Positive

- **Bitwise-Consistent Cross-Platform Reproducibility:** `PCG64(202701)` with inverse-CDF sampling and integer-cent math produces identical counts, skew statistics, and exact `Decimal` totals across runs and CPU architectures.
- **Zero-Float Pipeline Integrity:** Packing `int64` cents directly into Parquet `decimal128(18, 2)` eliminates floating-point drift before DuckDB or PySpark ingests the data.
- **High-Signal Benchmark & Parity Coverage:** Calibrated skew (`0.4239` top-2 share, `14,032.08x` max-to-median at `benchmark_1m`), late-arriving monthly adjustments, exact 7/15/30/31-day readmission chains, overlapping transfers, and a 5-level multi-path OMOP DAG stress every downstream migration and optimization scenario.

### Trade-Offs and Parked Follow-Ups

- **L4 DAG Shortcut Bucket Wrap (~1.5%):** The modulo index shift for `L4 -> L2_alt` shortcuts in `src/data_gen/omop_vocab.py` wraps across L1 buckets for ~1.5% of shortcut edges. Because `src/data_gen/` is outside the M0 frozen fences, reviewing this wrap is parked as a non-blocking M1 item if strict transitive-closure assertions are introduced.
- **Expanded Smoke Assertions:** `tests/smoke/test_skew_generator.py` currently validates `ci_mini` thoroughly; adding direct Parquet-row assertions for `CO-45` underpayment invariants and `benchmark_1m` spec dimensions is parked for M1/M2.

## Verification Evidence

- **Offline Determinism, Skew, Precision, Bi-Temporal, Readmission & OMOP Smoke Suite:** `tests/smoke/test_skew_generator.py` passes as part of the 18-test offline suite (`0.75s` total), independently verifying:
  - Identical row counts and exact `Decimal` totals across repeated `ci_mini` runs within the `< 5.0s` budget (`50,000` claims, `10,000` encounters, `5,000` concepts, `18,000` `concept_ancestor` edges).
  - Independent Parquet recomputation confirming `>= 2,500` distinct keys, `0.35 <= top2_share <= 0.45`, and `max_to_median_ratio >= 100x`.
  - Exact `pa.decimal128(18, 2)` schema types (zero floating-point monetary columns), zero-PHI `SYN-*` prefixes on every row, bi-temporal ordering, late-arriving adjustments in months 2 and 3, and Pydantic validation of sample rows against `ClaimLedgerRecord` and `EncounterRecord`.
  - Presence of exact `{7, 15, 30, 31}`-day readmission gaps, `>= 20` overlapping transfer episodes, `max_levels_of_separation == 4`, and multi-path `min_levels_of_separation < max_levels_of_separation` rows.
- **Empirical `benchmark_1m` Verification:** Top-2 hot-key share `0.4239` and max-to-median frequency ratio `14,032.08x`.
- **Milestone Receipt:** Complete verification record in [M0_receipt.md](../milestone_receipts/M0_receipt.md).
