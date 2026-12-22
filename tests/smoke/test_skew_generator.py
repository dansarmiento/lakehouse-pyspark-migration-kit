"""Smoke tests for deterministic Zipf skew, decimal128 Parquet schemas, and OMOP DAG."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import time
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from src.contracts import ClaimLedgerRecord, EncounterRecord
from src.data_gen import OMOP_ROOT_CONCEPTS, build_scale_spec, generate_dataset

DECIMAL_18_2 = pa.decimal128(18, 2)


def test_ci_mini_determinism_and_runtime(tmp_path: Path) -> None:
    """Two ci_mini runs produce identical counts and exact Decimal totals in < 5.0 seconds."""
    spec_a = build_scale_spec("ci_mini", output_dir=Path("run_a"), seed=202701)
    spec_b = build_scale_spec("ci_mini", output_dir=Path("run_b"), seed=202701)

    t0 = time.perf_counter()
    summary_a = generate_dataset(spec_a, base_dir=tmp_path)
    elapsed_a = time.perf_counter() - t0
    summary_b = generate_dataset(spec_b, base_dir=tmp_path)

    assert elapsed_a < 5.0, f"ci_mini generation exceeded 5.0s budget: {elapsed_a:.2f}s"

    assert summary_a.claim_line_count == summary_b.claim_line_count == 50_000
    assert summary_a.encounter_count == summary_b.encounter_count == 10_000
    assert summary_a.concept_count == summary_b.concept_count == 5_000
    assert summary_a.concept_ancestor_count == summary_b.concept_ancestor_count == 18_000
    assert summary_a.late_adjustment_count == summary_b.late_adjustment_count > 0
    assert summary_a.total_billed_amount == summary_b.total_billed_amount
    assert summary_a.total_allowed_amount == summary_b.total_allowed_amount
    assert summary_a.total_paid_amount == summary_b.total_paid_amount
    assert summary_a.total_contractual_adj_amount == summary_b.total_contractual_adj_amount
    assert summary_a.skew_stats == summary_b.skew_stats


def test_ci_mini_skew_precision_bitemporal_and_zero_phi(tmp_path: Path) -> None:
    """Verify skew concentration, decimal128(18,2) schemas, zero-PHI prefixes, and bi-temporals."""
    spec = build_scale_spec("ci_mini", output_dir=Path("ci_mini_out"), seed=202701)
    summary = generate_dataset(spec, base_dir=tmp_path)

    # 1. Verify skew profile directly from summary and independently from Parquet files.
    assert 0.35 <= summary.skew_stats.top2_share <= 0.45
    assert summary.skew_stats.max_to_median_ratio >= 100.0
    assert summary.skew_stats.distinct_key_count >= 2_500

    assert len(summary.claim_month_files) == 3
    key_counter: Counter[str] = Counter()
    billed_total = Decimal("0.00")
    late_adjustments_by_month: dict[str, int] = {}

    for part_file in summary.claim_month_files:
        table = pq.read_table(part_file)
        schema = table.schema

        # Exact decimal128(18, 2) on all monetary columns; zero floating-point money columns.
        for money_col in (
            "billed_amount",
            "allowed_amount",
            "paid_amount",
            "contractual_adj_amount",
        ):
            field_type = schema.field(money_col).type
            assert field_type == DECIMAL_18_2, f"{money_col} had type {field_type}"
            assert not pa.types.is_floating(field_type)

        # Zero-PHI prefixes on all claim entity IDs.
        claim_ids: list[str] = table.column("claim_line_id").to_pylist()
        pat_ids: list[str] = table.column("synthetic_patient_id").to_pylist()
        clinic_ids: list[str] = table.column("clinic_id").to_pylist()
        payer_ids: list[str] = table.column("payer_id").to_pylist()
        provider_ids: list[str] = table.column("provider_id").to_pylist()
        pp_keys: list[str] = table.column("payer_provider_key").to_pylist()

        assert all(v.startswith("SYN-CLM-") for v in claim_ids)
        assert all(v.startswith("SYN-PAT-") for v in pat_ids)
        assert all(v.startswith("SYN-CLN-") for v in clinic_ids)
        assert all(v.startswith("SYN-PAY-") for v in payer_ids)
        assert all(v.startswith("SYN-PRV-") for v in provider_ids)

        key_counter.update(pp_keys)

        # Bi-temporal invariants: posting_date >= service_date, valid_to >= valid_from.
        service_dates = table.column("service_date").to_pylist()
        posting_dates = table.column("posting_date").to_pylist()
        close_months: list[str] = table.column("close_month").to_pylist()
        valid_froms = table.column("valid_from").to_pylist()
        valid_tos = table.column("valid_to").to_pylist()

        month_label = close_months[0]
        late_count = 0
        for svc, post, cm, vf, vt in zip(
            service_dates,
            posting_dates,
            close_months,
            valid_froms,
            valid_tos,
            strict=True,
        ):
            assert post >= svc
            if vt is not None:
                assert vt >= vf
            if f"{svc.year:04d}-{svc.month:02d}" < cm:
                late_count += 1
        late_adjustments_by_month[month_label] = late_count

        billed_values: list[Decimal] = table.column("billed_amount").to_pylist()
        billed_total += sum(billed_values, Decimal("0.00"))

        # Validate sample rows against C2 ClaimLedgerRecord Pydantic contract.
        for row_dict in table.slice(0, 10).to_pylist():
            _ = ClaimLedgerRecord.model_validate(row_dict)

    assert billed_total == summary.total_billed_amount
    # Months 2 and 3 must contain late-arriving adjustments from earlier service months.
    assert late_adjustments_by_month[summary.close_months[1]] > 0
    assert late_adjustments_by_month[summary.close_months[2]] > 0

    # Independent skew recomputation from Parquet.
    counts_arr = np.array(list(key_counter.values()), dtype=np.int64)
    counts_sorted = np.sort(counts_arr)[::-1]
    top2_share = float(counts_sorted[0] + counts_sorted[1]) / float(counts_arr.sum())
    max_to_median = float(counts_sorted[0]) / float(np.median(counts_arr))
    assert len(key_counter) >= 2_500
    assert 0.35 <= top2_share <= 0.45
    assert max_to_median >= 100.0

    # Fee schedule decimal128(18, 2) schema verification.
    fee_table = pq.read_table(summary.fee_schedule_file)
    assert fee_table.num_rows >= 2_500
    assert fee_table.schema.field("contracted_rate_amount").type == DECIMAL_18_2
    assert fee_table.schema.field("underpayment_tolerance_amount").type == DECIMAL_18_2


def test_ci_mini_encounters_readmission_boundaries_and_omop_dag(tmp_path: Path) -> None:
    """Verify 7/15/30/31-day readmission chains, overlapping transfers, and 5-level OMOP DAG."""
    spec = build_scale_spec("ci_mini", output_dir=Path("ci_mini_clinical"), seed=202701)
    summary = generate_dataset(spec, base_dir=tmp_path)

    # 1. OMOP concept & concept_ancestor exact counts and 3-5 level DAG depth.
    concept_table = pq.read_table(summary.concept_file)
    ancestor_table = pq.read_table(summary.concept_ancestor_file)

    assert concept_table.num_rows == 5_000
    assert ancestor_table.num_rows == 18_000

    concept_id_set = set(concept_table.column("concept_id").to_pylist())
    root_ids = {cid for cid, _, _ in OMOP_ROOT_CONCEPTS}
    assert root_ids.issubset(concept_id_set)

    min_seps = ancestor_table.column("min_levels_of_separation").to_pylist()
    max_seps = ancestor_table.column("max_levels_of_separation").to_pylist()
    # 5-level hierarchy (levels 0..4) => max_levels_of_separation reaches 4 (3-5 levels inclusive).
    assert max(max_seps) == 4
    assert any(mn < mx for mn, mx in zip(min_seps, max_seps, strict=True))

    # 2. Encounters zero-PHI prefixes, ordering, readmission boundary chains, and overlaps.
    enc_table = pq.read_table(summary.encounters_file)
    assert enc_table.num_rows == 10_000

    enc_rows = enc_table.to_pylist()
    for sample_row in enc_rows[:20]:
        _ = EncounterRecord.model_validate(sample_row)

    by_patient: dict[str, list[tuple[datetime, datetime]]] = defaultdict(list)
    for row in enc_rows:
        enc_id: str = row["encounter_id"]
        pat_id: str = row["synthetic_patient_id"]
        clinic_id: str = row["clinic_id"]
        payer_id: str = row["payer_id"]
        admit: datetime = row["admit_ts"]
        discharge: datetime = row["discharge_ts"]
        concept_id: int = row["primary_concept_id"]

        assert enc_id.startswith("SYN-ENC-")
        assert pat_id.startswith("SYN-PAT-")
        assert clinic_id.startswith("SYN-CLN-")
        assert payer_id.startswith("SYN-PAY-")
        assert discharge >= admit
        assert concept_id in concept_id_set
        by_patient[pat_id].append((admit, discharge))

    observed_gap_days: set[int] = set()
    overlapping_transfer_count = 0
    for episodes in by_patient.values():
        if len(episodes) < 2:
            continue
        episodes_sorted = sorted(episodes, key=lambda pair: pair[0])
        for (_admit1, disch1), (admit2, _disch2) in zip(
            episodes_sorted,
            episodes_sorted[1:],
            strict=False,
        ):
            if admit2 < disch1:
                overlapping_transfer_count += 1
            else:
                delta_seconds = int((admit2 - disch1).total_seconds())
                if delta_seconds % 86_400 == 0:
                    observed_gap_days.add(delta_seconds // 86_400)

    assert {7, 15, 30, 31}.issubset(observed_gap_days)
    assert overlapping_transfer_count >= 20
