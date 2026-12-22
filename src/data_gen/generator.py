"""Deterministic healthcare RCM, encounter, fee-schedule, and OMOP Parquet generator."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false
# pyright: reportUnknownParameterType=false

from __future__ import annotations

import calendar
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Literal

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from numpy.typing import NDArray

from src.contracts.schemas import ScaleGeneratorSpec
from src.data_gen.omop_vocab import OmopVocabBundle, generate_omop_vocab
from src.data_gen.skew_profile import (
    SkewKeyCatalog,
    SkewSampleStats,
    build_payer_provider_catalog,
    sample_skewed_key_indices,
)

DECIMAL_MONEY_TYPE = pa.decimal128(18, 2)
UTC_TIMESTAMP_TYPE = pa.timestamp("us", tz="UTC")
NUM_CLINICS = 24
BASE_YEAR = 2026
BASE_MONTH = 1
_EPOCH_DATE = date(1970, 1, 1)
_EPOCH_DT = datetime(1970, 1, 1, tzinfo=UTC)
_US_PER_SECOND = 1_000_000
_US_PER_DAY = 86_400 * _US_PER_SECOND
_CARC_CODES: tuple[str, ...] = ("CO-45", "PR-1", "OA-23", "NONE")
_CARE_SETTINGS: tuple[str, ...] = ("INPATIENT", "OUTPATIENT", "ED")


@dataclass(frozen=True, slots=True)
class DatasetGenerationSummary:
    """Deterministic manifest and exact Decimal totals for a generated dataset."""

    profile: Literal["ci_mini", "benchmark_1m"]
    seed: int
    output_dir: Path
    claim_line_count: int
    encounter_count: int
    fee_schedule_count: int
    concept_count: int
    concept_ancestor_count: int
    close_months: tuple[str, ...]
    late_adjustment_count: int
    total_billed_amount: Decimal
    total_allowed_amount: Decimal
    total_paid_amount: Decimal
    total_contractual_adj_amount: Decimal
    skew_stats: SkewSampleStats
    claim_month_files: tuple[Path, ...]
    encounters_file: Path
    fee_schedule_file: Path
    concept_file: Path
    concept_ancestor_file: Path


def build_scale_spec(
    profile: Literal["ci_mini", "benchmark_1m"],
    output_dir: Path,
    seed: int = 202701,
) -> ScaleGeneratorSpec:
    """Create a validated ``ScaleGeneratorSpec`` preset for ``ci_mini`` or ``benchmark_1m``."""
    if profile == "ci_mini":
        return ScaleGeneratorSpec(
            profile="ci_mini",
            seed=seed,
            claim_line_count=50_000,
            encounter_count=10_000,
            patient_count=5_000,
            close_month_count=3,
            zipf_alpha=1.35,
            hot_key_min_share=Decimal("0.35"),
            output_dir=output_dir,
        )
    return ScaleGeneratorSpec(
        profile="benchmark_1m",
        seed=seed,
        claim_line_count=1_200_000,
        encounter_count=250_000,
        patient_count=120_000,
        close_month_count=9,
        zipf_alpha=1.35,
        hot_key_min_share=Decimal("0.35"),
        output_dir=output_dir,
    )


def _cents_to_decimal128_array(cents: NDArray[np.int64]) -> pa.Array:
    """Convert exact int64 cents directly into a ``pa.decimal128(18, 2)`` array with zero floats."""
    cents_i64 = np.ascontiguousarray(cents, dtype=np.int64)
    sign_ext = np.where(cents_i64 < 0, np.int64(-1), np.int64(0))
    if sys.byteorder == "little":
        packed = np.ascontiguousarray(np.column_stack((cents_i64, sign_ext)))
    else:
        packed = np.ascontiguousarray(np.column_stack((sign_ext, cents_i64)))
    raw_bytes = packed.tobytes()
    return pa.Array.from_buffers(
        DECIMAL_MONEY_TYPE,
        len(cents_i64),
        [None, pa.py_buffer(raw_bytes)],
    )


def _cents_sum_to_decimal(cents: NDArray[np.int64]) -> Decimal:
    """Compute an exact ``Decimal('0.01')``-quantized sum from an int64 cents array."""
    total_cents = int(np.sum(cents, dtype=np.int64))
    return (Decimal(total_cents) / Decimal(100)).quantize(Decimal("0.01"))


def _month_bounds(year: int, month: int) -> tuple[int, int, str]:
    """Return ``(start_epoch_day, end_epoch_day, 'YYYY-MM')`` for a calendar month."""
    _, last_day = calendar.monthrange(year, month)
    start_day = (date(year, month, 1) - _EPOCH_DATE).days
    end_day = (date(year, month, last_day) - _EPOCH_DATE).days
    return start_day, end_day, f"{year:04d}-{month:02d}"


def _build_fee_schedule_table(catalog: SkewKeyCatalog, seed: int) -> pa.Table:
    """Build deterministic fee schedule dimension table with exact decimal128(18, 2) rates."""
    rng = np.random.Generator(np.random.PCG64(seed + 202))
    n_rows = catalog.size
    contracted_cents = rng.integers(35_000, 275_000, size=n_rows, dtype=np.int64)
    tolerance_cents = rng.integers(250, 2_500, size=n_rows, dtype=np.int64)

    eff_from = (date(BASE_YEAR, 1, 1) - _EPOCH_DATE).days
    eff_to = (date(BASE_YEAR, 12, 31) - _EPOCH_DATE).days

    return pa.table(
        {
            "payer_id": pa.array(catalog.payer_ids, type=pa.string()),
            "provider_id": pa.array(catalog.provider_ids, type=pa.string()),
            "payer_provider_key": pa.array(catalog.payer_provider_keys, type=pa.string()),
            "contracted_rate_amount": _cents_to_decimal128_array(contracted_cents),
            "underpayment_tolerance_amount": _cents_to_decimal128_array(tolerance_cents),
            "effective_from": pa.array(np.full(n_rows, eff_from, dtype=np.int32), type=pa.date32()),
            "effective_to": pa.array(np.full(n_rows, eff_to, dtype=np.int32), type=pa.date32()),
        }
    )


def _build_encounters_table(
    spec: ScaleGeneratorSpec,
    vocab: OmopVocabBundle,
    patient_lookup: pa.Array,
    clinic_lookup: pa.Array,
    payer_lookup: pa.Array,
) -> pa.Table:
    """Generate deterministic encounters with explicit 7/15/30/31-day readmissions and transfers."""
    rng = np.random.Generator(np.random.PCG64(spec.seed + 303))
    n_enc = spec.encounter_count

    # 5 explicit clinical boundary cohorts x 40 patients x 2 encounters = 400 deterministic rows.
    # Dedicated patients 0..199 never receive extra random encounters so chain gaps stay exact.
    pairs_per_cohort = min(40, spec.patient_count // 10, n_enc // 12)
    n_special_patients = pairs_per_cohort * 5
    n_special_encounters = n_special_patients * 2
    n_random = n_enc - n_special_encounters

    base_anchor_dt = datetime(BASE_YEAR, 1, 15, 8, 0, tzinfo=UTC)
    base_anchor_us = int((base_anchor_dt - _EPOCH_DT).total_seconds()) * _US_PER_SECOND

    special_pat_idx = np.repeat(np.arange(n_special_patients, dtype=np.int32), 2)
    special_clinic_idx = np.repeat(
        np.arange(n_special_patients, dtype=np.int32) % NUM_CLINICS,
        2,
    )
    special_payer_idx = np.repeat(
        np.arange(n_special_patients, dtype=np.int32) % len(payer_lookup),
        2,
    )
    # All special boundary episodes are INPATIENT (index 0).
    special_setting_idx = np.zeros(n_special_encounters, dtype=np.int32)
    special_admit_us = np.empty(n_special_encounters, dtype=np.int64)
    special_discharge_us = np.empty(n_special_encounters, dtype=np.int64)
    special_eligible = np.ones(n_special_encounters, dtype=np.bool_)

    # Cohort 0: 7-day readmission; Cohort 1: 15-day; Cohort 2: 30-day; Cohort 3: 31-day;
    # Cohort 4: overlapping acute-to-post-acute transfer (admit_2 < discharge_1).
    gap_days_by_cohort = (7, 15, 30, 31, -1)
    for cohort_idx, gap_days in enumerate(gap_days_by_cohort):
        start_p = cohort_idx * pairs_per_cohort
        for local_i in range(pairs_per_cohort):
            p_idx = start_p + local_i
            row0 = p_idx * 2
            row1 = row0 + 1
            admit0 = base_anchor_us + (local_i * 2 + cohort_idx * 3) * _US_PER_DAY
            los0_days = 4
            disch0 = admit0 + los0_days * _US_PER_DAY
            if gap_days >= 0:
                admit1 = disch0 + gap_days * _US_PER_DAY
                disch1 = admit1 + 3 * _US_PER_DAY
            else:
                # Overlapping transfer: second admit starts 1 day before first discharge.
                admit1 = disch0 - 1 * _US_PER_DAY
                disch1 = admit1 + 5 * _US_PER_DAY
            special_admit_us[row0] = admit0
            special_discharge_us[row0] = disch0
            special_admit_us[row1] = admit1
            special_discharge_us[row1] = disch1

    # Link special encounters evenly across the 4 OMOP clinical hierarchies (non-root descendants).
    n_concepts = len(vocab.concept_ids)
    special_concept_idx = rng.integers(4, n_concepts, size=n_special_encounters, dtype=np.int32)
    special_concepts = vocab.concept_ids[special_concept_idx]

    # Remaining random encounters over patients [n_special_patients, spec.patient_count).
    rand_pat_idx = rng.integers(
        n_special_patients,
        spec.patient_count,
        size=n_random,
        dtype=np.int32,
    )
    rand_clinic_idx = rng.integers(0, NUM_CLINICS, size=n_random, dtype=np.int32)
    rand_payer_idx = rng.integers(0, len(payer_lookup), size=n_random, dtype=np.int32)

    setting_draws = rng.random(n_random, dtype=np.float64)
    rand_setting_idx = np.where(
        setting_draws < 0.25,
        0,
        np.where(setting_draws < 0.75, 1, 2),
    ).astype(np.int32)

    span_days = spec.close_month_count * 28
    rand_admit_offset_days = rng.integers(0, span_days, size=n_random, dtype=np.int64)
    rand_admit_offset_hours = rng.integers(0, 24, size=n_random, dtype=np.int64)
    rand_admit_us = (
        base_anchor_us
        + rand_admit_offset_days * _US_PER_DAY
        + rand_admit_offset_hours * 3_600 * _US_PER_SECOND
    )
    # Discharge >= admit: 0..144 hours stay length.
    rand_los_hours = np.where(
        rand_setting_idx == 0,
        rng.integers(24, 145, size=n_random, dtype=np.int64),
        rng.integers(1, 12, size=n_random, dtype=np.int64),
    )
    rand_discharge_us = rand_admit_us + rand_los_hours * 3_600 * _US_PER_SECOND
    rand_eligible = rand_setting_idx == 0
    rand_concept_idx = rng.integers(0, n_concepts, size=n_random, dtype=np.int32)
    rand_concepts = vocab.concept_ids[rand_concept_idx]

    all_pat_idx = np.concatenate((special_pat_idx, rand_pat_idx))
    all_clinic_idx = np.concatenate((special_clinic_idx, rand_clinic_idx))
    all_payer_idx = np.concatenate((special_payer_idx, rand_payer_idx))
    all_setting_idx = np.concatenate((special_setting_idx, rand_setting_idx))
    all_admit_us = np.concatenate((special_admit_us, rand_admit_us))
    all_discharge_us = np.concatenate((special_discharge_us, rand_discharge_us))
    all_concepts = np.concatenate((special_concepts, rand_concepts))
    all_eligible = np.concatenate((special_eligible, rand_eligible))

    encounter_ids = [f"SYN-ENC-{i:08d}" for i in range(1, n_enc + 1)]
    care_setting_lookup = pa.array(_CARE_SETTINGS, type=pa.string())

    return pa.table(
        {
            "encounter_id": pa.array(encounter_ids, type=pa.string()),
            "synthetic_patient_id": pc.take(patient_lookup, pa.array(all_pat_idx, type=pa.int32())),
            "clinic_id": pc.take(clinic_lookup, pa.array(all_clinic_idx, type=pa.int32())),
            "payer_id": pc.take(payer_lookup, pa.array(all_payer_idx, type=pa.int32())),
            "care_setting": pc.take(
                care_setting_lookup,
                pa.array(all_setting_idx, type=pa.int32()),
            ),
            "admit_ts": pa.array(all_admit_us, type=UTC_TIMESTAMP_TYPE),
            "discharge_ts": pa.array(all_discharge_us, type=UTC_TIMESTAMP_TYPE),
            "primary_concept_id": pa.array(all_concepts, type=pa.int64()),
            "readmission_30d_eligible": pa.array(all_eligible, type=pa.bool_()),
        }
    )


def generate_dataset(
    spec: ScaleGeneratorSpec,
    *,
    base_dir: Path | None = None,
) -> DatasetGenerationSummary:
    """Generate deterministic Parquet datasets for RCM claims, encounters, fee schedule, and OMOP.

    Parameters
    ----------
    spec:
        Validated ``ScaleGeneratorSpec`` (with relative ``output_dir``).
    base_dir:
        Optional root directory prepended to ``spec.output_dir`` (useful for ``tmp_path`` tests).
    """
    target_dir = (base_dir / spec.output_dir) if base_dir is not None else spec.output_dir
    target_dir.mkdir(parents=True, exist_ok=True)
    claims_root = target_dir / "claims_monthly"
    claims_root.mkdir(parents=True, exist_ok=True)

    # 1. Generate OMOP vocabulary DAG.
    vocab = generate_omop_vocab(profile=spec.profile, seed=spec.seed)
    concept_file = target_dir / "concept.parquet"
    concept_ancestor_file = target_dir / "concept_ancestor.parquet"
    pq.write_table(vocab.concepts, concept_file, compression="snappy")
    pq.write_table(vocab.concept_ancestors, concept_ancestor_file, compression="snappy")

    # 2. Build payer-provider catalog and fee schedule dimension.
    catalog = build_payer_provider_catalog()
    fee_schedule_table = _build_fee_schedule_table(catalog=catalog, seed=spec.seed)
    fee_schedule_file = target_dir / "fee_schedule.parquet"
    pq.write_table(fee_schedule_table, fee_schedule_file, compression="snappy")

    # Shared zero-PHI lookup arrays for fast Arrow C++ take().
    patient_lookup = pa.array(
        [f"SYN-PAT-{i:06d}" for i in range(1, spec.patient_count + 1)],
        type=pa.string(),
    )
    clinic_lookup = pa.array(
        [f"SYN-CLN-{i:03d}" for i in range(1, NUM_CLINICS + 1)],
        type=pa.string(),
    )
    unique_payers = sorted(set(catalog.payer_ids))
    unique_payer_lookup = pa.array(unique_payers, type=pa.string())
    cat_payer_lookup = pa.array(catalog.payer_ids, type=pa.string())
    cat_provider_lookup = pa.array(catalog.provider_ids, type=pa.string())
    cat_key_lookup = pa.array(catalog.payer_provider_keys, type=pa.string())
    carc_lookup = pa.array(_CARC_CODES, type=pa.string())

    # 3. Generate encounters Parquet with explicit readmission & transfer patterns.
    encounters_table = _build_encounters_table(
        spec=spec,
        vocab=vocab,
        patient_lookup=patient_lookup,
        clinic_lookup=clinic_lookup,
        payer_lookup=unique_payer_lookup,
    )
    encounters_file = target_dir / "encounters.parquet"
    pq.write_table(encounters_table, encounters_file, compression="snappy")

    # 4. Sample skewed payer-provider keys across all claim lines.
    key_indices, skew_stats = sample_skewed_key_indices(
        claim_line_count=spec.claim_line_count,
        catalog=catalog,
        seed=spec.seed,
        alpha=spec.zipf_alpha,
        min_top2_share=float(spec.hot_key_min_share),
        max_top2_share=0.45,
    )

    # 5. Generate bi-temporal monthly RCM claim drops with exact integer-cent math.
    rng = np.random.Generator(np.random.PCG64(spec.seed + 404))
    n_claims = spec.claim_line_count
    n_months = spec.close_month_count

    month_info = [_month_bounds(BASE_YEAR, BASE_MONTH + m) for m in range(n_months)]
    close_months = tuple(label for _, _, label in month_info)

    # Deterministic claim partition across close months.
    base_per_month, extra_rows = divmod(n_claims, n_months)
    month_sizes = [base_per_month + (1 if m < extra_rows else 0) for m in range(n_months)]

    # Vectorized financial calculations strictly in int64 cents.
    billed_cents = rng.integers(15_000, 450_000, size=n_claims, dtype=np.int64)
    allowed_bps = rng.integers(5_500, 8_501, size=n_claims, dtype=np.int64)
    allowed_cents = (billed_cents * allowed_bps) // 10_000
    contractual_adj_cents = billed_cents - allowed_cents

    # Deterministic CO-45 underpayment clusters concentrated on hot keys + baseline rate.
    is_hot_key = key_indices < 2
    underpay_draw = rng.random(n_claims, dtype=np.float64)
    underpayment_flag = np.where(is_hot_key, underpay_draw < 0.14, underpay_draw < 0.05)

    # Underpaid claims get CO-45 and paid < allowed by 5%..20% (at least $1.00).
    underpay_bps = rng.integers(500, 2_001, size=n_claims, dtype=np.int64)
    underpay_shortfall = np.maximum(100, (allowed_cents * underpay_bps) // 10_000)

    non_underpay_carc = rng.integers(0, len(_CARC_CODES), size=n_claims, dtype=np.int32)
    carc_idx = np.where(underpayment_flag, np.int32(0), non_underpay_carc)

    # Patient responsibility (PR-1 / OA-23) deducts 5%..15% from allowed when not underpaid.
    pr_bps = rng.integers(500, 1_501, size=n_claims, dtype=np.int64)
    pr_deduct = np.where(
        (~underpayment_flag) & ((carc_idx == 1) | (carc_idx == 2)),
        (allowed_cents * pr_bps) // 10_000,
        np.int64(0),
    )
    paid_cents = np.where(
        underpayment_flag,
        allowed_cents - underpay_shortfall,
        allowed_cents - pr_deduct,
    )

    patient_indices = rng.integers(0, spec.patient_count, size=n_claims, dtype=np.int32)
    clinic_indices = rng.integers(0, NUM_CLINICS, size=n_claims, dtype=np.int32)

    claim_month_files: list[Path] = []
    late_adjustment_total = 0
    cursor = 0

    for m_idx, (m_start, m_end, m_label) in enumerate(month_info):
        m_size = month_sizes[m_idx]
        sl = slice(cursor, cursor + m_size)
        month_span = m_end - m_start + 1

        # Posting date always falls inside the close month.
        posting_days = m_start + rng.integers(0, month_span, size=m_size, dtype=np.int32)

        # Service date <= posting_date; for months 2..N, ~12% are late-arriving adjustments
        # whose service_date belongs to an earlier month.
        in_month_lag = rng.integers(0, 12, size=m_size, dtype=np.int32)
        service_days = np.maximum(m_start, posting_days - in_month_lag)

        if m_idx > 0:
            late_mask = rng.random(m_size, dtype=np.float64) < 0.12
            n_late = int(np.count_nonzero(late_mask))
            if n_late == 0 and m_size > 0:
                late_mask[0] = True
                n_late = 1
            late_adjustment_total += n_late
            earliest_start = month_info[0][0]
            prev_end = month_info[m_idx - 1][1]
            prior_service_days = rng.integers(
                earliest_start,
                prev_end + 1,
                size=m_size,
                dtype=np.int32,
            )
            service_days = np.where(late_mask, prior_service_days, service_days).astype(np.int32)

        # Ensure strict posting_date >= service_date invariant.
        posting_days = np.maximum(posting_days, service_days).astype(np.int32)

        # Bi-temporal valid_from (UTC on posting_date) and nullable valid_to >= valid_from.
        posting_hours = rng.integers(0, 24, size=m_size, dtype=np.int64)
        valid_from_us = (
            posting_days.astype(np.int64) * _US_PER_DAY + posting_hours * 3_600 * _US_PER_SECOND
        )
        superseded_mask = rng.random(m_size, dtype=np.float64) < 0.10
        supersede_delta_us = rng.integers(1, 20, size=m_size, dtype=np.int64) * _US_PER_DAY
        valid_to_values = valid_from_us + supersede_delta_us
        valid_to_array = pa.array(
            valid_to_values,
            mask=~superseded_mask,
            type=UTC_TIMESTAMP_TYPE,
        )

        m_key_pa = pa.array(key_indices[sl], type=pa.int32())
        claim_ids = [f"SYN-CLM-{i:08d}" for i in range(cursor + 1, cursor + m_size + 1)]

        month_table = pa.table(
            {
                "claim_line_id": pa.array(claim_ids, type=pa.string()),
                "synthetic_patient_id": pc.take(
                    patient_lookup,
                    pa.array(patient_indices[sl], type=pa.int32()),
                ),
                "clinic_id": pc.take(
                    clinic_lookup,
                    pa.array(clinic_indices[sl], type=pa.int32()),
                ),
                "payer_id": pc.take(cat_payer_lookup, m_key_pa),
                "provider_id": pc.take(cat_provider_lookup, m_key_pa),
                "payer_provider_key": pc.take(cat_key_lookup, m_key_pa),
                "service_date": pa.array(service_days, type=pa.date32()),
                "posting_date": pa.array(posting_days, type=pa.date32()),
                "close_month": pa.array([m_label] * m_size, type=pa.string()),
                "valid_from": pa.array(valid_from_us, type=UTC_TIMESTAMP_TYPE),
                "valid_to": valid_to_array,
                "billed_amount": _cents_to_decimal128_array(billed_cents[sl]),
                "allowed_amount": _cents_to_decimal128_array(allowed_cents[sl]),
                "paid_amount": _cents_to_decimal128_array(paid_cents[sl]),
                "contractual_adj_amount": _cents_to_decimal128_array(contractual_adj_cents[sl]),
                "carc_code": pc.take(carc_lookup, pa.array(carc_idx[sl], type=pa.int32())),
                "underpayment_flag": pa.array(underpayment_flag[sl], type=pa.bool_()),
            }
        )

        partition_dir = claims_root / f"close_month={m_label}"
        partition_dir.mkdir(parents=True, exist_ok=True)
        part_file = partition_dir / "part-000.parquet"
        pq.write_table(month_table, part_file, compression="snappy")
        claim_month_files.append(part_file)
        cursor += m_size

    return DatasetGenerationSummary(
        profile=spec.profile,
        seed=spec.seed,
        output_dir=target_dir,
        claim_line_count=n_claims,
        encounter_count=spec.encounter_count,
        fee_schedule_count=catalog.size,
        concept_count=vocab.concepts.num_rows,
        concept_ancestor_count=vocab.concept_ancestors.num_rows,
        close_months=close_months,
        late_adjustment_count=late_adjustment_total,
        total_billed_amount=_cents_sum_to_decimal(billed_cents),
        total_allowed_amount=_cents_sum_to_decimal(allowed_cents),
        total_paid_amount=_cents_sum_to_decimal(paid_cents),
        total_contractual_adj_amount=_cents_sum_to_decimal(contractual_adj_cents),
        skew_stats=skew_stats,
        claim_month_files=tuple(claim_month_files),
        encounters_file=encounters_file,
        fee_schedule_file=fee_schedule_file,
        concept_file=concept_file,
        concept_ancestor_file=concept_ancestor_file,
    )
