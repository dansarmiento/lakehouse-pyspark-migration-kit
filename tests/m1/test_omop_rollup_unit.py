"""Unit and live PySpark/Delta tests for OMOP cohort rollups and small-cell suppression."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError
from pyspark.sql import SparkSession
from pyspark.sql.types import DecimalType, StringType

from src.contracts.schemas import OmopCohortRollupSpec, OmopRollupRow
from src.data_gen import (
    OMOP_ROOT_CONCEPTS,
    VOCABULARY_VERSION,
    build_scale_spec,
    generate_dataset,
)
from src.migrations.omop_rollup import (
    dataframe_to_omop_rollup_rows,
    ensure_spark_utc_ansi,
    read_claims_parquet,
    run_omop_rollup_pyspark,
)
from src.migrations.transforms import MONEY_DECIMAL_TYPE, OMOP_ROLLUP_COLUMNS

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PA_MONEY = pa.decimal128(18, 2)
_PA_UTC_TS = pa.timestamp("us", tz="UTC")


def test_c3_omop_rollup_row_small_cell_boundaries() -> None:
    """Verify C3 OmopRollupRow invariants across 0, 1, 9, and 10 patient boundaries."""
    zero_row = OmopRollupRow(
        ancestor_concept_id=100,
        ancestor_concept_name="Zero Cohort",
        matched_descendant_concepts=0,
        distinct_patient_count=0,
        suppressed=False,
        encounter_count=0,
        total_paid_amount=Decimal("0.00"),
    )
    assert zero_row.distinct_patient_count == 0
    assert zero_row.suppressed is False

    suppressed_row = OmopRollupRow(
        ancestor_concept_id=200,
        ancestor_concept_name="Small Cohort",
        matched_descendant_concepts=2,
        distinct_patient_count=None,
        suppressed=True,
        encounter_count=9,
        total_paid_amount=Decimal("90.00"),
    )
    assert suppressed_row.distinct_patient_count is None
    assert suppressed_row.suppressed is True

    ten_row = OmopRollupRow(
        ancestor_concept_id=300,
        ancestor_concept_name="Threshold Cohort",
        matched_descendant_concepts=3,
        distinct_patient_count=10,
        suppressed=False,
        encounter_count=12,
        total_paid_amount=Decimal("250.50"),
    )
    assert ten_row.distinct_patient_count == 10
    assert ten_row.suppressed is False

    for leaked_count in (1, 9):
        with pytest.raises(ValidationError):
            _ = OmopRollupRow(
                ancestor_concept_id=200,
                ancestor_concept_name="Leaked Small Cell",
                matched_descendant_concepts=1,
                distinct_patient_count=leaked_count,
                suppressed=True,
                encounter_count=leaked_count,
                total_paid_amount=Decimal("10.00"),
            )

    with pytest.raises(ValidationError):
        _ = OmopRollupRow(
            ancestor_concept_id=200,
            ancestor_concept_name="Unsuppressed Missing Count",
            matched_descendant_concepts=1,
            distinct_patient_count=None,
            suppressed=False,
            encounter_count=1,
            total_paid_amount=Decimal("10.00"),
        )

    with pytest.raises(ValidationError):
        _ = OmopRollupRow.model_validate(
            {
                "ancestor_concept_id": 300,
                "ancestor_concept_name": "Float Spend Rejected",
                "matched_descendant_concepts": 1,
                "distinct_patient_count": 10,
                "suppressed": False,
                "encounter_count": 10,
                "total_paid_amount": 12.34,
            }
        )


def test_c3_omop_cohort_rollup_spec_validation() -> None:
    """Verify OmopCohortRollupSpec defaults and strict validation constraints."""
    spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(201820, 316139),
        vocabulary_version=VOCABULARY_VERSION,
    )
    assert spec.min_cell_size == 10
    assert spec.care_setting_filter is None

    filtered_spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(201820,),
        min_cell_size=1,
        vocabulary_version=VOCABULARY_VERSION,
        care_setting_filter="INPATIENT",
    )
    assert filtered_spec.care_setting_filter == "INPATIENT"

    with pytest.raises(ValidationError):
        _ = OmopCohortRollupSpec(ancestor_concept_ids=(), vocabulary_version=VOCABULARY_VERSION)

    with pytest.raises(ValidationError):
        _ = OmopCohortRollupSpec(ancestor_concept_ids=(0,), vocabulary_version=VOCABULARY_VERSION)

    with pytest.raises(ValidationError):
        _ = OmopCohortRollupSpec(
            ancestor_concept_ids=(201820,),
            min_cell_size=0,
            vocabulary_version=VOCABULARY_VERSION,
        )

    with pytest.raises(ValidationError):
        _ = OmopCohortRollupSpec(ancestor_concept_ids=(201820,), vocabulary_version="   ")

    with pytest.raises(ValidationError):
        _ = OmopCohortRollupSpec.model_validate(
            {
                "ancestor_concept_ids": (201820,),
                "vocabulary_version": VOCABULARY_VERSION,
                "care_setting_filter": "URGENT_CARE",
            }
        )


def _write_dag_micro_fixture(root_dir: Path) -> None:
    """Write a targeted multi-parent OMOP DAG micro-fixture Parquet dataset to root_dir."""
    root_dir.mkdir(parents=True, exist_ok=True)
    claims_dir = root_dir / "claims_monthly" / "close_month=2026-01"
    claims_dir.mkdir(parents=True, exist_ok=True)

    concepts_table = pa.table(
        {
            "concept_id": pa.array([100, 200, 201, 202, 300, 301, 400, 401], type=pa.int64()),
            "concept_name": pa.array(
                [
                    "Zero Match Ancestor",
                    "Single Patient Diamond",
                    "Diamond Branch A",
                    "Diamond Branch B",
                    "Nine Patient Boundary",
                    "Nine Patient Leaf",
                    "Ten Patient Boundary",
                    "Ten Patient Leaf",
                ],
                type=pa.string(),
            ),
            "vocabulary_version": pa.array([VOCABULARY_VERSION] * 8, type=pa.string()),
        }
    )
    pq.write_table(concepts_table, root_dir / "concept.parquet")

    # Multi-parent DAG closure including duplicate edge (200 -> 202) to test deduplication.
    ancestors_table = pa.table(
        {
            "ancestor_concept_id": pa.array(
                [100, 200, 200, 200, 200, 201, 202, 300, 300, 400, 400],
                type=pa.int64(),
            ),
            "descendant_concept_id": pa.array(
                [100, 200, 201, 202, 202, 201, 202, 300, 301, 400, 401],
                type=pa.int64(),
            ),
            "min_levels_of_separation": pa.array(
                [0, 0, 1, 1, 2, 0, 0, 0, 1, 0, 1], type=pa.int32()
            ),
            "max_levels_of_separation": pa.array(
                [0, 0, 1, 2, 2, 0, 0, 0, 1, 0, 1], type=pa.int32()
            ),
        }
    )
    pq.write_table(ancestors_table, root_dir / "concept_ancestor.parquet")

    enc_ids: list[str] = []
    enc_pats: list[str] = []
    enc_settings: list[str] = []
    enc_concepts: list[int] = []
    enc_seq = 1

    def _add_enc(patient_id: str, care_setting: str, concept_id: int) -> None:
        nonlocal enc_seq
        enc_ids.append(f"SYN-ENC-{enc_seq:08d}")
        enc_pats.append(patient_id)
        enc_settings.append(care_setting)
        enc_concepts.append(concept_id)
        enc_seq += 1

    # Ancestor 200: 1 patient, 3 encounters across 2 descendants (201, 202).
    _add_enc("SYN-PAT-000001", "INPATIENT", 201)
    _add_enc("SYN-PAT-000001", "ED", 202)
    _add_enc("SYN-PAT-000001", "INPATIENT", 202)

    # Ancestor 300: 9 distinct patients (1..9 suppressed boundary at min_cell_size=10).
    for idx in range(1, 10):
        setting = "ED" if idx <= 2 else "OUTPATIENT"
        _add_enc(f"SYN-PAT-0001{idx:02d}", setting, 301)

    # Ancestor 400: 10 distinct patients (10 unsuppressed boundary), 11 encounters total.
    for idx in range(1, 11):
        _add_enc(f"SYN-PAT-0002{idx:02d}", "INPATIENT", 401)
    _add_enc("SYN-PAT-000201", "OUTPATIENT", 400)  # Extra encounter for patient 201 (no fanout)

    n_enc = len(enc_ids)
    admit = datetime(2026, 1, 10, 8, 0, tzinfo=UTC)
    discharge = datetime(2026, 1, 12, 8, 0, tzinfo=UTC)
    encounters_table = pa.table(
        {
            "encounter_id": pa.array(enc_ids, type=pa.string()),
            "synthetic_patient_id": pa.array(enc_pats, type=pa.string()),
            "clinic_id": pa.array(["SYN-CLN-001"] * n_enc, type=pa.string()),
            "payer_id": pa.array(["SYN-PAY-001"] * n_enc, type=pa.string()),
            "care_setting": pa.array(enc_settings, type=pa.string()),
            "admit_ts": pa.array([admit] * n_enc, type=_PA_UTC_TS),
            "discharge_ts": pa.array([discharge] * n_enc, type=_PA_UTC_TS),
            "primary_concept_id": pa.array(enc_concepts, type=pa.int64()),
            "readmission_30d_eligible": pa.array([True] * n_enc, type=pa.bool_()),
        }
    )
    pq.write_table(encounters_table, root_dir / "encounters.parquet")

    # Claims: active + superseded claims verifying zero spend fanout and valid_to IS NULL filter.
    claim_pats: list[str] = []
    claim_valid_to: list[datetime | None] = []
    claim_paid: list[Decimal] = []

    # SYN-PAT-000001: 2 active claims ($125.50 + $74.50 = $200.00) + 1 superseded ($999.99)
    claim_pats.extend(["SYN-PAT-000001", "SYN-PAT-000001", "SYN-PAT-000001"])
    claim_valid_to.extend([None, None, datetime(2026, 1, 20, 0, 0, tzinfo=UTC)])
    claim_paid.extend([Decimal("125.50"), Decimal("74.50"), Decimal("999.99")])

    # Ancestor 300 patients (9 patients x $10.00 = $90.00 active paid)
    for idx in range(1, 10):
        claim_pats.append(f"SYN-PAT-0001{idx:02d}")
        claim_valid_to.append(None)
        claim_paid.append(Decimal("10.00"))

    # Ancestor 400 patients: 9 patients have $25.05 active paid; patient 210 has NO claims ($0.00)
    for idx in range(1, 10):
        claim_pats.append(f"SYN-PAT-0002{idx:02d}")
        claim_valid_to.append(None)
        claim_paid.append(Decimal("25.05"))

    n_clm = len(claim_pats)
    claims_table = pa.table(
        {
            "claim_line_id": pa.array(
                [f"SYN-CLM-{i:08d}" for i in range(1, n_clm + 1)],
                type=pa.string(),
            ),
            "synthetic_patient_id": pa.array(claim_pats, type=pa.string()),
            "clinic_id": pa.array(["SYN-CLN-001"] * n_clm, type=pa.string()),
            "payer_id": pa.array(["SYN-PAY-001"] * n_clm, type=pa.string()),
            "provider_id": pa.array(["SYN-PRV-0001"] * n_clm, type=pa.string()),
            "payer_provider_key": pa.array(["SYN-PAY-001|SYN-PRV-0001"] * n_clm, type=pa.string()),
            "service_date": pa.array([date(2026, 1, 10)] * n_clm, type=pa.date32()),
            "posting_date": pa.array([date(2026, 1, 11)] * n_clm, type=pa.date32()),
            "close_month": pa.array(["2026-01"] * n_clm, type=pa.string()),
            "valid_from": pa.array(
                [datetime(2026, 1, 11, 10, 0, tzinfo=UTC)] * n_clm,
                type=_PA_UTC_TS,
            ),
            "valid_to": pa.array(claim_valid_to, type=_PA_UTC_TS),
            "billed_amount": pa.array(claim_paid, type=_PA_MONEY),
            "allowed_amount": pa.array(claim_paid, type=_PA_MONEY),
            "paid_amount": pa.array(claim_paid, type=_PA_MONEY),
            "contractual_adj_amount": pa.array([Decimal("0.00")] * n_clm, type=_PA_MONEY),
            "carc_code": pa.array(["NONE"] * n_clm, type=pa.string()),
            "underpayment_flag": pa.array([False] * n_clm, type=pa.bool_()),
        }
    )
    pq.write_table(claims_table, claims_dir / "part-000.parquet")


@pytest.mark.live
def test_run_omop_rollup_ephemeral_spark_teardown(tmp_path: Path) -> None:
    """Verify spark=None creates an isolated SparkSession and tears it down via try/finally."""
    assert SparkSession.getActiveSession() is None
    data_dir = tmp_path / "ephemeral_dag"
    delta_out = tmp_path / "ephemeral_delta"
    _write_dag_micro_fixture(data_dir)

    spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(100, 200),
        min_cell_size=10,
        vocabulary_version=VOCABULARY_VERSION,
    )
    rows = run_omop_rollup_pyspark(data_dir, spec, output_dir=delta_out, spark=None)

    assert SparkSession.getActiveSession() is None
    assert (delta_out / "_delta_log").is_dir()
    assert not (_REPO_ROOT / "metastore_db").exists()
    assert not (_REPO_ROOT / "derby.log").exists()
    assert rows == [
        OmopRollupRow(
            ancestor_concept_id=100,
            ancestor_concept_name="Zero Match Ancestor",
            matched_descendant_concepts=0,
            distinct_patient_count=0,
            suppressed=False,
            encounter_count=0,
            total_paid_amount=Decimal("0.00"),
        ),
        OmopRollupRow(
            ancestor_concept_id=200,
            ancestor_concept_name="Single Patient Diamond",
            matched_descendant_concepts=2,
            distinct_patient_count=None,
            suppressed=True,
            encounter_count=3,
            total_paid_amount=Decimal("200.00"),
        ),
    ]

    with pytest.raises(FileNotFoundError):
        _ = run_omop_rollup_pyspark(tmp_path / "missing_dataset", spec, spark=None)
    assert SparkSession.getActiveSession() is None


@pytest.mark.live
def test_omop_rollup_dag_no_fanout_and_suppression_thresholds(
    spark_session: SparkSession,
    tmp_path: Path,
) -> None:
    """Verify multi-parent DAG zero spend fanout, 0/1/9/10 thresholds, filters, and Delta I/O."""
    ensure_spark_utc_ansi(spark_session)
    data_dir = tmp_path / "dag_fixture"
    delta_out = tmp_path / "dag_delta_out"
    _write_dag_micro_fixture(data_dir)

    spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(400, 100, 300, 200),
        min_cell_size=10,
        vocabulary_version=VOCABULARY_VERSION,
    )
    rows = run_omop_rollup_pyspark(data_dir, spec, output_dir=delta_out, spark=spark_session)

    expected = [
        OmopRollupRow(
            ancestor_concept_id=100,
            ancestor_concept_name="Zero Match Ancestor",
            matched_descendant_concepts=0,
            distinct_patient_count=0,
            suppressed=False,
            encounter_count=0,
            total_paid_amount=Decimal("0.00"),
        ),
        OmopRollupRow(
            ancestor_concept_id=200,
            ancestor_concept_name="Single Patient Diamond",
            matched_descendant_concepts=2,
            distinct_patient_count=None,
            suppressed=True,
            encounter_count=3,
            total_paid_amount=Decimal("200.00"),
        ),
        OmopRollupRow(
            ancestor_concept_id=300,
            ancestor_concept_name="Nine Patient Boundary",
            matched_descendant_concepts=1,
            distinct_patient_count=None,
            suppressed=True,
            encounter_count=9,
            total_paid_amount=Decimal("90.00"),
        ),
        OmopRollupRow(
            ancestor_concept_id=400,
            ancestor_concept_name="Ten Patient Boundary",
            matched_descendant_concepts=2,
            distinct_patient_count=10,
            suppressed=False,
            encounter_count=11,
            total_paid_amount=Decimal("225.45"),
        ),
    ]
    assert rows == expected

    # Verify Delta persistence schema & exact roundtrip parity.
    persisted_df = spark_session.read.format("delta").load(str(delta_out))
    assert tuple(persisted_df.columns) == OMOP_ROLLUP_COLUMNS
    assert persisted_df.schema["total_paid_amount"].dataType == MONEY_DECIMAL_TYPE
    for field in persisted_df.schema.fields:
        assert field.dataType.simpleString() not in {"float", "double"}
    assert dataframe_to_omop_rollup_rows(persisted_df) == expected

    # Verify care_setting_filter="ED" scopes encounters and spend accurately.
    ed_spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(200, 300, 400),
        min_cell_size=2,
        vocabulary_version=VOCABULARY_VERSION,
        care_setting_filter="ED",
    )
    ed_rows = run_omop_rollup_pyspark(data_dir, ed_spec, spark=spark_session)
    assert ed_rows == [
        OmopRollupRow(
            ancestor_concept_id=200,
            ancestor_concept_name="Single Patient Diamond",
            matched_descendant_concepts=1,
            distinct_patient_count=None,
            suppressed=True,
            encounter_count=1,
            total_paid_amount=Decimal("200.00"),
        ),
        OmopRollupRow(
            ancestor_concept_id=300,
            ancestor_concept_name="Nine Patient Boundary",
            matched_descendant_concepts=1,
            distinct_patient_count=2,
            suppressed=False,
            encounter_count=2,
            total_paid_amount=Decimal("20.00"),
        ),
        OmopRollupRow(
            ancestor_concept_id=400,
            ancestor_concept_name="Ten Patient Boundary",
            matched_descendant_concepts=0,
            distinct_patient_count=0,
            suppressed=False,
            encounter_count=0,
            total_paid_amount=Decimal("0.00"),
        ),
    ]

    # Verify vocabulary_version mismatch yields empty result set and valid empty Delta schema.
    mismatch_delta = tmp_path / "vocab_mismatch_delta"
    mismatch_spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(100, 200, 300, 400),
        min_cell_size=10,
        vocabulary_version="v-does-not-exist",
    )
    mismatch_rows = run_omop_rollup_pyspark(
        data_dir,
        mismatch_spec,
        output_dir=mismatch_delta,
        spark=spark_session,
    )
    assert mismatch_rows == []
    empty_df = spark_session.read.format("delta").load(str(mismatch_delta))
    assert tuple(empty_df.columns) == OMOP_ROLLUP_COLUMNS
    assert empty_df.count() == 0


@pytest.mark.live
def test_omop_rollup_ci_mini_end_to_end(
    spark_session: SparkSession,
    tmp_path: Path,
) -> None:
    """Verify read_claims_parquet and run_omop_rollup_pyspark end-to-end on ci_mini."""
    ensure_spark_utc_ansi(spark_session)
    scale_spec = build_scale_spec("ci_mini", output_dir=Path("ci_mini_omop"), seed=202701)
    summary = generate_dataset(scale_spec, base_dir=tmp_path)

    # Verify direct claims Parquet read avoids Hive partition duplicate-column conflict.
    claims_df = read_claims_parquet(spark_session, summary.output_dir)
    assert claims_df.count() == summary.claim_line_count == 50_000
    assert claims_df.schema["close_month"].dataType == StringType()
    for money_col in ("billed_amount", "allowed_amount", "paid_amount", "contractual_adj_amount"):
        assert claims_df.schema[money_col].dataType == DecimalType(18, 2)

    root_ids = tuple(cid for cid, _, _ in OMOP_ROOT_CONCEPTS)
    rollup_spec = OmopCohortRollupSpec(
        ancestor_concept_ids=root_ids,
        min_cell_size=10,
        vocabulary_version=VOCABULARY_VERSION,
    )
    delta_out = tmp_path / "ci_mini_omop_delta"
    rows = run_omop_rollup_pyspark(
        summary.output_dir,
        rollup_spec,
        output_dir=delta_out,
        spark=spark_session,
    )

    assert [row.ancestor_concept_id for row in rows] == sorted(root_ids)
    expected_names = {cid: name for cid, name, _ in OMOP_ROOT_CONCEPTS}
    for row in rows:
        assert row.ancestor_concept_name == expected_names[row.ancestor_concept_id]
        assert row.suppressed is False
        assert row.distinct_patient_count is not None and row.distinct_patient_count >= 10
        assert row.matched_descendant_concepts > 0
        assert row.encounter_count >= row.distinct_patient_count
        assert isinstance(row.total_paid_amount, Decimal)
        assert row.total_paid_amount > Decimal("0.00")

    persisted_df = spark_session.read.format("delta").load(str(delta_out))
    assert dataframe_to_omop_rollup_rows(persisted_df) == rows

    inpatient_spec = OmopCohortRollupSpec(
        ancestor_concept_ids=root_ids,
        min_cell_size=10,
        vocabulary_version=VOCABULARY_VERSION,
        care_setting_filter="INPATIENT",
    )
    inpatient_rows = run_omop_rollup_pyspark(
        summary.output_dir,
        inpatient_spec,
        spark=spark_session,
    )
    assert len(inpatient_rows) == len(rows)
    for full_row, inp_row in zip(rows, inpatient_rows, strict=True):
        assert inp_row.ancestor_concept_id == full_row.ancestor_concept_id
        assert 0 < inp_row.encounter_count < full_row.encounter_count
