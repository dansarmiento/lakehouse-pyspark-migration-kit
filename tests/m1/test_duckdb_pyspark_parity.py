"""Offline unit, fault-injection, and live DuckDB-vs-PySpark/Delta parity tests."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import re
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import SparkSession

import src.migrations as migrations_pkg
from src.contracts.protocols import MigrationEngineProtocol
from src.contracts.schemas import OmopCohortRollupSpec, OmopRollupRow
from src.data_gen import (
    OMOP_ROOT_CONCEPTS,
    VOCABULARY_VERSION,
    build_scale_spec,
    generate_dataset,
)
from src.migrations import (
    CANONICAL_WORKLOAD_IDS,
    CO45_UNDERPAYMENT_COLUMNS,
    OMOP_ROLLUP_COLUMNS,
    RCM_CLOSE_COLUMNS,
    SQL_REFERENCE_DIR,
    WORKLOAD_CO45_UNDERPAYMENT,
    WORKLOAD_OMOP_ROLLUP,
    WORKLOAD_RCM_CLOSE,
    DuckDbReferenceEngine,
    PySparkDeltaMigrationEngine,
    compute_canonical_rows_sha256,
    ensure_spark_utc_ansi,
    run_all_parity_checks,
    verify_workload_parity,
)

_PA_MONEY = pa.decimal128(18, 2)
_PA_UTC_TS = pa.timestamp("us", tz="UTC")
_ZERO = Decimal("0.00")


def _write_omop_dag_micro_fixture(root_dir: Path) -> None:
    """Write a multi-parent OMOP DAG micro-fixture with 0/1/9/10 small-cell thresholds."""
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

    # Duplicate edge (200 -> 202) verifies deduplication and zero spend fanout.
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
                [0, 0, 1, 1, 2, 0, 0, 0, 1, 0, 1],
                type=pa.int32(),
            ),
            "max_levels_of_separation": pa.array(
                [0, 0, 1, 2, 2, 0, 0, 0, 1, 0, 1],
                type=pa.int32(),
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

    # Ancestor 300: 9 distinct patients (suppressed boundary at min_cell_size=10).
    for idx in range(1, 10):
        setting = "ED" if idx <= 2 else "OUTPATIENT"
        _add_enc(f"SYN-PAT-0001{idx:02d}", setting, 301)

    # Ancestor 400: 10 distinct patients (unsuppressed boundary), 11 encounters total.
    for idx in range(1, 11):
        _add_enc(f"SYN-PAT-0002{idx:02d}", "INPATIENT", 401)
    _add_enc("SYN-PAT-000201", "OUTPATIENT", 400)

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

    claim_pats: list[str] = ["SYN-PAT-000001", "SYN-PAT-000001", "SYN-PAT-000001"]
    claim_valid_to: list[datetime | None] = [None, None, datetime(2026, 1, 20, 0, 0, tzinfo=UTC)]
    claim_paid: list[Decimal] = [Decimal("125.50"), Decimal("74.50"), Decimal("999.99")]

    for idx in range(1, 10):
        claim_pats.append(f"SYN-PAT-0001{idx:02d}")
        claim_valid_to.append(None)
        claim_paid.append(Decimal("10.00"))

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
            "contractual_adj_amount": pa.array([_ZERO] * n_clm, type=_PA_MONEY),
            "carc_code": pa.array(["NONE"] * n_clm, type=pa.string()),
            "underpayment_flag": pa.array([False] * n_clm, type=pa.bool_()),
        }
    )
    pq.write_table(claims_table, claims_dir / "part-000.parquet")


def _write_rcm_and_co45_micro_fixture(root_dir: Path) -> None:
    """Write a multi-month RCM claims and fee-schedule fixture for DuckDB unit checks."""
    root_dir.mkdir(parents=True, exist_ok=True)
    m1_dir = root_dir / "claims_monthly" / "close_month=2026-01"
    m2_dir = root_dir / "claims_monthly" / "close_month=2026-02"
    m1_dir.mkdir(parents=True, exist_ok=True)
    m2_dir.mkdir(parents=True, exist_ok=True)

    t_m2 = datetime(2026, 3, 1, 0, 0, 0, tzinfo=UTC)
    before_t_m2 = t_m2 - timedelta(microseconds=1)

    m1_table = pa.table(
        {
            "claim_line_id": pa.array(["SYN-CLM-00000001", "SYN-CLM-00000002"], type=pa.string()),
            "synthetic_patient_id": pa.array(
                ["SYN-PAT-000001", "SYN-PAT-000002"],
                type=pa.string(),
            ),
            "clinic_id": pa.array(["SYN-CLN-001", "SYN-CLN-001"], type=pa.string()),
            "payer_id": pa.array(["SYN-PAY-001", "SYN-PAY-001"], type=pa.string()),
            "provider_id": pa.array(["SYN-PRV-0001", "SYN-PRV-0001"], type=pa.string()),
            "payer_provider_key": pa.array(
                ["SYN-PAY-001|SYN-PRV-0001", "SYN-PAY-001|SYN-PRV-0001"],
                type=pa.string(),
            ),
            "service_date": pa.array([date(2026, 1, 10), date(2025, 12, 31)], type=pa.date32()),
            "posting_date": pa.array([date(2026, 1, 12), date(2026, 1, 15)], type=pa.date32()),
            "close_month": pa.array(["2026-01", "2026-01"], type=pa.string()),
            "valid_from": pa.array(
                [
                    datetime(2026, 1, 12, 8, 0, tzinfo=UTC),
                    datetime(2026, 1, 15, 8, 0, tzinfo=UTC),
                ],
                type=_PA_UTC_TS,
            ),
            # Row 1 active CO-45 underpaid by $30.25 (> $10 tolerance); Row 2 outside fee window
            "valid_to": pa.array([None, None], type=_PA_UTC_TS),
            "billed_amount": pa.array([Decimal("500.00"), Decimal("200.00")], type=_PA_MONEY),
            "allowed_amount": pa.array([Decimal("400.00"), Decimal("160.00")], type=_PA_MONEY),
            "paid_amount": pa.array([Decimal("369.75"), Decimal("140.00")], type=_PA_MONEY),
            "contractual_adj_amount": pa.array(
                [Decimal("100.00"), Decimal("40.00")],
                type=_PA_MONEY,
            ),
            "carc_code": pa.array(["CO-45", "CO-45"], type=pa.string()),
            "underpayment_flag": pa.array([True, True], type=pa.bool_()),
        }
    )
    pq.write_table(m1_table, m1_dir / "part-000.parquet")

    m2_table = pa.table(
        {
            "claim_line_id": pa.array(
                [
                    "SYN-CLM-00000003",
                    "SYN-CLM-00000004",
                    "SYN-CLM-00000005",
                    "SYN-CLM-00000006",
                ],
                type=pa.string(),
            ),
            "synthetic_patient_id": pa.array(
                ["SYN-PAT-000003", "SYN-PAT-000004", "SYN-PAT-000005", "SYN-PAT-000006"],
                type=pa.string(),
            ),
            "clinic_id": pa.array(
                ["SYN-CLN-001", "SYN-CLN-001", "SYN-CLN-001", "SYN-CLN-001"],
                type=pa.string(),
            ),
            "payer_id": pa.array(
                ["SYN-PAY-001", "SYN-PAY-001", "SYN-PAY-002", "SYN-PAY-002"],
                type=pa.string(),
            ),
            "provider_id": pa.array(
                ["SYN-PRV-0001", "SYN-PRV-0001", "SYN-PRV-0002", "SYN-PRV-0002"],
                type=pa.string(),
            ),
            "payer_provider_key": pa.array(
                [
                    "SYN-PAY-001|SYN-PRV-0001",
                    "SYN-PAY-001|SYN-PRV-0001",
                    "SYN-PAY-002|SYN-PRV-0002",
                    "SYN-PAY-002|SYN-PRV-0002",
                ],
                type=pa.string(),
            ),
            "service_date": pa.array(
                [
                    date(2026, 1, 25),  # Late-arriving Jan service in Feb close; valid_to == T_M2
                    date(2026, 2, 10),  # Active CO-45 underpaid by $10.00 (== tolerance)
                    date(2026, 2, 14),  # Active PR-1 (excluded from CO-45)
                    date(2026, 2, 5),  # Superseded 1us before T_M2 (excluded from both)
                ],
                type=pa.date32(),
            ),
            "posting_date": pa.array(
                [date(2026, 2, 10), date(2026, 2, 12), date(2026, 2, 18), date(2026, 2, 6)],
                type=pa.date32(),
            ),
            "close_month": pa.array(["2026-02", "2026-02", "2026-02", "2026-02"], type=pa.string()),
            "valid_from": pa.array(
                [
                    datetime(2026, 2, 10, 12, 0, tzinfo=UTC),
                    datetime(2026, 2, 12, 12, 0, tzinfo=UTC),
                    datetime(2026, 2, 18, 9, 0, tzinfo=UTC),
                    datetime(2026, 2, 6, 0, 0, tzinfo=UTC),
                ],
                type=_PA_UTC_TS,
            ),
            "valid_to": pa.array([t_m2, None, None, before_t_m2], type=_PA_UTC_TS),
            "billed_amount": pa.array(
                [Decimal("200.00"), Decimal("250.00"), Decimal("300.00"), Decimal("999.00")],
                type=_PA_MONEY,
            ),
            "allowed_amount": pa.array(
                [Decimal("150.00"), Decimal("180.00"), Decimal("240.00"), Decimal("800.00")],
                type=_PA_MONEY,
            ),
            "paid_amount": pa.array(
                [Decimal("150.00"), Decimal("170.00"), Decimal("200.00"), Decimal("700.00")],
                type=_PA_MONEY,
            ),
            "contractual_adj_amount": pa.array(
                [Decimal("50.00"), Decimal("70.00"), Decimal("60.00"), Decimal("199.00")],
                type=_PA_MONEY,
            ),
            "carc_code": pa.array(["CO-45", "CO-45", "PR-1", "CO-45"], type=pa.string()),
            "underpayment_flag": pa.array([False, True, False, True], type=pa.bool_()),
        }
    )
    pq.write_table(m2_table, m2_dir / "part-000.parquet")

    fee_table = pa.table(
        {
            "payer_id": pa.array(["SYN-PAY-001", "SYN-PAY-002"], type=pa.string()),
            "provider_id": pa.array(["SYN-PRV-0001", "SYN-PRV-0002"], type=pa.string()),
            "payer_provider_key": pa.array(
                ["SYN-PAY-001|SYN-PRV-0001", "SYN-PAY-002|SYN-PRV-0002"],
                type=pa.string(),
            ),
            "contracted_rate_amount": pa.array(
                [Decimal("450.00"), Decimal("350.00")],
                type=_PA_MONEY,
            ),
            "underpayment_tolerance_amount": pa.array(
                [Decimal("10.00"), Decimal("5.00")],
                type=_PA_MONEY,
            ),
            "effective_from": pa.array([date(2026, 1, 1), date(2026, 1, 1)], type=pa.date32()),
            "effective_to": pa.array([date(2026, 12, 31), date(2026, 12, 31)], type=pa.date32()),
        }
    )
    pq.write_table(fee_table, root_dir / "fee_schedule.parquet")


def _write_rcm_close_parquet(path: Path, rows: list[dict[str, object]]) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "as_of_close_month": pa.array(
                [str(r["as_of_close_month"]) for r in rows],
                type=pa.string(),
            ),
            "service_month": pa.array([str(r["service_month"]) for r in rows], type=pa.string()),
            "clinic_id": pa.array([str(r["clinic_id"]) for r in rows], type=pa.string()),
            "payer_id": pa.array([str(r["payer_id"]) for r in rows], type=pa.string()),
            "claim_line_count": pa.array(
                [int(str(r["claim_line_count"])) for r in rows],
                type=pa.int64(),
            ),
            "total_billed_amount": pa.array(
                [r["total_billed_amount"] for r in rows],
                type=_PA_MONEY,
            ),
            "total_allowed_amount": pa.array(
                [r["total_allowed_amount"] for r in rows],
                type=_PA_MONEY,
            ),
            "total_paid_amount": pa.array(
                [r["total_paid_amount"] for r in rows],
                type=_PA_MONEY,
            ),
            "total_contractual_adj_amount": pa.array(
                [r["total_contractual_adj_amount"] for r in rows],
                type=_PA_MONEY,
            ),
            "total_co45_underpayment_amount": pa.array(
                [r["total_co45_underpayment_amount"] for r in rows],
                type=_PA_MONEY,
            ),
        }
    )
    pq.write_table(table, path / "part-000.parquet")
    return path


def test_duckdb_reference_sql_files_precision_and_style() -> None:
    """Verify all 3 DuckDB reference SQL files exist, use DECIMAL(18, 2), and ban float casts."""
    expected_sql_files = (
        "omop_ancestor_rollup.sql",
        "rcm_bitemporal_close.sql",
        "rcm_co45_underpayment.sql",
    )
    forbidden_float_cast = re.compile(r"\bAS\s+(?:FLOAT|DOUBLE|REAL)\b", re.IGNORECASE)

    for filename in expected_sql_files:
        sql_path = SQL_REFERENCE_DIR / filename
        assert sql_path.is_file(), f"Missing DuckDB reference SQL file: {sql_path}"
        sql_text = sql_path.read_text(encoding="utf-8")
        assert "DECIMAL(18, 2)" in sql_text
        assert "ASC NULLS LAST" in sql_text
        assert "WITH " in sql_text
        assert forbidden_float_cast.search(sql_text) is None


def test_migration_engine_protocol_conformance_and_exports() -> None:
    """Verify DuckDB and PySpark/Delta engines satisfy MigrationEngineProtocol and __all__."""
    duckdb_engine = DuckDbReferenceEngine()
    pyspark_engine = PySparkDeltaMigrationEngine()

    assert isinstance(duckdb_engine, MigrationEngineProtocol)
    assert duckdb_engine.engine_name == "duckdb"

    assert isinstance(pyspark_engine, MigrationEngineProtocol)
    assert pyspark_engine.engine_name == "pyspark_delta"

    expected_exports = {
        "CANONICAL_WORKLOAD_IDS",
        "DuckDbReferenceEngine",
        "PySparkDeltaMigrationEngine",
        "build_lakeflow_pipeline_spec",
        "compute_canonical_rows_sha256",
        "run_all_parity_checks",
        "run_co45_underpayment_pyspark",
        "run_omop_rollup_pyspark",
        "run_rcm_bitemporal_close_pyspark",
        "validate_lakeflow_transform_bindings",
        "verify_workload_parity",
    }
    assert expected_exports.issubset(set(migrations_pkg.__all__))


def test_compute_canonical_rows_sha256_permutation_invariance_and_nulls_last() -> None:
    """Verify SHA-256 digest is permutation-invariant, enforces NULLS LAST, and tracks values."""
    columns = ("k", "flag", "amount", "ts", "d", "note")
    key_columns = ("k",)

    row_a: dict[str, object] = {
        "k": 10,
        "flag": True,
        "amount": Decimal("12.50"),
        "ts": datetime(2026, 1, 15, 12, 30, 0, tzinfo=UTC),
        "d": date(2026, 1, 15),
        "note": "alpha",
    }
    row_b: dict[str, object] = {
        "k": 2,
        "flag": False,
        "amount": Decimal("-0.00"),
        "ts": datetime(2026, 1, 15, 12, 30, 0),  # Naive assumed UTC
        "d": date(2026, 1, 16),
        "note": "beta",
    }
    row_null: dict[str, object] = {
        "k": None,
        "flag": True,
        "amount": Decimal("0"),
        "ts": None,
        "d": None,
        "note": None,
    }

    digest_1 = compute_canonical_rows_sha256([row_a, row_b, row_null], columns, key_columns)
    digest_2 = compute_canonical_rows_sha256([row_null, row_a, row_b], columns, key_columns)
    digest_3 = compute_canonical_rows_sha256([row_b, row_null, row_a], columns, key_columns)

    assert len(digest_1) == 64
    assert digest_1 == digest_1.lower()
    assert digest_1 == digest_2 == digest_3

    # Verify NULLS LAST strictly differs from treating None as 0 (numeric min)
    row_zero_key = dict(row_null)
    row_zero_key["k"] = 0
    digest_zero = compute_canonical_rows_sha256([row_a, row_b, row_zero_key], columns, key_columns)
    assert digest_zero != digest_1

    # Verify bool True vs int 1 and $0.01 Decimal change produce distinct digests
    row_int_flag = dict(row_a)
    row_int_flag["flag"] = 1
    assert (
        compute_canonical_rows_sha256([row_int_flag, row_b, row_null], columns, key_columns)
        != digest_1
    )

    row_penny = dict(row_a)
    row_penny["amount"] = Decimal("12.51")
    assert (
        compute_canonical_rows_sha256([row_penny, row_b, row_null], columns, key_columns)
        != digest_1
    )


def test_duckdb_reference_engine_omop_dag_and_suppression(tmp_path: Path) -> None:
    """Verify DuckDbReferenceEngine OMOP DAG zero spend fanout, thresholds 0/1/9/10, and filter."""
    data_dir = tmp_path / "omop_dag"
    out_dir = tmp_path / "duckdb_omop_out"
    _write_omop_dag_micro_fixture(data_dir)

    engine = DuckDbReferenceEngine()
    spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(400, 100, 300, 200),
        min_cell_size=10,
        vocabulary_version=VOCABULARY_VERSION,
    )
    rows = engine.run_omop_cohort_rollup(data_dir, spec, output_dir=out_dir)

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

    persisted = pq.read_table(out_dir / "part-000.parquet")
    assert tuple(persisted.schema.names) == OMOP_ROLLUP_COLUMNS
    assert persisted.schema.field("total_paid_amount").type == _PA_MONEY

    ed_spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(200, 300, 400),
        min_cell_size=2,
        vocabulary_version=VOCABULARY_VERSION,
        care_setting_filter="ED",
    )
    ed_rows = engine.run_omop_cohort_rollup(data_dir, ed_spec)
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

    empty_out = tmp_path / "duckdb_omop_empty"
    mismatch_spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(100, 200),
        min_cell_size=10,
        vocabulary_version="v-nonexistent",
    )
    assert engine.run_omop_cohort_rollup(data_dir, mismatch_spec, output_dir=empty_out) == []
    empty_table = pq.read_table(empty_out / "part-000.parquet")
    assert tuple(empty_table.schema.names) == OMOP_ROLLUP_COLUMNS
    assert empty_table.schema.field("total_paid_amount").type == _PA_MONEY
    assert empty_table.num_rows == 0


def test_duckdb_reference_engine_rcm_close_and_co45(tmp_path: Path) -> None:
    """Verify DuckDbReferenceEngine RCM bi-temporal close and CO-45 underpayment outputs."""
    data_dir = tmp_path / "rcm_micro"
    _write_rcm_and_co45_micro_fixture(data_dir)
    engine = DuckDbReferenceEngine()

    # 1. RCM bi-temporal close with default as_of_close_month (max partition = 2026-02).
    rcm_m2_out = engine.run_rcm_monthly_close(data_dir, tmp_path / "rcm_m2")
    m2_table = pq.read_table(rcm_m2_out / "part-000.parquet")
    assert tuple(m2_table.schema.names) == RCM_CLOSE_COLUMNS
    assert m2_table.to_pylist() == [
        {
            "as_of_close_month": "2026-02",
            "service_month": "2025-12",
            "clinic_id": "SYN-CLN-001",
            "payer_id": "SYN-PAY-001",
            "claim_line_count": 1,
            "total_billed_amount": Decimal("200.00"),
            "total_allowed_amount": Decimal("160.00"),
            "total_paid_amount": Decimal("140.00"),
            "total_contractual_adj_amount": Decimal("40.00"),
            "total_co45_underpayment_amount": Decimal("20.00"),
        },
        {
            "as_of_close_month": "2026-02",
            "service_month": "2026-01",
            "clinic_id": "SYN-CLN-001",
            "payer_id": "SYN-PAY-001",
            "claim_line_count": 2,
            "total_billed_amount": Decimal("700.00"),
            "total_allowed_amount": Decimal("550.00"),
            "total_paid_amount": Decimal("519.75"),
            "total_contractual_adj_amount": Decimal("150.00"),
            "total_co45_underpayment_amount": Decimal("30.25"),
        },
        {
            "as_of_close_month": "2026-02",
            "service_month": "2026-02",
            "clinic_id": "SYN-CLN-001",
            "payer_id": "SYN-PAY-001",
            "claim_line_count": 1,
            "total_billed_amount": Decimal("250.00"),
            "total_allowed_amount": Decimal("180.00"),
            "total_paid_amount": Decimal("170.00"),
            "total_contractual_adj_amount": Decimal("70.00"),
            "total_co45_underpayment_amount": Decimal("10.00"),
        },
        {
            "as_of_close_month": "2026-02",
            "service_month": "2026-02",
            "clinic_id": "SYN-CLN-001",
            "payer_id": "SYN-PAY-002",
            "claim_line_count": 1,
            "total_billed_amount": Decimal("300.00"),
            "total_allowed_amount": Decimal("240.00"),
            "total_paid_amount": Decimal("200.00"),
            "total_contractual_adj_amount": Decimal("60.00"),
            "total_co45_underpayment_amount": Decimal("0.00"),
        },
    ]

    # 2. RCM bi-temporal close explicitly scoped as of 2026-01 excludes all 2026-02 rows.
    rcm_m1_out = engine.run_rcm_monthly_close(
        data_dir,
        tmp_path / "rcm_m1",
        as_of_close_month="2026-01",
    )
    m1_rows = pq.read_table(rcm_m1_out / "part-000.parquet").to_pylist()
    assert len(m1_rows) == 2
    assert all(row["as_of_close_month"] == "2026-01" for row in m1_rows)

    # 3. CO-45 underpayment isolation matches active CO-45 within effective fee-schedule bounds.
    co45_out = engine.run_co45_underpayment(data_dir, tmp_path / "co45_out")
    co45_table = pq.read_table(co45_out / "part-000.parquet")
    assert tuple(co45_table.schema.names) == CO45_UNDERPAYMENT_COLUMNS
    assert co45_table.to_pylist() == [
        {
            "close_month": "2026-01",
            "payer_id": "SYN-PAY-001",
            "provider_id": "SYN-PRV-0001",
            "payer_provider_key": "SYN-PAY-001|SYN-PRV-0001",
            "underpaid_claim_count": 1,
            "exceeds_tolerance_claim_count": 1,
            "total_billed_amount": Decimal("500.00"),
            "total_allowed_amount": Decimal("400.00"),
            "total_paid_amount": Decimal("369.75"),
            "total_contractual_adj_amount": Decimal("100.00"),
            "total_co45_underpayment_amount": Decimal("30.25"),
        },
        {
            "close_month": "2026-02",
            "payer_id": "SYN-PAY-001",
            "provider_id": "SYN-PRV-0001",
            "payer_provider_key": "SYN-PAY-001|SYN-PRV-0001",
            "underpaid_claim_count": 1,
            "exceeds_tolerance_claim_count": 0,
            "total_billed_amount": Decimal("250.00"),
            "total_allowed_amount": Decimal("180.00"),
            "total_paid_amount": Decimal("170.00"),
            "total_contractual_adj_amount": Decimal("70.00"),
            "total_co45_underpayment_amount": Decimal("10.00"),
        },
    ]


def test_parity_harness_negative_fault_injections_offline(tmp_path: Path) -> None:
    """Verify parity harness rejects $0.01 drift, missing rows, and float64 schemas offline."""
    base_rows: list[dict[str, object]] = [
        {
            "as_of_close_month": "2026-01",
            "service_month": "2026-01",
            "clinic_id": "SYN-CLN-001",
            "payer_id": "SYN-PAY-001",
            "claim_line_count": 5,
            "total_billed_amount": Decimal("1000.00"),
            "total_allowed_amount": Decimal("800.00"),
            "total_paid_amount": Decimal("750.00"),
            "total_contractual_adj_amount": Decimal("200.00"),
            "total_co45_underpayment_amount": Decimal("50.00"),
        },
        {
            "as_of_close_month": "2026-01",
            "service_month": "2026-01",
            "clinic_id": "SYN-CLN-002",
            "payer_id": "SYN-PAY-002",
            "claim_line_count": 3,
            "total_billed_amount": Decimal("600.00"),
            "total_allowed_amount": Decimal("450.00"),
            "total_paid_amount": Decimal("420.00"),
            "total_contractual_adj_amount": Decimal("150.00"),
            "total_co45_underpayment_amount": Decimal("30.00"),
        },
    ]
    ref_dir = _write_rcm_close_parquet(tmp_path / "ref_rcm", base_rows)

    # Clean permuted copy passes parity with $0.00 deltas and matching SHA-256.
    clean_cand_dir = _write_rcm_close_parquet(tmp_path / "cand_clean", list(reversed(base_rows)))
    clean_report = verify_workload_parity(WORKLOAD_RCM_CLOSE, ref_dir, clean_cand_dir)
    assert clean_report.passed is True
    assert clean_report.row_count_delta == 0
    assert clean_report.max_monetary_abs_delta == _ZERO
    assert clean_report.total_billed_delta == _ZERO
    assert clean_report.total_paid_delta == _ZERO
    assert clean_report.total_co45_delta == _ZERO
    assert clean_report.deterministic_content_sha256_match is True
    assert clean_report.schema_precision_verified is True

    # (a) $0.01 monetary drift fails parity with exact max_monetary_abs_delta == Decimal("0.01").
    penny_rows = [dict(base_rows[0]), dict(base_rows[1])]
    penny_rows[0]["total_paid_amount"] = Decimal("750.01")
    penny_cand_dir = _write_rcm_close_parquet(tmp_path / "cand_penny", penny_rows)
    penny_report = verify_workload_parity(WORKLOAD_RCM_CLOSE, ref_dir, penny_cand_dir)
    assert penny_report.passed is False
    assert penny_report.row_count_delta == 0
    assert penny_report.max_monetary_abs_delta == Decimal("0.01")
    assert penny_report.total_paid_delta == Decimal("0.01")
    assert penny_report.deterministic_content_sha256_match is False
    assert penny_report.schema_precision_verified is True

    # (b) Missing row yields row_count_delta == -1 and positive missing-key monetary delta.
    missing_cand_dir = _write_rcm_close_parquet(tmp_path / "cand_missing", [base_rows[0]])
    missing_report = verify_workload_parity(WORKLOAD_RCM_CLOSE, ref_dir, missing_cand_dir)
    assert missing_report.passed is False
    assert missing_report.row_count_delta == -1
    assert missing_report.max_monetary_abs_delta == Decimal("600.00")
    assert missing_report.total_billed_delta == Decimal("-600.00")
    assert missing_report.total_paid_delta == Decimal("-420.00")
    assert missing_report.total_co45_delta == Decimal("-30.00")
    assert missing_report.deterministic_content_sha256_match is False

    # (c) Float64 schema injection yields schema_precision_verified=False and passed=False.
    float_cand_dir = tmp_path / "cand_float64"
    float_cand_dir.mkdir(parents=True, exist_ok=True)
    float_table = pa.table(
        {
            "as_of_close_month": pa.array(["2026-01", "2026-01"], type=pa.string()),
            "service_month": pa.array(["2026-01", "2026-01"], type=pa.string()),
            "clinic_id": pa.array(["SYN-CLN-001", "SYN-CLN-002"], type=pa.string()),
            "payer_id": pa.array(["SYN-PAY-001", "SYN-PAY-002"], type=pa.string()),
            "claim_line_count": pa.array([5, 3], type=pa.int64()),
            "total_billed_amount": pa.array(
                [Decimal("1000.00"), Decimal("600.00")],
                type=_PA_MONEY,
            ),
            "total_allowed_amount": pa.array(
                [Decimal("800.00"), Decimal("450.00")],
                type=_PA_MONEY,
            ),
            "total_paid_amount": pa.array([750.0, 420.0], type=pa.float64()),
            "total_contractual_adj_amount": pa.array(
                [Decimal("200.00"), Decimal("150.00")],
                type=_PA_MONEY,
            ),
            "total_co45_underpayment_amount": pa.array(
                [Decimal("50.00"), Decimal("30.00")],
                type=_PA_MONEY,
            ),
        }
    )
    pq.write_table(float_table, float_cand_dir / "part-000.parquet")
    float_report = verify_workload_parity(WORKLOAD_RCM_CLOSE, ref_dir, float_cand_dir)
    assert float_report.passed is False
    assert float_report.schema_precision_verified is False

    # (d) Unknown workload_id raises ValueError.
    with pytest.raises(ValueError, match="Unknown workload_id"):
        _ = verify_workload_parity("invalid_workload", ref_dir, clean_cand_dir)

    # (e) OMOP $0.01 paid drift maps N/A billed/CO-45 deltas to $0.00 while failing parity.
    omop_ref_dir = tmp_path / "omop_ref"
    omop_cand_dir = tmp_path / "omop_cand_penny"
    omop_ref_dir.mkdir(parents=True, exist_ok=True)
    omop_cand_dir.mkdir(parents=True, exist_ok=True)
    omop_ref_table = pa.table(
        {
            "ancestor_concept_id": pa.array([201820], type=pa.int64()),
            "ancestor_concept_name": pa.array(["Diabetes mellitus"], type=pa.string()),
            "matched_descendant_concepts": pa.array([12], type=pa.int64()),
            "distinct_patient_count": pa.array([25], type=pa.int64()),
            "suppressed": pa.array([False], type=pa.bool_()),
            "encounter_count": pa.array([40], type=pa.int64()),
            "total_paid_amount": pa.array([Decimal("1250.00")], type=_PA_MONEY),
        }
    )
    omop_cand_table = omop_ref_table.set_column(
        6,
        "total_paid_amount",
        pa.array([Decimal("1250.01")], type=_PA_MONEY),
    )
    pq.write_table(omop_ref_table, omop_ref_dir / "part-000.parquet")
    pq.write_table(omop_cand_table, omop_cand_dir / "part-000.parquet")
    omop_penny_report = verify_workload_parity(WORKLOAD_OMOP_ROLLUP, omop_ref_dir, omop_cand_dir)
    assert omop_penny_report.passed is False
    assert omop_penny_report.max_monetary_abs_delta == Decimal("0.01")
    assert omop_penny_report.total_paid_delta == Decimal("0.01")
    assert omop_penny_report.total_billed_delta == _ZERO
    assert omop_penny_report.total_co45_delta == _ZERO
    assert omop_penny_report.schema_precision_verified is True


@pytest.mark.live
def test_ephemeral_delta_parity_teardown(tmp_path: Path) -> None:
    """Verify ephemeral spark=None Delta execution and parity reader cleanly stop the JVM."""
    assert SparkSession.getActiveSession() is None
    data_dir = tmp_path / "ephemeral_parity_dag"
    ref_dir = tmp_path / "ephemeral_ref"
    cand_dir = tmp_path / "ephemeral_cand_delta"
    _write_omop_dag_micro_fixture(data_dir)

    spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(100, 200, 300, 400),
        min_cell_size=10,
        vocabulary_version=VOCABULARY_VERSION,
    )
    duckdb_engine = DuckDbReferenceEngine()
    pyspark_engine = PySparkDeltaMigrationEngine(spark=None)

    duck_rows = duckdb_engine.run_omop_cohort_rollup(data_dir, spec, output_dir=ref_dir)
    spark_rows = pyspark_engine.run_omop_cohort_rollup(data_dir, spec, output_dir=cand_dir)
    assert SparkSession.getActiveSession() is None
    assert (cand_dir / "_delta_log").is_dir()
    assert duck_rows == spark_rows

    report = duckdb_engine.verify_parity(WORKLOAD_OMOP_ROLLUP, ref_dir, cand_dir)
    assert SparkSession.getActiveSession() is None
    assert report.passed is True
    assert report.row_count_delta == 0
    assert report.max_monetary_abs_delta == _ZERO
    assert report.total_paid_delta == _ZERO
    assert report.deterministic_content_sha256_match is True
    assert report.schema_precision_verified is True


def _select_mixed_ci_mini_omop_concept_ids(data_dir: Path) -> tuple[int, ...]:
    """Select L0 roots + L2/L3/L4 small-cell suppressed + zero-match concepts from ci_mini."""
    concepts = pq.read_table(data_dir / "concept.parquet", columns=["concept_id", "level_depth"])
    concept_ids: list[int] = concepts.column("concept_id").to_pylist()
    depths: list[int] = concepts.column("level_depth").to_pylist()

    l0_ids = [cid for cid, _, _ in OMOP_ROOT_CONCEPTS]
    l2_sample = [cid for cid, depth in zip(concept_ids, depths, strict=True) if depth == 2][:25]
    l3_sample = [cid for cid, depth in zip(concept_ids, depths, strict=True) if depth == 3][:25]
    l4_sample = [cid for cid, depth in zip(concept_ids, depths, strict=True) if depth == 4][:40]

    candidate_ids = tuple(dict.fromkeys([*l0_ids, *l2_sample, *l3_sample, *l4_sample]))
    probe_rows = DuckDbReferenceEngine().run_omop_cohort_rollup(
        data_dir,
        OmopCohortRollupSpec(
            ancestor_concept_ids=candidate_ids,
            min_cell_size=10,
            vocabulary_version=VOCABULARY_VERSION,
        ),
    )

    suppressed_ids = [row.ancestor_concept_id for row in probe_rows if row.suppressed][:5]
    zero_match_ids = [
        row.ancestor_concept_id
        for row in probe_rows
        if (not row.suppressed) and row.encounter_count == 0
    ][:5]
    assert suppressed_ids, "Expected at least one small-cell suppressed concept in ci_mini sample"
    assert zero_match_ids, "Expected at least one zero-match concept in ci_mini sample"

    return tuple(dict.fromkeys([*l0_ids, *suppressed_ids, *zero_match_ids]))


@pytest.mark.live
def test_ci_mini_full_duckdb_vs_pyspark_delta_parity(
    spark_session: SparkSession,
    tmp_path: Path,
) -> None:
    """Verify exact 3/3 DuckDB-vs-PySpark/Delta parity on ci_mini across all workload variants."""
    ensure_spark_utc_ansi(spark_session)

    scale_spec = build_scale_spec("ci_mini", output_dir=Path("ci_mini_parity"), seed=202701)
    summary = generate_dataset(scale_spec, base_dir=tmp_path)
    assert summary.claim_line_count == 50_000
    assert summary.encounter_count == 10_000
    assert summary.concept_count == 5_000
    assert summary.concept_ancestor_count == 18_000
    assert summary.fee_schedule_count == 2_500

    mixed_ancestor_ids = _select_mixed_ci_mini_omop_concept_ids(summary.output_dir)
    mixed_omop_spec = OmopCohortRollupSpec(
        ancestor_concept_ids=mixed_ancestor_ids,
        min_cell_size=10,
        vocabulary_version=VOCABULARY_VERSION,
    )

    # 1. Execute all 3 canonical workloads (with as_of_close_month="2026-03").
    work_dir_m3 = tmp_path / "parity_m3"
    reports_m3 = run_all_parity_checks(
        input_dir=summary.output_dir,
        work_dir=work_dir_m3,
        omop_spec=mixed_omop_spec,
        as_of_close_month="2026-03",
        spark=spark_session,
    )
    assert tuple(reports_m3.keys()) == CANONICAL_WORKLOAD_IDS

    for workload_id, report in reports_m3.items():
        assert (work_dir_m3 / "candidate" / workload_id / "_delta_log").is_dir()
        assert report.workload_id == workload_id
        assert report.reference_row_count > 0
        assert report.candidate_row_count == report.reference_row_count
        assert report.row_count_delta == 0
        assert report.max_monetary_abs_delta == _ZERO
        assert report.total_billed_delta == _ZERO
        assert report.total_paid_delta == _ZERO
        assert report.total_co45_delta == _ZERO
        assert report.deterministic_content_sha256_match is True
        assert report.schema_precision_verified is True
        assert report.passed is True

    # 2. Non-vacuous assertions on OMOP cohort rollup rows: unsuppressed + suppressed + zero-match.
    duckdb_engine = DuckDbReferenceEngine()
    pyspark_engine = PySparkDeltaMigrationEngine(spark=spark_session)

    duck_omop_rows = duckdb_engine.run_omop_cohort_rollup(summary.output_dir, mixed_omop_spec)
    spark_omop_rows = pyspark_engine.run_omop_cohort_rollup(summary.output_dir, mixed_omop_spec)
    assert duck_omop_rows == spark_omop_rows

    unsuppressed_rows = [
        row
        for row in spark_omop_rows
        if (not row.suppressed)
        and row.distinct_patient_count is not None
        and row.distinct_patient_count >= 10
    ]
    suppressed_rows = [
        row
        for row in spark_omop_rows
        if row.suppressed and row.distinct_patient_count is None and row.encounter_count > 0
    ]
    zero_match_rows = [
        row
        for row in spark_omop_rows
        if (not row.suppressed)
        and row.encounter_count == 0
        and row.distinct_patient_count == 0
        and row.total_paid_amount == _ZERO
    ]
    assert len(unsuppressed_rows) >= 1
    assert len(suppressed_rows) >= 1
    assert len(zero_match_rows) >= 1

    # 3. OMOP care_setting_filter="INPATIENT" parity check.
    inpatient_spec = OmopCohortRollupSpec(
        ancestor_concept_ids=mixed_ancestor_ids,
        min_cell_size=10,
        vocabulary_version=VOCABULARY_VERSION,
        care_setting_filter="INPATIENT",
    )
    ref_omop_inp = tmp_path / "parity_omop_inpatient" / "ref"
    cand_omop_inp = tmp_path / "parity_omop_inpatient" / "cand"
    duck_inp = duckdb_engine.run_omop_cohort_rollup(
        summary.output_dir,
        inpatient_spec,
        output_dir=ref_omop_inp,
    )
    spark_inp = pyspark_engine.run_omop_cohort_rollup(
        summary.output_dir,
        inpatient_spec,
        output_dir=cand_omop_inp,
    )
    assert duck_inp == spark_inp
    assert (cand_omop_inp / "_delta_log").is_dir()
    inp_report = pyspark_engine.verify_parity(WORKLOAD_OMOP_ROLLUP, ref_omop_inp, cand_omop_inp)
    assert inp_report.passed is True
    assert inp_report.max_monetary_abs_delta == _ZERO
    assert inp_report.deterministic_content_sha256_match is True
    assert inp_report.schema_precision_verified is True

    # 4. RCM bi-temporal close as-of 2026-01 AFTER full 3-month Delta merge into Silver ledger.
    ref_rcm_m1 = tmp_path / "parity_rcm_m1" / "ref"
    cand_rcm_m1 = tmp_path / "parity_rcm_m1" / "cand"
    _ = duckdb_engine.run_rcm_monthly_close(
        summary.output_dir,
        ref_rcm_m1,
        as_of_close_month="2026-01",
    )
    _ = pyspark_engine.run_rcm_monthly_close(
        summary.output_dir,
        cand_rcm_m1,
        as_of_close_month="2026-01",
    )
    assert (cand_rcm_m1 / "_delta_log").is_dir()
    m1_report = pyspark_engine.verify_parity(WORKLOAD_RCM_CLOSE, ref_rcm_m1, cand_rcm_m1)
    assert m1_report.reference_row_count > 0
    assert m1_report.row_count_delta == 0
    assert m1_report.max_monetary_abs_delta == _ZERO
    assert m1_report.total_billed_delta == _ZERO
    assert m1_report.total_paid_delta == _ZERO
    assert m1_report.total_co45_delta == _ZERO
    assert m1_report.deterministic_content_sha256_match is True
    assert m1_report.schema_precision_verified is True
    assert m1_report.passed is True

    # 5. Confirm CO-45 underpayment emitted non-zero rows with exact $0.00 deltas.
    co45_report = reports_m3[WORKLOAD_CO45_UNDERPAYMENT]
    assert co45_report.reference_row_count > 0
    assert co45_report.passed is True
