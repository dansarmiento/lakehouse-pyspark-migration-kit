"""Offline and live PySpark/Delta tests for RCM bi-temporal MERGE, CO-45, and Lakeflow spec."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false
# pyright: reportUnknownParameterType=false

from __future__ import annotations

import ast
import hashlib
import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from delta.tables import DeltaTable
from pydantic import ValidationError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.data_gen import DatasetGenerationSummary, build_scale_spec, generate_dataset
from src.migrations.co45_underpayment import run_co45_underpayment_pyspark
from src.migrations.lakeflow_spec import (
    LakeflowExpectation,
    LakeflowTableSpec,
    build_lakeflow_pipeline_spec,
    get_lakeflow_table_specs,
    validate_lakeflow_transform_bindings,
)
from src.migrations.omop_rollup import ensure_spark_utc_ansi
from src.migrations.rcm_bitemporal import (
    CLAIM_LEDGER_COLUMNS,
    CLAIM_LEDGER_MONEY_COLUMNS,
    BitemporalMergeReceipt,
    discover_claim_month_partitions,
    ingest_monthly_claims_to_delta,
    merge_claims_batch_to_delta,
    read_rcm_close_as_of_from_ledger,
    run_rcm_bitemporal_close_pyspark,
)
from src.migrations.transforms import (
    CANONICAL_WORKLOAD_IDS,
    CO45_UNDERPAYMENT_COLUMNS,
    CO45_UNDERPAYMENT_MONEY_COLUMNS,
    MONEY_DECIMAL_TYPE,
    RCM_CLOSE_COLUMNS,
    RCM_CLOSE_MONEY_COLUMNS,
    WORKLOAD_CO45_UNDERPAYMENT,
    WORKLOAD_OMOP_ROLLUP,
    WORKLOAD_RCM_CLOSE,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_LAKEFLOW_SPEC_FILE = _REPO_ROOT / "src" / "migrations" / "lakeflow_spec.py"
_FORBIDDEN_LEGACY_DIRECTIVES: tuple[str, ...] = ("PARTITIONED " + "BY", "ZORDER " + "BY")
_PA_MONEY = pa.decimal128(18, 2)
_PA_UTC_TS = pa.timestamp("us", tz="UTC")


def _serialize_cell(value: object) -> object:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bool | int | str):
        return value
    return str(value)


def _canonical_df_sha256(df: DataFrame, order_cols: tuple[str, ...]) -> str:
    """Compute deterministic SHA-256 over canonically sorted Spark DataFrame rows."""
    ordered = df.orderBy(*(F.col(col).asc_nulls_last() for col in order_cols))
    payload = [
        {col_name: _serialize_cell(row[col_name]) for col_name in ordered.columns}
        for row in ordered.collect()
    ]
    encoded = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _assert_no_floating_columns(schema: StructType) -> None:
    for field in schema.fields:
        assert field.dataType.simpleString() not in {"float", "double"}, (
            f"Unexpected floating-point column {field.name!r}: {field.dataType}"
        )


def _claim_ledger_spark_schema() -> StructType:
    return StructType(
        [
            StructField("claim_line_id", StringType(), False),
            StructField("synthetic_patient_id", StringType(), False),
            StructField("clinic_id", StringType(), False),
            StructField("payer_id", StringType(), False),
            StructField("provider_id", StringType(), False),
            StructField("payer_provider_key", StringType(), False),
            StructField("service_date", DateType(), False),
            StructField("posting_date", DateType(), False),
            StructField("close_month", StringType(), False),
            StructField("valid_from", TimestampType(), False),
            StructField("valid_to", TimestampType(), True),
            StructField("billed_amount", MONEY_DECIMAL_TYPE, False),
            StructField("allowed_amount", MONEY_DECIMAL_TYPE, False),
            StructField("paid_amount", MONEY_DECIMAL_TYPE, False),
            StructField("contractual_adj_amount", MONEY_DECIMAL_TYPE, False),
            StructField("carc_code", StringType(), False),
            StructField("underpayment_flag", BooleanType(), False),
        ]
    )


def _make_claim_row(
    *,
    claim_line_id: str,
    service_date: date,
    posting_date: date,
    close_month: str,
    valid_from: datetime,
    valid_to: datetime | None,
    billed_amount: Decimal,
    allowed_amount: Decimal,
    paid_amount: Decimal,
    carc_code: str = "CO-45",
    clinic_id: str = "SYN-CLN-001",
    payer_id: str = "SYN-PAY-001",
    provider_id: str = "SYN-PRV-0001",
    synthetic_patient_id: str = "SYN-PAT-000001",
) -> tuple[object, ...]:
    contractual_adj = (billed_amount - allowed_amount).quantize(Decimal("0.01"))
    underpayment_flag = carc_code == "CO-45" and allowed_amount > paid_amount
    return (
        claim_line_id,
        synthetic_patient_id,
        clinic_id,
        payer_id,
        provider_id,
        f"{payer_id}|{provider_id}",
        service_date,
        posting_date,
        close_month,
        valid_from,
        valid_to,
        billed_amount,
        allowed_amount,
        paid_amount,
        contractual_adj,
        carc_code,
        underpayment_flag,
    )


def _write_compact_rcm_and_fee_fixture(root_dir: Path) -> None:
    """Write a compact 2-month RCM claims + fee_schedule Parquet fixture for fast tests."""
    m1_dir = root_dir / "claims_monthly" / "close_month=2026-01"
    m2_dir = root_dir / "claims_monthly" / "close_month=2026-02"
    m1_dir.mkdir(parents=True, exist_ok=True)
    m2_dir.mkdir(parents=True, exist_ok=True)

    def _rows_to_table(rows: list[tuple[object, ...]]) -> pa.Table:
        cols = list(zip(*rows, strict=True))
        return pa.table(
            {
                "claim_line_id": pa.array(cols[0], type=pa.string()),
                "synthetic_patient_id": pa.array(cols[1], type=pa.string()),
                "clinic_id": pa.array(cols[2], type=pa.string()),
                "payer_id": pa.array(cols[3], type=pa.string()),
                "provider_id": pa.array(cols[4], type=pa.string()),
                "payer_provider_key": pa.array(cols[5], type=pa.string()),
                "service_date": pa.array(cols[6], type=pa.date32()),
                "posting_date": pa.array(cols[7], type=pa.date32()),
                "close_month": pa.array(cols[8], type=pa.string()),
                "valid_from": pa.array(cols[9], type=_PA_UTC_TS),
                "valid_to": pa.array(cols[10], type=_PA_UTC_TS),
                "billed_amount": pa.array(cols[11], type=_PA_MONEY),
                "allowed_amount": pa.array(cols[12], type=_PA_MONEY),
                "paid_amount": pa.array(cols[13], type=_PA_MONEY),
                "contractual_adj_amount": pa.array(cols[14], type=_PA_MONEY),
                "carc_code": pa.array(cols[15], type=pa.string()),
                "underpayment_flag": pa.array(cols[16], type=pa.bool_()),
            }
        )

    m1_rows = [
        # Active CO-45 exceeding $10.00 tolerance ($25.50 shortfall) on effective_from boundary
        _make_claim_row(
            claim_line_id="SYN-CLM-00000001",
            service_date=date(2026, 1, 1),
            posting_date=date(2026, 1, 5),
            close_month="2026-01",
            valid_from=datetime(2026, 1, 5, 8, 0, tzinfo=UTC),
            valid_to=None,
            billed_amount=Decimal("400.00"),
            allowed_amount=Decimal("300.00"),
            paid_amount=Decimal("274.50"),
            carc_code="CO-45",
        ),
        # Active CO-45 at exact $10.00 tolerance (does NOT exceed tolerance)
        _make_claim_row(
            claim_line_id="SYN-CLM-00000002",
            service_date=date(2026, 1, 15),
            posting_date=date(2026, 1, 18),
            close_month="2026-01",
            valid_from=datetime(2026, 1, 18, 8, 0, tzinfo=UTC),
            valid_to=None,
            billed_amount=Decimal("250.00"),
            allowed_amount=Decimal("200.00"),
            paid_amount=Decimal("190.00"),
            carc_code="CO-45",
        ),
        # Active CO-45 outside fee_schedule effective window (2025-12-31) -> excluded from CO-45
        _make_claim_row(
            claim_line_id="SYN-CLM-00000003",
            service_date=date(2025, 12, 31),
            posting_date=date(2026, 1, 4),
            close_month="2026-01",
            valid_from=datetime(2026, 1, 4, 8, 0, tzinfo=UTC),
            valid_to=None,
            billed_amount=Decimal("500.00"),
            allowed_amount=Decimal("400.00"),
            paid_amount=Decimal("320.00"),
            carc_code="CO-45",
        ),
    ]
    m2_rows = [
        # Late-arriving Jan service_date in Feb close_month, PR-1 (excluded from CO-45)
        _make_claim_row(
            claim_line_id="SYN-CLM-00000004",
            service_date=date(2026, 1, 22),
            posting_date=date(2026, 2, 6),
            close_month="2026-02",
            valid_from=datetime(2026, 2, 6, 9, 0, tzinfo=UTC),
            valid_to=None,
            billed_amount=Decimal("320.00"),
            allowed_amount=Decimal("240.00"),
            paid_amount=Decimal("210.00"),
            carc_code="PR-1",
        ),
        # Superseded CO-45 -> excluded from active CO-45
        _make_claim_row(
            claim_line_id="SYN-CLM-00000005",
            service_date=date(2026, 2, 10),
            posting_date=date(2026, 2, 12),
            close_month="2026-02",
            valid_from=datetime(2026, 2, 12, 9, 0, tzinfo=UTC),
            valid_to=datetime(2026, 2, 20, 9, 0, tzinfo=UTC),
            billed_amount=Decimal("600.00"),
            allowed_amount=Decimal("500.00"),
            paid_amount=Decimal("400.00"),
            carc_code="CO-45",
        ),
    ]

    pq.write_table(_rows_to_table(m1_rows), m1_dir / "part-000.parquet")
    pq.write_table(_rows_to_table(m2_rows), m2_dir / "part-000.parquet")

    fee_table = pa.table(
        {
            "payer_id": pa.array(["SYN-PAY-001"], type=pa.string()),
            "provider_id": pa.array(["SYN-PRV-0001"], type=pa.string()),
            "payer_provider_key": pa.array(["SYN-PAY-001|SYN-PRV-0001"], type=pa.string()),
            "contracted_rate_amount": pa.array([Decimal("350.00")], type=_PA_MONEY),
            "underpayment_tolerance_amount": pa.array([Decimal("10.00")], type=_PA_MONEY),
            "effective_from": pa.array([date(2026, 1, 1)], type=pa.date32()),
            "effective_to": pa.array([date(2026, 12, 31)], type=pa.date32()),
        }
    )
    pq.write_table(fee_table, root_dir / "fee_schedule.parquet")


# ---------------------------------------------------------------------------
# Offline tests (no JVM / Spark startup)
# ---------------------------------------------------------------------------


def test_lakeflow_spec_medallion_completeness_and_harmonization() -> None:
    """Verify Bronze/Silver/Gold topology, Liquid Clustering, and CLUSTER BY AUTO parity."""
    pipeline = build_lakeflow_pipeline_spec()
    tables = get_lakeflow_table_specs()
    assert tables == pipeline.tables

    assert pipeline.spark_conf["spark.sql.ansi.enabled"] == "true"
    assert pipeline.spark_conf["spark.sql.session.timeZone"] == "UTC"
    assert "CLUSTER BY AUTO" in pipeline.unity_catalog_clustering_policy

    layers = {table.layer for table in tables}
    assert layers == {"BRONZE", "SILVER", "GOLD"}

    by_name = {table.table_name: table for table in tables}
    assert "silver_claims_bitemporal" in by_name

    silver_claims = by_name["silver_claims_bitemporal"]
    assert silver_claims.layer == "SILVER"
    assert silver_claims.cluster_by == ("close_month", "payer_id", "clinic_id")
    assert "CLUSTER BY AUTO" in silver_claims.description
    assert silver_claims.table_properties["lakehouse.clustering.unity_catalog_target"] == (
        "CLUSTER BY AUTO"
    )

    gold_tables = [table for table in tables if table.layer == "GOLD"]
    gold_workloads = {table.workload_id for table in gold_tables}
    assert gold_workloads == set(CANONICAL_WORKLOAD_IDS)

    gold_by_workload = {table.workload_id: table for table in gold_tables}
    assert (
        gold_by_workload[WORKLOAD_OMOP_ROLLUP].transform_callable_name
        == "transform_omop_ancestor_rollup"
    )
    assert (
        gold_by_workload[WORKLOAD_RCM_CLOSE].transform_callable_name
        == "transform_rcm_bitemporal_close"
    )
    assert (
        gold_by_workload[WORKLOAD_CO45_UNDERPAYMENT].transform_callable_name
        == "transform_co45_underpayment"
    )

    # Confirm zero legacy PARTITIONED BY or ZORDER BY anywhere in the catalog metadata.
    for table in tables:
        searchable = [
            table.description,
            *table.table_properties.keys(),
            *table.table_properties.values(),
        ]
        for text in searchable:
            upper_text = text.upper()
            for forbidden in _FORBIDDEN_LEGACY_DIRECTIVES:
                assert forbidden not in upper_text, (
                    f"Forbidden legacy directive {forbidden!r} found in {table.table_name!r}"
                )

    # Verify LakeflowTableSpec validator actively rejects legacy layout directives.
    for forbidden in _FORBIDDEN_LEGACY_DIRECTIVES:
        with pytest.raises(ValidationError):
            _ = LakeflowTableSpec(
                table_name="silver_invalid_layout",
                layer="SILVER",
                kind="STREAMING_TABLE",
                description=f"Invalid table using {forbidden} legacy layout",
                source_tables=("bronze_claims_raw",),
                expectations=(
                    LakeflowExpectation(
                        name="check",
                        sql_predicate="1 = 1",
                        description="No-op check.",
                    ),
                ),
            )


def test_lakeflow_spec_zero_dlt_import_ast_check() -> None:
    """Verify src/migrations/lakeflow_spec.py never imports or references Databricks dlt."""
    assert _LAKEFLOW_SPEC_FILE.is_file(), f"Missing {_LAKEFLOW_SPEC_FILE}"
    tree = ast.parse(
        _LAKEFLOW_SPEC_FILE.read_text(encoding="utf-8"),
        filename=str(_LAKEFLOW_SPEC_FILE),
    )

    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "dlt" or alias.name.startswith("dlt."):
                    violations.append(f"line {node.lineno}: forbidden import {alias.name!r}")
                if alias.asname == "dlt":
                    violations.append(f"line {node.lineno}: forbidden alias 'dlt'")
        elif isinstance(node, ast.ImportFrom):
            module_name = node.module or ""
            if module_name == "dlt" or module_name.startswith("dlt."):
                violations.append(f"line {node.lineno}: forbidden from-import {module_name!r}")
            for alias in node.names:
                if alias.name == "dlt" or alias.asname == "dlt":
                    violations.append(f"line {node.lineno}: forbidden imported symbol 'dlt'")
        elif isinstance(node, ast.Name) and node.id == "dlt":
            violations.append(f"line {node.lineno}: forbidden identifier 'dlt'")
        elif isinstance(node, ast.Attribute) and node.attr == "dlt":
            violations.append(f"line {node.lineno}: forbidden attribute 'dlt'")

    assert not violations, "Forbidden dlt references in lakeflow_spec.py:\n" + "\n".join(violations)


def test_validate_lakeflow_transform_bindings() -> None:
    """Verify every Gold table binds cleanly to a callable transform in transforms.py."""
    bindings = validate_lakeflow_transform_bindings()
    assert bindings == {
        "gold_omop_ancestor_rollup": "transform_omop_ancestor_rollup",
        "gold_rcm_bitemporal_close": "transform_rcm_bitemporal_close",
        "gold_rcm_co45_underpayment": "transform_co45_underpayment",
    }


def test_discover_claim_month_partitions_and_receipt_contract(tmp_path: Path) -> None:
    """Verify partition discovery sorting/validation and BitemporalMergeReceipt invariants."""
    with pytest.raises(FileNotFoundError):
        _ = discover_claim_month_partitions(tmp_path / "missing_dataset")

    claims_root = tmp_path / "invalid_only" / "claims_monthly"
    (claims_root / "close_month=2026-13").mkdir(parents=True)
    (claims_root / "close_month=2026-00").mkdir(parents=True)
    (claims_root / "close_month=0000-01").mkdir(parents=True)
    (claims_root / "not_a_partition").mkdir(parents=True)
    with pytest.raises(FileNotFoundError):
        _ = discover_claim_month_partitions(tmp_path / "invalid_only")

    valid_root = tmp_path / "valid_dataset" / "claims_monthly"
    (valid_root / "close_month=2026-03").mkdir(parents=True)
    (valid_root / "close_month=2026-01").mkdir(parents=True)
    (valid_root / "close_month=2026-02").mkdir(parents=True)
    (valid_root / "close_month=2026-13").mkdir(parents=True)
    (valid_root / "_SUCCESS").write_text("", encoding="utf-8")

    partitions = discover_claim_month_partitions(tmp_path / "valid_dataset")
    assert [month for month, _ in partitions] == ["2026-01", "2026-02", "2026-03"]
    assert all(path.is_dir() for _, path in partitions)

    receipt = BitemporalMergeReceipt(
        ledger_path=Path("silver_claims"),
        close_month_label="2026-01",
        source_row_count=10,
        ledger_row_count=10,
        delta_commit_version=0,
        closed_prior_version_count=0,
    )
    assert receipt.delta_commit_version == 0

    with pytest.raises(ValidationError):
        _ = BitemporalMergeReceipt(
            ledger_path=Path("silver_claims"),
            close_month_label="2026-01",
            source_row_count=-1,
            ledger_row_count=10,
            delta_commit_version=0,
            closed_prior_version_count=0,
        )


# ---------------------------------------------------------------------------
# Live PySpark + Delta tests (OpenJDK 17)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def ci_mini_dataset(tmp_path_factory: pytest.TempPathFactory) -> DatasetGenerationSummary:
    """Generate a shared deterministic ci_mini dataset once for live RCM/CO-45 tests."""
    base_dir = tmp_path_factory.mktemp("ci_mini_rcm_suite")
    spec = build_scale_spec("ci_mini", output_dir=Path("ci_mini_data"), seed=202701)
    return generate_dataset(spec, base_dir=base_dir)


@pytest.mark.live
def test_ephemeral_spark_teardown_for_rcm_and_co45(tmp_path: Path) -> None:
    """Verify spark=None creates an isolated SparkSession and tears it down cleanly.

    Placed before tests requesting the module-scoped spark_session fixture so active
    session creation and JVM teardown are verified cleanly from a cold state.
    """
    assert SparkSession.getActiveSession() is None

    fixture_dir = tmp_path / "compact_fixture"
    _write_compact_rcm_and_fee_fixture(fixture_dir)

    rcm_out = tmp_path / "ephemeral_rcm_gold"
    rcm_ledger = tmp_path / "ephemeral_rcm_silver"
    returned_rcm = run_rcm_bitemporal_close_pyspark(
        fixture_dir,
        rcm_out,
        as_of_close_month="2026-01",
        ledger_dir=rcm_ledger,
        spark=None,
    )
    assert returned_rcm == rcm_out
    assert SparkSession.getActiveSession() is None
    assert (rcm_out / "_delta_log").is_dir()
    assert (rcm_ledger / "_delta_log").is_dir()

    co45_out = tmp_path / "ephemeral_co45_gold"
    returned_co45 = run_co45_underpayment_pyspark(
        fixture_dir,
        co45_out,
        spark=None,
    )
    assert returned_co45 == co45_out
    assert SparkSession.getActiveSession() is None
    assert (co45_out / "_delta_log").is_dir()

    # Error paths must also leave zero dangling SparkSessions.
    with pytest.raises(FileNotFoundError):
        _ = run_co45_underpayment_pyspark(
            tmp_path / "missing_dataset",
            tmp_path / "unused_co45",
            spark=None,
        )
    assert SparkSession.getActiveSession() is None

    assert not (_REPO_ROOT / "metastore_db").exists()
    assert not (_REPO_ROOT / "derby.log").exists()


@pytest.mark.live
def test_month1_replay_idempotency(
    spark_session: SparkSession,
    ci_mini_dataset: DatasetGenerationSummary,
    tmp_path: Path,
) -> None:
    """Re-merging Month 1 yields identical row counts, exact Decimal balances, and SHA-256."""
    ensure_spark_utc_ansi(spark_session)
    ledger_dir = tmp_path / "silver_rcm_replay"

    first_receipts = ingest_monthly_claims_to_delta(
        ci_mini_dataset.output_dir,
        ledger_dir,
        spark=spark_session,
        through_close_month="2026-01",
    )
    assert len(first_receipts) == 1
    first_receipt = first_receipts[0]
    assert first_receipt.close_month_label == "2026-01"
    assert first_receipt.delta_commit_version == 0
    assert first_receipt.closed_prior_version_count == 0
    assert first_receipt.source_row_count > 0
    assert first_receipt.ledger_row_count == first_receipt.source_row_count

    ledger_first_df = spark_session.read.format("delta").load(str(ledger_dir))
    _assert_no_floating_columns(ledger_first_df.schema)
    for money_col in CLAIM_LEDGER_MONEY_COLUMNS:
        assert ledger_first_df.schema[money_col].dataType == MONEY_DECIMAL_TYPE

    first_ledger_totals = (
        ledger_first_df.agg(
            *(
                F.sum(F.col(col)).cast(MONEY_DECIMAL_TYPE).alias(col)
                for col in CLAIM_LEDGER_MONEY_COLUMNS
            )
        )
        .collect()[0]
        .asDict()
    )
    first_ledger_hash = _canonical_df_sha256(ledger_first_df, ("claim_line_id", "valid_from"))

    close_first_df = read_rcm_close_as_of_from_ledger(ledger_dir, "2026-01", spark=spark_session)
    first_close_rows = [row.asDict() for row in close_first_df.collect()]
    first_close_hash = _canonical_df_sha256(
        close_first_df,
        ("as_of_close_month", "service_month", "clinic_id", "payer_id"),
    )

    # Replay Month 1 into the same Silver Delta ledger.
    replay_receipts = ingest_monthly_claims_to_delta(
        ci_mini_dataset.output_dir,
        ledger_dir,
        spark=spark_session,
        through_close_month="2026-01",
    )
    assert len(replay_receipts) == 1
    replay_receipt = replay_receipts[0]
    assert replay_receipt.delta_commit_version == 1
    assert replay_receipt.closed_prior_version_count == 0
    assert replay_receipt.source_row_count == first_receipt.source_row_count
    assert replay_receipt.ledger_row_count == first_receipt.ledger_row_count

    ledger_replay_df = spark_session.read.format("delta").load(str(ledger_dir))
    replay_ledger_totals = (
        ledger_replay_df.agg(
            *(
                F.sum(F.col(col)).cast(MONEY_DECIMAL_TYPE).alias(col)
                for col in CLAIM_LEDGER_MONEY_COLUMNS
            )
        )
        .collect()[0]
        .asDict()
    )
    replay_ledger_hash = _canonical_df_sha256(ledger_replay_df, ("claim_line_id", "valid_from"))

    assert replay_ledger_totals == first_ledger_totals
    for val in replay_ledger_totals.values():
        assert isinstance(val, Decimal)
    assert replay_ledger_hash == first_ledger_hash

    close_replay_df = read_rcm_close_as_of_from_ledger(ledger_dir, "2026-01", spark=spark_session)
    replay_close_rows = [row.asDict() for row in close_replay_df.collect()]
    replay_close_hash = _canonical_df_sha256(
        close_replay_df,
        ("as_of_close_month", "service_month", "clinic_id", "payer_id"),
    )

    assert replay_close_rows == first_close_rows
    assert replay_close_hash == first_close_hash


@pytest.mark.live
def test_point_in_time_non_retroactivity_across_month2_late_adjustments(
    spark_session: SparkSession,
    ci_mini_dataset: DatasetGenerationSummary,
    tmp_path: Path,
) -> None:
    """As-of Close Month 1 output is identical before and after merging Month 2 late adjustments."""
    ensure_spark_utc_ansi(spark_session)
    ledger_dir = tmp_path / "silver_rcm_non_retro"

    # Verify ci_mini Month 2 contains genuine late-arriving adjustments for Month 1 services.
    partitions = dict(discover_claim_month_partitions(ci_mini_dataset.output_dir))
    m2_files = sorted(p for p in partitions["2026-02"].rglob("*.parquet") if p.is_file())
    m2_raw_df = spark_session.read.option("recursiveFileLookup", "true").parquet(
        *[str(p) for p in m2_files]
    )
    m2_late_adj_count = m2_raw_df.filter(F.col("service_date") < F.lit(date(2026, 2, 1))).count()
    assert m2_late_adj_count > 0, "Expected positive late-adjustment count in Month 2"

    # Merge Month 1 and snapshot as-of 2026-01.
    m1_receipts = ingest_monthly_claims_to_delta(
        ci_mini_dataset.output_dir,
        ledger_dir,
        spark=spark_session,
        through_close_month="2026-01",
    )
    assert m1_receipts[0].delta_commit_version == 0

    m1_close_before_df = read_rcm_close_as_of_from_ledger(
        ledger_dir,
        "2026-01",
        spark=spark_session,
    )
    assert tuple(m1_close_before_df.columns) == RCM_CLOSE_COLUMNS
    _assert_no_floating_columns(m1_close_before_df.schema)
    for money_col in RCM_CLOSE_MONEY_COLUMNS:
        assert m1_close_before_df.schema[money_col].dataType == MONEY_DECIMAL_TYPE

    m1_rows_before = [row.asDict() for row in m1_close_before_df.collect()]
    m1_hash_before = _canonical_df_sha256(
        m1_close_before_df,
        ("as_of_close_month", "service_month", "clinic_id", "payer_id"),
    )
    assert len(m1_rows_before) > 0

    # Merge Month 2 into the same Silver ledger in a single atomic commit.
    m2_receipt = merge_claims_batch_to_delta(
        m2_raw_df,
        ledger_dir,
        spark=spark_session,
        close_month_label="2026-02",
    )
    assert m2_receipt.delta_commit_version == 1
    assert m2_receipt.ledger_row_count == (
        m1_receipts[0].ledger_row_count + m2_receipt.source_row_count
    )

    # Re-query as-of 2026-01: must remain byte/row-identical despite Month 2 late adjustments.
    m1_close_after_df = read_rcm_close_as_of_from_ledger(
        ledger_dir,
        "2026-01",
        spark=spark_session,
    )
    m1_rows_after = [row.asDict() for row in m1_close_after_df.collect()]
    m1_hash_after = _canonical_df_sha256(
        m1_close_after_df,
        ("as_of_close_month", "service_month", "clinic_id", "payer_id"),
    )
    assert m1_rows_after == m1_rows_before
    assert m1_hash_after == m1_hash_before

    # Confirm Month 2 as-of close reflects the late adjustments for service_month 2026-01.
    m2_close_df = read_rcm_close_as_of_from_ledger(ledger_dir, "2026-02", spark=spark_session)
    m1_jan_service_lines = sum(
        int(row["claim_line_count"]) for row in m1_rows_before if row["service_month"] == "2026-01"
    )
    m2_jan_service_lines = sum(
        int(row["claim_line_count"])
        for row in (r.asDict() for r in m2_close_df.collect())
        if row["service_month"] == "2026-01"
    )
    assert m2_jan_service_lines > m1_jan_service_lines

    # Verify full end-to-end wrapper writes Gold Delta matching ledger as-of 2026-01.
    gold_out_m1 = tmp_path / "gold_rcm_close_m1"
    returned_out = run_rcm_bitemporal_close_pyspark(
        ci_mini_dataset.output_dir,
        gold_out_m1,
        as_of_close_month="2026-01",
        spark=spark_session,
    )
    assert returned_out == gold_out_m1
    gold_m1_df = spark_session.read.format("delta").load(str(gold_out_m1))
    assert tuple(gold_m1_df.columns) == RCM_CLOSE_COLUMNS
    assert (
        _canonical_df_sha256(
            gold_m1_df,
            ("as_of_close_month", "service_month", "clinic_id", "payer_id"),
        )
        == m1_hash_before
    )


@pytest.mark.live
def test_scd2_chaining_version_closing_atomic_commit_and_out_of_order_replay(
    spark_session: SparkSession,
    tmp_path: Path,
) -> None:
    """Verify intra-batch SCD-2 chaining, cross-batch closing, atomic commits, and replay."""
    ensure_spark_utc_ansi(spark_session)
    schema = _claim_ledger_spark_schema()
    ledger_dir = tmp_path / "silver_scd2_ledger"

    t1_c1 = datetime(2026, 1, 10, 8, 0, tzinfo=UTC)
    t1_c2_v1 = datetime(2026, 1, 5, 8, 0, tzinfo=UTC)
    t1_c2_v2 = datetime(2026, 1, 12, 8, 0, tzinfo=UTC)
    t1_c2_v2_early_end = datetime(2026, 1, 18, 8, 0, tzinfo=UTC)
    t1_c2_v3 = datetime(2026, 1, 20, 8, 0, tzinfo=UTC)
    t1_c3_v1 = datetime(2026, 1, 8, 8, 0, tzinfo=UTC)
    t1_c3_v1_late_end = datetime(2026, 1, 25, 8, 0, tzinfo=UTC)
    t1_c3_v2 = datetime(2026, 1, 15, 8, 0, tzinfo=UTC)

    month1_rows = [
        # Claim 1: open version in Month 1 (will be closed by Month 2 amendment).
        _make_claim_row(
            claim_line_id="SYN-CLM-00000001",
            service_date=date(2026, 1, 9),
            posting_date=date(2026, 1, 10),
            close_month="2026-01",
            valid_from=t1_c1,
            valid_to=None,
            billed_amount=Decimal("200.00"),
            allowed_amount=Decimal("150.00"),
            paid_amount=Decimal("100.00"),
            carc_code="CO-45",
        ),
        # Claim 2: 3 intra-batch versions -> v1 NULL chained to v2; v2 keeps earlier valid_to.
        _make_claim_row(
            claim_line_id="SYN-CLM-00000002",
            service_date=date(2026, 1, 4),
            posting_date=date(2026, 1, 5),
            close_month="2026-01",
            valid_from=t1_c2_v1,
            valid_to=None,
            billed_amount=Decimal("300.00"),
            allowed_amount=Decimal("220.00"),
            paid_amount=Decimal("180.00"),
            carc_code="CO-45",
        ),
        _make_claim_row(
            claim_line_id="SYN-CLM-00000002",
            service_date=date(2026, 1, 4),
            posting_date=date(2026, 1, 12),
            close_month="2026-01",
            valid_from=t1_c2_v2,
            valid_to=t1_c2_v2_early_end,
            billed_amount=Decimal("300.00"),
            allowed_amount=Decimal("220.00"),
            paid_amount=Decimal("190.00"),
            carc_code="CO-45",
        ),
        _make_claim_row(
            claim_line_id="SYN-CLM-00000002",
            service_date=date(2026, 1, 4),
            posting_date=date(2026, 1, 20),
            close_month="2026-01",
            valid_from=t1_c2_v3,
            valid_to=None,
            billed_amount=Decimal("300.00"),
            allowed_amount=Decimal("220.00"),
            paid_amount=Decimal("200.00"),
            carc_code="CO-45",
        ),
        # Claim 3: duplicate (claim_line_id, valid_from) keeping latest posting_date,
        # plus valid_to > next_valid_from tightened down to next_valid_from.
        _make_claim_row(
            claim_line_id="SYN-CLM-00000003",
            service_date=date(2026, 1, 7),
            posting_date=date(2026, 1, 8),
            close_month="2026-01",
            valid_from=t1_c3_v1,
            valid_to=t1_c3_v1_late_end,
            billed_amount=Decimal("100.00"),
            allowed_amount=Decimal("80.00"),
            paid_amount=Decimal("50.00"),
            carc_code="NONE",
        ),
        _make_claim_row(
            claim_line_id="SYN-CLM-00000003",
            service_date=date(2026, 1, 7),
            posting_date=date(2026, 1, 9),
            close_month="2026-01",
            valid_from=t1_c3_v1,
            valid_to=t1_c3_v1_late_end,
            billed_amount=Decimal("100.00"),
            allowed_amount=Decimal("80.00"),
            paid_amount=Decimal("75.00"),
            carc_code="NONE",
        ),
        _make_claim_row(
            claim_line_id="SYN-CLM-00000003",
            service_date=date(2026, 1, 7),
            posting_date=date(2026, 1, 15),
            close_month="2026-01",
            valid_from=t1_c3_v2,
            valid_to=None,
            billed_amount=Decimal("100.00"),
            allowed_amount=Decimal("80.00"),
            paid_amount=Decimal("80.00"),
            carc_code="NONE",
        ),
    ]
    month1_df = spark_session.createDataFrame(month1_rows, schema=schema)

    receipt_m1 = merge_claims_batch_to_delta(
        month1_df,
        ledger_dir,
        spark=spark_session,
        close_month_label="2026-01",
    )
    assert receipt_m1.delta_commit_version == 0
    assert receipt_m1.source_row_count == 6
    assert receipt_m1.ledger_row_count == 6
    assert receipt_m1.closed_prior_version_count == 0

    def _collect_versions() -> dict[tuple[str, datetime], tuple[datetime | None, Decimal]]:
        rows = (
            spark_session.read.format("delta")
            .load(str(ledger_dir))
            .select("claim_line_id", "valid_from", "valid_to", "paid_amount")
            .collect()
        )
        return {
            (str(r["claim_line_id"]), r["valid_from"].astimezone(UTC)): (
                None if r["valid_to"] is None else r["valid_to"].astimezone(UTC),
                r["paid_amount"],
            )
            for r in rows
        }

    versions_after_m1 = _collect_versions()
    assert versions_after_m1 == {
        ("SYN-CLM-00000001", t1_c1): (None, Decimal("100.00")),
        ("SYN-CLM-00000002", t1_c2_v1): (t1_c2_v2, Decimal("180.00")),
        ("SYN-CLM-00000002", t1_c2_v2): (t1_c2_v2_early_end, Decimal("190.00")),
        ("SYN-CLM-00000002", t1_c2_v3): (None, Decimal("200.00")),
        ("SYN-CLM-00000003", t1_c3_v1): (t1_c3_v2, Decimal("75.00")),
        ("SYN-CLM-00000003", t1_c3_v2): (None, Decimal("80.00")),
    }

    close_m1_before = [
        row.asDict()
        for row in read_rcm_close_as_of_from_ledger(
            ledger_dir,
            "2026-01",
            spark=spark_session,
        ).collect()
    ]
    assert close_m1_before == [
        {
            "as_of_close_month": "2026-01",
            "service_month": "2026-01",
            "clinic_id": "SYN-CLN-001",
            "payer_id": "SYN-PAY-001",
            "claim_line_count": 3,
            "total_billed_amount": Decimal("600.00"),
            "total_allowed_amount": Decimal("450.00"),
            "total_paid_amount": Decimal("380.00"),
            "total_contractual_adj_amount": Decimal("150.00"),
            "total_co45_underpayment_amount": Decimal("70.00"),
        }
    ]

    # Month 2 amends Claim 1 & Claim 2 (closing their prior open versions) + inserts Claim 4.
    t2_c1 = datetime(2026, 2, 5, 10, 0, tzinfo=UTC)
    t2_c2 = datetime(2026, 2, 10, 10, 0, tzinfo=UTC)
    t2_c4 = datetime(2026, 2, 12, 10, 0, tzinfo=UTC)

    month2_rows = [
        _make_claim_row(
            claim_line_id="SYN-CLM-00000001",
            service_date=date(2026, 1, 9),
            posting_date=date(2026, 2, 5),
            close_month="2026-02",
            valid_from=t2_c1,
            valid_to=None,
            billed_amount=Decimal("200.00"),
            allowed_amount=Decimal("150.00"),
            paid_amount=Decimal("125.00"),
            carc_code="CO-45",
        ),
        _make_claim_row(
            claim_line_id="SYN-CLM-00000002",
            service_date=date(2026, 1, 4),
            posting_date=date(2026, 2, 10),
            close_month="2026-02",
            valid_from=t2_c2,
            valid_to=None,
            billed_amount=Decimal("300.00"),
            allowed_amount=Decimal("220.00"),
            paid_amount=Decimal("220.00"),
            carc_code="CO-45",
        ),
        _make_claim_row(
            claim_line_id="SYN-CLM-00000004",
            service_date=date(2026, 2, 11),
            posting_date=date(2026, 2, 12),
            close_month="2026-02",
            valid_from=t2_c4,
            valid_to=None,
            billed_amount=Decimal("400.00"),
            allowed_amount=Decimal("350.00"),
            paid_amount=Decimal("300.00"),
            carc_code="CO-45",
        ),
    ]
    month2_df = spark_session.createDataFrame(month2_rows, schema=schema)

    receipt_m2 = merge_claims_batch_to_delta(
        month2_df,
        ledger_dir,
        spark=spark_session,
        close_month_label="2026-02",
    )
    # Single-commit atomic Delta MERGE: version increments by exactly +1 (0 -> 1).
    assert receipt_m2.delta_commit_version == 1
    assert receipt_m2.closed_prior_version_count == 2
    assert receipt_m2.ledger_row_count == 9

    latest_op = (
        DeltaTable.forPath(spark_session, str(ledger_dir))
        .history(1)
        .select("version", "operation")
        .collect()[0]
    )
    assert int(latest_op["version"]) == 1
    assert str(latest_op["operation"]) == "MERGE"

    expected_versions_after_m2 = {
        ("SYN-CLM-00000001", t1_c1): (t2_c1, Decimal("100.00")),
        ("SYN-CLM-00000001", t2_c1): (None, Decimal("125.00")),
        ("SYN-CLM-00000002", t1_c2_v1): (t1_c2_v2, Decimal("180.00")),
        ("SYN-CLM-00000002", t1_c2_v2): (t1_c2_v2_early_end, Decimal("190.00")),
        ("SYN-CLM-00000002", t1_c2_v3): (t2_c2, Decimal("200.00")),
        ("SYN-CLM-00000002", t2_c2): (None, Decimal("220.00")),
        ("SYN-CLM-00000003", t1_c3_v1): (t1_c3_v2, Decimal("75.00")),
        ("SYN-CLM-00000003", t1_c3_v2): (None, Decimal("80.00")),
        ("SYN-CLM-00000004", t2_c4): (None, Decimal("300.00")),
    }
    assert _collect_versions() == expected_versions_after_m2

    # As-of 2026-01 remains strictly non-retroactive after Month 2 amendments.
    close_m1_after_m2 = [
        row.asDict()
        for row in read_rcm_close_as_of_from_ledger(
            ledger_dir,
            "2026-01",
            spark=spark_session,
        ).collect()
    ]
    assert close_m1_after_m2 == close_m1_before

    close_m2_before_replay = [
        row.asDict()
        for row in read_rcm_close_as_of_from_ledger(
            ledger_dir,
            "2026-02",
            spark=spark_session,
        ).collect()
    ]

    # Out-of-order replay of Month 1 AFTER Month 2: must NOT reopen valid_to closed by Month 2!
    receipt_m1_replay = merge_claims_batch_to_delta(
        month1_df,
        ledger_dir,
        spark=spark_session,
        close_month_label="2026-01",
    )
    assert receipt_m1_replay.delta_commit_version == 2
    assert receipt_m1_replay.closed_prior_version_count == 0
    assert receipt_m1_replay.ledger_row_count == 9
    assert _collect_versions() == expected_versions_after_m2

    close_m1_after_replay = [
        row.asDict()
        for row in read_rcm_close_as_of_from_ledger(
            ledger_dir,
            "2026-01",
            spark=spark_session,
        ).collect()
    ]
    close_m2_after_replay = [
        row.asDict()
        for row in read_rcm_close_as_of_from_ledger(
            ledger_dir,
            "2026-02",
            spark=spark_session,
        ).collect()
    ]
    assert close_m1_after_replay == close_m1_before
    assert close_m2_after_replay == close_m2_before_replay
    assert tuple(spark_session.read.format("delta").load(str(ledger_dir)).columns) == (
        CLAIM_LEDGER_COLUMNS
    )


@pytest.mark.live
def test_co45_underpayment_isolation_and_fee_schedule_effective_join(
    spark_session: SparkSession,
    ci_mini_dataset: DatasetGenerationSummary,
    tmp_path: Path,
) -> None:
    """Verify CO-45 isolation, fee_schedule effective-date join, tolerances, and Decimal(18, 2)."""
    ensure_spark_utc_ansi(spark_session)

    # 1. Exact micro-fixture verification of effective-date boundaries, active filter, & tolerance.
    micro_dir = tmp_path / "co45_micro_input"
    _write_compact_rcm_and_fee_fixture(micro_dir)
    micro_out = tmp_path / "co45_micro_gold"
    returned_micro = run_co45_underpayment_pyspark(micro_dir, micro_out, spark=spark_session)
    assert returned_micro == micro_out

    micro_df = spark_session.read.format("delta").load(str(micro_out))
    assert tuple(micro_df.columns) == CO45_UNDERPAYMENT_COLUMNS
    _assert_no_floating_columns(micro_df.schema)
    assert micro_df.schema["underpaid_claim_count"].dataType == LongType()
    assert micro_df.schema["exceeds_tolerance_claim_count"].dataType == LongType()
    for money_col in CO45_UNDERPAYMENT_MONEY_COLUMNS:
        assert micro_df.schema[money_col].dataType == MONEY_DECIMAL_TYPE

    micro_rows = [row.asDict() for row in micro_df.collect()]
    assert micro_rows == [
        {
            "close_month": "2026-01",
            "payer_id": "SYN-PAY-001",
            "provider_id": "SYN-PRV-0001",
            "payer_provider_key": "SYN-PAY-001|SYN-PRV-0001",
            "underpaid_claim_count": 2,
            "exceeds_tolerance_claim_count": 1,
            "total_billed_amount": Decimal("650.00"),
            "total_allowed_amount": Decimal("500.00"),
            "total_paid_amount": Decimal("464.50"),
            "total_contractual_adj_amount": Decimal("150.00"),
            "total_co45_underpayment_amount": Decimal("35.50"),
        }
    ]

    # 2. Full ci_mini end-to-end CO-45 underpayment verification.
    ci_mini_out = tmp_path / "co45_ci_mini_gold"
    returned_ci_mini = run_co45_underpayment_pyspark(
        ci_mini_dataset.output_dir,
        ci_mini_out,
        spark=spark_session,
    )
    assert returned_ci_mini == ci_mini_out

    ci_df = spark_session.read.format("delta").load(str(ci_mini_out))
    assert tuple(ci_df.columns) == CO45_UNDERPAYMENT_COLUMNS
    _assert_no_floating_columns(ci_df.schema)
    assert ci_df.schema["underpaid_claim_count"].dataType == LongType()
    assert ci_df.schema["exceeds_tolerance_claim_count"].dataType == LongType()
    for money_col in CO45_UNDERPAYMENT_MONEY_COLUMNS:
        assert ci_df.schema[money_col].dataType == MONEY_DECIMAL_TYPE

    ci_rows = [row.asDict() for row in ci_df.collect()]
    assert len(ci_rows) > 0

    total_underpaid = sum(int(row["underpaid_claim_count"]) for row in ci_rows)
    total_exceeds = sum(int(row["exceeds_tolerance_claim_count"]) for row in ci_rows)
    assert total_underpaid > 0
    assert total_exceeds > 0

    for row in ci_rows:
        underpaid_cnt = int(row["underpaid_claim_count"])
        exceeds_cnt = int(row["exceeds_tolerance_claim_count"])
        assert underpaid_cnt > 0
        assert 0 <= exceeds_cnt <= underpaid_cnt

        allowed_amt = row["total_allowed_amount"]
        paid_amt = row["total_paid_amount"]
        underpay_amt = row["total_co45_underpayment_amount"]
        assert isinstance(allowed_amt, Decimal)
        assert isinstance(paid_amt, Decimal)
        assert isinstance(underpay_amt, Decimal)
        assert underpay_amt > Decimal("0.00")
        assert underpay_amt == (allowed_amt - paid_amt)
