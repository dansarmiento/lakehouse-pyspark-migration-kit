"""AST purity, cutoff edge-case, and live PySpark tests for src/migrations/transforms.py."""
# pyright: reportUnknownMemberType=false

from __future__ import annotations

import ast
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.contracts.schemas import OmopCohortRollupSpec
from src.migrations.omop_rollup import ensure_spark_utc_ansi
from src.migrations.transforms import (
    CANONICAL_WORKLOAD_IDS,
    CO45_UNDERPAYMENT_COLUMNS,
    CO45_UNDERPAYMENT_KEY_COLUMNS,
    CO45_UNDERPAYMENT_MONEY_COLUMNS,
    MONEY_DECIMAL_TYPE,
    OMOP_ROLLUP_COLUMNS,
    OMOP_ROLLUP_KEY_COLUMNS,
    OMOP_ROLLUP_MONEY_COLUMNS,
    RCM_CLOSE_COLUMNS,
    RCM_CLOSE_KEY_COLUMNS,
    RCM_CLOSE_MONEY_COLUMNS,
    WORKLOAD_CO45_UNDERPAYMENT,
    WORKLOAD_OMOP_ROLLUP,
    WORKLOAD_RCM_CLOSE,
    compute_close_month_cutoff_utc,
    transform_co45_underpayment,
    transform_omop_ancestor_rollup,
    transform_rcm_bitemporal_close,
)

MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "src" / "migrations"
TRANSFORMS_FILE = MIGRATIONS_DIR / "transforms.py"

_FORBIDDEN_FLOAT_CLASS_NAMES: frozenset[str] = frozenset({"Float" + "Type", "Double" + "Type"})
_FORBIDDEN_TRANSFORM_MODULES: frozenset[str] = frozenset(
    {"os", "pathlib", "delta", "duckdb", "pyarrow"}
)
_FORBIDDEN_TRANSFORM_IDENTIFIERS: frozenset[str] = frozenset(
    {
        "SparkSession",
        "Path",
        "pathlib",
        "os",
        "delta",
        "duckdb",
        "pyarrow",
    }
    | _FORBIDDEN_FLOAT_CLASS_NAMES
)
_FORBIDDEN_DATAFRAME_IO_ATTRS: frozenset[str] = frozenset(
    {"read", "write", "save", "saveAsTable", "sql", "table"}
)


def test_transforms_module_ast_purity() -> None:
    """Verify src/migrations/transforms.py has zero session, filesystem, I/O, or float types."""
    assert TRANSFORMS_FILE.is_file(), f"Missing transforms module: {TRANSFORMS_FILE}"
    tree = ast.parse(TRANSFORMS_FILE.read_text(encoding="utf-8"), filename=str(TRANSFORMS_FILE))
    violations: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.split(".", maxsplit=1)[0]
                if top in _FORBIDDEN_TRANSFORM_MODULES:
                    violations.append(f"line {node.lineno}: forbidden import '{alias.name}'")
                if alias.asname in _FORBIDDEN_TRANSFORM_IDENTIFIERS:
                    violations.append(f"line {node.lineno}: forbidden alias '{alias.asname}'")
        elif isinstance(node, ast.ImportFrom):
            module_name = node.module or ""
            top = module_name.split(".", maxsplit=1)[0]
            if top in _FORBIDDEN_TRANSFORM_MODULES:
                violations.append(f"line {node.lineno}: forbidden from-import '{module_name}'")
            if module_name.startswith(("src.app", "src.benchmarks")):
                violations.append(f"line {node.lineno}: layer violation import '{module_name}'")
            for alias in node.names:
                if alias.name in _FORBIDDEN_TRANSFORM_IDENTIFIERS:
                    violations.append(
                        f"line {node.lineno}: forbidden imported symbol '{alias.name}'"
                    )
                if alias.asname in _FORBIDDEN_TRANSFORM_IDENTIFIERS:
                    violations.append(
                        f"line {node.lineno}: forbidden imported alias '{alias.asname}'"
                    )
        elif isinstance(node, ast.Name):
            if node.id in _FORBIDDEN_TRANSFORM_IDENTIFIERS:
                violations.append(f"line {node.lineno}: forbidden identifier '{node.id}'")
        elif isinstance(node, ast.Attribute):
            if node.attr in _FORBIDDEN_TRANSFORM_IDENTIFIERS:
                violations.append(f"line {node.lineno}: forbidden attribute '{node.attr}'")
            if node.attr in _FORBIDDEN_DATAFRAME_IO_ATTRS:
                violations.append(f"line {node.lineno}: forbidden DataFrame I/O '.{node.attr}'")

    assert not violations, "AST purity violations in src/migrations/transforms.py:\n" + "\n".join(
        violations
    )


def test_migrations_zero_float_or_double_spark_types() -> None:
    """Scan all src/migrations/*.py files to guarantee zero floating-point Spark type usage."""
    files = sorted(MIGRATIONS_DIR.rglob("*.py"))
    rel_names = {p.relative_to(MIGRATIONS_DIR).as_posix() for p in files}
    assert {"transforms.py", "omop_rollup.py"}.issubset(rel_names)

    violations: list[str] = []
    for path in files:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        rel = path.relative_to(MIGRATIONS_DIR).as_posix()
        for node in ast.walk(tree):
            if isinstance(node, ast.Name) and node.id in _FORBIDDEN_FLOAT_CLASS_NAMES:
                violations.append(f"{rel}:{node.lineno}: forbidden Spark type '{node.id}'")
            elif isinstance(node, ast.Attribute) and node.attr in _FORBIDDEN_FLOAT_CLASS_NAMES:
                violations.append(f"{rel}:{node.lineno}: forbidden Spark attribute '{node.attr}'")
            elif isinstance(node, ast.ImportFrom):
                for alias in node.names:
                    if (
                        alias.name in _FORBIDDEN_FLOAT_CLASS_NAMES
                        or alias.asname in _FORBIDDEN_FLOAT_CLASS_NAMES
                    ):
                        violations.append(
                            f"{rel}:{node.lineno}: forbidden Spark import '{alias.name}'"
                        )

    assert not violations, "Floating-point Spark type violations in src/migrations/:\n" + "\n".join(
        violations
    )


def test_canonical_constants_and_column_contracts() -> None:
    """Verify exported workload IDs, column order tuples, and DecimalType(18, 2) constant."""
    assert MONEY_DECIMAL_TYPE == DecimalType(18, 2)
    assert CANONICAL_WORKLOAD_IDS == (
        WORKLOAD_OMOP_ROLLUP,
        WORKLOAD_RCM_CLOSE,
        WORKLOAD_CO45_UNDERPAYMENT,
    )
    assert OMOP_ROLLUP_COLUMNS == (
        "ancestor_concept_id",
        "ancestor_concept_name",
        "matched_descendant_concepts",
        "distinct_patient_count",
        "suppressed",
        "encounter_count",
        "total_paid_amount",
    )
    assert OMOP_ROLLUP_KEY_COLUMNS == ("ancestor_concept_id",)
    assert OMOP_ROLLUP_MONEY_COLUMNS == ("total_paid_amount",)

    assert RCM_CLOSE_COLUMNS == (
        "as_of_close_month",
        "service_month",
        "clinic_id",
        "payer_id",
        "claim_line_count",
        "total_billed_amount",
        "total_allowed_amount",
        "total_paid_amount",
        "total_contractual_adj_amount",
        "total_co45_underpayment_amount",
    )
    assert RCM_CLOSE_KEY_COLUMNS == (
        "as_of_close_month",
        "service_month",
        "clinic_id",
        "payer_id",
    )
    assert RCM_CLOSE_MONEY_COLUMNS == (
        "total_billed_amount",
        "total_allowed_amount",
        "total_paid_amount",
        "total_contractual_adj_amount",
        "total_co45_underpayment_amount",
    )

    assert CO45_UNDERPAYMENT_COLUMNS == (
        "close_month",
        "payer_id",
        "provider_id",
        "payer_provider_key",
        "underpaid_claim_count",
        "exceeds_tolerance_claim_count",
        "total_billed_amount",
        "total_allowed_amount",
        "total_paid_amount",
        "total_contractual_adj_amount",
        "total_co45_underpayment_amount",
    )
    assert CO45_UNDERPAYMENT_KEY_COLUMNS == (
        "close_month",
        "payer_id",
        "provider_id",
        "payer_provider_key",
    )
    assert CO45_UNDERPAYMENT_MONEY_COLUMNS == (
        "total_billed_amount",
        "total_allowed_amount",
        "total_paid_amount",
        "total_contractual_adj_amount",
        "total_co45_underpayment_amount",
    )


@pytest.mark.parametrize(
    ("close_month", "expected"),
    [
        ("2026-01", datetime(2026, 2, 1, 0, 0, 0, tzinfo=UTC)),
        ("2026-02", datetime(2026, 3, 1, 0, 0, 0, tzinfo=UTC)),
        ("2024-02", datetime(2024, 3, 1, 0, 0, 0, tzinfo=UTC)),
        ("2026-11", datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC)),
        ("2026-12", datetime(2027, 1, 1, 0, 0, 0, tzinfo=UTC)),
        ("1999-12", datetime(2000, 1, 1, 0, 0, 0, tzinfo=UTC)),
    ],
)
def test_compute_close_month_cutoff_utc_valid_and_rollover(
    close_month: str,
    expected: datetime,
) -> None:
    """Verify exact UTC exclusive cutoff T_M including December->January year rollover."""
    cutoff = compute_close_month_cutoff_utc(close_month)
    assert cutoff == expected
    assert cutoff.tzinfo is UTC
    assert cutoff.utcoffset() == timedelta(0)


@pytest.mark.parametrize(
    "bad_month",
    [
        "",
        "2026-00",
        "2026-13",
        "2026-1",
        "26-01",
        "2026-01-01",
        "2026/01",
        "abcd-01",
        "2026-01\n",
        " 2026-01",
        "2026-01 ",
        "0000-01",
        "9999-12",
        "\u0662\u0660\u0662\u0666-\u0660\u0661",
    ],
)
def test_compute_close_month_cutoff_utc_rejects_invalid_inputs(bad_month: str) -> None:
    """Verify invalid close_month strings strictly raise ValueError."""
    with pytest.raises(ValueError):
        _ = compute_close_month_cutoff_utc(bad_month)


def _assert_no_floating_columns(schema: StructType) -> None:
    for field in schema.fields:
        assert field.dataType.simpleString() not in {"float", "double"}, (
            f"Unexpected floating-point column {field.name}: {field.dataType}"
        )


@pytest.mark.live
def test_transform_omop_ancestor_rollup_in_memory(spark_session: SparkSession) -> None:
    """Execute transform_omop_ancestor_rollup on in-memory DataFrames and check exact schema."""
    ensure_spark_utc_ansi(spark_session)
    assert spark_session.conf.get("spark.sql.ansi.enabled") == "true"
    assert spark_session.conf.get("spark.sql.session.timeZone") == "UTC"

    concept_schema = StructType(
        [
            StructField("concept_id", LongType(), False),
            StructField("concept_name", StringType(), False),
            StructField("vocabulary_version", StringType(), False),
        ]
    )
    concept_df = spark_session.createDataFrame(
        [
            (100, "Zero Match Root", "v2027.01-SYN"),
            (200, "Suppressed Root", "v2027.01-SYN"),
            (300, "Unsuppressed Root", "v2027.01-SYN"),
            (300, "Stale Vocab Root", "v2025.01-OLD"),
        ],
        schema=concept_schema,
    )

    ancestor_schema = StructType(
        [
            StructField("ancestor_concept_id", LongType(), False),
            StructField("descendant_concept_id", LongType(), False),
        ]
    )
    concept_ancestor_df = spark_session.createDataFrame(
        [
            (100, 100),
            (200, 200),
            (200, 201),
            (200, 201),  # Duplicate edge must not inflate metrics
            (300, 300),
            (300, 301),
            (300, 302),
        ],
        schema=ancestor_schema,
    )

    encounters_schema = StructType(
        [
            StructField("encounter_id", StringType(), False),
            StructField("synthetic_patient_id", StringType(), False),
            StructField("care_setting", StringType(), False),
            StructField("primary_concept_id", LongType(), False),
        ]
    )
    encounters_df = spark_session.createDataFrame(
        [
            # Suppressed root 200: 1 patient, 2 encounters
            ("SYN-ENC-00000001", "SYN-PAT-000001", "INPATIENT", 201),
            ("SYN-ENC-00000002", "SYN-PAT-000001", "INPATIENT", 200),
            # Unsuppressed root 300: 2 patients, 3 encounters across 2 descendants
            ("SYN-ENC-00000003", "SYN-PAT-000002", "INPATIENT", 301),
            ("SYN-ENC-00000004", "SYN-PAT-000002", "INPATIENT", 302),
            ("SYN-ENC-00000005", "SYN-PAT-000003", "OUTPATIENT", 301),
        ],
        schema=encounters_schema,
    )

    claims_schema = StructType(
        [
            StructField("synthetic_patient_id", StringType(), False),
            StructField("valid_to", TimestampType(), True),
            StructField("paid_amount", MONEY_DECIMAL_TYPE, False),
        ]
    )
    claims_df = spark_session.createDataFrame(
        [
            ("SYN-PAT-000001", None, Decimal("110.25")),
            ("SYN-PAT-000001", datetime(2026, 2, 1, tzinfo=UTC), Decimal("500.00")),  # Superseded
            ("SYN-PAT-000002", None, Decimal("200.50")),
            ("SYN-PAT-000002", None, Decimal("49.50")),
            ("SYN-PAT-000003", None, Decimal("75.10")),
        ],
        schema=claims_schema,
    )

    spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(300, 100, 200),
        min_cell_size=2,
        vocabulary_version="v2027.01-SYN",
        care_setting_filter=None,
    )
    result_df = transform_omop_ancestor_rollup(
        encounters_df=encounters_df,
        claims_df=claims_df,
        concept_df=concept_df,
        concept_ancestor_df=concept_ancestor_df,
        spec=spec,
    )

    assert tuple(result_df.columns) == OMOP_ROLLUP_COLUMNS
    _assert_no_floating_columns(result_df.schema)
    assert result_df.schema["ancestor_concept_id"].dataType == LongType()
    assert result_df.schema["ancestor_concept_name"].dataType == StringType()
    assert result_df.schema["matched_descendant_concepts"].dataType == LongType()
    assert result_df.schema["distinct_patient_count"].dataType == LongType()
    assert result_df.schema["suppressed"].dataType == BooleanType()
    assert result_df.schema["encounter_count"].dataType == LongType()
    assert result_df.schema["total_paid_amount"].dataType == MONEY_DECIMAL_TYPE

    rows = [row.asDict() for row in result_df.collect()]
    assert rows == [
        {
            "ancestor_concept_id": 100,
            "ancestor_concept_name": "Zero Match Root",
            "matched_descendant_concepts": 0,
            "distinct_patient_count": 0,
            "suppressed": False,
            "encounter_count": 0,
            "total_paid_amount": Decimal("0.00"),
        },
        {
            "ancestor_concept_id": 200,
            "ancestor_concept_name": "Suppressed Root",
            "matched_descendant_concepts": 2,
            "distinct_patient_count": None,
            "suppressed": True,
            "encounter_count": 2,
            "total_paid_amount": Decimal("110.25"),
        },
        {
            "ancestor_concept_id": 300,
            "ancestor_concept_name": "Unsuppressed Root",
            "matched_descendant_concepts": 2,
            "distinct_patient_count": 2,
            "suppressed": False,
            "encounter_count": 3,
            "total_paid_amount": Decimal("325.10"),
        },
    ]


@pytest.mark.live
def test_transform_rcm_bitemporal_close_in_memory(spark_session: SparkSession) -> None:
    """Execute transform_rcm_bitemporal_close checking bi-temporal cutoffs and exact Decimals."""
    ensure_spark_utc_ansi(spark_session)

    claims_schema = StructType(
        [
            StructField("close_month", StringType(), False),
            StructField("service_date", DateType(), False),
            StructField("clinic_id", StringType(), False),
            StructField("payer_id", StringType(), False),
            StructField("valid_from", TimestampType(), False),
            StructField("valid_to", TimestampType(), True),
            StructField("billed_amount", MONEY_DECIMAL_TYPE, False),
            StructField("allowed_amount", MONEY_DECIMAL_TYPE, False),
            StructField("paid_amount", MONEY_DECIMAL_TYPE, False),
            StructField("contractual_adj_amount", MONEY_DECIMAL_TYPE, False),
            StructField("carc_code", StringType(), False),
        ]
    )
    t_m = datetime(2026, 3, 1, 0, 0, 0, tzinfo=UTC)
    before_t_m = t_m - timedelta(microseconds=1)

    claims_df = spark_session.createDataFrame(
        [
            # 1. Prior close_month, active (valid_to IS NULL), CO-45 underpaid by $30.25 -> IN
            (
                "2026-01",
                date(2026, 1, 10),
                "SYN-CLN-001",
                "SYN-PAY-001",
                datetime(2026, 1, 12, 8, 0, tzinfo=UTC),
                None,
                Decimal("500.00"),
                Decimal("400.00"),
                Decimal("369.75"),
                Decimal("100.00"),
                "CO-45",
            ),
            # 2. Current close_month, late-arriving Jan service_date, valid_to == T_M -> IN
            (
                "2026-02",
                date(2026, 1, 25),
                "SYN-CLN-001",
                "SYN-PAY-001",
                datetime(2026, 2, 10, 12, 0, tzinfo=UTC),
                t_m,
                Decimal("200.00"),
                Decimal("150.00"),
                Decimal("150.00"),
                Decimal("50.00"),
                "CO-45",  # allowed == paid => $0.00 CO-45 underpayment
            ),
            # 3. Current close_month, Feb service_date, PR-1 with allowed > paid -> IN, $0.00 CO-45
            (
                "2026-02",
                date(2026, 2, 14),
                "SYN-CLN-001",
                "SYN-PAY-002",
                datetime(2026, 2, 18, 9, 0, tzinfo=UTC),
                None,
                Decimal("300.00"),
                Decimal("240.00"),
                Decimal("200.00"),
                Decimal("60.00"),
                "PR-1",
            ),
            # 4. Superseded 1us before T_M -> OUT
            (
                "2026-02",
                date(2026, 2, 5),
                "SYN-CLN-001",
                "SYN-PAY-002",
                datetime(2026, 2, 6, 0, 0, tzinfo=UTC),
                before_t_m,
                Decimal("999.00"),
                Decimal("800.00"),
                Decimal("700.00"),
                Decimal("199.00"),
                "CO-45",
            ),
            # 5. valid_from == T_M (exclusive cutoff) -> OUT
            (
                "2026-02",
                date(2026, 2, 20),
                "SYN-CLN-001",
                "SYN-PAY-002",
                t_m,
                None,
                Decimal("888.00"),
                Decimal("700.00"),
                Decimal("600.00"),
                Decimal("188.00"),
                "CO-45",
            ),
            # 6. Future close_month > as_of_close_month -> OUT
            (
                "2026-03",
                date(2026, 2, 22),
                "SYN-CLN-001",
                "SYN-PAY-001",
                datetime(2026, 2, 25, 0, 0, tzinfo=UTC),
                None,
                Decimal("777.00"),
                Decimal("600.00"),
                Decimal("500.00"),
                Decimal("177.00"),
                "CO-45",
            ),
        ],
        schema=claims_schema,
    )

    result_df = transform_rcm_bitemporal_close(claims_df, as_of_close_month="2026-02")

    assert tuple(result_df.columns) == RCM_CLOSE_COLUMNS
    _assert_no_floating_columns(result_df.schema)
    assert result_df.schema["claim_line_count"].dataType == LongType()
    for money_col in RCM_CLOSE_MONEY_COLUMNS:
        assert result_df.schema[money_col].dataType == MONEY_DECIMAL_TYPE

    rows = [row.asDict() for row in result_df.collect()]
    assert rows == [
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
            "payer_id": "SYN-PAY-002",
            "claim_line_count": 1,
            "total_billed_amount": Decimal("300.00"),
            "total_allowed_amount": Decimal("240.00"),
            "total_paid_amount": Decimal("200.00"),
            "total_contractual_adj_amount": Decimal("60.00"),
            "total_co45_underpayment_amount": Decimal("0.00"),
        },
    ]


@pytest.mark.live
def test_transform_co45_underpayment_in_memory(spark_session: SparkSession) -> None:
    """Execute transform_co45_underpayment checking fee-schedule window join and tolerance."""
    ensure_spark_utc_ansi(spark_session)

    claims_schema = StructType(
        [
            StructField("close_month", StringType(), False),
            StructField("payer_id", StringType(), False),
            StructField("provider_id", StringType(), False),
            StructField("payer_provider_key", StringType(), False),
            StructField("service_date", DateType(), False),
            StructField("valid_to", TimestampType(), True),
            StructField("billed_amount", MONEY_DECIMAL_TYPE, False),
            StructField("allowed_amount", MONEY_DECIMAL_TYPE, False),
            StructField("paid_amount", MONEY_DECIMAL_TYPE, False),
            StructField("contractual_adj_amount", MONEY_DECIMAL_TYPE, False),
            StructField("carc_code", StringType(), False),
        ]
    )
    fee_schema = StructType(
        [
            StructField("payer_id", StringType(), False),
            StructField("provider_id", StringType(), False),
            StructField("payer_provider_key", StringType(), False),
            StructField("contracted_rate_amount", MONEY_DECIMAL_TYPE, False),
            StructField("underpayment_tolerance_amount", MONEY_DECIMAL_TYPE, False),
            StructField("effective_from", DateType(), False),
            StructField("effective_to", DateType(), False),
        ]
    )

    fee_df = spark_session.createDataFrame(
        [
            (
                "SYN-PAY-001",
                "SYN-PRV-0001",
                "SYN-PAY-001|SYN-PRV-0001",
                Decimal("450.00"),
                Decimal("10.00"),
                date(2026, 1, 1),
                date(2026, 12, 31),
            ),
        ],
        schema=fee_schema,
    )
    claims_df = spark_session.createDataFrame(
        [
            # 1. Active CO-45, underpayment $15.50 > $10.00 tolerance, effective_from boundary -> IN
            (
                "2026-01",
                "SYN-PAY-001",
                "SYN-PRV-0001",
                "SYN-PAY-001|SYN-PRV-0001",
                date(2026, 1, 1),
                None,
                Decimal("300.00"),
                Decimal("200.00"),
                Decimal("184.50"),
                Decimal("100.00"),
                "CO-45",
            ),
            # 2. Active CO-45, underpayment $10.00 == $10.00 tolerance, effective_to boundary -> IN
            (
                "2026-01",
                "SYN-PAY-001",
                "SYN-PRV-0001",
                "SYN-PAY-001|SYN-PRV-0001",
                date(2026, 12, 31),
                None,
                Decimal("250.00"),
                Decimal("180.00"),
                Decimal("170.00"),
                Decimal("70.00"),
                "CO-45",
            ),
            # 3. Active CO-45, underpayment $5.25 < $10.00 tolerance -> IN (not exceeding)
            (
                "2026-01",
                "SYN-PAY-001",
                "SYN-PRV-0001",
                "SYN-PAY-001|SYN-PRV-0001",
                date(2026, 6, 15),
                None,
                Decimal("150.00"),
                Decimal("100.00"),
                Decimal("94.75"),
                Decimal("50.00"),
                "CO-45",
            ),
            # 4. Superseded CO-45 -> OUT
            (
                "2026-01",
                "SYN-PAY-001",
                "SYN-PRV-0001",
                "SYN-PAY-001|SYN-PRV-0001",
                date(2026, 3, 1),
                datetime(2026, 3, 5, tzinfo=UTC),
                Decimal("500.00"),
                Decimal("400.00"),
                Decimal("300.00"),
                Decimal("100.00"),
                "CO-45",
            ),
            # 5. Active PR-1 -> OUT
            (
                "2026-01",
                "SYN-PAY-001",
                "SYN-PRV-0001",
                "SYN-PAY-001|SYN-PRV-0001",
                date(2026, 3, 1),
                None,
                Decimal("500.00"),
                Decimal("400.00"),
                Decimal("350.00"),
                Decimal("100.00"),
                "PR-1",
            ),
            # 6. Active CO-45 with allowed == paid -> OUT
            (
                "2026-01",
                "SYN-PAY-001",
                "SYN-PRV-0001",
                "SYN-PAY-001|SYN-PRV-0001",
                date(2026, 3, 1),
                None,
                Decimal("500.00"),
                Decimal("400.00"),
                Decimal("400.00"),
                Decimal("100.00"),
                "CO-45",
            ),
            # 7. Active CO-45 outside fee schedule window -> OUT
            (
                "2026-01",
                "SYN-PAY-001",
                "SYN-PRV-0001",
                "SYN-PAY-001|SYN-PRV-0001",
                date(2025, 12, 31),
                None,
                Decimal("500.00"),
                Decimal("400.00"),
                Decimal("300.00"),
                Decimal("100.00"),
                "CO-45",
            ),
        ],
        schema=claims_schema,
    )

    result_df = transform_co45_underpayment(claims_df=claims_df, fee_schedule_df=fee_df)

    assert tuple(result_df.columns) == CO45_UNDERPAYMENT_COLUMNS
    _assert_no_floating_columns(result_df.schema)
    assert result_df.schema["underpaid_claim_count"].dataType == LongType()
    assert result_df.schema["exceeds_tolerance_claim_count"].dataType == LongType()
    for money_col in CO45_UNDERPAYMENT_MONEY_COLUMNS:
        assert result_df.schema[money_col].dataType == MONEY_DECIMAL_TYPE

    rows = [row.asDict() for row in result_df.collect()]
    assert rows == [
        {
            "close_month": "2026-01",
            "payer_id": "SYN-PAY-001",
            "provider_id": "SYN-PRV-0001",
            "payer_provider_key": "SYN-PAY-001|SYN-PRV-0001",
            "underpaid_claim_count": 3,
            "exceeds_tolerance_claim_count": 1,
            "total_billed_amount": Decimal("700.00"),
            "total_allowed_amount": Decimal("480.00"),
            "total_paid_amount": Decimal("449.25"),
            "total_contractual_adj_amount": Decimal("220.00"),
            "total_co45_underpayment_amount": Decimal("30.75"),
        }
    ]
