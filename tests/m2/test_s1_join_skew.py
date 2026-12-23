"""Offline and live OpenJDK 17 Spark tests for Scenario 1 (S1_JOIN_SKEW)."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import ast
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.benchmarks.harness import (
    SparkBenchmarkRunner,
    create_benchmark_spark_session,
    ensure_benchmark_dataset,
)
from src.benchmarks.metrics_collector import MONEY_DECIMAL_TYPE, materialize_and_hash
from src.benchmarks.plan_inspector import assert_sanitized_text_clean
from src.benchmarks.s1_join_skew import (
    S1_AQE_SKEW_THRESHOLDS_BY_PROFILE,
    S1_KEY_COLUMNS,
    S1_MONEY_COLUMNS,
    S1_OUTPUT_COLUMNS,
    S1_SALT_BUCKETS_BY_PROFILE,
    S1_SCENARIO_ID,
    S1_SHUFFLE_PARTITIONS_BY_PROFILE,
    S1_VARIANTS,
    build_s1_join_skew_dataframe,
    build_spark_conf,
    execute_scenario,
)
from src.contracts.schemas import (
    BenchmarkScenarioSpec,
    BenchmarkVariant,
    DataProfile,
    RuntimeEnvironmentConfig,
)

_S1_MODULE_PATH = Path(__file__).resolve().parents[2] / "src" / "benchmarks" / "s1_join_skew.py"

# Build forbidden tokens via concatenation to avoid false hits in static guards.
_FORBIDDEN_FLOAT_IDENTIFIERS: frozenset[str] = frozenset(
    {
        "Float" + "Type",
        "Double" + "Type",
    }
)
_FORBIDDEN_SQL_FLOAT_LITERALS: frozenset[str] = frozenset({"float", "double", "real"})


# ---------------------------------------------------------------------------
# Offline tests (no JVM required)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("profile", "expected_shuffle", "expected_salt", "expected_thresh", "expected_advisory"),
    [
        ("ci_mini", "16", 8, "64KB", "32KB"),
        ("benchmark_1m", "32", 16, "2MB", "1MB"),
    ],
)
def test_s1_build_spark_conf_profiles_and_variants(
    profile: DataProfile,
    expected_shuffle: str,
    expected_salt: int,
    expected_thresh: str,
    expected_advisory: str,
) -> None:
    """Verify S1 Spark confs, broadcast disablement, salt counts, and AQE skew thresholds."""
    assert S1_SALT_BUCKETS_BY_PROFILE[profile] == expected_salt
    assert str(S1_SHUFFLE_PARTITIONS_BY_PROFILE[profile]) == expected_shuffle
    assert S1_AQE_SKEW_THRESHOLDS_BY_PROFILE[profile] == (expected_thresh, expected_advisory)

    for static_variant in ("baseline", "salted"):
        spec = BenchmarkScenarioSpec(
            scenario_id=S1_SCENARIO_ID,
            variant=cast(BenchmarkVariant, static_variant),
            data_profile=profile,
        )
        conf = build_spark_conf(spec)
        assert conf["spark.sql.adaptive.enabled"] == "false"
        assert conf["spark.sql.autoBroadcastJoinThreshold"] == "-1"
        assert conf["spark.sql.shuffle.partitions"] == expected_shuffle

    aqe_spec = BenchmarkScenarioSpec(
        scenario_id=S1_SCENARIO_ID,
        variant="aqe_skew",
        data_profile=profile,
    )
    aqe_conf = build_spark_conf(aqe_spec)
    assert aqe_conf["spark.sql.adaptive.enabled"] == "true"
    assert aqe_conf["spark.sql.autoBroadcastJoinThreshold"] == "-1"
    assert aqe_conf["spark.sql.adaptive.autoBroadcastJoinThreshold"] == "-1"
    assert aqe_conf["spark.sql.adaptive.coalescePartitions.enabled"] == "false"
    assert aqe_conf["spark.sql.adaptive.skewJoin.enabled"] == "true"
    assert aqe_conf["spark.sql.adaptive.forceOptimizeSkewedJoin"] == "true"
    assert aqe_conf["spark.sql.adaptive.skewJoin.skewedPartitionFactor"] == "2"
    assert (
        aqe_conf["spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes"] == expected_thresh
    )
    assert aqe_conf["spark.sql.adaptive.advisoryPartitionSizeInBytes"] == expected_advisory
    assert aqe_conf["spark.sql.shuffle.partitions"] == expected_shuffle


def test_s1_spec_validation_and_schema_constants() -> None:
    """Reject wrong scenario_id or unsupported variant; validate column tuple contracts."""
    assert S1_VARIANTS == ("baseline", "salted", "aqe_skew")
    assert S1_KEY_COLUMNS == ("close_month", "payer_id", "provider_id", "payer_provider_key")
    assert set(S1_KEY_COLUMNS).issubset(set(S1_OUTPUT_COLUMNS))
    assert set(S1_MONEY_COLUMNS).issubset(set(S1_OUTPUT_COLUMNS))
    assert len(S1_MONEY_COLUMNS) == 6

    wrong_scenario = BenchmarkScenarioSpec(
        scenario_id="S2_DIMENSION_BROADCAST",
        variant="baseline",
        data_profile="ci_mini",
    )
    with pytest.raises(ValueError, match="S1_JOIN_SKEW"):
        _ = build_spark_conf(wrong_scenario)

    wrong_variant = BenchmarkScenarioSpec(
        scenario_id=S1_SCENARIO_ID,
        variant="broadcast",
        data_profile="ci_mini",
    )
    with pytest.raises(ValueError, match="Invalid variant"):
        _ = build_spark_conf(wrong_variant)


def test_s1_module_ast_hygiene_no_floats_no_rand_no_forbidden_imports() -> None:
    """AST-verify zero float types, zero F.rand(), ANSI-safe pmod(hash), and layer boundaries."""
    source = _S1_MODULE_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(_S1_MODULE_PATH))

    has_pmod_call = False
    has_hash_call = False

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith("src.migrations"), alias.name
                assert not alias.name.startswith("src.app"), alias.name
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            assert not mod.startswith("src.migrations"), mod
            assert not mod.startswith("src.app"), mod
            for alias in node.names:
                assert alias.name not in _FORBIDDEN_FLOAT_IDENTIFIERS, alias.name
        elif isinstance(node, ast.Name):
            assert node.id not in _FORBIDDEN_FLOAT_IDENTIFIERS, node.id
            assert node.id != "rand", "Non-deterministic rand() is forbidden in S1 salting"
        elif isinstance(node, ast.Attribute):
            assert node.attr not in _FORBIDDEN_FLOAT_IDENTIFIERS, node.attr
            assert node.attr != "rand", "Non-deterministic F.rand() is forbidden in S1 salting"
            assert node.attr != "abs", "F.abs(hash()) risks ANSI INT_MIN overflow; use F.pmod"
            if node.attr == "pmod":
                has_pmod_call = True
            elif node.attr == "hash":
                has_hash_call = True
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            lowered = node.value.strip().lower()
            assert lowered not in _FORBIDDEN_SQL_FLOAT_LITERALS, node.value

    assert has_pmod_call, "Expected ANSI-safe F.pmod() salting in s1_join_skew.py"
    assert has_hash_call, "Expected deterministic F.hash() salting in s1_join_skew.py"


def test_s1_execute_scenario_missing_fee_schedule_raises(tmp_path: Path) -> None:
    """execute_scenario fails fast with FileNotFoundError when fee_schedule.parquet is missing."""
    spec = BenchmarkScenarioSpec(
        scenario_id=S1_SCENARIO_ID,
        variant="baseline",
        data_profile="ci_mini",
    )
    with pytest.raises(FileNotFoundError, match="fee_schedule.parquet"):
        _ = execute_scenario(
            cast(SparkSession, object()),
            spec,
            tmp_path,
            tmp_path / "work",
            "test_s1_missing_fee",
        )


# ---------------------------------------------------------------------------
# Live OpenJDK 17 PySpark/Delta tests
# ---------------------------------------------------------------------------


@pytest.mark.live
def test_live_s1_join_skew_three_way_parity_and_aqe_skew_markers(tmp_path: Path) -> None:
    """Live ci_mini S1 benchmark verifies 3-way SHA-256 parity and AQE skew split plan markers."""
    data_dir = ensure_benchmark_dataset("ci_mini", tmp_path / "ci_mini_s1")

    runner = SparkBenchmarkRunner(
        runtime_config=RuntimeEnvironmentConfig(
            spark_driver_memory="2g",
            spark_shuffle_partitions=16,
        ),
        master="local[2]",
    )
    receipts, plans = runner.run_all_scenarios(
        "ci_mini",
        data_dir,
        scenarios=(S1_SCENARIO_ID,),
    )

    assert SparkSession.getActiveSession() is None
    assert len(receipts) == 3

    receipts_by_variant = {receipt.variant: receipt for receipt in receipts}
    assert set(receipts_by_variant.keys()) == {"baseline", "salted", "aqe_skew"}

    baseline_receipt = receipts_by_variant["baseline"]
    salted_receipt = receipts_by_variant["salted"]
    aqe_receipt = receipts_by_variant["aqe_skew"]

    # Exact 3-way row count and canonical NDJSON SHA-256 parity.
    assert baseline_receipt.output_row_count > 0
    assert salted_receipt.output_row_count == baseline_receipt.output_row_count
    assert aqe_receipt.output_row_count == baseline_receipt.output_row_count
    assert salted_receipt.output_checksum_sha256 == baseline_receipt.output_checksum_sha256
    assert aqe_receipt.output_checksum_sha256 == baseline_receipt.output_checksum_sha256

    # Shuffle telemetry captured from uncompressed Spark event logs.
    assert baseline_receipt.shuffle_write_bytes > 0
    assert salted_receipt.shuffle_write_bytes > 0
    assert aqe_receipt.shuffle_write_bytes > 0

    baseline_plan = plans[(S1_SCENARIO_ID, "baseline")]
    salted_plan = plans[(S1_SCENARIO_ID, "salted")]
    aqe_plan = plans[(S1_SCENARIO_ID, "aqe_skew")]

    # Baseline and salted must execute SortMergeJoin with zero BroadcastHashJoin.
    assert "SortMergeJoin" in baseline_plan.physical_plan_operators
    assert "BroadcastHashJoin" not in baseline_plan.physical_plan_operators
    assert "SortMergeJoin" in salted_plan.physical_plan_operators
    assert "BroadcastHashJoin" not in salted_plan.physical_plan_operators

    # AQE skew variant must capture post-execution Final Plan with skew split and no broadcast.
    assert aqe_plan.is_final_plan is True
    assert "AdaptiveSparkPlan" in aqe_plan.physical_plan_operators
    assert "AQEShuffleRead" in aqe_plan.physical_plan_operators
    assert aqe_plan.has_skew_split_marker is True
    assert "BroadcastHashJoin" not in aqe_plan.physical_plan_operators

    # Every sanitized physical plan must pass fail-closed leakage checks.
    for variant_plan in (baseline_plan, salted_plan, aqe_plan):
        assert_sanitized_text_clean(variant_plan.sanitized_plan_text)


@pytest.mark.live
def test_live_s1_micro_fixture_underpayment_math_and_salted_parity(tmp_path: Path) -> None:
    """Micro-fixture verifies active filtering, date bounds, exact Decimal math, and salt parity."""
    work_dir = tmp_path / "s1_micro_work"
    runtime_cfg = RuntimeEnvironmentConfig(spark_driver_memory="2g", spark_shuffle_partitions=4)

    spark, _ = create_benchmark_spark_session(
        app_name="m2-s1-micro-parity-test",
        work_dir=work_dir,
        runtime_config=runtime_cfg,
        master="local[2]",
    )
    try:
        claims_schema = StructType(
            [
                StructField("claim_line_id", StringType(), nullable=False),
                StructField("close_month", StringType(), nullable=False),
                StructField("payer_id", StringType(), nullable=False),
                StructField("provider_id", StringType(), nullable=False),
                StructField("payer_provider_key", StringType(), nullable=False),
                StructField("service_date", DateType(), nullable=False),
                StructField("valid_to", TimestampType(), nullable=True),
                StructField("carc_code", StringType(), nullable=False),
                StructField("billed_amount", MONEY_DECIMAL_TYPE, nullable=False),
                StructField("allowed_amount", MONEY_DECIMAL_TYPE, nullable=False),
                StructField("paid_amount", MONEY_DECIMAL_TYPE, nullable=False),
                StructField("contractual_adj_amount", MONEY_DECIMAL_TYPE, nullable=False),
            ]
        )
        superseded_ts = datetime(2026, 2, 1, 0, 0, tzinfo=UTC)
        key_a = "SYN-PAY-0001|SYN-PRV-0001"
        claims_df = spark.createDataFrame(
            [
                # Active CO-45 underpayment $25.00 > tolerance $15.00 -> underpaid & exceeds.
                (
                    "SYN-CLM-00000001",
                    "2026-01",
                    "SYN-PAY-0001",
                    "SYN-PRV-0001",
                    key_a,
                    date(2026, 1, 10),
                    None,
                    "CO-45",
                    Decimal("200.00"),
                    Decimal("150.00"),
                    Decimal("125.00"),
                    Decimal("50.00"),
                ),
                # Active CO-45 underpayment $15.00 == tolerance $15.00 -> underpaid, NOT exceeds.
                (
                    "SYN-CLM-00000002",
                    "2026-01",
                    "SYN-PAY-0001",
                    "SYN-PRV-0001",
                    key_a,
                    date(2026, 1, 15),
                    None,
                    "CO-45",
                    Decimal("180.00"),
                    Decimal("140.00"),
                    Decimal("125.00"),
                    Decimal("40.00"),
                ),
                # Active PR-1 patient responsibility ($30.00 diff) -> shortfall $0.00.
                (
                    "SYN-CLM-00000003",
                    "2026-01",
                    "SYN-PAY-0001",
                    "SYN-PRV-0001",
                    key_a,
                    date(2026, 1, 20),
                    None,
                    "PR-1",
                    Decimal("100.00"),
                    Decimal("80.00"),
                    Decimal("50.00"),
                    Decimal("20.00"),
                ),
                # Superseded row (valid_to IS NOT NULL) -> MUST be excluded.
                (
                    "SYN-CLM-00000004",
                    "2026-01",
                    "SYN-PAY-0001",
                    "SYN-PRV-0001",
                    key_a,
                    date(2026, 1, 20),
                    superseded_ts,
                    "CO-45",
                    Decimal("999.00"),
                    Decimal("900.00"),
                    Decimal("100.00"),
                    Decimal("99.00"),
                ),
                # Out-of-range service_date (2025-12-31 < effective_from) -> MUST be excluded.
                (
                    "SYN-CLM-00000005",
                    "2026-01",
                    "SYN-PAY-0001",
                    "SYN-PRV-0001",
                    key_a,
                    date(2025, 12, 31),
                    None,
                    "CO-45",
                    Decimal("500.00"),
                    Decimal("400.00"),
                    Decimal("100.00"),
                    Decimal("100.00"),
                ),
            ],
            schema=claims_schema,
        )

        fee_schema = StructType(
            [
                StructField("payer_provider_key", StringType(), nullable=False),
                StructField("contracted_rate_amount", MONEY_DECIMAL_TYPE, nullable=False),
                StructField("underpayment_tolerance_amount", MONEY_DECIMAL_TYPE, nullable=False),
                StructField("effective_from", DateType(), nullable=False),
                StructField("effective_to", DateType(), nullable=False),
            ]
        )
        fee_df = spark.createDataFrame(
            [
                (
                    key_a,
                    Decimal("120.50"),
                    Decimal("15.00"),
                    date(2026, 1, 1),
                    date(2026, 12, 31),
                )
            ],
            schema=fee_schema,
        )

        baseline_df = build_s1_join_skew_dataframe(
            claims_df, fee_df, variant="baseline", data_profile="ci_mini"
        )
        salted_df = build_s1_join_skew_dataframe(
            claims_df, fee_df, variant="salted", data_profile="ci_mini"
        )
        aqe_df = build_s1_join_skew_dataframe(
            claims_df, fee_df, variant="aqe_skew", data_profile="ci_mini"
        )

        b_cnt, b_sha = materialize_and_hash(
            baseline_df,
            columns=S1_OUTPUT_COLUMNS,
            key_columns=S1_KEY_COLUMNS,
            money_columns=S1_MONEY_COLUMNS,
        )
        s_cnt, s_sha = materialize_and_hash(
            salted_df,
            columns=S1_OUTPUT_COLUMNS,
            key_columns=S1_KEY_COLUMNS,
            money_columns=S1_MONEY_COLUMNS,
        )
        a_cnt, a_sha = materialize_and_hash(
            aqe_df,
            columns=S1_OUTPUT_COLUMNS,
            key_columns=S1_KEY_COLUMNS,
            money_columns=S1_MONEY_COLUMNS,
        )
        assert b_cnt == s_cnt == a_cnt == 1
        assert b_sha == s_sha == a_sha

        row = salted_df.collect()[0]
        assert row["claim_line_count"] == 3
        assert row["underpaid_claim_count"] == 2
        assert row["exceeds_tolerance_claim_count"] == 1
        assert row["total_billed_amount"] == Decimal("480.00")
        assert row["total_allowed_amount"] == Decimal("370.00")
        assert row["total_paid_amount"] == Decimal("300.00")
        assert row["total_contractual_adj_amount"] == Decimal("110.00")
        assert row["total_underpayment_shortfall_amount"] == Decimal("40.00")
        assert row["total_contracted_rate_amount"] == Decimal("361.50")
    finally:
        spark.stop()

    assert SparkSession.getActiveSession() is None
