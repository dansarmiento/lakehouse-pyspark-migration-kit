"""Offline and live OpenJDK 17 Spark tests for Scenario 2 (S2_DIMENSION_BROADCAST)."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import ast
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    LongType,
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
from src.benchmarks.s2_dimension_broadcast import (
    DEFAULT_MIN_CELL_SIZE,
    S2_BROADCAST_THRESHOLD,
    S2_KEY_COLUMNS,
    S2_MONEY_COLUMNS,
    S2_OUTPUT_COLUMNS,
    S2_SCENARIO_ID,
    S2_SHUFFLE_PARTITIONS_BY_PROFILE,
    S2_VARIANTS,
    build_default_omop_rollup_spec,
    build_s2_omop_rollup_dataframe,
    build_spark_conf,
    dataframe_to_omop_rollup_rows,
    execute_scenario,
)
from src.contracts.schemas import (
    BenchmarkScenarioSpec,
    DataProfile,
    OmopCohortRollupSpec,
    OmopRollupRow,
    RuntimeEnvironmentConfig,
)
from src.data_gen.omop_vocab import OMOP_ROOT_CONCEPTS, VOCABULARY_VERSION

_S2_MODULE_PATH = (
    Path(__file__).resolve().parents[2] / "src" / "benchmarks" / "s2_dimension_broadcast.py"
)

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
    ("profile", "expected_shuffle"),
    [
        ("ci_mini", "16"),
        ("benchmark_1m", "32"),
    ],
)
def test_s2_build_spark_conf_profiles_and_variants(
    profile: DataProfile,
    expected_shuffle: str,
) -> None:
    """Verify S2 baseline disables broadcast and broadcast variant enables 64MB threshold."""
    assert str(S2_SHUFFLE_PARTITIONS_BY_PROFILE[profile]) == expected_shuffle

    baseline_spec = BenchmarkScenarioSpec(
        scenario_id=S2_SCENARIO_ID,
        variant="baseline",
        data_profile=profile,
    )
    baseline_conf = build_spark_conf(baseline_spec)
    assert baseline_conf["spark.sql.adaptive.enabled"] == "false"
    assert baseline_conf["spark.sql.autoBroadcastJoinThreshold"] == "-1"
    assert baseline_conf["spark.sql.shuffle.partitions"] == expected_shuffle

    broadcast_spec = BenchmarkScenarioSpec(
        scenario_id=S2_SCENARIO_ID,
        variant="broadcast",
        data_profile=profile,
    )
    broadcast_conf = build_spark_conf(broadcast_spec)
    assert broadcast_conf["spark.sql.adaptive.enabled"] == "true"
    assert broadcast_conf["spark.sql.autoBroadcastJoinThreshold"] == S2_BROADCAST_THRESHOLD
    assert broadcast_conf["spark.sql.adaptive.autoBroadcastJoinThreshold"] == S2_BROADCAST_THRESHOLD
    assert broadcast_conf["spark.sql.shuffle.partitions"] == expected_shuffle


def test_s2_schema_constants_default_spec_and_validation() -> None:
    """Verify S2 7-column contract, canonical 4-root rollup spec, and spec validation guards."""
    assert S2_VARIANTS == ("baseline", "broadcast")
    assert S2_OUTPUT_COLUMNS == (
        "ancestor_concept_id",
        "ancestor_concept_name",
        "matched_descendant_concepts",
        "distinct_patient_count",
        "suppressed",
        "encounter_count",
        "total_paid_amount",
    )
    assert S2_KEY_COLUMNS == ("ancestor_concept_id",)
    assert S2_MONEY_COLUMNS == ("total_paid_amount",)
    assert DEFAULT_MIN_CELL_SIZE == 10

    default_spec = build_default_omop_rollup_spec()
    assert default_spec.ancestor_concept_ids == tuple(cid for cid, _, _ in OMOP_ROOT_CONCEPTS)
    assert len(default_spec.ancestor_concept_ids) == 4
    assert default_spec.min_cell_size == 10
    assert default_spec.vocabulary_version == VOCABULARY_VERSION
    assert default_spec.care_setting_filter is None

    wrong_scenario = BenchmarkScenarioSpec(
        scenario_id="S1_JOIN_SKEW",
        variant="baseline",
        data_profile="ci_mini",
    )
    with pytest.raises(ValueError, match="S2_DIMENSION_BROADCAST"):
        _ = build_spark_conf(wrong_scenario)

    wrong_variant = BenchmarkScenarioSpec(
        scenario_id=S2_SCENARIO_ID,
        variant="salted",
        data_profile="ci_mini",
    )
    with pytest.raises(ValueError, match="Invalid variant"):
        _ = build_spark_conf(wrong_variant)


def test_s2_module_ast_hygiene_no_floats_no_forbidden_imports() -> None:
    """AST-verify zero float types, zero F.rand(), and zero src.migrations/src.app imports."""
    source = _S2_MODULE_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(_S2_MODULE_PATH))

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
            assert node.id != "rand"
        elif isinstance(node, ast.Attribute):
            assert node.attr not in _FORBIDDEN_FLOAT_IDENTIFIERS, node.attr
            assert node.attr != "rand"
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            lowered = node.value.strip().lower()
            assert lowered not in _FORBIDDEN_SQL_FLOAT_LITERALS, node.value


def test_s2_execute_scenario_missing_inputs_raises(tmp_path: Path) -> None:
    """execute_scenario fails fast with FileNotFoundError when Parquet inputs are absent."""
    spec = BenchmarkScenarioSpec(
        scenario_id=S2_SCENARIO_ID,
        variant="broadcast",
        data_profile="ci_mini",
    )
    with pytest.raises(FileNotFoundError, match="encounters.parquet"):
        _ = execute_scenario(
            cast(SparkSession, object()),
            spec,
            tmp_path,
            tmp_path / "work",
            "test_s2_missing_inputs",
        )


# ---------------------------------------------------------------------------
# Live OpenJDK 17 PySpark/Delta tests
# ---------------------------------------------------------------------------


@pytest.mark.live
def test_live_s2_dimension_broadcast_parity_plan_and_shuffle_reduction(tmp_path: Path) -> None:
    """Live ci_mini S2 verifies 4-row SHA-256 parity, BroadcastHashJoin, and lower shuffle bytes."""
    data_dir = ensure_benchmark_dataset("ci_mini", tmp_path / "ci_mini_s2")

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
        scenarios=(S2_SCENARIO_ID,),
    )

    assert SparkSession.getActiveSession() is None
    assert len(receipts) == 2

    receipts_by_variant = {receipt.variant: receipt for receipt in receipts}
    assert set(receipts_by_variant.keys()) == {"baseline", "broadcast"}

    baseline_receipt = receipts_by_variant["baseline"]
    broadcast_receipt = receipts_by_variant["broadcast"]

    # Exact 4-row count and SHA-256 parity across baseline and broadcast.
    assert baseline_receipt.output_row_count == 4
    assert broadcast_receipt.output_row_count == 4
    assert broadcast_receipt.output_checksum_sha256 == baseline_receipt.output_checksum_sha256

    baseline_plan = plans[(S2_SCENARIO_ID, "baseline")]
    broadcast_plan = plans[(S2_SCENARIO_ID, "broadcast")]

    # Baseline uses SortMergeJoin; broadcast uses BroadcastHashJoin + BroadcastExchange, zero SMJ.
    assert "SortMergeJoin" in baseline_plan.physical_plan_operators
    assert "BroadcastHashJoin" not in baseline_plan.physical_plan_operators

    assert "BroadcastHashJoin" in broadcast_plan.physical_plan_operators
    assert "BroadcastExchange" in broadcast_plan.physical_plan_operators
    assert "SortMergeJoin" not in broadcast_plan.physical_plan_operators
    assert broadcast_plan.broadcast_exchange_count >= 2

    # Broadcast avoids shuffling encounters and active claims, strictly cutting shuffle writes.
    assert baseline_receipt.shuffle_write_bytes > 0
    assert broadcast_receipt.shuffle_write_bytes < baseline_receipt.shuffle_write_bytes

    assert_sanitized_text_clean(baseline_plan.sanitized_plan_text)
    assert_sanitized_text_clean(broadcast_plan.sanitized_plan_text)


@pytest.mark.live
def test_live_s2_micro_fixture_small_cell_suppression_and_c3_validation(tmp_path: Path) -> None:
    """Micro-fixture validates small-cell suppression (<10 vs >=10 vs 0) via C3 OmopRollupRow."""
    work_dir = tmp_path / "s2_micro_work"
    runtime_cfg = RuntimeEnvironmentConfig(spark_driver_memory="2g", spark_shuffle_partitions=4)

    spark, _ = create_benchmark_spark_session(
        app_name="m2-s2-micro-suppression-test",
        work_dir=work_dir,
        runtime_config=runtime_cfg,
        master="local[2]",
    )
    try:
        concept_schema = StructType(
            [
                StructField("concept_id", LongType(), nullable=False),
                StructField("concept_name", StringType(), nullable=False),
                StructField("vocabulary_version", StringType(), nullable=False),
            ]
        )
        concept_df = spark.createDataFrame(
            [
                (201820, "Diabetes mellitus", VOCABULARY_VERSION),
                (316139, "Heart failure", VOCABULARY_VERSION),
                (255573, "Chronic obstructive lung disease", VOCABULARY_VERSION),
                (1000001, "Diabetes descendant A", VOCABULARY_VERSION),
                (1000002, "Heart failure descendant A", VOCABULARY_VERSION),
                (1000003, "Heart failure descendant B", VOCABULARY_VERSION),
            ],
            schema=concept_schema,
        )

        ancestor_schema = StructType(
            [
                StructField("ancestor_concept_id", LongType(), nullable=False),
                StructField("descendant_concept_id", LongType(), nullable=False),
            ]
        )
        concept_ancestor_df = spark.createDataFrame(
            [
                (201820, 201820),
                (201820, 1000001),
                (316139, 316139),
                (316139, 1000002),
                (316139, 1000003),
                (255573, 255573),
            ],
            schema=ancestor_schema,
        )

        encounter_schema = StructType(
            [
                StructField("encounter_id", StringType(), nullable=False),
                StructField("synthetic_patient_id", StringType(), nullable=False),
                StructField("care_setting", StringType(), nullable=False),
                StructField("primary_concept_id", LongType(), nullable=False),
            ]
        )
        # Diabetes (201820): 5 distinct patients (<10 -> suppressed=True, count=None), 6 encounters.
        diabetes_encounters = [
            (f"SYN-ENC-0000000{i}", f"SYN-PAT-00000{i}", "INPATIENT", 1000001) for i in range(1, 6)
        ] + [("SYN-ENC-00000006", "SYN-PAT-000001", "OUTPATIENT", 201820)]

        # Heart failure (316139): 12 distinct patients (>=10 -> suppressed=False, count=12).
        hf_encounters = [
            (
                f"SYN-ENC-000001{i:02d}",
                f"SYN-PAT-0001{i:02d}",
                "INPATIENT",
                1000002 if i % 2 == 0 else 1000003,
            )
            for i in range(1, 13)
        ]

        encounters_df = spark.createDataFrame(
            diabetes_encounters + hf_encounters,
            schema=encounter_schema,
        )

        claims_schema = StructType(
            [
                StructField("synthetic_patient_id", StringType(), nullable=False),
                StructField("valid_to", TimestampType(), nullable=True),
                StructField("paid_amount", MONEY_DECIMAL_TYPE, nullable=False),
            ]
        )
        superseded_ts = datetime(2026, 3, 1, 0, 0, tzinfo=UTC)
        # Active claims: 5 diabetes patients x $100.25 = $501.25 (superseded $999.99 ignored).
        diabetes_claims = [(f"SYN-PAT-00000{i}", None, Decimal("100.25")) for i in range(1, 6)] + [
            ("SYN-PAT-000001", superseded_ts, Decimal("999.99"))
        ]
        # Active claims: 12 heart failure patients x $250.10 = $3001.20.
        hf_claims = [(f"SYN-PAT-0001{i:02d}", None, Decimal("250.10")) for i in range(1, 13)]

        claims_df = spark.createDataFrame(
            diabetes_claims + hf_claims,
            schema=claims_schema,
        )

        micro_spec = OmopCohortRollupSpec(
            ancestor_concept_ids=(201820, 316139, 255573),
            min_cell_size=10,
            vocabulary_version=VOCABULARY_VERSION,
        )

        baseline_df = build_s2_omop_rollup_dataframe(
            encounters_df,
            claims_df,
            concept_df,
            concept_ancestor_df,
            variant="baseline",
            rollup_spec=micro_spec,
        )
        broadcast_df = build_s2_omop_rollup_dataframe(
            encounters_df,
            claims_df,
            concept_df,
            concept_ancestor_df,
            variant="broadcast",
            rollup_spec=micro_spec,
        )

        baseline_count, baseline_sha = materialize_and_hash(
            baseline_df,
            columns=S2_OUTPUT_COLUMNS,
            key_columns=S2_KEY_COLUMNS,
            money_columns=S2_MONEY_COLUMNS,
        )
        broadcast_count, broadcast_sha = materialize_and_hash(
            broadcast_df,
            columns=S2_OUTPUT_COLUMNS,
            key_columns=S2_KEY_COLUMNS,
            money_columns=S2_MONEY_COLUMNS,
        )
        assert baseline_count == 3
        assert broadcast_count == 3
        assert broadcast_sha == baseline_sha

        baseline_rows = dataframe_to_omop_rollup_rows(baseline_df)
        broadcast_rows = dataframe_to_omop_rollup_rows(broadcast_df)
        assert baseline_rows == broadcast_rows

        # Also verify care_setting_filter + custom min_cell_size=5 inside the same session.
        inpatient_spec = OmopCohortRollupSpec(
            ancestor_concept_ids=(201820, 316139),
            min_cell_size=5,
            vocabulary_version=VOCABULARY_VERSION,
            care_setting_filter="INPATIENT",
        )
        inpatient_rows = dataframe_to_omop_rollup_rows(
            build_s2_omop_rollup_dataframe(
                encounters_df,
                claims_df,
                concept_df,
                concept_ancestor_df,
                variant="broadcast",
                rollup_spec=inpatient_spec,
            )
        )
        inpatient_by_id = {row.ancestor_concept_id: row for row in inpatient_rows}
        # Diabetes INPATIENT has 5 patients == min_cell_size(5) -> NOT suppressed, 5 encounters.
        assert inpatient_by_id[201820].suppressed is False
        assert inpatient_by_id[201820].distinct_patient_count == 5
        assert inpatient_by_id[201820].encounter_count == 5
        assert inpatient_by_id[316139].distinct_patient_count == 12
    finally:
        spark.stop()

    assert SparkSession.getActiveSession() is None

    rows_by_id: dict[int, OmopRollupRow] = {row.ancestor_concept_id: row for row in broadcast_rows}
    assert set(rows_by_id.keys()) == {201820, 316139, 255573}

    # Cohort with 5 patients (< 10) -> suppressed=True, distinct_patient_count=None.
    diabetes = rows_by_id[201820]
    assert diabetes.suppressed is True
    assert diabetes.distinct_patient_count is None
    assert diabetes.matched_descendant_concepts == 2
    assert diabetes.encounter_count == 6
    assert diabetes.total_paid_amount == Decimal("501.25")

    # Cohort with 12 patients (>= 10) -> suppressed=False, distinct_patient_count=12.
    heart_failure = rows_by_id[316139]
    assert heart_failure.suppressed is False
    assert heart_failure.distinct_patient_count == 12
    assert heart_failure.matched_descendant_concepts == 2
    assert heart_failure.encounter_count == 12
    assert heart_failure.total_paid_amount == Decimal("3001.20")

    # Cohort with 0 patients -> suppressed=False, distinct_patient_count=0, $0.00 spend.
    copd = rows_by_id[255573]
    assert copd.suppressed is False
    assert copd.distinct_patient_count == 0
    assert copd.matched_descendant_concepts == 0
    assert copd.encounter_count == 0
    assert copd.total_paid_amount == Decimal("0.00")
