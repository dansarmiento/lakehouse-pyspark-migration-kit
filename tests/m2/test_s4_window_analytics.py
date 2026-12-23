"""Offline and live Spark tests for Scenario 4 (30-day readmission & episode windows)."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from pyspark.sql import functions as F

import src.benchmarks.s4_window_analytics as s4_mod
from src.benchmarks.harness import (
    SparkBenchmarkRunner,
    create_benchmark_spark_session,
    ensure_benchmark_dataset,
)
from src.benchmarks.metrics_collector import MONEY_DECIMAL_TYPE
from src.benchmarks.plan_inspector import assert_sanitized_text_clean
from src.contracts.schemas import BenchmarkScenarioSpec

# ---------------------------------------------------------------------------
# Offline tests (no JVM required)
# ---------------------------------------------------------------------------


def test_s4_build_spark_conf_contrasts_baseline_and_optimized() -> None:
    """Baseline forces SortMergeJoin without AQE; optimized enables AQE and broadcast."""
    baseline_spec = BenchmarkScenarioSpec(
        scenario_id="S4_WINDOW_ANALYTICS",
        variant="baseline",
        data_profile="ci_mini",
    )
    optimized_mini_spec = BenchmarkScenarioSpec(
        scenario_id="S4_WINDOW_ANALYTICS",
        variant="optimized_window",
        data_profile="ci_mini",
    )
    optimized_1m_spec = BenchmarkScenarioSpec(
        scenario_id="S4_WINDOW_ANALYTICS",
        variant="optimized_window",
        data_profile="benchmark_1m",
    )

    baseline_conf = s4_mod.build_spark_conf(baseline_spec)
    opt_mini_conf = s4_mod.build_spark_conf(optimized_mini_spec)
    opt_1m_conf = s4_mod.build_spark_conf(optimized_1m_spec)

    assert baseline_conf["spark.sql.adaptive.enabled"] == "false"
    assert baseline_conf["spark.sql.autoBroadcastJoinThreshold"] == "-1"

    assert opt_mini_conf["spark.sql.adaptive.enabled"] == "true"
    assert opt_mini_conf["spark.sql.adaptive.coalescePartitions.enabled"] == "true"
    assert int(opt_mini_conf["spark.sql.autoBroadcastJoinThreshold"]) >= 64 * 1024 * 1024
    assert int(opt_1m_conf["spark.sql.autoBroadcastJoinThreshold"]) >= 128 * 1024 * 1024

    with pytest.raises(ValueError, match="Unsupported variant"):
        _ = s4_mod.build_spark_conf(
            BenchmarkScenarioSpec(
                scenario_id="S4_WINDOW_ANALYTICS",
                variant="broadcast",
                data_profile="ci_mini",
            )
        )

    with pytest.raises(ValueError, match="Expected scenario_id"):
        _ = s4_mod.build_spark_conf(
            BenchmarkScenarioSpec(
                scenario_id="S3_DELTA_LIQUID_MERGE",
                variant="baseline",
                data_profile="ci_mini",
            )
        )


def test_s4_constants_and_money_columns() -> None:
    """Output columns, keys, monetary columns, and integer-second constants stay aligned."""
    assert s4_mod.KEY_COLUMNS == ("encounter_id",)
    assert s4_mod.READMISSION_WINDOW_DAYS == 30
    assert s4_mod.SECONDS_PER_DAY == 86_400
    assert s4_mod.READMISSION_WINDOW_SECONDS == 30 * 86_400
    assert set(s4_mod.KEY_COLUMNS).issubset(set(s4_mod.OUTPUT_COLUMNS))
    assert set(s4_mod.MONEY_COLUMNS).issubset(set(s4_mod.OUTPUT_COLUMNS))
    assert s4_mod.MONEY_COLUMNS == (
        "payer_min_contracted_rate_amount",
        "payer_max_contracted_rate_amount",
        "patient_payer_total_paid_amount",
    )


def test_s4_ast_guard_zero_floating_types_no_avg_and_layer_isolation() -> None:
    """S4 source forbids Float/Double types, avg/rand calls, and src.migrations/src.app imports."""
    source_path = Path(s4_mod.__file__)
    source_text = source_path.read_text(encoding="utf-8")
    tree = ast.parse(source_text)

    forbidden_imports = ("src.migrations", "src.app")
    forbidden_type_names = {"Float" + "Type", "Double" + "Type"}
    forbidden_attr_names = {"avg", "mean", "rand"}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith(forbidden_imports)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            assert not node.module.startswith(forbidden_imports)
        elif isinstance(node, ast.Name):
            assert node.id not in forbidden_type_names
        elif isinstance(node, ast.Attribute):
            assert node.attr not in forbidden_attr_names

    upper_source = source_text.upper()
    for forbidden_sql in ("FL" + "OAT", "DOU" + "BLE", "RE" + "AL"):
        assert f"CAST({forbidden_sql}" not in upper_source
        assert f"AS {forbidden_sql}" not in upper_source


# ---------------------------------------------------------------------------
# Live OpenJDK 17 Spark 3.5 tests
# ---------------------------------------------------------------------------


@pytest.mark.live
def test_s4_live_baseline_vs_optimized_parity_exchange_and_shuffle_reduction(
    tmp_path: Path,
) -> None:
    """Runs baseline & optimized_window via SparkBenchmarkRunner and verifies plan/shuffle gains."""
    data_dir = ensure_benchmark_dataset("ci_mini", tmp_path / "data")
    artifacts_dir = tmp_path / "artifacts"

    runner = SparkBenchmarkRunner(master="local[2]")
    receipts, plans = runner.run_all_scenarios(
        "ci_mini",
        data_dir,
        artifacts_dir=artifacts_dir,
        scenarios=("S4_WINDOW_ANALYTICS",),
    )

    assert len(receipts) == 2
    by_variant = {receipt.variant: receipt for receipt in receipts}
    baseline_receipt = by_variant["baseline"]
    optimized_receipt = by_variant["optimized_window"]

    # Exact 10,000-row encounter parity and deterministic SHA-256 match.
    assert baseline_receipt.output_row_count == 10_000
    assert optimized_receipt.output_row_count == 10_000
    assert optimized_receipt.output_checksum_sha256 == baseline_receipt.output_checksum_sha256

    baseline_plan = plans[("S4_WINDOW_ANALYTICS", "baseline")]
    optimized_plan = plans[("S4_WINDOW_ANALYTICS", "optimized_window")]

    assert_sanitized_text_clean(baseline_plan.sanitized_plan_text)
    assert_sanitized_text_clean(optimized_plan.sanitized_plan_text)

    # Both plans must execute Window operators; optimized reduces Exchanges and Shuffle writes.
    assert "Window" in baseline_plan.physical_plan_operators
    assert "Window" in optimized_plan.physical_plan_operators
    assert "SortMergeJoin" in baseline_plan.physical_plan_operators
    assert "BroadcastHashJoin" in optimized_plan.physical_plan_operators
    assert "SortMergeJoin" not in optimized_plan.physical_plan_operators

    assert optimized_plan.exchange_count < baseline_plan.exchange_count
    assert optimized_plan.broadcast_exchange_count >= 2
    assert optimized_receipt.shuffle_write_bytes < baseline_receipt.shuffle_write_bytes


@pytest.mark.live
def test_s4_live_five_boundary_cohorts_and_exact_decimal_schema(tmp_path: Path) -> None:
    """Directly asserts all 5 boundary cohorts (40/40/40/40/40) and exact Decimal(18, 2) schema."""
    data_dir = ensure_benchmark_dataset("ci_mini", tmp_path / "data")
    work_dir = tmp_path / "work"
    spec = BenchmarkScenarioSpec(
        scenario_id="S4_WINDOW_ANALYTICS",
        variant="optimized_window",
        data_profile="ci_mini",
    )

    spark, _ = create_benchmark_spark_session(
        app_name="test-s4-boundary-cohorts",
        work_dir=work_dir,
        master="local[2]",
        extra_conf=s4_mod.build_spark_conf(spec),
    )
    try:
        df = s4_mod.build_window_analytics_dataframe(spark, data_dir, variant="optimized_window")

        # Verify exact column order, zero floating-point types, and exact Decimal(18, 2) money.
        assert tuple(df.columns) == s4_mod.OUTPUT_COLUMNS
        for field_spec in df.schema.fields:
            assert field_spec.dataType.typeName().lower() not in {"fl" + "oat", "dou" + "ble"}
        for money_col in s4_mod.MONEY_COLUMNS:
            assert df.schema[money_col].dataType == MONEY_DECIMAL_TYPE

        assert df.count() == 10_000

        # Dedicated boundary cohort patients SYN-PAT-000001..SYN-PAT-000200 (2 encounters each).
        boundary_rows = (
            df.filter(
                (F.col("synthetic_patient_id") >= F.lit("SYN-PAT-000001"))
                & (F.col("synthetic_patient_id") <= F.lit("SYN-PAT-000200"))
            )
            .orderBy("synthetic_patient_id", "admit_ts", "discharge_ts", "encounter_id")
            .collect()
        )
        assert len(boundary_rows) == 400

        rows_by_patient: dict[str, list[dict[str, object]]] = {}
        for row in boundary_rows:
            row_dict = row.asDict(recursive=True)
            pat_id = str(row_dict["synthetic_patient_id"])
            rows_by_patient.setdefault(pat_id, []).append(row_dict)

        assert len(rows_by_patient) == 200

        # Cohort definitions from src/data_gen/generator.py:
        # 0: SYN-PAT-000001..000040 -> 7d readmission (True)
        # 1: SYN-PAT-000041..000080 -> 15d readmission (True)
        # 2: SYN-PAT-000081..000120 -> 30d readmission (True)
        # 3: SYN-PAT-000121..000160 -> 31d boundary (False)
        # 4: SYN-PAT-000161..000200 -> -1d overlapping transfer (merged episode_seq=1, gap=None)
        expected_cohorts: tuple[tuple[int, int, int, int | None, bool, int], ...] = (
            (1, 40, 2, 7, True, 1),
            (41, 80, 2, 15, True, 1),
            (81, 120, 2, 30, True, 1),
            (121, 160, 2, 31, False, 1),
            (161, 200, 1, None, False, 0),
        )

        for (
            start_idx,
            end_idx,
            exp_ep_seq,
            exp_gap_days,
            exp_readm_30d,
            exp_new_ep,
        ) in expected_cohorts:
            matched = 0
            for pat_num in range(start_idx, end_idx + 1):
                pat_id = f"SYN-PAT-{pat_num:06d}"
                pair = rows_by_patient[pat_id]
                assert len(pair) == 2
                first_enc, second_enc = pair[0], pair[1]

                # First encounter invariants.
                assert first_enc["prev_max_discharge_ts"] is None
                assert first_enc["is_new_episode"] == 1
                assert first_enc["episode_seq"] == 1
                assert first_enc["readmission_gap_days"] is None
                assert first_enc["is_readmission_30d"] is False

                # Second encounter cohort invariants.
                assert second_enc["prev_max_discharge_ts"] is not None
                assert second_enc["is_new_episode"] == exp_new_ep
                assert second_enc["episode_seq"] == exp_ep_seq
                assert second_enc["readmission_gap_days"] == exp_gap_days
                assert second_enc["is_readmission_30d"] is exp_readm_30d
                matched += 1

            assert matched == 40
    finally:
        spark.stop()
