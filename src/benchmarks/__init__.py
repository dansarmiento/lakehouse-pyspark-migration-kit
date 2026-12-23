"""Performance benchmark harness, metrics collection, and EXPLAIN plan inspection."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

from src.benchmarks.metrics_collector import (
    MONEY_DECIMAL_TYPE,
    DeltaMetricsSnapshot,
    ScenarioExecutionOutput,
    StageMetricsSummary,
    capture_app_status_store_snapshot,
    compute_canonical_ndjson_sha256,
    diff_stage_metrics,
    execute_and_measure_dataframe,
    materialize_and_hash,
    parse_event_log_stage_metrics,
)
from src.benchmarks.plan_inspector import (
    ExtractedExecutionPlan,
    assert_sanitized_text_clean,
    extract_execution_plan_from_event_log,
    parse_execution_plan,
    sanitize_explain_plan,
)

if TYPE_CHECKING:
    from src.benchmarks.harness import (
        SCENARIO_BASELINES,
        SCENARIO_MODULES,
        SCENARIO_VARIANTS,
        SparkBenchmarkRunner,
        create_benchmark_spark_session,
        detect_openjdk17_home,
        discover_claim_month_partitions,
        ensure_benchmark_dataset,
        ensure_spark_utc_ansi,
        read_claims_parquet,
    )

_HARNESS_EXPORTS: frozenset[str] = frozenset(
    {
        "SCENARIO_BASELINES",
        "SCENARIO_MODULES",
        "SCENARIO_VARIANTS",
        "SparkBenchmarkRunner",
        "create_benchmark_spark_session",
        "detect_openjdk17_home",
        "discover_claim_month_partitions",
        "ensure_benchmark_dataset",
        "ensure_spark_utc_ansi",
        "read_claims_parquet",
    }
)


def __getattr__(name: str) -> object:
    """Lazily re-export harness symbols so ``python -m src.benchmarks.harness`` runs cleanly."""
    if name in _HARNESS_EXPORTS:
        harness_mod = importlib.import_module("src.benchmarks.harness")
        value: object = getattr(harness_mod, name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "MONEY_DECIMAL_TYPE",
    "SCENARIO_BASELINES",
    "SCENARIO_MODULES",
    "SCENARIO_VARIANTS",
    "DeltaMetricsSnapshot",
    "ExtractedExecutionPlan",
    "ScenarioExecutionOutput",
    "SparkBenchmarkRunner",
    "StageMetricsSummary",
    "assert_sanitized_text_clean",
    "capture_app_status_store_snapshot",
    "compute_canonical_ndjson_sha256",
    "create_benchmark_spark_session",
    "detect_openjdk17_home",
    "diff_stage_metrics",
    "discover_claim_month_partitions",
    "ensure_benchmark_dataset",
    "ensure_spark_utc_ansi",
    "execute_and_measure_dataframe",
    "extract_execution_plan_from_event_log",
    "materialize_and_hash",
    "parse_event_log_stage_metrics",
    "parse_execution_plan",
    "read_claims_parquet",
    "sanitize_explain_plan",
]
