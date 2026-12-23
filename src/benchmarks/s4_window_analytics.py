"""Scenario 4: Clinical 30-day readmission & overlapping-transfer window analytics."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, LongType

from src.benchmarks.harness import read_claims_parquet
from src.benchmarks.metrics_collector import (
    MONEY_DECIMAL_TYPE,
    ScenarioExecutionOutput,
    execute_and_measure_dataframe,
)
from src.contracts.schemas import (
    BenchmarkScenarioId,
    BenchmarkScenarioSpec,
    BenchmarkVariant,
    DataProfile,
)

SCENARIO_ID: BenchmarkScenarioId = "S4_WINDOW_ANALYTICS"
SUPPORTED_VARIANTS: tuple[BenchmarkVariant, ...] = ("baseline", "optimized_window")

READMISSION_WINDOW_DAYS = 30
SECONDS_PER_DAY = 86_400
READMISSION_WINDOW_SECONDS = READMISSION_WINDOW_DAYS * SECONDS_PER_DAY

OPTIMIZED_BROADCAST_THRESHOLD_BYTES: dict[DataProfile, int] = {
    "ci_mini": 64 * 1024 * 1024,
    "benchmark_1m": 128 * 1024 * 1024,
}

ENCOUNTER_PRUNED_COLUMNS: tuple[str, ...] = (
    "encounter_id",
    "synthetic_patient_id",
    "clinic_id",
    "payer_id",
    "care_setting",
    "admit_ts",
    "discharge_ts",
    "readmission_30d_eligible",
)
CLAIM_PRUNED_COLUMNS: tuple[str, ...] = (
    "synthetic_patient_id",
    "payer_id",
    "valid_to",
    "paid_amount",
)
FEE_SCHEDULE_PRUNED_COLUMNS: tuple[str, ...] = (
    "payer_id",
    "contracted_rate_amount",
)

OUTPUT_COLUMNS: tuple[str, ...] = (
    "encounter_id",
    "synthetic_patient_id",
    "clinic_id",
    "payer_id",
    "care_setting",
    "admit_ts",
    "discharge_ts",
    "readmission_30d_eligible",
    "prev_max_discharge_ts",
    "is_new_episode",
    "episode_seq",
    "readmission_gap_days",
    "is_readmission_30d",
    "payer_min_contracted_rate_amount",
    "payer_max_contracted_rate_amount",
    "patient_payer_claim_count",
    "patient_payer_total_paid_amount",
)
KEY_COLUMNS: tuple[str, ...] = ("encounter_id",)
MONEY_COLUMNS: tuple[str, ...] = (
    "payer_min_contracted_rate_amount",
    "payer_max_contracted_rate_amount",
    "patient_payer_total_paid_amount",
)

_ZERO_DECIMAL = Decimal("0.00")


def _validate_spec(spec: BenchmarkScenarioSpec) -> None:
    if spec.scenario_id != SCENARIO_ID:
        raise ValueError(f"Expected scenario_id {SCENARIO_ID!r}, got {spec.scenario_id!r}")
    if spec.variant not in SUPPORTED_VARIANTS:
        raise ValueError(
            f"Unsupported variant {spec.variant!r} for {SCENARIO_ID}; "
            f"expected one of {SUPPORTED_VARIANTS}"
        )


def build_spark_conf(spec: BenchmarkScenarioSpec) -> dict[str, str]:
    """Build Spark configuration contrasting unoptimized SortMergeJoin vs unified window plan."""
    _validate_spec(spec)
    if spec.variant == "baseline":
        return {
            "spark.sql.adaptive.enabled": "false",
            "spark.sql.autoBroadcastJoinThreshold": "-1",
        }
    return {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.autoBroadcastJoinThreshold": str(
            OPTIMIZED_BROADCAST_THRESHOLD_BYTES[spec.data_profile]
        ),
    }


def _build_payer_fee_summary(fee_schedule_df: DataFrame) -> DataFrame:
    return fee_schedule_df.groupBy("payer_id").agg(
        F.min(F.col("contracted_rate_amount"))
        .cast(MONEY_DECIMAL_TYPE)
        .alias("payer_min_contracted_rate_amount"),
        F.max(F.col("contracted_rate_amount"))
        .cast(MONEY_DECIMAL_TYPE)
        .alias("payer_max_contracted_rate_amount"),
    )


def _build_patient_payer_summary(claims_df: DataFrame) -> DataFrame:
    return (
        claims_df.filter(F.col("valid_to").isNull())
        .groupBy("synthetic_patient_id", "payer_id")
        .agg(
            F.count(F.lit(1)).cast(LongType()).alias("patient_payer_claim_count"),
            F.sum(F.col("paid_amount"))
            .cast(MONEY_DECIMAL_TYPE)
            .alias("patient_payer_total_paid_amount"),
        )
    )


def _with_readmission_metrics(df: DataFrame) -> DataFrame:
    """Derive exact integer-second readmission gap days and 30-day readmission indicator."""
    gap_seconds_expr = (
        F.when(
            (F.col("is_new_episode") == F.lit(1)) & F.col("prev_max_discharge_ts").isNotNull(),
            F.unix_timestamp(F.col("admit_ts")).cast(LongType())
            - F.unix_timestamp(F.col("prev_max_discharge_ts")).cast(LongType()),
        )
        .otherwise(F.lit(None).cast(LongType()))
        .cast(LongType())
    )

    with_gap_seconds = df.withColumn("_gap_seconds", gap_seconds_expr)
    return (
        with_gap_seconds.withColumn(
            "readmission_gap_days",
            F.when(
                F.col("_gap_seconds").isNotNull(),
                F.expr(f"_gap_seconds DIV {SECONDS_PER_DAY}").cast(LongType()),
            )
            .otherwise(F.lit(None).cast(LongType()))
            .cast(LongType()),
        )
        .withColumn(
            "is_readmission_30d",
            F.when(
                (F.col("readmission_30d_eligible") == F.lit(True))
                & (F.col("is_new_episode") == F.lit(1))
                & F.col("_gap_seconds").isNotNull()
                & (F.col("_gap_seconds") >= F.lit(0))
                & (F.col("_gap_seconds") <= F.lit(READMISSION_WINDOW_SECONDS)),
                F.lit(True),
            )
            .otherwise(F.lit(False))
            .cast(BooleanType()),
        )
        .drop("_gap_seconds")
    )


def _finalize_enrichment_columns(df: DataFrame) -> DataFrame:
    zero_money = F.lit(_ZERO_DECIMAL).cast(MONEY_DECIMAL_TYPE)
    zero_count = F.lit(0).cast(LongType())
    return (
        df.withColumn(
            "payer_min_contracted_rate_amount",
            F.coalesce(F.col("payer_min_contracted_rate_amount"), zero_money).cast(
                MONEY_DECIMAL_TYPE
            ),
        )
        .withColumn(
            "payer_max_contracted_rate_amount",
            F.coalesce(F.col("payer_max_contracted_rate_amount"), zero_money).cast(
                MONEY_DECIMAL_TYPE
            ),
        )
        .withColumn(
            "patient_payer_claim_count",
            F.coalesce(F.col("patient_payer_claim_count"), zero_count).cast(LongType()),
        )
        .withColumn(
            "patient_payer_total_paid_amount",
            F.coalesce(F.col("patient_payer_total_paid_amount"), zero_money).cast(
                MONEY_DECIMAL_TYPE
            ),
        )
        .select(*OUTPUT_COLUMNS)
    )


def build_window_analytics_dataframe(
    spark: SparkSession,
    data_dir: Path,
    *,
    variant: BenchmarkVariant = "optimized_window",
) -> DataFrame:
    """Build the S4 readmission & overlapping-transfer analytics DataFrame (no Spark action)."""
    if variant not in SUPPORTED_VARIANTS:
        raise ValueError(
            f"Unsupported variant {variant!r} for {SCENARIO_ID}; "
            f"expected one of {SUPPORTED_VARIANTS}"
        )

    encounters_raw = spark.read.parquet(str(data_dir / "encounters.parquet"))
    fee_schedule_raw = spark.read.parquet(str(data_dir / "fee_schedule.parquet"))
    claims_raw = read_claims_parquet(spark, data_dir)

    episode_window = Window.partitionBy("synthetic_patient_id").orderBy(
        "admit_ts",
        "discharge_ts",
        "encounter_id",
    )
    prev_window = episode_window.rowsBetween(Window.unboundedPreceding, -1)
    running_window = episode_window.rowsBetween(Window.unboundedPreceding, 0)

    if variant == "baseline":
        # Multi-pass unpruned baseline: SortMergeJoin on payer_id between the two patient windows
        # breaks synthetic_patient_id partitioning and forces a second full encounter shuffle,
        # followed by another SortMergeJoin on (synthetic_patient_id, payer_id).
        payer_fee_summary = _build_payer_fee_summary(fee_schedule_raw)
        patient_payer_summary = _build_patient_payer_summary(claims_raw)

        pass1 = encounters_raw.withColumn(
            "prev_max_discharge_ts",
            F.max(F.col("discharge_ts")).over(prev_window),
        ).withColumn(
            "is_new_episode",
            F.when(
                F.col("prev_max_discharge_ts").isNull()
                | (F.col("admit_ts") >= F.col("prev_max_discharge_ts")),
                F.lit(1),
            )
            .otherwise(F.lit(0))
            .cast(LongType()),
        )

        after_fee_join = pass1.join(payer_fee_summary, on="payer_id", how="left")

        pass2 = after_fee_join.withColumn(
            "episode_seq",
            F.sum(F.col("is_new_episode")).over(running_window).cast(LongType()),
        )
        with_readmission = _with_readmission_metrics(pass2)
        enriched = with_readmission.join(
            patient_payer_summary,
            on=["synthetic_patient_id", "payer_id"],
            how="left",
        )
        return _finalize_enrichment_columns(enriched)

    # Optimized window variant: early column pruning, single unified patient window shuffle
    # shared by both window operators, and explicit broadcast joins for both financial summaries.
    encounters_pruned = encounters_raw.select(*ENCOUNTER_PRUNED_COLUMNS)
    fee_schedule_pruned = fee_schedule_raw.select(*FEE_SCHEDULE_PRUNED_COLUMNS)
    claims_pruned = claims_raw.select(*CLAIM_PRUNED_COLUMNS)

    payer_fee_summary = _build_payer_fee_summary(fee_schedule_pruned)
    patient_payer_summary = _build_patient_payer_summary(claims_pruned)

    windowed = (
        encounters_pruned.withColumn(
            "prev_max_discharge_ts",
            F.max(F.col("discharge_ts")).over(prev_window),
        )
        .withColumn(
            "is_new_episode",
            F.when(
                F.col("prev_max_discharge_ts").isNull()
                | (F.col("admit_ts") >= F.col("prev_max_discharge_ts")),
                F.lit(1),
            )
            .otherwise(F.lit(0))
            .cast(LongType()),
        )
        .withColumn(
            "episode_seq",
            F.sum(F.col("is_new_episode")).over(running_window).cast(LongType()),
        )
    )
    with_readmission = _with_readmission_metrics(windowed)
    enriched = with_readmission.join(
        F.broadcast(payer_fee_summary),
        on="payer_id",
        how="left",
    ).join(
        F.broadcast(patient_payer_summary),
        on=["synthetic_patient_id", "payer_id"],
        how="left",
    )
    return _finalize_enrichment_columns(enriched)


def execute_scenario(
    spark: SparkSession,
    spec: BenchmarkScenarioSpec,
    data_dir: Path,
    work_dir: Path,
    query_job_description: str,
) -> ScenarioExecutionOutput:
    """Execute Scenario 4 window analytics and measure runtime, shuffle, and output SHA-256."""
    _validate_spec(spec)
    _ = work_dir

    result_df = build_window_analytics_dataframe(spark, data_dir, variant=spec.variant)
    metadata: dict[str, object] = {
        "variant": spec.variant,
        "data_profile": spec.data_profile,
        "readmission_window_days": READMISSION_WINDOW_DAYS,
        "seconds_per_day": SECONDS_PER_DAY,
    }
    return execute_and_measure_dataframe(
        spark,
        result_df,
        columns=OUTPUT_COLUMNS,
        key_columns=KEY_COLUMNS,
        money_columns=MONEY_COLUMNS,
        query_job_description=query_job_description,
        metadata=metadata,
    )


__all__ = [
    "CLAIM_PRUNED_COLUMNS",
    "ENCOUNTER_PRUNED_COLUMNS",
    "FEE_SCHEDULE_PRUNED_COLUMNS",
    "KEY_COLUMNS",
    "MONEY_COLUMNS",
    "OPTIMIZED_BROADCAST_THRESHOLD_BYTES",
    "OUTPUT_COLUMNS",
    "READMISSION_WINDOW_DAYS",
    "READMISSION_WINDOW_SECONDS",
    "SCENARIO_ID",
    "SECONDS_PER_DAY",
    "SUPPORTED_VARIANTS",
    "build_spark_conf",
    "build_window_analytics_dataframe",
    "execute_scenario",
]
