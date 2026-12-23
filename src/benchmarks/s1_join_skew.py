"""Scenario 1 (S1_JOIN_SKEW): Zipfian hot-key skew mitigation (baseline vs salted vs AQE skew)."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Literal

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType

from src.benchmarks.harness import read_claims_parquet
from src.benchmarks.metrics_collector import (
    MONEY_DECIMAL_TYPE,
    ScenarioExecutionOutput,
    execute_and_measure_dataframe,
)
from src.contracts.schemas import BenchmarkScenarioSpec, BenchmarkVariant, DataProfile

S1_SCENARIO_ID: Literal["S1_JOIN_SKEW"] = "S1_JOIN_SKEW"
S1_VARIANTS: tuple[BenchmarkVariant, ...] = ("baseline", "salted", "aqe_skew")

S1_SALT_BUCKETS_BY_PROFILE: dict[DataProfile, int] = {
    "ci_mini": 8,
    "benchmark_1m": 16,
}

S1_SHUFFLE_PARTITIONS_BY_PROFILE: dict[DataProfile, int] = {
    "ci_mini": 16,
    "benchmark_1m": 32,
}

# (skewedPartitionThresholdInBytes, advisoryPartitionSizeInBytes) calibrated per data profile.
S1_AQE_SKEW_THRESHOLDS_BY_PROFILE: dict[DataProfile, tuple[str, str]] = {
    "ci_mini": ("64KB", "32KB"),
    "benchmark_1m": ("2MB", "1MB"),
}

S1_OUTPUT_COLUMNS: tuple[str, ...] = (
    "close_month",
    "payer_id",
    "provider_id",
    "payer_provider_key",
    "claim_line_count",
    "underpaid_claim_count",
    "exceeds_tolerance_claim_count",
    "total_billed_amount",
    "total_allowed_amount",
    "total_paid_amount",
    "total_contractual_adj_amount",
    "total_underpayment_shortfall_amount",
    "total_contracted_rate_amount",
)

S1_KEY_COLUMNS: tuple[str, ...] = (
    "close_month",
    "payer_id",
    "provider_id",
    "payer_provider_key",
)

S1_MONEY_COLUMNS: tuple[str, ...] = (
    "total_billed_amount",
    "total_allowed_amount",
    "total_paid_amount",
    "total_contractual_adj_amount",
    "total_underpayment_shortfall_amount",
    "total_contracted_rate_amount",
)


def _validate_s1_spec(spec: BenchmarkScenarioSpec) -> None:
    if spec.scenario_id != S1_SCENARIO_ID:
        raise ValueError(
            f"s1_join_skew expects scenario_id={S1_SCENARIO_ID!r}, got {spec.scenario_id!r}"
        )
    if spec.variant not in S1_VARIANTS:
        raise ValueError(
            f"Invalid variant {spec.variant!r} for {S1_SCENARIO_ID}; expected one of {S1_VARIANTS}"
        )


def build_spark_conf(spec: BenchmarkScenarioSpec) -> dict[str, str]:
    """Return Spark configuration overrides for S1_JOIN_SKEW variants."""
    _validate_s1_spec(spec)
    shuffle_partitions = str(S1_SHUFFLE_PARTITIONS_BY_PROFILE[spec.data_profile])

    if spec.variant in ("baseline", "salted"):
        return {
            "spark.sql.adaptive.enabled": "false",
            "spark.sql.autoBroadcastJoinThreshold": "-1",
            "spark.sql.shuffle.partitions": shuffle_partitions,
        }

    skew_threshold, advisory_size = S1_AQE_SKEW_THRESHOLDS_BY_PROFILE[spec.data_profile]
    return {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.coalescePartitions.enabled": "false",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.forceOptimizeSkewedJoin": "true",
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": skew_threshold,
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": advisory_size,
        "spark.sql.shuffle.partitions": shuffle_partitions,
    }


def build_s1_join_skew_dataframe(
    claims_df: DataFrame,
    fee_schedule_df: DataFrame,
    *,
    variant: BenchmarkVariant,
    data_profile: DataProfile,
) -> DataFrame:
    """Build the S1 skewed RCM claim-to-fee-schedule join and deterministic aggregate DataFrame.

    Active claim lines (``valid_to IS NULL``) are joined directly to ``fee_schedule`` without
    pre-aggregation so Zipfian hot-key skew on ``payer_provider_key`` is preserved for the join.
    """
    if variant not in S1_VARIANTS:
        raise ValueError(
            f"Invalid variant {variant!r} for {S1_SCENARIO_ID}; expected one of {S1_VARIANTS}"
        )

    active_claims = claims_df.filter(F.col("valid_to").isNull()).select(
        F.col("claim_line_id").cast(StringType()).alias("claim_line_id"),
        F.col("close_month").cast(StringType()).alias("close_month"),
        F.col("payer_id").cast(StringType()).alias("payer_id"),
        F.col("provider_id").cast(StringType()).alias("provider_id"),
        F.col("payer_provider_key").cast(StringType()).alias("payer_provider_key"),
        F.col("service_date").alias("service_date"),
        F.col("carc_code").cast(StringType()).alias("carc_code"),
        F.col("billed_amount").cast(MONEY_DECIMAL_TYPE).alias("billed_amount"),
        F.col("allowed_amount").cast(MONEY_DECIMAL_TYPE).alias("allowed_amount"),
        F.col("paid_amount").cast(MONEY_DECIMAL_TYPE).alias("paid_amount"),
        F.col("contractual_adj_amount").cast(MONEY_DECIMAL_TYPE).alias("contractual_adj_amount"),
    )

    fee_schedule = fee_schedule_df.select(
        F.col("payer_provider_key").cast(StringType()).alias("_fee_payer_provider_key"),
        F.col("contracted_rate_amount").cast(MONEY_DECIMAL_TYPE).alias("contracted_rate_amount"),
        F.col("underpayment_tolerance_amount")
        .cast(MONEY_DECIMAL_TYPE)
        .alias("underpayment_tolerance_amount"),
        F.col("effective_from").alias("_fee_effective_from"),
        F.col("effective_to").alias("_fee_effective_to"),
    )

    if variant == "salted":
        salt_buckets = S1_SALT_BUCKETS_BY_PROFILE[data_profile]
        salted_claims = active_claims.withColumn(
            "_salt_bucket",
            F.pmod(F.hash(F.col("claim_line_id")), F.lit(salt_buckets)).cast(IntegerType()),
        )
        salted_fee = fee_schedule.withColumn(
            "_fee_salt_bucket",
            F.explode(
                F.sequence(
                    F.lit(0).cast(IntegerType()),
                    F.lit(salt_buckets - 1).cast(IntegerType()),
                )
            ),
        )
        joined = salted_claims.join(
            salted_fee,
            (salted_claims["payer_provider_key"] == salted_fee["_fee_payer_provider_key"])
            & (salted_claims["_salt_bucket"] == salted_fee["_fee_salt_bucket"])
            & (salted_claims["service_date"] >= salted_fee["_fee_effective_from"])
            & (salted_claims["service_date"] <= salted_fee["_fee_effective_to"]),
            how="inner",
        ).drop(
            "_salt_bucket",
            "_fee_salt_bucket",
            "_fee_payer_provider_key",
            "_fee_effective_from",
            "_fee_effective_to",
        )
    else:
        joined = active_claims.join(
            fee_schedule,
            (active_claims["payer_provider_key"] == fee_schedule["_fee_payer_provider_key"])
            & (active_claims["service_date"] >= fee_schedule["_fee_effective_from"])
            & (active_claims["service_date"] <= fee_schedule["_fee_effective_to"]),
            how="inner",
        ).drop("_fee_payer_provider_key", "_fee_effective_from", "_fee_effective_to")

    zero_money = F.lit(Decimal("0.00")).cast(MONEY_DECIMAL_TYPE)
    one_long = F.lit(1).cast(LongType())
    zero_long = F.lit(0).cast(LongType())

    enriched = (
        joined.withColumn(
            "underpayment_shortfall",
            F.when(
                (F.col("carc_code") == F.lit("CO-45"))
                & (F.col("allowed_amount") > F.col("paid_amount")),
                (F.col("allowed_amount") - F.col("paid_amount")).cast(MONEY_DECIMAL_TYPE),
            ).otherwise(zero_money),
        )
        .withColumn(
            "is_underpaid_flag",
            F.when(F.col("underpayment_shortfall") > zero_money, one_long).otherwise(zero_long),
        )
        .withColumn(
            "exceeds_tolerance_flag",
            F.when(
                F.col("underpayment_shortfall") > F.col("underpayment_tolerance_amount"),
                one_long,
            ).otherwise(zero_long),
        )
    )

    return (
        enriched.groupBy("close_month", "payer_id", "provider_id", "payer_provider_key")
        .agg(
            F.count(F.col("claim_line_id")).cast(LongType()).alias("claim_line_count"),
            F.sum("is_underpaid_flag").cast(LongType()).alias("underpaid_claim_count"),
            F.sum("exceeds_tolerance_flag").cast(LongType()).alias("exceeds_tolerance_claim_count"),
            F.sum("billed_amount").cast(MONEY_DECIMAL_TYPE).alias("total_billed_amount"),
            F.sum("allowed_amount").cast(MONEY_DECIMAL_TYPE).alias("total_allowed_amount"),
            F.sum("paid_amount").cast(MONEY_DECIMAL_TYPE).alias("total_paid_amount"),
            F.sum("contractual_adj_amount")
            .cast(MONEY_DECIMAL_TYPE)
            .alias("total_contractual_adj_amount"),
            F.sum("underpayment_shortfall")
            .cast(MONEY_DECIMAL_TYPE)
            .alias("total_underpayment_shortfall_amount"),
            F.sum("contracted_rate_amount")
            .cast(MONEY_DECIMAL_TYPE)
            .alias("total_contracted_rate_amount"),
        )
        .select(*S1_OUTPUT_COLUMNS)
        .orderBy(
            F.col("close_month").asc(),
            F.col("payer_id").asc(),
            F.col("provider_id").asc(),
            F.col("payer_provider_key").asc(),
        )
    )


def execute_scenario(
    spark: SparkSession,
    spec: BenchmarkScenarioSpec,
    data_dir: Path,
    work_dir: Path,
    query_job_description: str,
) -> ScenarioExecutionOutput:
    """Execute one S1_JOIN_SKEW variant and collect timing, checksum, and plan telemetry."""
    _ = work_dir
    _validate_s1_spec(spec)

    fee_schedule_path = data_dir / "fee_schedule.parquet"
    if not fee_schedule_path.is_file():
        raise FileNotFoundError(f"Required fee_schedule Parquet not found: {fee_schedule_path}")

    claims_df = read_claims_parquet(spark, data_dir)
    fee_schedule_df = spark.read.parquet(str(fee_schedule_path))

    result_df = build_s1_join_skew_dataframe(
        claims_df,
        fee_schedule_df,
        variant=spec.variant,
        data_profile=spec.data_profile,
    )

    metadata: dict[str, object] = {
        "scenario_id": spec.scenario_id,
        "variant": spec.variant,
        "data_profile": spec.data_profile,
        "shuffle_partitions": S1_SHUFFLE_PARTITIONS_BY_PROFILE[spec.data_profile],
    }
    if spec.variant == "salted":
        metadata["salt_buckets"] = S1_SALT_BUCKETS_BY_PROFILE[spec.data_profile]
    elif spec.variant == "aqe_skew":
        skew_threshold, advisory_size = S1_AQE_SKEW_THRESHOLDS_BY_PROFILE[spec.data_profile]
        metadata["skew_threshold"] = skew_threshold
        metadata["advisory_partition_size"] = advisory_size

    return execute_and_measure_dataframe(
        spark,
        result_df,
        columns=S1_OUTPUT_COLUMNS,
        key_columns=S1_KEY_COLUMNS,
        money_columns=S1_MONEY_COLUMNS,
        query_job_description=query_job_description,
        metadata=metadata,
    )


__all__ = [
    "S1_AQE_SKEW_THRESHOLDS_BY_PROFILE",
    "S1_KEY_COLUMNS",
    "S1_MONEY_COLUMNS",
    "S1_OUTPUT_COLUMNS",
    "S1_SALT_BUCKETS_BY_PROFILE",
    "S1_SCENARIO_ID",
    "S1_SHUFFLE_PARTITIONS_BY_PROFILE",
    "S1_VARIANTS",
    "build_s1_join_skew_dataframe",
    "build_spark_conf",
    "execute_scenario",
]
