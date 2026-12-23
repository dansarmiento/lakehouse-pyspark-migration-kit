"""Scenario 2 (S2_DIMENSION_BROADCAST): OMOP concept-ancestor rollup (baseline vs broadcast)."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Literal

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, LongType, StringType

from src.benchmarks.harness import read_claims_parquet
from src.benchmarks.metrics_collector import (
    MONEY_DECIMAL_TYPE,
    ScenarioExecutionOutput,
    execute_and_measure_dataframe,
)
from src.contracts.schemas import (
    BenchmarkScenarioSpec,
    BenchmarkVariant,
    CareSetting,
    DataProfile,
    OmopCohortRollupSpec,
    OmopRollupRow,
)
from src.data_gen.omop_vocab import OMOP_ROOT_CONCEPTS, VOCABULARY_VERSION

S2_SCENARIO_ID: Literal["S2_DIMENSION_BROADCAST"] = "S2_DIMENSION_BROADCAST"
S2_VARIANTS: tuple[BenchmarkVariant, ...] = ("baseline", "broadcast")

S2_SHUFFLE_PARTITIONS_BY_PROFILE: dict[DataProfile, int] = {
    "ci_mini": 16,
    "benchmark_1m": 32,
}

S2_BROADCAST_THRESHOLD = "64MB"
DEFAULT_MIN_CELL_SIZE = 10

S2_OUTPUT_COLUMNS: tuple[str, ...] = (
    "ancestor_concept_id",
    "ancestor_concept_name",
    "matched_descendant_concepts",
    "distinct_patient_count",
    "suppressed",
    "encounter_count",
    "total_paid_amount",
)

S2_KEY_COLUMNS: tuple[str, ...] = ("ancestor_concept_id",)
S2_MONEY_COLUMNS: tuple[str, ...] = ("total_paid_amount",)


def _validate_s2_spec(spec: BenchmarkScenarioSpec) -> None:
    if spec.scenario_id != S2_SCENARIO_ID:
        raise ValueError(
            f"s2_dimension_broadcast expects scenario_id={S2_SCENARIO_ID!r}, "
            f"got {spec.scenario_id!r}"
        )
    if spec.variant not in S2_VARIANTS:
        raise ValueError(
            f"Invalid variant {spec.variant!r} for {S2_SCENARIO_ID}; expected one of {S2_VARIANTS}"
        )


def build_default_omop_rollup_spec(
    *,
    min_cell_size: int = DEFAULT_MIN_CELL_SIZE,
    care_setting_filter: CareSetting | None = None,
) -> OmopCohortRollupSpec:
    """Return the canonical 4-root OMOP cohort rollup specification."""
    return OmopCohortRollupSpec(
        ancestor_concept_ids=tuple(concept_id for concept_id, _, _ in OMOP_ROOT_CONCEPTS),
        min_cell_size=min_cell_size,
        vocabulary_version=VOCABULARY_VERSION,
        care_setting_filter=care_setting_filter,
    )


def build_spark_conf(spec: BenchmarkScenarioSpec) -> dict[str, str]:
    """Return Spark configuration overrides for S2_DIMENSION_BROADCAST variants."""
    _validate_s2_spec(spec)
    shuffle_partitions = str(S2_SHUFFLE_PARTITIONS_BY_PROFILE[spec.data_profile])

    if spec.variant == "baseline":
        return {
            "spark.sql.adaptive.enabled": "false",
            "spark.sql.autoBroadcastJoinThreshold": "-1",
            "spark.sql.shuffle.partitions": shuffle_partitions,
        }

    return {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.autoBroadcastJoinThreshold": S2_BROADCAST_THRESHOLD,
        "spark.sql.adaptive.autoBroadcastJoinThreshold": S2_BROADCAST_THRESHOLD,
        "spark.sql.shuffle.partitions": shuffle_partitions,
    }


def build_s2_omop_rollup_dataframe(
    encounters_df: DataFrame,
    claims_df: DataFrame,
    concept_df: DataFrame,
    concept_ancestor_df: DataFrame,
    *,
    variant: BenchmarkVariant,
    rollup_spec: OmopCohortRollupSpec | None = None,
) -> DataFrame:
    """Build the S2 OMOP concept-ancestor cohort rollup DataFrame with small-cell suppression.

    When ``variant == "broadcast"``, predicate-pruned OMOP vocabulary edges, deduplicated
    cohort patients, and tiny 4-row metric rollups are explicitly broadcast via ``F.broadcast()``
    so neither encounters nor active claims undergo a join shuffle.
    """
    if variant not in S2_VARIANTS:
        raise ValueError(
            f"Invalid variant {variant!r} for {S2_SCENARIO_ID}; expected one of {S2_VARIANTS}"
        )

    resolved_spec = build_default_omop_rollup_spec() if rollup_spec is None else rollup_spec
    ancestor_ids = list(dict.fromkeys(resolved_spec.ancestor_concept_ids))
    zero_long = F.lit(0).cast(LongType())
    zero_money = F.lit(Decimal("0.00")).cast(MONEY_DECIMAL_TYPE)

    anchors = (
        concept_df.filter(
            (F.col("vocabulary_version") == F.lit(resolved_spec.vocabulary_version))
            & F.col("concept_id").isin(ancestor_ids)
        )
        .dropDuplicates(["concept_id"])
        .select(
            F.col("concept_id").cast(LongType()).alias("ancestor_concept_id"),
            F.col("concept_name").cast(StringType()).alias("ancestor_concept_name"),
        )
    )

    edges = (
        concept_ancestor_df.filter(F.col("ancestor_concept_id").isin(ancestor_ids))
        .select(
            F.col("ancestor_concept_id").cast(LongType()).alias("ancestor_concept_id"),
            F.col("descendant_concept_id").cast(LongType()).alias("descendant_concept_id"),
        )
        .dropDuplicates(["ancestor_concept_id", "descendant_concept_id"])
    )

    filtered_encounters = encounters_df
    if resolved_spec.care_setting_filter is not None:
        filtered_encounters = filtered_encounters.filter(
            F.col("care_setting") == F.lit(resolved_spec.care_setting_filter)
        )

    encounters_proj = filtered_encounters.select(
        F.col("encounter_id").cast(StringType()).alias("encounter_id"),
        F.col("synthetic_patient_id").cast(StringType()).alias("synthetic_patient_id"),
        F.col("primary_concept_id").cast(LongType()).alias("primary_concept_id"),
    )

    active_claims = claims_df.filter(F.col("valid_to").isNull()).select(
        F.col("synthetic_patient_id").cast(StringType()).alias("synthetic_patient_id"),
        F.col("paid_amount").cast(MONEY_DECIMAL_TYPE).alias("paid_amount"),
    )

    edges_for_join = F.broadcast(edges) if variant == "broadcast" else edges
    matched_encounters = encounters_proj.join(
        edges_for_join,
        encounters_proj["primary_concept_id"] == edges_for_join["descendant_concept_id"],
        how="inner",
    ).select(
        edges_for_join["ancestor_concept_id"],
        edges_for_join["descendant_concept_id"],
        encounters_proj["synthetic_patient_id"],
        encounters_proj["encounter_id"],
    )

    encounter_metrics = matched_encounters.groupBy("ancestor_concept_id").agg(
        F.countDistinct("descendant_concept_id")
        .cast(LongType())
        .alias("_matched_descendant_concepts"),
        F.countDistinct("synthetic_patient_id").cast(LongType()).alias("_raw_patient_count"),
        F.countDistinct("encounter_id").cast(LongType()).alias("_encounter_count"),
    )

    cohort_patients = matched_encounters.select(
        "ancestor_concept_id",
        "synthetic_patient_id",
    ).dropDuplicates(["ancestor_concept_id", "synthetic_patient_id"])

    cohort_patients_for_join = (
        F.broadcast(cohort_patients) if variant == "broadcast" else cohort_patients
    )
    spend_metrics = (
        active_claims.join(
            cohort_patients_for_join,
            on="synthetic_patient_id",
            how="inner",
        )
        .groupBy("ancestor_concept_id")
        .agg(
            F.coalesce(F.sum("paid_amount"), zero_money)
            .cast(MONEY_DECIMAL_TYPE)
            .alias("_total_paid_amount")
        )
    )

    encounter_metrics_for_join = (
        F.broadcast(encounter_metrics) if variant == "broadcast" else encounter_metrics
    )
    spend_metrics_for_join = F.broadcast(spend_metrics) if variant == "broadcast" else spend_metrics

    combined = anchors.join(
        encounter_metrics_for_join,
        on="ancestor_concept_id",
        how="left",
    ).join(
        spend_metrics_for_join,
        on="ancestor_concept_id",
        how="left",
    )

    raw_patient_count = F.coalesce(F.col("_raw_patient_count"), zero_long).cast(LongType())
    is_suppressed = (
        (raw_patient_count > zero_long)
        & (raw_patient_count < F.lit(resolved_spec.min_cell_size).cast(LongType()))
    ).cast(BooleanType())
    distinct_patient_count = (
        F.when(is_suppressed, F.lit(None).cast(LongType()))
        .otherwise(raw_patient_count)
        .cast(LongType())
    )

    return (
        combined.select(
            F.col("ancestor_concept_id").cast(LongType()).alias("ancestor_concept_id"),
            F.col("ancestor_concept_name").cast(StringType()).alias("ancestor_concept_name"),
            F.coalesce(F.col("_matched_descendant_concepts"), zero_long)
            .cast(LongType())
            .alias("matched_descendant_concepts"),
            distinct_patient_count.alias("distinct_patient_count"),
            is_suppressed.alias("suppressed"),
            F.coalesce(F.col("_encounter_count"), zero_long)
            .cast(LongType())
            .alias("encounter_count"),
            F.coalesce(F.col("_total_paid_amount"), zero_money)
            .cast(MONEY_DECIMAL_TYPE)
            .alias("total_paid_amount"),
        )
        .select(*S2_OUTPUT_COLUMNS)
        .orderBy(F.col("ancestor_concept_id").asc())
    )


def dataframe_to_omop_rollup_rows(df: DataFrame) -> list[OmopRollupRow]:
    """Collect an OMOP rollup DataFrame and validate every row against C3 ``OmopRollupRow``."""
    if tuple(df.columns) != S2_OUTPUT_COLUMNS:
        raise ValueError(f"Expected columns {S2_OUTPUT_COLUMNS}, got {tuple(df.columns)}")

    paid_dtype = df.schema["total_paid_amount"].dataType
    if paid_dtype != MONEY_DECIMAL_TYPE:
        raise TypeError(
            f"Expected total_paid_amount to have {MONEY_DECIMAL_TYPE}, got {paid_dtype}"
        )

    rows: list[OmopRollupRow] = []
    for raw_row in df.orderBy(F.col("ancestor_concept_id").asc()).collect():
        raw_patient_count = raw_row["distinct_patient_count"]
        raw_paid = raw_row["total_paid_amount"]
        if not isinstance(raw_paid, Decimal):
            raise TypeError(
                f"Expected Decimal for total_paid_amount, got {type(raw_paid).__name__}"
            )
        rows.append(
            OmopRollupRow(
                ancestor_concept_id=int(raw_row["ancestor_concept_id"]),
                ancestor_concept_name=str(raw_row["ancestor_concept_name"]),
                matched_descendant_concepts=int(raw_row["matched_descendant_concepts"]),
                distinct_patient_count=(
                    None if raw_patient_count is None else int(raw_patient_count)
                ),
                suppressed=bool(raw_row["suppressed"]),
                encounter_count=int(raw_row["encounter_count"]),
                total_paid_amount=raw_paid,
            )
        )

    return rows


def execute_scenario(
    spark: SparkSession,
    spec: BenchmarkScenarioSpec,
    data_dir: Path,
    work_dir: Path,
    query_job_description: str,
    *,
    rollup_spec: OmopCohortRollupSpec | None = None,
) -> ScenarioExecutionOutput:
    """Execute one S2_DIMENSION_BROADCAST variant and collect timing, checksum, and telemetry."""
    _ = work_dir
    _validate_s2_spec(spec)

    encounters_path = data_dir / "encounters.parquet"
    concept_path = data_dir / "concept.parquet"
    concept_ancestor_path = data_dir / "concept_ancestor.parquet"
    for required_path in (encounters_path, concept_path, concept_ancestor_path):
        if not required_path.is_file():
            raise FileNotFoundError(f"Required input Parquet file not found: {required_path}")

    resolved_rollup_spec = build_default_omop_rollup_spec() if rollup_spec is None else rollup_spec

    encounters_df = spark.read.parquet(str(encounters_path))
    claims_df = read_claims_parquet(spark, data_dir)
    concept_df = spark.read.parquet(str(concept_path))
    concept_ancestor_df = spark.read.parquet(str(concept_ancestor_path))

    result_df = build_s2_omop_rollup_dataframe(
        encounters_df,
        claims_df,
        concept_df,
        concept_ancestor_df,
        variant=spec.variant,
        rollup_spec=resolved_rollup_spec,
    )

    metadata: dict[str, object] = {
        "scenario_id": spec.scenario_id,
        "variant": spec.variant,
        "data_profile": spec.data_profile,
        "min_cell_size": resolved_rollup_spec.min_cell_size,
        "vocabulary_version": resolved_rollup_spec.vocabulary_version,
        "ancestor_concept_count": len(resolved_rollup_spec.ancestor_concept_ids),
    }

    return execute_and_measure_dataframe(
        spark,
        result_df,
        columns=S2_OUTPUT_COLUMNS,
        key_columns=S2_KEY_COLUMNS,
        money_columns=S2_MONEY_COLUMNS,
        query_job_description=query_job_description,
        metadata=metadata,
    )


__all__ = [
    "DEFAULT_MIN_CELL_SIZE",
    "S2_BROADCAST_THRESHOLD",
    "S2_KEY_COLUMNS",
    "S2_MONEY_COLUMNS",
    "S2_OUTPUT_COLUMNS",
    "S2_SCENARIO_ID",
    "S2_SHUFFLE_PARTITIONS_BY_PROFILE",
    "S2_VARIANTS",
    "build_default_omop_rollup_spec",
    "build_s2_omop_rollup_dataframe",
    "build_spark_conf",
    "dataframe_to_omop_rollup_rows",
    "execute_scenario",
]
