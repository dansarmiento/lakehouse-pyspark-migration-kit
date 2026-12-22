"""AST-pure Lakeflow/PySpark DataFrame transforms for OMOP and RCM workloads.

Purity Law: this module contains strictly pure DataFrame transformations with
zero SparkSession creation, zero filesystem/OS/Delta/DuckDB/PyArrow imports,
zero DataFrame I/O calls, and zero floating-point currency types.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DecimalType, LongType, StringType

from src.contracts.schemas import OmopCohortRollupSpec

MONEY_DECIMAL_TYPE = DecimalType(18, 2)

WORKLOAD_OMOP_ROLLUP: Literal["omop_ancestor_rollup"] = "omop_ancestor_rollup"
WORKLOAD_RCM_CLOSE: Literal["rcm_bitemporal_close"] = "rcm_bitemporal_close"
WORKLOAD_CO45_UNDERPAYMENT: Literal["rcm_co45_underpayment"] = "rcm_co45_underpayment"

WorkloadId = Literal[
    "omop_ancestor_rollup",
    "rcm_bitemporal_close",
    "rcm_co45_underpayment",
]

CANONICAL_WORKLOAD_IDS: tuple[WorkloadId, ...] = (
    WORKLOAD_OMOP_ROLLUP,
    WORKLOAD_RCM_CLOSE,
    WORKLOAD_CO45_UNDERPAYMENT,
)

OMOP_ROLLUP_COLUMNS: tuple[str, ...] = (
    "ancestor_concept_id",
    "ancestor_concept_name",
    "matched_descendant_concepts",
    "distinct_patient_count",
    "suppressed",
    "encounter_count",
    "total_paid_amount",
)
OMOP_ROLLUP_KEY_COLUMNS: tuple[str, ...] = ("ancestor_concept_id",)
OMOP_ROLLUP_MONEY_COLUMNS: tuple[str, ...] = ("total_paid_amount",)

RCM_CLOSE_COLUMNS: tuple[str, ...] = (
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
RCM_CLOSE_KEY_COLUMNS: tuple[str, ...] = (
    "as_of_close_month",
    "service_month",
    "clinic_id",
    "payer_id",
)
RCM_CLOSE_MONEY_COLUMNS: tuple[str, ...] = (
    "total_billed_amount",
    "total_allowed_amount",
    "total_paid_amount",
    "total_contractual_adj_amount",
    "total_co45_underpayment_amount",
)

CO45_UNDERPAYMENT_COLUMNS: tuple[str, ...] = (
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
CO45_UNDERPAYMENT_KEY_COLUMNS: tuple[str, ...] = (
    "close_month",
    "payer_id",
    "provider_id",
    "payer_provider_key",
)
CO45_UNDERPAYMENT_MONEY_COLUMNS: tuple[str, ...] = (
    "total_billed_amount",
    "total_allowed_amount",
    "total_paid_amount",
    "total_contractual_adj_amount",
    "total_co45_underpayment_amount",
)

_CLOSE_MONTH_RE = re.compile(r"([0-9]{4})-(0[1-9]|1[0-2])")


def compute_close_month_cutoff_utc(as_of_close_month: str) -> datetime:
    """Return the exclusive UTC month-end cutoff (first instant of M+1) for YYYY-MM."""
    match = _CLOSE_MONTH_RE.fullmatch(as_of_close_month)
    if match is None:
        raise ValueError(
            f"as_of_close_month must match YYYY-MM with month 01..12; got {as_of_close_month!r}"
        )

    year = int(match.group(1))
    month = int(match.group(2))
    if year < 1:
        raise ValueError(f"as_of_close_month year must be >= 0001; got {as_of_close_month!r}")

    if month == 12:
        next_year = year + 1
        next_month = 1
    else:
        next_year = year
        next_month = month + 1

    return datetime(next_year, next_month, 1, 0, 0, 0, tzinfo=UTC)


def transform_omop_ancestor_rollup(
    encounters_df: DataFrame,
    claims_df: DataFrame,
    concept_df: DataFrame,
    concept_ancestor_df: DataFrame,
    spec: OmopCohortRollupSpec,
) -> DataFrame:
    """Compute privacy-preserving OMOP concept-ancestor cohort rollups with exact Decimal spend."""
    ancestor_ids = list(dict.fromkeys(spec.ancestor_concept_ids))
    zero_long = F.lit(0).cast(LongType())
    zero_money = F.lit(Decimal("0.00")).cast(MONEY_DECIMAL_TYPE)

    anchors = (
        concept_df.filter(
            (F.col("vocabulary_version") == F.lit(spec.vocabulary_version))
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
    if spec.care_setting_filter is not None:
        filtered_encounters = filtered_encounters.filter(
            F.col("care_setting") == F.lit(spec.care_setting_filter)
        )

    encounters_proj = filtered_encounters.select(
        F.col("encounter_id").cast(StringType()).alias("encounter_id"),
        F.col("synthetic_patient_id").cast(StringType()).alias("synthetic_patient_id"),
        F.col("primary_concept_id").cast(LongType()).alias("primary_concept_id"),
    )

    matched_encounters = edges.join(
        encounters_proj,
        edges["descendant_concept_id"] == encounters_proj["primary_concept_id"],
        how="inner",
    ).select(
        edges["ancestor_concept_id"],
        edges["descendant_concept_id"],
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

    patient_active_paid = (
        claims_df.filter(F.col("valid_to").isNull())
        .groupBy(F.col("synthetic_patient_id").cast(StringType()).alias("synthetic_patient_id"))
        .agg(
            F.sum(F.col("paid_amount").cast(MONEY_DECIMAL_TYPE))
            .cast(MONEY_DECIMAL_TYPE)
            .alias("patient_paid_amount")
        )
    )

    cohort_patients = matched_encounters.select(
        "ancestor_concept_id",
        "synthetic_patient_id",
    ).dropDuplicates(["ancestor_concept_id", "synthetic_patient_id"])

    spend_metrics = (
        cohort_patients.join(patient_active_paid, on="synthetic_patient_id", how="left")
        .groupBy("ancestor_concept_id")
        .agg(
            F.coalesce(F.sum("patient_paid_amount"), zero_money)
            .cast(MONEY_DECIMAL_TYPE)
            .alias("_total_paid_amount")
        )
    )

    combined = anchors.join(encounter_metrics, on="ancestor_concept_id", how="left").join(
        spend_metrics,
        on="ancestor_concept_id",
        how="left",
    )

    raw_patient_count = F.coalesce(F.col("_raw_patient_count"), zero_long).cast(LongType())
    is_suppressed = (
        (raw_patient_count > zero_long)
        & (raw_patient_count < F.lit(spec.min_cell_size).cast(LongType()))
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
        .select(*OMOP_ROLLUP_COLUMNS)
        .orderBy(F.col("ancestor_concept_id").asc())
    )


def transform_rcm_bitemporal_close(
    claims_df: DataFrame,
    as_of_close_month: str,
) -> DataFrame:
    """Aggregate bi-temporal RCM claim lines active as of the exclusive month-end UTC cutoff."""
    cutoff_utc = compute_close_month_cutoff_utc(as_of_close_month)
    cutoff_lit = F.lit(cutoff_utc)
    zero_money = F.lit(Decimal("0.00")).cast(MONEY_DECIMAL_TYPE)

    filtered = claims_df.filter(
        (F.col("close_month") <= F.lit(as_of_close_month))
        & (F.col("valid_from") < cutoff_lit)
        & (F.col("valid_to").isNull() | (F.col("valid_to") >= cutoff_lit))
    )

    billed_dec = F.col("billed_amount").cast(MONEY_DECIMAL_TYPE)
    allowed_dec = F.col("allowed_amount").cast(MONEY_DECIMAL_TYPE)
    paid_dec = F.col("paid_amount").cast(MONEY_DECIMAL_TYPE)
    contractual_dec = F.col("contractual_adj_amount").cast(MONEY_DECIMAL_TYPE)
    co45_underpayment = F.when(
        (F.col("carc_code") == F.lit("CO-45")) & (allowed_dec > paid_dec),
        (allowed_dec - paid_dec).cast(MONEY_DECIMAL_TYPE),
    ).otherwise(zero_money)

    with_service_month = filtered.withColumn(
        "service_month",
        F.date_format(F.col("service_date"), "yyyy-MM").cast(StringType()),
    )

    return (
        with_service_month.groupBy("service_month", "clinic_id", "payer_id")
        .agg(
            F.count(F.lit(1)).cast(LongType()).alias("claim_line_count"),
            F.sum(billed_dec).cast(MONEY_DECIMAL_TYPE).alias("total_billed_amount"),
            F.sum(allowed_dec).cast(MONEY_DECIMAL_TYPE).alias("total_allowed_amount"),
            F.sum(paid_dec).cast(MONEY_DECIMAL_TYPE).alias("total_paid_amount"),
            F.sum(contractual_dec).cast(MONEY_DECIMAL_TYPE).alias("total_contractual_adj_amount"),
            F.sum(co45_underpayment)
            .cast(MONEY_DECIMAL_TYPE)
            .alias("total_co45_underpayment_amount"),
        )
        .withColumn("as_of_close_month", F.lit(as_of_close_month).cast(StringType()))
        .select(*RCM_CLOSE_COLUMNS)
        .orderBy(
            F.col("as_of_close_month").asc(),
            F.col("service_month").asc(),
            F.col("clinic_id").asc(),
            F.col("payer_id").asc(),
        )
    )


def transform_co45_underpayment(
    claims_df: DataFrame,
    fee_schedule_df: DataFrame,
) -> DataFrame:
    """Compute active CO-45 underpayment aggregates joined to effective fee-schedule tolerances."""
    allowed_dec = F.col("allowed_amount").cast(MONEY_DECIMAL_TYPE)
    paid_dec = F.col("paid_amount").cast(MONEY_DECIMAL_TYPE)

    active_co45_claims = claims_df.filter(
        F.col("valid_to").isNull()
        & (F.col("carc_code") == F.lit("CO-45"))
        & (allowed_dec > paid_dec)
    ).select(
        F.col("close_month").cast(StringType()).alias("close_month"),
        F.col("payer_id").cast(StringType()).alias("payer_id"),
        F.col("provider_id").cast(StringType()).alias("provider_id"),
        F.col("payer_provider_key").cast(StringType()).alias("payer_provider_key"),
        F.col("service_date"),
        F.col("billed_amount").cast(MONEY_DECIMAL_TYPE).alias("billed_amount"),
        allowed_dec.alias("allowed_amount"),
        paid_dec.alias("paid_amount"),
        F.col("contractual_adj_amount").cast(MONEY_DECIMAL_TYPE).alias("contractual_adj_amount"),
    )

    fee_schedule = fee_schedule_df.select(
        F.col("payer_provider_key").cast(StringType()).alias("_fee_payer_provider_key"),
        F.col("underpayment_tolerance_amount")
        .cast(MONEY_DECIMAL_TYPE)
        .alias("underpayment_tolerance_amount"),
        F.col("effective_from"),
        F.col("effective_to"),
    )

    joined = active_co45_claims.join(
        fee_schedule,
        (active_co45_claims["payer_provider_key"] == fee_schedule["_fee_payer_provider_key"])
        & (active_co45_claims["service_date"] >= fee_schedule["effective_from"])
        & (active_co45_claims["service_date"] <= fee_schedule["effective_to"]),
        how="inner",
    ).withColumn(
        "underpayment_amount",
        (F.col("allowed_amount") - F.col("paid_amount")).cast(MONEY_DECIMAL_TYPE),
    )

    exceeds_tolerance_flag = F.when(
        F.col("underpayment_amount") > F.col("underpayment_tolerance_amount"),
        F.lit(1).cast(LongType()),
    ).otherwise(F.lit(0).cast(LongType()))

    return (
        joined.groupBy("close_month", "payer_id", "provider_id", "payer_provider_key")
        .agg(
            F.count(F.lit(1)).cast(LongType()).alias("underpaid_claim_count"),
            F.sum(exceeds_tolerance_flag).cast(LongType()).alias("exceeds_tolerance_claim_count"),
            F.sum("billed_amount").cast(MONEY_DECIMAL_TYPE).alias("total_billed_amount"),
            F.sum("allowed_amount").cast(MONEY_DECIMAL_TYPE).alias("total_allowed_amount"),
            F.sum("paid_amount").cast(MONEY_DECIMAL_TYPE).alias("total_paid_amount"),
            F.sum("contractual_adj_amount")
            .cast(MONEY_DECIMAL_TYPE)
            .alias("total_contractual_adj_amount"),
            F.sum("underpayment_amount")
            .cast(MONEY_DECIMAL_TYPE)
            .alias("total_co45_underpayment_amount"),
        )
        .select(*CO45_UNDERPAYMENT_COLUMNS)
        .orderBy(
            F.col("close_month").asc(),
            F.col("payer_id").asc(),
            F.col("provider_id").asc(),
            F.col("payer_provider_key").asc(),
        )
    )


__all__ = [
    "CANONICAL_WORKLOAD_IDS",
    "CO45_UNDERPAYMENT_COLUMNS",
    "CO45_UNDERPAYMENT_KEY_COLUMNS",
    "CO45_UNDERPAYMENT_MONEY_COLUMNS",
    "MONEY_DECIMAL_TYPE",
    "OMOP_ROLLUP_COLUMNS",
    "OMOP_ROLLUP_KEY_COLUMNS",
    "OMOP_ROLLUP_MONEY_COLUMNS",
    "RCM_CLOSE_COLUMNS",
    "RCM_CLOSE_KEY_COLUMNS",
    "RCM_CLOSE_MONEY_COLUMNS",
    "WORKLOAD_CO45_UNDERPAYMENT",
    "WORKLOAD_OMOP_ROLLUP",
    "WORKLOAD_RCM_CLOSE",
    "WorkloadId",
    "compute_close_month_cutoff_utc",
    "transform_co45_underpayment",
    "transform_omop_ancestor_rollup",
    "transform_rcm_bitemporal_close",
]
