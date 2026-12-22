"""Bi-temporal SCD-2 Delta Lake MERGE ingestion and point-in-time RCM close queries."""

from __future__ import annotations

import re
from pathlib import Path

from delta.tables import DeltaTable
from pydantic import BaseModel, ConfigDict, Field
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.migrations.omop_rollup import create_migration_spark_session, ensure_spark_utc_ansi
from src.migrations.transforms import (
    MONEY_DECIMAL_TYPE,
    compute_close_month_cutoff_utc,
    transform_rcm_bitemporal_close,
)

CLAIM_LEDGER_COLUMNS: tuple[str, ...] = (
    "claim_line_id",
    "synthetic_patient_id",
    "clinic_id",
    "payer_id",
    "provider_id",
    "payer_provider_key",
    "service_date",
    "posting_date",
    "close_month",
    "valid_from",
    "valid_to",
    "billed_amount",
    "allowed_amount",
    "paid_amount",
    "contractual_adj_amount",
    "carc_code",
    "underpayment_flag",
)

CLAIM_LEDGER_MONEY_COLUMNS: tuple[str, ...] = (
    "billed_amount",
    "allowed_amount",
    "paid_amount",
    "contractual_adj_amount",
)

_PARTITION_DIR_RE = re.compile(r"^close_month=([0-9]{4})-(0[1-9]|1[0-2])$")


class BitemporalMergeReceipt(BaseModel):
    """Immutable receipt describing a single atomic Delta MERGE into the Silver RCM ledger."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    ledger_path: Path
    close_month_label: str
    source_row_count: int = Field(ge=0)
    ledger_row_count: int = Field(ge=0)
    delta_commit_version: int = Field(ge=0)
    closed_prior_version_count: int = Field(ge=0)


def discover_claim_month_partitions(input_dir: Path) -> tuple[tuple[str, Path], ...]:
    """Discover sorted close_month=YYYY-MM subdirectories under input_dir/claims_monthly."""
    claims_root = input_dir / "claims_monthly"
    if not claims_root.is_dir():
        raise FileNotFoundError(f"Claims monthly directory not found: {claims_root}")

    discovered: list[tuple[str, Path]] = []
    for entry in sorted(claims_root.iterdir(), key=lambda path: path.name):
        if not entry.is_dir():
            continue
        match = _PARTITION_DIR_RE.fullmatch(entry.name)
        if match is None:
            continue
        close_month = f"{match.group(1)}-{match.group(2)}"
        try:
            _ = compute_close_month_cutoff_utc(close_month)
        except ValueError:
            continue
        discovered.append((close_month, entry))

    if not discovered:
        raise FileNotFoundError(
            f"No valid close_month=YYYY-MM partitions found under {claims_root}"
        )

    discovered.sort(key=lambda item: item[0])
    return tuple(discovered)


def _normalize_claim_ledger_df(source_df: DataFrame) -> DataFrame:
    """Validate required claim ledger columns, reject floating money, and enforce Decimal(18, 2)."""
    missing = [col for col in CLAIM_LEDGER_COLUMNS if col not in source_df.columns]
    if missing:
        raise ValueError(f"source_df is missing required claim ledger columns: {missing}")

    for money_col in CLAIM_LEDGER_MONEY_COLUMNS:
        dtype_name = source_df.schema[money_col].dataType.simpleString()
        if dtype_name in {"float", "double"}:
            raise TypeError(
                f"Monetary column {money_col!r} must use DECIMAL(18, 2), got {dtype_name!r}"
            )

    return source_df.select(
        *(
            F.col(col_name).cast(MONEY_DECIMAL_TYPE).alias(col_name)
            if col_name in CLAIM_LEDGER_MONEY_COLUMNS
            else F.col(col_name)
            for col_name in CLAIM_LEDGER_COLUMNS
        )
    )


def _prepare_staged_claims(source_df: DataFrame) -> DataFrame:
    """Deduplicate on (claim_line_id, valid_from) and apply intra-batch SCD-2 LEAD chaining."""
    normalized_df = _normalize_claim_ledger_df(source_df)

    dedup_window = Window.partitionBy("claim_line_id", "valid_from").orderBy(
        F.col("posting_date").desc(),
        F.col("close_month").desc(),
    )
    deduped_df = (
        normalized_df.withColumn("_dedup_rn", F.row_number().over(dedup_window))
        .filter(F.col("_dedup_rn") == F.lit(1))
        .drop("_dedup_rn")
    )

    chain_window = Window.partitionBy("claim_line_id").orderBy(F.col("valid_from").asc())
    with_next_vf = deduped_df.withColumn(
        "_next_valid_from",
        F.lead("valid_from").over(chain_window),
    )
    chained_valid_to = F.when(
        F.col("_next_valid_from").isNotNull()
        & (F.col("valid_to").isNull() | (F.col("valid_to") > F.col("_next_valid_from"))),
        F.col("_next_valid_from"),
    ).otherwise(F.col("valid_to"))

    return (
        with_next_vf.withColumn("valid_to", chained_valid_to)
        .drop("_next_valid_from")
        .select(*CLAIM_LEDGER_COLUMNS)
    )


def merge_claims_batch_to_delta(
    source_df: DataFrame,
    ledger_delta_path: Path,
    *,
    spark: SparkSession,
    close_month_label: str = "batch",
) -> BitemporalMergeReceipt:
    """Idempotently merge a staged RCM claim batch into a Silver Delta ledger in one commit."""
    ensure_spark_utc_ansi(spark)

    staged_df = _prepare_staged_claims(source_df).cache()
    close_branch_df: DataFrame | None = None
    try:
        source_row_count = int(staged_df.count())
        delta_log_dir = ledger_delta_path / "_delta_log"

        if not delta_log_dir.exists():
            ledger_delta_path.parent.mkdir(parents=True, exist_ok=True)
            staged_df.write.format("delta").mode("overwrite").save(str(ledger_delta_path))
            closed_prior_version_count = 0
        else:
            delta_table = DeltaTable.forPath(spark, str(ledger_delta_path))
            target_df = delta_table.toDF()

            incoming_min_vf = staged_df.groupBy("claim_line_id").agg(
                F.min("valid_from").alias("_incoming_min_valid_from")
            )

            open_target = target_df.filter(F.col("valid_to").isNull()).alias("open_target")
            min_incoming = incoming_min_vf.alias("min_incoming")

            # Strictly disjoint on (claim_line_id, valid_from) from Branch 1 because
            # open_target.valid_from < _incoming_min_valid_from <= all Branch 1 valid_from values.
            close_branch_df = (
                open_target.join(
                    min_incoming,
                    (F.col("open_target.claim_line_id") == F.col("min_incoming.claim_line_id"))
                    & (
                        F.col("open_target.valid_from")
                        < F.col("min_incoming._incoming_min_valid_from")
                    ),
                    how="inner",
                )
                .select(
                    *(
                        F.col("min_incoming._incoming_min_valid_from").alias("valid_to")
                        if col_name == "valid_to"
                        else F.col(f"open_target.{col_name}").alias(col_name)
                        for col_name in CLAIM_LEDGER_COLUMNS
                    ),
                    F.lit("CLOSE").alias("merge_action"),
                )
                .cache()
            )
            closed_prior_version_count = int(close_branch_df.count())

            upsert_branch_df = staged_df.select(*CLAIM_LEDGER_COLUMNS).withColumn(
                "merge_action",
                F.lit("UPSERT"),
            )
            staged_merge_df = upsert_branch_df.unionByName(close_branch_df)

            upsert_update_set: dict[str, str | Column] = {
                col_name: (
                    "COALESCE(target.valid_to, src.valid_to)"
                    if col_name == "valid_to"
                    else f"src.{col_name}"
                )
                for col_name in CLAIM_LEDGER_COLUMNS
                if col_name not in {"claim_line_id", "valid_from"}
            }
            insert_values: dict[str, str | Column] = {
                col_name: f"src.{col_name}" for col_name in CLAIM_LEDGER_COLUMNS
            }

            (
                DeltaTable.forPath(spark, str(ledger_delta_path))
                .alias("target")
                .merge(
                    staged_merge_df.alias("src"),
                    "target.claim_line_id = src.claim_line_id "
                    "AND target.valid_from = src.valid_from",
                )
                .whenMatchedUpdate(
                    condition="src.merge_action = 'CLOSE'",
                    set={"valid_to": "src.valid_to"},
                )
                .whenMatchedUpdate(
                    condition="src.merge_action = 'UPSERT'",
                    set=upsert_update_set,
                )
                .whenNotMatchedInsert(
                    condition="src.merge_action = 'UPSERT'",
                    values=insert_values,
                )
                .execute()
            )

        refreshed_delta = DeltaTable.forPath(spark, str(ledger_delta_path))
        history_rows = refreshed_delta.history(1).select("version").collect()
        if not history_rows:
            raise RuntimeError(f"Delta table at {ledger_delta_path} reported empty commit history")
        delta_commit_version = int(history_rows[0]["version"])
        ledger_row_count = int(spark.read.format("delta").load(str(ledger_delta_path)).count())

        return BitemporalMergeReceipt(
            ledger_path=ledger_delta_path,
            close_month_label=close_month_label,
            source_row_count=source_row_count,
            ledger_row_count=ledger_row_count,
            delta_commit_version=delta_commit_version,
            closed_prior_version_count=closed_prior_version_count,
        )
    finally:
        if close_branch_df is not None:
            _ = close_branch_df.unpersist()
        _ = staged_df.unpersist()


def ingest_monthly_claims_to_delta(
    input_dir: Path,
    ledger_delta_path: Path,
    *,
    spark: SparkSession,
    through_close_month: str | None = None,
) -> list[BitemporalMergeReceipt]:
    """Ingest discovered close_month=YYYY-MM claim partitions chronologically into Delta."""
    ensure_spark_utc_ansi(spark)
    if through_close_month is not None:
        _ = compute_close_month_cutoff_utc(through_close_month)

    partitions = discover_claim_month_partitions(input_dir)
    if through_close_month is not None:
        partitions = tuple(
            (month_label, partition_path)
            for month_label, partition_path in partitions
            if month_label <= through_close_month
        )
        if not partitions:
            raise FileNotFoundError(
                f"No claims_monthly partitions found with close_month <= {through_close_month!r} "
                f"under {input_dir}"
            )

    receipts: list[BitemporalMergeReceipt] = []
    for close_month, partition_dir in partitions:
        parquet_files = sorted(path for path in partition_dir.rglob("*.parquet") if path.is_file())
        if not parquet_files:
            raise FileNotFoundError(
                f"No claims Parquet files found in partition directory: {partition_dir}"
            )
        batch_df = spark.read.option("recursiveFileLookup", "true").parquet(
            *[str(path) for path in parquet_files]
        )
        receipt = merge_claims_batch_to_delta(
            batch_df,
            ledger_delta_path,
            spark=spark,
            close_month_label=close_month,
        )
        receipts.append(receipt)

    return receipts


def read_rcm_close_as_of_from_ledger(
    ledger_delta_path: Path,
    as_of_close_month: str,
    *,
    spark: SparkSession,
) -> DataFrame:
    """Read the Silver RCM Delta ledger and aggregate non-retroactive close balances as of M."""
    ensure_spark_utc_ansi(spark)
    _ = compute_close_month_cutoff_utc(as_of_close_month)
    if not (ledger_delta_path / "_delta_log").exists():
        raise FileNotFoundError(f"Silver RCM Delta ledger not found at {ledger_delta_path}")

    ledger_df = spark.read.format("delta").load(str(ledger_delta_path))
    return transform_rcm_bitemporal_close(ledger_df, as_of_close_month)


def run_rcm_bitemporal_close_pyspark(
    input_dir: Path,
    output_dir: Path,
    *,
    as_of_close_month: str | None = None,
    ledger_dir: Path | None = None,
    spark: SparkSession | None = None,
) -> Path:
    """Ingest monthly RCM claims into Silver Delta and materialize Gold bi-temporal close Delta."""
    partitions = discover_claim_month_partitions(input_dir)
    resolved_as_of = partitions[-1][0] if as_of_close_month is None else as_of_close_month
    _ = compute_close_month_cutoff_utc(resolved_as_of)

    resolved_ledger_dir = (
        output_dir.parent / f"{output_dir.name}_silver_ledger" if ledger_dir is None else ledger_dir
    )

    created_spark = spark is None
    active_spark = (
        create_migration_spark_session(app_name="lakehouse-rcm-bitemporal-close")
        if spark is None
        else spark
    )

    try:
        ensure_spark_utc_ansi(active_spark)
        _ = ingest_monthly_claims_to_delta(
            input_dir,
            resolved_ledger_dir,
            spark=active_spark,
        )
        gold_df = read_rcm_close_as_of_from_ledger(
            resolved_ledger_dir,
            resolved_as_of,
            spark=active_spark,
        )
        output_dir.parent.mkdir(parents=True, exist_ok=True)
        (
            gold_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(output_dir))
        )
        return output_dir
    finally:
        if created_spark:
            active_spark.stop()


__all__ = [
    "CLAIM_LEDGER_COLUMNS",
    "CLAIM_LEDGER_MONEY_COLUMNS",
    "BitemporalMergeReceipt",
    "discover_claim_month_partitions",
    "ingest_monthly_claims_to_delta",
    "merge_claims_batch_to_delta",
    "read_rcm_close_as_of_from_ledger",
    "run_rcm_bitemporal_close_pyspark",
]
