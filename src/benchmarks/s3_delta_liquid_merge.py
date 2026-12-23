"""Scenario 3: Delta Lake Liquid Clustering vs static partitioning with idempotent MERGE replay."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import json
import re
import shutil
import urllib.parse
from decimal import Decimal
from pathlib import Path
from typing import cast

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType

from src.benchmarks.harness import discover_claim_month_partitions
from src.benchmarks.metrics_collector import (
    MONEY_DECIMAL_TYPE,
    DeltaMetricsSnapshot,
    ScenarioExecutionOutput,
    execute_and_measure_dataframe,
)
from src.contracts.schemas import (
    BenchmarkScenarioId,
    BenchmarkScenarioSpec,
    BenchmarkVariant,
    DataProfile,
)

SCENARIO_ID: BenchmarkScenarioId = "S3_DELTA_LIQUID_MERGE"
SUPPORTED_VARIANTS: tuple[BenchmarkVariant, ...] = ("static_partition", "liquid_merge")

TARGET_PAYER_ID = "SYN-PAY-0003"
TARGET_CLINIC_ID = "SYN-CLN-001"
MERGE_JOIN_CONDITION = "t.claim_line_id = s.claim_line_id AND t.valid_from = s.valid_from"

STATIC_PARTITION_COLUMNS: tuple[str, ...] = ("close_month", "clinic_id")
LIQUID_CLUSTERING_COLUMNS: tuple[str, ...] = ("close_month", "payer_id", "clinic_id")

# Calibrated per data_profile so OPTIMIZE produces >= 4 active files and strict file skipping
# on both ci_mini (~2 MB total) and benchmark_1m (~48 MB total).
TARGET_FILE_SIZE_BYTES_BY_PROFILE: dict[DataProfile, int] = {
    "ci_mini": 131_072,
    "benchmark_1m": 2_097_152,
}

UC_CLUSTER_BY_AUTO_PARITY_NOTE = (
    "Open-source Delta Lake 3.3.3 implements Liquid Clustering with explicit "
    "CLUSTER BY (close_month, payer_id, clinic_id) and OPTIMIZE compaction; "
    "Databricks Unity Catalog extends the same Liquid Clustering table protocol "
    "with managed CLUSTER BY AUTO and predictive optimization."
)

OUTPUT_COLUMNS: tuple[str, ...] = (
    "close_month",
    "payer_id",
    "clinic_id",
    "provider_id",
    "claim_line_count",
    "underpaid_claim_count",
    "total_billed_amount",
    "total_allowed_amount",
    "total_paid_amount",
    "total_contractual_adj_amount",
)
KEY_COLUMNS: tuple[str, ...] = ("close_month", "payer_id", "clinic_id", "provider_id")
MONEY_COLUMNS: tuple[str, ...] = (
    "total_billed_amount",
    "total_allowed_amount",
    "total_paid_amount",
    "total_contractual_adj_amount",
)

_COMMIT_LOG_RE = re.compile(r"^(\d+)\.json$")
_MIN_ACTIVE_FILES = 4
_ZERO_DECIMAL = Decimal("0.00")


def _validate_spec(spec: BenchmarkScenarioSpec) -> None:
    if spec.scenario_id != SCENARIO_ID:
        raise ValueError(f"Expected scenario_id {SCENARIO_ID!r}, got {spec.scenario_id!r}")
    if spec.variant not in SUPPORTED_VARIANTS:
        raise ValueError(
            f"Unsupported variant {spec.variant!r} for {SCENARIO_ID}; "
            f"expected one of {SUPPORTED_VARIANTS}"
        )


def _normalize_delta_log_entry_path(raw_relative_path: str) -> str:
    unquoted = urllib.parse.unquote(raw_relative_path)
    return unquoted.replace("\\", "/").lstrip("/")


def normalize_delta_relative_file_path(raw_file_uri: str, delta_table_path: Path) -> str:
    """Normalize a Spark ``inputFiles()`` URI or path relative to ``delta_table_path``."""
    parsed = urllib.parse.urlparse(raw_file_uri)
    raw_path = urllib.parse.unquote(parsed.path if parsed.scheme else raw_file_uri)
    candidate_path = Path(raw_path)

    candidate_variants: list[Path] = [candidate_path]
    try:
        candidate_variants.append(candidate_path.resolve())
    except OSError:
        pass

    root_variants: list[Path] = [delta_table_path]
    try:
        root_variants.append(delta_table_path.resolve())
    except OSError:
        pass

    for candidate in candidate_variants:
        for root in root_variants:
            try:
                relative = candidate.relative_to(root).as_posix().lstrip("/")
            except ValueError:
                continue
            if relative:
                return relative

    raise ValueError(
        f"Scanned input file {raw_file_uri!r} does not reside inside Delta table {delta_table_path}"
    )


def replay_delta_log_active_files(delta_table_path: Path) -> tuple[int, set[str]]:
    """Replay all numeric ``_delta_log/*.json`` commits (0..latest) into active file paths.

    Replaying numeric JSON commits directly remains exact even after v10+ Parquet checkpoints
    are written because Delta retains commit JSON files 0..N alongside checkpoint files.
    """
    log_dir = delta_table_path / "_delta_log"
    if not log_dir.is_dir():
        raise FileNotFoundError(f"Delta log directory not found: {log_dir}")

    indexed_commits: list[tuple[int, Path]] = []
    for entry in log_dir.iterdir():
        if not entry.is_file():
            continue
        match = _COMMIT_LOG_RE.fullmatch(entry.name)
        if match is None:
            continue
        indexed_commits.append((int(match.group(1)), entry))

    if not indexed_commits:
        raise FileNotFoundError(f"No numeric JSON commit logs found in {log_dir}")

    indexed_commits.sort(key=lambda item: item[0])

    active_files: set[str] = set()
    latest_version = indexed_commits[0][0]

    for version, commit_file in indexed_commits:
        latest_version = version
        content = commit_file.read_text(encoding="utf-8")
        for raw_line in content.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            parsed_obj: object = json.loads(line)
            if not isinstance(parsed_obj, dict):
                continue
            action = cast(dict[str, object], parsed_obj)

            add_action = action.get("add")
            if isinstance(add_action, dict):
                add_path = cast(dict[str, object], add_action).get("path")
                if isinstance(add_path, str) and add_path:
                    active_files.add(_normalize_delta_log_entry_path(add_path))

            remove_action = action.get("remove")
            if isinstance(remove_action, dict):
                remove_path = cast(dict[str, object], remove_action).get("path")
                if isinstance(remove_path, str) and remove_path:
                    active_files.discard(_normalize_delta_log_entry_path(remove_path))

    return latest_version, active_files


def build_spark_conf(spec: BenchmarkScenarioSpec) -> dict[str, str]:
    """Build Delta Lake Spark configuration for static partitioning or Liquid Clustering."""
    _validate_spec(spec)
    conf: dict[str, str] = {
        "spark.sql.adaptive.enabled": "true",
        "spark.databricks.delta.stats.collect": "true",
    }
    if spec.variant == "liquid_merge":
        target_bytes = str(TARGET_FILE_SIZE_BYTES_BY_PROFILE[spec.data_profile])
        conf["spark.databricks.delta.optimize.maxFileSize"] = target_bytes
        conf["spark.databricks.delta.targetFileSize"] = target_bytes
    return conf


def build_selective_claims_query(spark: SparkSession, table_path: Path) -> DataFrame:
    """Build the selective non-hot analytical aggregation DataFrame over a Delta claims ledger."""
    zero_money = F.lit(_ZERO_DECIMAL).cast(MONEY_DECIMAL_TYPE)
    return (
        spark.read.format("delta")
        .load(str(table_path))
        .filter(
            (F.col("payer_id") == F.lit(TARGET_PAYER_ID))
            & (F.col("clinic_id") == F.lit(TARGET_CLINIC_ID))
            & F.col("valid_to").isNull()
        )
        .groupBy("close_month", "payer_id", "clinic_id", "provider_id")
        .agg(
            F.count(F.lit(1)).cast(LongType()).alias("claim_line_count"),
            F.sum(F.when(F.col("underpayment_flag"), F.lit(1)).otherwise(F.lit(0)))
            .cast(LongType())
            .alias("underpaid_claim_count"),
            F.coalesce(F.sum(F.col("billed_amount")).cast(MONEY_DECIMAL_TYPE), zero_money).alias(
                "total_billed_amount"
            ),
            F.coalesce(F.sum(F.col("allowed_amount")).cast(MONEY_DECIMAL_TYPE), zero_money).alias(
                "total_allowed_amount"
            ),
            F.coalesce(F.sum(F.col("paid_amount")).cast(MONEY_DECIMAL_TYPE), zero_money).alias(
                "total_paid_amount"
            ),
            F.coalesce(
                F.sum(F.col("contractual_adj_amount")).cast(MONEY_DECIMAL_TYPE),
                zero_money,
            ).alias("total_contractual_adj_amount"),
        )
        .select(*OUTPUT_COLUMNS)
        .orderBy(*KEY_COLUMNS)
    )


def _set_job_description(spark: SparkSession, description: str | None) -> None:
    spark.sparkContext.setJobDescription(cast(str, description))


def _merge_month_batch(delta_table: DeltaTable, source_df: DataFrame) -> None:
    (
        delta_table.alias("t")
        .merge(source_df.alias("s"), MERGE_JOIN_CONDITION)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def _setup_delta_ledger(
    spark: SparkSession,
    *,
    variant: BenchmarkVariant,
    data_dir: Path,
    table_path: Path,
) -> dict[str, object]:
    """Create the Delta ledger, ingest monthly drops via MERGE, replay final month, compact."""
    month_partitions = discover_claim_month_partitions(data_dir)
    if table_path.exists():
        shutil.rmtree(table_path)

    first_month_df = spark.read.parquet(str(month_partitions[0][1]))
    table_builder = (
        DeltaTable.create(spark).location(str(table_path)).addColumns(first_month_df.schema)
    )
    if variant == "static_partition":
        table_builder = table_builder.partitionedBy(*STATIC_PARTITION_COLUMNS)
    else:
        table_builder = table_builder.clusterBy(*LIQUID_CLUSTERING_COLUMNS)
    _ = table_builder.execute()

    delta_table = DeltaTable.forPath(spark, str(table_path))
    for _, month_dir in month_partitions:
        month_df = spark.read.parquet(str(month_dir))
        _merge_month_batch(delta_table, month_df)

    row_count_before_replay = spark.read.format("delta").load(str(table_path)).count()

    replay_month, replay_dir = month_partitions[-1]
    replay_df = spark.read.parquet(str(replay_dir))
    _merge_month_batch(delta_table, replay_df)

    row_count_after_replay = spark.read.format("delta").load(str(table_path)).count()
    if row_count_after_replay != row_count_before_replay:
        raise RuntimeError(
            f"Idempotent 1-month replay mutated row count in {variant!r}: "
            f"before={row_count_before_replay}, after={row_count_after_replay}"
        )

    if variant == "liquid_merge":
        _ = delta_table.optimize().executeCompaction().collect()

    detail_row = delta_table.detail().select("partitionColumns", "clusteringColumns").collect()[0]
    actual_partitions = tuple(str(col) for col in detail_row["partitionColumns"])
    actual_clustering = tuple(str(col) for col in detail_row["clusteringColumns"])

    if variant == "static_partition":
        if actual_partitions != STATIC_PARTITION_COLUMNS or actual_clustering:
            raise RuntimeError(
                f"Expected static partition layout {STATIC_PARTITION_COLUMNS}, "
                f"got partitionColumns={actual_partitions}, clusteringColumns={actual_clustering}"
            )
    else:
        if actual_partitions or actual_clustering != LIQUID_CLUSTERING_COLUMNS:
            raise RuntimeError(
                f"Expected Liquid Clustering layout {LIQUID_CLUSTERING_COLUMNS} with zero "
                f"partitions, got partitionColumns={actual_partitions}, "
                f"clusteringColumns={actual_clustering}"
            )

    return {
        "months_ingested": len(month_partitions),
        "replay_month": replay_month,
        "row_count_before_replay": row_count_before_replay,
        "row_count_after_replay": row_count_after_replay,
        "replay_row_delta": row_count_after_replay - row_count_before_replay,
        "partition_columns": list(actual_partitions),
        "clustering_columns": list(actual_clustering),
    }


def _compute_delta_skipping_metrics(
    spark: SparkSession,
    *,
    variant: BenchmarkVariant,
    table_path: Path,
    inspect_job_description: str,
) -> DeltaMetricsSnapshot:
    latest_commit_version, active_files = replay_delta_log_active_files(table_path)
    total_active_files = len(active_files)

    _set_job_description(spark, inspect_job_description)
    try:
        inspect_df = build_selective_claims_query(spark, table_path)
        raw_scanned_uris = list(inspect_df.inputFiles())
    finally:
        _set_job_description(spark, None)

    normalized_scanned = {
        normalize_delta_relative_file_path(raw_uri, table_path) for raw_uri in raw_scanned_uris
    }
    unmatched_scanned = normalized_scanned - active_files
    if unmatched_scanned:
        raise RuntimeError(
            f"inputFiles() returned files not present in active Delta log snapshot: "
            f"{sorted(unmatched_scanned)}"
        )

    delta_files_scanned = len(normalized_scanned)
    delta_files_skipped = total_active_files - delta_files_scanned

    if total_active_files < _MIN_ACTIVE_FILES:
        raise RuntimeError(
            f"Delta table for {variant!r} must have at least {_MIN_ACTIVE_FILES} active files "
            f"to prove file skipping; got {total_active_files}"
        )
    if delta_files_scanned <= 0:
        raise RuntimeError(
            f"Selective query for {variant!r} scanned 0 active files out of {total_active_files}"
        )
    if delta_files_skipped <= 0:
        raise RuntimeError(
            f"Selective query for {variant!r} achieved zero file skipping "
            f"(scanned={delta_files_scanned}, total_active={total_active_files})"
        )

    return DeltaMetricsSnapshot(
        delta_files_scanned=delta_files_scanned,
        delta_files_skipped=delta_files_skipped,
        delta_commit_version=latest_commit_version,
        total_active_files=total_active_files,
        clustering_columns=LIQUID_CLUSTERING_COLUMNS if variant == "liquid_merge" else (),
        uc_auto_parity_note=(UC_CLUSTER_BY_AUTO_PARITY_NOTE if variant == "liquid_merge" else None),
    )


def execute_scenario(
    spark: SparkSession,
    spec: BenchmarkScenarioSpec,
    data_dir: Path,
    work_dir: Path,
    query_job_description: str,
) -> ScenarioExecutionOutput:
    """Execute Scenario 3 setup, idempotent replay, file-skipping audit, and timed scan."""
    _validate_spec(spec)
    table_path = work_dir / f"delta_claims_{spec.variant}"

    _set_job_description(spark, f"{query_job_description}:setup")
    try:
        setup_meta = _setup_delta_ledger(
            spark,
            variant=spec.variant,
            data_dir=data_dir,
            table_path=table_path,
        )
    finally:
        _set_job_description(spark, None)

    delta_metrics = _compute_delta_skipping_metrics(
        spark,
        variant=spec.variant,
        table_path=table_path,
        inspect_job_description=f"{query_job_description}:inspect_files",
    )

    metadata: dict[str, object] = {
        **setup_meta,
        "variant": spec.variant,
        "data_profile": spec.data_profile,
        "target_payer_id": TARGET_PAYER_ID,
        "target_clinic_id": TARGET_CLINIC_ID,
        "total_active_files": delta_metrics.total_active_files,
        "delta_files_scanned": delta_metrics.delta_files_scanned,
        "delta_files_skipped": delta_metrics.delta_files_skipped,
        "delta_commit_version": delta_metrics.delta_commit_version,
    }
    if spec.variant == "liquid_merge":
        metadata["target_file_size_bytes"] = TARGET_FILE_SIZE_BYTES_BY_PROFILE[spec.data_profile]
        metadata["uc_auto_parity_note"] = UC_CLUSTER_BY_AUTO_PARITY_NOTE

    # Ensure job description is cleared before the timed analytical scan so event-log metrics
    # and physical plan extraction capture exclusively the selective Delta query.
    _set_job_description(spark, None)
    query_df = build_selective_claims_query(spark, table_path)
    return execute_and_measure_dataframe(
        spark,
        query_df,
        columns=OUTPUT_COLUMNS,
        key_columns=KEY_COLUMNS,
        money_columns=MONEY_COLUMNS,
        query_job_description=query_job_description,
        delta_metrics=delta_metrics,
        metadata=metadata,
    )


__all__ = [
    "KEY_COLUMNS",
    "LIQUID_CLUSTERING_COLUMNS",
    "MERGE_JOIN_CONDITION",
    "MONEY_COLUMNS",
    "OUTPUT_COLUMNS",
    "SCENARIO_ID",
    "STATIC_PARTITION_COLUMNS",
    "SUPPORTED_VARIANTS",
    "TARGET_CLINIC_ID",
    "TARGET_FILE_SIZE_BYTES_BY_PROFILE",
    "TARGET_PAYER_ID",
    "UC_CLUSTER_BY_AUTO_PARITY_NOTE",
    "build_selective_claims_query",
    "build_spark_conf",
    "execute_scenario",
    "normalize_delta_relative_file_path",
    "replay_delta_log_active_files",
]
