"""PySpark/Delta runtime wrapper for OMOP concept-ancestor cohort rollups."""

from __future__ import annotations

import atexit
import os
import shutil
import tempfile
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path
from typing import cast

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.contracts.schemas import OmopCohortRollupSpec, OmopRollupRow
from src.migrations.transforms import (
    MONEY_DECIMAL_TYPE,
    OMOP_ROLLUP_COLUMNS,
    transform_omop_ancestor_rollup,
)

_CANDIDATE_JAVA_HOMES: tuple[Path, ...] = (
    Path("/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"),
    Path("/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"),
    Path("/usr/lib/jvm/java-17-openjdk-amd64"),
    Path("/usr/lib/jvm/java-17-openjdk-arm64"),
)


def _detect_openjdk17_home() -> Path | None:
    """Resolve OpenJDK 17 JAVA_HOME from environment or standard system install paths."""
    env_java_home = os.environ.get("JAVA_HOME", "").strip()
    if env_java_home:
        env_path = Path(env_java_home)
        if (env_path / "bin" / "java").exists():
            return env_path

    for candidate in _CANDIDATE_JAVA_HOMES:
        if (candidate / "bin" / "java").exists():
            return candidate

    return None


def ensure_spark_utc_ansi(spark: SparkSession) -> None:
    """Dynamically enforce and verify ANSI SQL mode and UTC timezone on a SparkSession."""
    spark.conf.set("spark.sql.ansi.enabled", "true")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    ansi_enabled = spark.conf.get("spark.sql.ansi.enabled")
    if ansi_enabled != "true":
        raise RuntimeError(f"Expected spark.sql.ansi.enabled='true', got {ansi_enabled!r}")

    session_tz = spark.conf.get("spark.sql.session.timeZone")
    if session_tz != "UTC":
        raise RuntimeError(f"Expected spark.sql.session.timeZone='UTC', got {session_tz!r}")


def create_migration_spark_session(
    app_name: str = "lakehouse-pyspark-migration-kit",
    *,
    master: str = "local[2]",
    shuffle_partitions: int = 4,
    driver_memory: str | None = None,
    extra_conf: Mapping[str, str] | None = None,
) -> SparkSession:
    """Create a local PySpark 3.5 + Delta 3.2 session with isolated temp warehouse/derby dirs."""
    java_home = _detect_openjdk17_home()
    if java_home is not None:
        os.environ["JAVA_HOME"] = str(java_home)

    spark_tmp_dir = Path(tempfile.mkdtemp(prefix="lakehouse_spark_"))
    warehouse_dir = spark_tmp_dir / "warehouse"
    derby_dir = spark_tmp_dir / "derby"
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    derby_dir.mkdir(parents=True, exist_ok=True)
    _ = atexit.register(shutil.rmtree, spark_tmp_dir, True)

    builder = (
        cast(SparkSession.Builder, SparkSession.builder)
        .master(master)
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.warehouse.dir", str(warehouse_dir))
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={derby_dir}")
    )

    if driver_memory is not None:
        builder = builder.config("spark.driver.memory", driver_memory)

    if extra_conf is not None:
        for key, value in extra_conf.items():
            builder = builder.config(key, value)

    spark: SparkSession = configure_spark_with_delta_pip(builder).getOrCreate()
    ensure_spark_utc_ansi(spark)
    return spark


def read_claims_parquet(spark: SparkSession, input_dir: Path) -> DataFrame:
    """Read claims_monthly Parquet files directly without Hive partition duplicate-column drift."""
    claims_root = input_dir / "claims_monthly"
    parquet_files = (
        sorted(path for path in claims_root.rglob("*.parquet") if path.is_file())
        if claims_root.exists()
        else []
    )
    if not parquet_files:
        raise FileNotFoundError(f"No claims Parquet files found under {claims_root}")

    return spark.read.option("recursiveFileLookup", "true").parquet(
        *[str(path) for path in parquet_files]
    )


def dataframe_to_omop_rollup_rows(df: DataFrame) -> list[OmopRollupRow]:
    """Collect an OMOP rollup DataFrame and validate every row through C3 OmopRollupRow."""
    if tuple(df.columns) != OMOP_ROLLUP_COLUMNS:
        raise ValueError(f"Expected columns {OMOP_ROLLUP_COLUMNS}, got {tuple(df.columns)}")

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


def run_omop_rollup_pyspark(
    input_dir: Path,
    spec: OmopCohortRollupSpec,
    *,
    output_dir: Path | None = None,
    spark: SparkSession | None = None,
) -> list[OmopRollupRow]:
    """Run OMOP concept-ancestor cohort rollup in PySpark/Delta with guaranteed JVM teardown."""
    created_spark = spark is None
    active_spark = (
        create_migration_spark_session(app_name="lakehouse-omop-rollup") if spark is None else spark
    )

    try:
        ensure_spark_utc_ansi(active_spark)

        encounters_path = input_dir / "encounters.parquet"
        concept_path = input_dir / "concept.parquet"
        concept_ancestor_path = input_dir / "concept_ancestor.parquet"
        for required_path in (encounters_path, concept_path, concept_ancestor_path):
            if not required_path.is_file():
                raise FileNotFoundError(f"Required input Parquet file not found: {required_path}")

        encounters_df = active_spark.read.parquet(str(encounters_path))
        claims_df = read_claims_parquet(active_spark, input_dir)
        concept_df = active_spark.read.parquet(str(concept_path))
        concept_ancestor_df = active_spark.read.parquet(str(concept_ancestor_path))

        result_df = transform_omop_ancestor_rollup(
            encounters_df=encounters_df,
            claims_df=claims_df,
            concept_df=concept_df,
            concept_ancestor_df=concept_ancestor_df,
            spec=spec,
        )

        if output_dir is not None:
            output_dir.parent.mkdir(parents=True, exist_ok=True)
            (
                result_df.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(str(output_dir))
            )
            persisted_df = active_spark.read.format("delta").load(str(output_dir))
            return dataframe_to_omop_rollup_rows(persisted_df)

        return dataframe_to_omop_rollup_rows(result_df)
    finally:
        if created_spark:
            active_spark.stop()


__all__ = [
    "create_migration_spark_session",
    "dataframe_to_omop_rollup_rows",
    "ensure_spark_utc_ansi",
    "read_claims_parquet",
    "run_omop_rollup_pyspark",
]
