"""PySpark/Delta runtime wrapper for CO-45 underpayment isolation against fee schedules."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from src.migrations.omop_rollup import (
    create_migration_spark_session,
    ensure_spark_utc_ansi,
    read_claims_parquet,
)
from src.migrations.transforms import (
    CO45_UNDERPAYMENT_COLUMNS,
    CO45_UNDERPAYMENT_MONEY_COLUMNS,
    MONEY_DECIMAL_TYPE,
    transform_co45_underpayment,
)


def run_co45_underpayment_pyspark(
    input_dir: Path,
    output_dir: Path,
    *,
    spark: SparkSession | None = None,
) -> Path:
    """Run CO-45 underpayment isolation in PySpark/Delta with guaranteed JVM teardown."""
    created_spark = spark is None
    active_spark = (
        create_migration_spark_session(app_name="lakehouse-co45-underpayment")
        if spark is None
        else spark
    )

    try:
        ensure_spark_utc_ansi(active_spark)

        fee_schedule_path = input_dir / "fee_schedule.parquet"
        if not fee_schedule_path.is_file():
            raise FileNotFoundError(f"Required fee_schedule Parquet not found: {fee_schedule_path}")

        claims_df = read_claims_parquet(active_spark, input_dir)
        fee_schedule_df = active_spark.read.parquet(str(fee_schedule_path))

        result_df = transform_co45_underpayment(
            claims_df=claims_df,
            fee_schedule_df=fee_schedule_df,
        )

        if tuple(result_df.columns) != CO45_UNDERPAYMENT_COLUMNS:
            raise ValueError(
                f"Expected CO-45 output columns {CO45_UNDERPAYMENT_COLUMNS}, "
                f"got {tuple(result_df.columns)}"
            )
        for money_col in CO45_UNDERPAYMENT_MONEY_COLUMNS:
            actual_type = result_df.schema[money_col].dataType
            if actual_type != MONEY_DECIMAL_TYPE:
                raise TypeError(
                    f"Expected {money_col!r} to have {MONEY_DECIMAL_TYPE}, got {actual_type}"
                )

        output_dir.parent.mkdir(parents=True, exist_ok=True)
        (
            result_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(output_dir))
        )
        return output_dir
    finally:
        if created_spark:
            active_spark.stop()


__all__ = [
    "run_co45_underpayment_pyspark",
]
