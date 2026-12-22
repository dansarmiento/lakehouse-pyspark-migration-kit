"""Live runtime smoke probes for OpenJDK 17 PySpark/Delta and OrbStack PostgreSQL 17."""
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false
# pyright: reportUnknownArgumentType=false, reportAny=false

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import psycopg
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DecimalType, StringType, StructField, StructType

from src.config import load_lakebase_credentials, load_runtime_config


@pytest.mark.live
def test_pyspark_delta_acid_decimal_merge_roundtrip(
    spark_session: SparkSession,
    tmp_path: Path,
) -> None:
    """Verify PySpark 3.5 + Delta 3.2 ACID write/read/MERGE with DecimalType(18, 2) and ANSI SQL."""
    assert spark_session.conf.get("spark.sql.ansi.enabled") == "true"

    schema = StructType(
        [
            StructField("claim_line_id", StringType(), nullable=False),
            StructField("billed_amount", DecimalType(18, 2), nullable=False),
            StructField("paid_amount", DecimalType(18, 2), nullable=False),
        ]
    )

    initial_rows = [
        ("SYN-CLM-00000001", Decimal("1250.50"), Decimal("900.25")),
        ("SYN-CLM-00000002", Decimal("840.00"), Decimal("610.75")),
    ]
    delta_path = tmp_path / "delta_claims_smoke"

    initial_df = spark_session.createDataFrame(initial_rows, schema=schema)
    initial_df.write.format("delta").mode("overwrite").save(str(delta_path))

    # Perform ACID MERGE: update existing claim paid_amount + insert one new claim.
    updates_rows = [
        ("SYN-CLM-00000001", Decimal("1250.50"), Decimal("950.25")),
        ("SYN-CLM-00000003", Decimal("410.10"), Decimal("300.00")),
    ]
    updates_df = spark_session.createDataFrame(updates_rows, schema=schema)
    updates_df.createOrReplaceTempView("smoke_claim_updates")

    _ = spark_session.sql(
        f"""
        MERGE INTO delta.`{delta_path}` AS target
        USING smoke_claim_updates AS source
        ON target.claim_line_id = source.claim_line_id
        WHEN MATCHED THEN UPDATE SET
            target.billed_amount = source.billed_amount,
            target.paid_amount = source.paid_amount
        WHEN NOT MATCHED THEN INSERT (claim_line_id, billed_amount, paid_amount)
        VALUES (source.claim_line_id, source.billed_amount, source.paid_amount)
        """
    )

    result_df = spark_session.read.format("delta").load(str(delta_path))
    assert result_df.schema["billed_amount"].dataType == DecimalType(18, 2)
    assert result_df.schema["paid_amount"].dataType == DecimalType(18, 2)

    collected = {
        str(row["claim_line_id"]): (row["billed_amount"], row["paid_amount"])
        for row in result_df.collect()
    }
    assert len(collected) == 3

    expected_billed = Decimal("1250.50") + Decimal("840.00") + Decimal("410.10")
    expected_paid = Decimal("950.25") + Decimal("610.75") + Decimal("300.00")
    actual_billed = sum((pair[0] for pair in collected.values()), Decimal("0.00"))
    actual_paid = sum((pair[1] for pair in collected.values()), Decimal("0.00"))

    assert (actual_billed - expected_billed) == Decimal("0.00")
    assert (actual_paid - expected_paid) == Decimal("0.00")


@pytest.mark.live
def test_lakebase_postgres_readonly_probe() -> None:
    """Non-mutating read-only psycopg probe against 127.0.0.1:5434/lakehouse_apps."""
    creds = load_lakebase_credentials()
    if creds.password is None:
        pytest.skip(
            "LAKEBASE_POSTGRES_PASSWORD is not set in environment; skipping live Lakebase probe."
        )

    runtime_cfg = load_runtime_config()
    with (
        psycopg.connect(
            host=runtime_cfg.lakebase_host,
            port=runtime_cfg.lakebase_port,
            dbname=runtime_cfg.lakebase_db,
            user=creds.user,
            password=creds.password.get_secret_value(),
            autocommit=True,
            options="-c default_transaction_read_only=on",
            connect_timeout=5,
        ) as conn,
        conn.cursor() as cur,
    ):
        _ = cur.execute("SELECT current_database(), current_setting('server_version')")
        row = cur.fetchone()

    assert row is not None
    current_db, server_version = row
    assert current_db == "lakehouse_apps"
    assert isinstance(server_version, str) and len(server_version) > 0
