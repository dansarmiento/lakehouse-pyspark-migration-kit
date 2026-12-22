"""Shared pytest fixtures including OpenJDK 17 discovery and PySpark/Delta session teardown."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import os
from collections.abc import Generator
from pathlib import Path
from typing import cast

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

_CANDIDATE_JAVA_HOMES: tuple[Path, ...] = (
    Path("/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"),
    Path("/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"),
    Path("/usr/lib/jvm/java-17-openjdk-amd64"),
    Path("/usr/lib/jvm/java-17-openjdk-arm64"),
)


def detect_openjdk17_home() -> Path | None:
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


@pytest.fixture(scope="module")
def spark_session(
    tmp_path_factory: pytest.TempPathFactory,
) -> Generator[SparkSession, None, None]:
    """Provide a local PySpark 3.5 + Delta 3.2 session with guaranteed JVM teardown."""
    java_home = detect_openjdk17_home()
    if java_home is not None:
        os.environ["JAVA_HOME"] = str(java_home)

    warehouse_dir = tmp_path_factory.mktemp("delta_warehouse")
    derby_dir = tmp_path_factory.mktemp("derby_home")

    builder = (
        cast(SparkSession.Builder, SparkSession.builder)
        .master("local[2]")
        .appName("lakehouse-pyspark-migration-kit-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.warehouse.dir", str(warehouse_dir))
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={derby_dir}")
    )

    spark: SparkSession = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        yield spark
    finally:
        spark.stop()
