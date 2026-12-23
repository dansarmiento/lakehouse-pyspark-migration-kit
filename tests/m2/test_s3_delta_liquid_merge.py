"""Offline and live Spark/Delta tests for Scenario 3 (Delta Liquid Clustering vs static)."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest
from delta.tables import DeltaTable

import src.benchmarks.s3_delta_liquid_merge as s3_mod
from src.benchmarks.harness import (
    SparkBenchmarkRunner,
    create_benchmark_spark_session,
    discover_claim_month_partitions,
    ensure_benchmark_dataset,
)
from src.benchmarks.metrics_collector import materialize_and_hash
from src.benchmarks.plan_inspector import assert_sanitized_text_clean
from src.contracts.schemas import BenchmarkRunReceipt, BenchmarkScenarioSpec, BenchmarkVariant


def _write_commit_json(log_dir: Path, version: int, actions: list[dict[str, object]]) -> None:
    commit_path = log_dir / f"{version:020d}.json"
    lines = [json.dumps(action, separators=(",", ":")) for action in actions]
    _ = commit_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


# ---------------------------------------------------------------------------
# Offline tests (no JVM required)
# ---------------------------------------------------------------------------


def test_replay_delta_log_active_files_across_v12_checkpoint_and_url_encoding(
    tmp_path: Path,
) -> None:
    """Replays commits 0..12 past v10 checkpoint with add/remove and URL-encoded paths."""
    table_dir = tmp_path / "synthetic_delta_table"
    log_dir = table_dir / "_delta_log"
    log_dir.mkdir(parents=True)

    # Commit 0: metadata/protocol only (no files added yet).
    _write_commit_json(log_dir, 0, [{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}])

    # Commits 1..9: add initial partition files including URL-encoded characters.
    for version in range(1, 10):
        encoded_path = (
            f"close_month%3D2026-{version:02d}/clinic_id%3DSYN%20CLN-{version:03d}/"
            f"part-{version:03d}.parquet"
        )
        _write_commit_json(log_dir, version, [{"add": {"path": encoded_path, "size": 1024}}])

    # Commit 10: remove part-001 and add compacted replacement; also write decoy checkpoint/crc.
    _write_commit_json(
        log_dir,
        10,
        [
            {
                "remove": {
                    "path": "close_month%3D2026-01/clinic_id%3DSYN%20CLN-001/part-001.parquet",
                }
            },
            {"add": {"path": "part-compacted-v10.parquet", "size": 4096}},
        ],
    )
    _ = (log_dir / "00000000000000000010.checkpoint.parquet").write_bytes(b"PAR1dummy")
    _ = (log_dir / "_last_checkpoint").write_text('{"version":10,"size":9}', encoding="utf-8")
    _ = (log_dir / ".00000000000000000010.json.crc").write_bytes(b"crc")

    # Commits 11..12: remove part-002, add v11 and v12 files past the v10 checkpoint.
    _write_commit_json(
        log_dir,
        11,
        [
            {
                "remove": {
                    "path": "close_month=2026-02/clinic_id=SYN%20CLN-002/part-002.parquet",
                }
            },
            {"add": {"path": "part-v11.parquet", "size": 2048}},
        ],
    )
    _write_commit_json(
        log_dir,
        12,
        [
            {"add": {"path": "part-v12.parquet", "size": 2048}},
        ],
    )

    latest_version, active_files = s3_mod.replay_delta_log_active_files(table_dir)
    assert latest_version == 12

    expected_active = {
        *(
            f"close_month=2026-{v:02d}/clinic_id=SYN CLN-{v:03d}/part-{v:03d}.parquet"
            for v in range(3, 10)
        ),
        "part-compacted-v10.parquet",
        "part-v11.parquet",
        "part-v12.parquet",
    }
    assert active_files == expected_active

    with pytest.raises(FileNotFoundError, match="Delta log directory not found"):
        _ = s3_mod.replay_delta_log_active_files(tmp_path / "missing_table")

    empty_table = tmp_path / "empty_delta_table"
    (empty_table / "_delta_log").mkdir(parents=True)
    with pytest.raises(FileNotFoundError, match="No numeric JSON commit logs"):
        _ = s3_mod.replay_delta_log_active_files(empty_table)


def test_normalize_delta_relative_file_path_handles_uris_and_encoding(tmp_path: Path) -> None:
    """Normalizes file: URIs, URL-encoded segments, and symlinked temp roots cleanly."""
    table_dir = tmp_path / "claims_ledger"
    part_dir = table_dir / "close_month=2026-01" / "clinic_id=SYN CLN-001"
    part_dir.mkdir(parents=True)
    part_file = part_dir / "part-000.parquet"
    _ = part_file.write_bytes(b"")

    encoded_uri = (
        f"file:{table_dir.as_posix()}/"
        "close_month%3D2026-01/clinic_id%3DSYN%20CLN-001/part-000.parquet"
    )
    normalized = s3_mod.normalize_delta_relative_file_path(encoded_uri, table_dir)
    assert normalized == "close_month=2026-01/clinic_id=SYN CLN-001/part-000.parquet"

    resolved_uri = f"file://{part_file.resolve().as_posix()}"
    assert (
        s3_mod.normalize_delta_relative_file_path(resolved_uri, table_dir)
        == "close_month=2026-01/clinic_id=SYN CLN-001/part-000.parquet"
    )

    outside_file = tmp_path / "outside.parquet"
    with pytest.raises(ValueError, match="does not reside inside Delta table"):
        _ = s3_mod.normalize_delta_relative_file_path(
            f"file://{outside_file.as_posix()}", table_dir
        )


def test_s3_build_spark_conf_and_uc_auto_parity_metadata() -> None:
    """Calibrates liquid target file sizes per profile and exposes UC CLUSTER BY AUTO metadata."""
    static_mini = BenchmarkScenarioSpec(
        scenario_id="S3_DELTA_LIQUID_MERGE",
        variant="static_partition",
        data_profile="ci_mini",
    )
    liquid_mini = BenchmarkScenarioSpec(
        scenario_id="S3_DELTA_LIQUID_MERGE",
        variant="liquid_merge",
        data_profile="ci_mini",
    )
    liquid_1m = BenchmarkScenarioSpec(
        scenario_id="S3_DELTA_LIQUID_MERGE",
        variant="liquid_merge",
        data_profile="benchmark_1m",
    )

    static_conf = s3_mod.build_spark_conf(static_mini)
    liquid_mini_conf = s3_mod.build_spark_conf(liquid_mini)
    liquid_1m_conf = s3_mod.build_spark_conf(liquid_1m)

    assert static_conf["spark.databricks.delta.stats.collect"] == "true"
    assert "spark.databricks.delta.optimize.maxFileSize" not in static_conf

    mini_max_bytes = int(liquid_mini_conf["spark.databricks.delta.optimize.maxFileSize"])
    large_max_bytes = int(liquid_1m_conf["spark.databricks.delta.optimize.maxFileSize"])
    assert 131_072 <= mini_max_bytes <= 262_144
    assert 2_097_152 <= large_max_bytes <= 4_194_304
    assert mini_max_bytes < large_max_bytes

    assert s3_mod.LIQUID_CLUSTERING_COLUMNS == ("close_month", "payer_id", "clinic_id")
    assert s3_mod.STATIC_PARTITION_COLUMNS == ("close_month", "clinic_id")
    assert "CLUSTER BY AUTO" in s3_mod.UC_CLUSTER_BY_AUTO_PARITY_NOTE
    assert "3.3.3" in s3_mod.UC_CLUSTER_BY_AUTO_PARITY_NOTE

    with pytest.raises(ValueError, match="Unsupported variant"):
        _ = s3_mod.build_spark_conf(
            BenchmarkScenarioSpec(
                scenario_id="S3_DELTA_LIQUID_MERGE",
                variant="baseline",
                data_profile="ci_mini",
            )
        )

    with pytest.raises(ValueError, match="Expected scenario_id"):
        _ = s3_mod.build_spark_conf(
            BenchmarkScenarioSpec(
                scenario_id="S4_WINDOW_ANALYTICS",
                variant="liquid_merge",
                data_profile="ci_mini",
            )
        )


def test_s3_ast_guard_zero_zorder_zero_floats_and_layer_isolation() -> None:
    """S3 source uses zero ZORDER BY, zero floating-point types, and respects .importlinter."""
    source_path = Path(s3_mod.__file__)
    source_text = source_path.read_text(encoding="utf-8")
    tree = ast.parse(source_text)

    forbidden_imports = ("src.migrations", "src.app")
    forbidden_type_names = {"Float" + "Type", "Double" + "Type"}
    forbidden_attr_names = {"executeZOrderBy", "rand"}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith(forbidden_imports)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            assert not node.module.startswith(forbidden_imports)
        elif isinstance(node, ast.Name):
            assert node.id not in forbidden_type_names
        elif isinstance(node, ast.Attribute):
            assert node.attr not in forbidden_attr_names

    assert "ZORDER" not in source_text.upper()


# ---------------------------------------------------------------------------
# Live OpenJDK 17 Spark 3.5 + Delta 3.3.3 tests
# ---------------------------------------------------------------------------


@pytest.mark.live
def test_s3_live_static_partition_vs_liquid_merge_parity_and_skipping(tmp_path: Path) -> None:
    """Runs static_partition & liquid_merge via SparkBenchmarkRunner and verifies parity/skip."""
    data_dir = ensure_benchmark_dataset("ci_mini", tmp_path / "data")
    artifacts_dir = tmp_path / "artifacts"

    runner = SparkBenchmarkRunner(master="local[2]")
    receipts, plans = runner.run_all_scenarios(
        "ci_mini",
        data_dir,
        artifacts_dir=artifacts_dir,
        scenarios=("S3_DELTA_LIQUID_MERGE",),
    )

    assert len(receipts) == 2
    by_variant: dict[BenchmarkVariant, BenchmarkRunReceipt] = {
        receipt.variant: receipt for receipt in receipts
    }
    static_receipt = by_variant["static_partition"]
    liquid_receipt = by_variant["liquid_merge"]

    # Exact row count and deterministic SHA-256 parity.
    assert static_receipt.output_row_count > 0
    assert liquid_receipt.output_row_count == static_receipt.output_row_count
    assert liquid_receipt.output_checksum_sha256 == static_receipt.output_checksum_sha256

    for variant, receipt in by_variant.items():
        assert receipt.delta_files_scanned is not None and receipt.delta_files_scanned > 0
        assert receipt.delta_files_skipped is not None and receipt.delta_files_skipped > 0
        total_active = receipt.delta_files_scanned + receipt.delta_files_skipped
        assert total_active >= 4, f"{variant} had only {total_active} active files"
        assert receipt.delta_commit_version is not None and receipt.delta_commit_version >= 3

        plan = plans[("S3_DELTA_LIQUID_MERGE", variant)]
        assert_sanitized_text_clean(plan.sanitized_plan_text)
        # Job description isolation: captured plan must reflect the selective analytical scan,
        # never setup MERGE INTO or OPTIMIZE commands.
        assert "HashAggregate" in plan.physical_plan_operators
        assert "Filter" in plan.physical_plan_operators
        assert "MergeIntoCommand" not in plan.sanitized_plan_text
        assert "OptimizeTableCommand" not in plan.sanitized_plan_text


@pytest.mark.live
def test_s3_live_idempotent_replay_and_liquid_clustering_metadata(tmp_path: Path) -> None:
    """Verifies liquid_merge UC parity metadata, zero partitions, and exact replay idempotency."""
    data_dir = ensure_benchmark_dataset("ci_mini", tmp_path / "data")
    work_dir = tmp_path / "work"
    spec = BenchmarkScenarioSpec(
        scenario_id="S3_DELTA_LIQUID_MERGE",
        variant="liquid_merge",
        data_profile="ci_mini",
    )

    spark, _ = create_benchmark_spark_session(
        app_name="test-s3-liquid-idempotency",
        work_dir=work_dir,
        master="local[2]",
        extra_conf=s3_mod.build_spark_conf(spec),
    )
    try:
        output = s3_mod.execute_scenario(
            spark,
            spec,
            data_dir,
            work_dir,
            "test_s3_liquid_merge_ci_mini",
        )
        assert output.delta_metrics is not None
        assert output.delta_metrics.total_active_files is not None
        assert output.delta_metrics.total_active_files >= 4
        assert output.delta_metrics.delta_files_skipped is not None
        assert output.delta_metrics.delta_files_skipped > 0
        assert output.delta_metrics.delta_commit_version is not None
        assert output.delta_metrics.delta_commit_version >= 5
        assert output.delta_metrics.clustering_columns == ("close_month", "payer_id", "clinic_id")
        assert output.delta_metrics.uc_auto_parity_note == s3_mod.UC_CLUSTER_BY_AUTO_PARITY_NOTE

        assert output.metadata["row_count_before_replay"] == 50_000
        assert output.metadata["row_count_after_replay"] == 50_000
        assert output.metadata["replay_row_delta"] == 0
        assert output.metadata["partition_columns"] == []
        assert output.metadata["clustering_columns"] == ["close_month", "payer_id", "clinic_id"]
        assert output.metadata["uc_auto_parity_note"] == s3_mod.UC_CLUSTER_BY_AUTO_PARITY_NOTE

        # Execute an explicit extra 1-month replay on the compacted Liquid Clustered table and
        # verify zero row-count growth and bit-identical analytical checksum.
        table_path = work_dir / "delta_claims_liquid_merge"
        version_before, _ = s3_mod.replay_delta_log_active_files(table_path)
        final_month_dir = discover_claim_month_partitions(data_dir)[-1][1]
        replay_df = spark.read.parquet(str(final_month_dir))

        delta_table = DeltaTable.forPath(spark, str(table_path))
        (
            delta_table.alias("t")
            .merge(replay_df.alias("s"), s3_mod.MERGE_JOIN_CONDITION)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        version_after, _ = s3_mod.replay_delta_log_active_files(table_path)
        assert version_after == version_before + 1
        assert spark.read.format("delta").load(str(table_path)).count() == 50_000

        replayed_rows, replayed_sha = materialize_and_hash(
            s3_mod.build_selective_claims_query(spark, table_path),
            columns=s3_mod.OUTPUT_COLUMNS,
            key_columns=s3_mod.KEY_COLUMNS,
            money_columns=s3_mod.MONEY_COLUMNS,
        )
        assert replayed_rows == output.output_row_count
        assert replayed_sha == output.output_checksum_sha256
    finally:
        spark.stop()
