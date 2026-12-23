"""Offline and live OpenJDK 17 Spark tests for the M2 benchmark harness."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import ast
import json
import subprocess
import sys
import types
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, LongType, StringType, StructField, StructType

import src.benchmarks as benchmarks_pkg
import src.benchmarks.harness as harness_mod
from src.benchmarks import (
    MONEY_DECIMAL_TYPE,
    SCENARIO_BASELINES,
    SCENARIO_MODULES,
    SCENARIO_VARIANTS,
    DeltaMetricsSnapshot,
    ScenarioExecutionOutput,
    SparkBenchmarkRunner,
    StageMetricsSummary,
    assert_sanitized_text_clean,
    capture_app_status_store_snapshot,
    compute_canonical_ndjson_sha256,
    create_benchmark_spark_session,
    diff_stage_metrics,
    discover_claim_month_partitions,
    ensure_benchmark_dataset,
    execute_and_measure_dataframe,
    extract_execution_plan_from_event_log,
    materialize_and_hash,
    parse_event_log_stage_metrics,
    parse_execution_plan,
    read_claims_parquet,
    sanitize_explain_plan,
)
from src.contracts.protocols import BenchmarkRunnerProtocol
from src.contracts.schemas import (
    BenchmarkRunReceipt,
    BenchmarkScenarioSpec,
    RuntimeEnvironmentConfig,
)

# Synthetic leak fixtures assembled via concatenation to respect static leakage guards.
_SAMPLE_USER_PATH = "/" + "Users" + "/sample_analyst/work/claims.parquet"
_SAMPLE_HOME_PATH = "/" + "home" + "/ci_runner/work/claims.parquet"
_SAMPLE_FILE_USER_URI = "file://" + _SAMPLE_USER_PATH
_SAMPLE_VAR_FOLDERS_URI = "file:/var/folders/ab/cd1234/T/tmp_bench/table"
_SAMPLE_TMP_PATH = "/private/tmp/m2_work/delta_tbl"
_SAMPLE_SECRET_SK = "sk" + "-test123456789"
_SAMPLE_SECRET_AIZA = "AI" + "zaTestKey12345"
_SAMPLE_SECRET_DAPI = "da" + "pi9876543210ab"
_SAMPLE_DBX_URL = "https://demo-workspace." + "cloud." + "databricks.com/sql"


def _write_jsonl(path: Path, events: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(event, separators=(",", ":")) for event in events]
    _ = path.write_text("\n".join(lines) + "\n", encoding="utf-8")


# ---------------------------------------------------------------------------
# Offline tests (no JVM required)
# ---------------------------------------------------------------------------


def test_canonical_ndjson_sha256_determinism_nulls_last_and_decimal_normalization() -> None:
    """Canonical hasher enforces NULLS LAST, 2dp Decimal normalization, UTC timestamps, no float."""
    cols = ("k", "sub_k", "amount", "event_ts", "service_date")
    keys = ("k",)

    tz_plus2 = timezone(timedelta(hours=2))
    rows_a: list[dict[str, object]] = [
        {
            "k": None,
            "sub_k": "z",
            "amount": Decimal("-0.00"),
            "event_ts": datetime(2026, 2, 1, 12, 0, 0, tzinfo=UTC),
            "service_date": date(2026, 2, 1),
        },
        {
            "k": "A",
            "sub_k": None,
            "amount": Decimal("10"),
            "event_ts": datetime(2026, 1, 15, 10, 30, 0, tzinfo=tz_plus2),
            "service_date": date(2026, 1, 15),
        },
        {
            "k": "A",
            "sub_k": "a1",
            "amount": Decimal("10.5"),
            "event_ts": datetime(2026, 1, 15, 8, 30, 0),  # naive UTC
            "service_date": date(2026, 1, 15),
        },
    ]
    rows_b: list[dict[str, object]] = [
        {
            "k": "A",
            "sub_k": "a1",
            "amount": Decimal("10.50"),
            "event_ts": datetime(2026, 1, 15, 8, 30, 0, tzinfo=UTC),
            "service_date": date(2026, 1, 15),
        },
        {
            "k": None,
            "sub_k": "z",
            "amount": Decimal("0.00"),
            "event_ts": datetime(2026, 2, 1, 12, 0, 0),
            "service_date": date(2026, 2, 1),
        },
        {
            "k": "A",
            "sub_k": None,
            "amount": Decimal("10.00"),
            "event_ts": datetime(2026, 1, 15, 8, 30, 0, tzinfo=UTC),
            "service_date": date(2026, 1, 15),
        },
    ]

    digest_a = compute_canonical_ndjson_sha256(rows_a, cols, keys)
    digest_b = compute_canonical_ndjson_sha256(rows_b, cols, keys)
    assert digest_a == digest_b
    assert len(digest_a) == 64
    assert digest_a == digest_a.lower()

    # Explicit NULLS LAST check: swapping non-null and null rows changes digest if values swap.
    rows_null_first_payload = [
        {"k": None, "v": "first"},
        {"k": "A", "v": "second"},
    ]
    rows_null_last_payload = [
        {"k": "A", "v": "second"},
        {"k": None, "v": "first"},
    ]
    assert compute_canonical_ndjson_sha256(
        rows_null_first_payload, ("k", "v"), ("k",)
    ) == compute_canonical_ndjson_sha256(rows_null_last_payload, ("k", "v"), ("k",))


def test_canonical_ndjson_sha256_rejects_floats_and_invalid_inputs() -> None:
    """Float values raise TypeError; non-finite Decimals and unknown keys raise ValueError."""
    with pytest.raises(TypeError, match="Float values are forbidden"):
        _ = compute_canonical_ndjson_sha256(
            [{"k": "A", "amount": 12.34}],
            ("k", "amount"),
            ("k",),
        )

    with pytest.raises(ValueError, match="Non-finite Decimal"):
        _ = compute_canonical_ndjson_sha256(
            [{"k": "A", "amount": Decimal("NaN")}],
            ("k", "amount"),
            ("k",),
        )

    with pytest.raises(ValueError, match="key_columns"):
        _ = compute_canonical_ndjson_sha256(
            [{"k": "A"}],
            ("k",),
            ("missing_key",),
        )


class _FakeDType:
    def __init__(self, type_name: str, simple: str | None = None) -> None:
        self._type_name = type_name
        self._simple = simple or type_name

    def typeName(self) -> str:
        return self._type_name

    def simpleString(self) -> str:
        return self._simple


class _FakeField:
    def __init__(self, name: str, dtype: object) -> None:
        self.name = name
        self.dataType = dtype


class _FakeSchema:
    def __init__(self, fields: list[_FakeField]) -> None:
        self.fields = fields
        self._by_name = {field.name: field for field in fields}

    def __getitem__(self, name: str) -> _FakeField:
        return self._by_name[name]


class _FakeRow:
    def __init__(self, data: dict[str, object]) -> None:
        self._data = data

    def asDict(self, recursive: bool = False) -> dict[str, object]:
        _ = recursive
        return dict(self._data)


class _FakeDataFrame:
    def __init__(self, fields: list[_FakeField], rows: list[dict[str, object]]) -> None:
        self.columns = [field.name for field in fields]
        self.schema = _FakeSchema(fields)
        self._rows = rows
        self.collect_calls = 0

    def collect(self) -> list[_FakeRow]:
        self.collect_calls += 1
        return [_FakeRow(row) for row in self._rows]


def test_materialize_and_hash_enforces_schema_precision_and_single_action() -> None:
    """materialize_and_hash validates column order, rejects floats, enforces Decimal(18,2)."""
    valid_df = _FakeDataFrame(
        [
            _FakeField("k", StringType()),
            _FakeField("paid_amount", MONEY_DECIMAL_TYPE),
        ],
        [
            {"k": "SYN-PAY-001", "paid_amount": Decimal("250.00")},
            {"k": "SYN-PAY-002", "paid_amount": Decimal("100.50")},
        ],
    )
    count, digest = materialize_and_hash(
        cast(DataFrame, valid_df),
        columns=("k", "paid_amount"),
        key_columns=("k",),
        money_columns=("paid_amount",),
    )
    assert count == 2
    assert len(digest) == 64
    assert valid_df.collect_calls == 1

    # Wrong column order raises ValueError before calling collect().
    with pytest.raises(ValueError, match="column order mismatch"):
        _ = materialize_and_hash(
            cast(DataFrame, valid_df),
            columns=("paid_amount", "k"),
            key_columns=("k",),
            money_columns=("paid_amount",),
        )
    assert valid_df.collect_calls == 1

    # Any floating-point column raises TypeError.
    floating_df = _FakeDataFrame(
        [
            _FakeField("k", StringType()),
            _FakeField("bad_ratio", _FakeDType("dou" + "ble")),
        ],
        [],
    )
    with pytest.raises(TypeError, match="Floating-point column"):
        _ = materialize_and_hash(
            cast(DataFrame, floating_df),
            columns=("k", "bad_ratio"),
            key_columns=("k",),
        )
    assert floating_df.collect_calls == 0

    # Non-Decimal(18, 2) money column raises TypeError.
    wrong_scale_df = _FakeDataFrame(
        [
            _FakeField("k", StringType()),
            _FakeField("paid_amount", DecimalType(10, 2)),
        ],
        [],
    )
    with pytest.raises(TypeError, match="decimal\\(18,2\\)"):
        _ = materialize_and_hash(
            cast(DataFrame, wrong_scale_df),
            columns=("k", "paid_amount"),
            key_columns=("k",),
            money_columns=("paid_amount",),
        )
    assert wrong_scale_df.collect_calls == 0


def test_parse_event_log_stage_metrics_task_end_only_no_stage_completed_double_count(
    tmp_path: Path,
) -> None:
    """Only SparkListenerTaskEnd events for matched job stages are summed (never StageCompleted)."""
    event_log_dir = tmp_path / "events"
    events: list[dict[str, object]] = [
        {
            "Event": "SparkListenerJobStart",
            "Job ID": 0,
            "Stage IDs": [10, 11],
            "Properties": {
                "spark.job.description": "target_query",
                "spark.sql.execution.id": "1",
            },
        },
        {
            "Event": "SparkListenerJobStart",
            "Job ID": 1,
            "Stage IDs": [99],
            "Properties": {
                "spark.job.description": "unrelated_setup_job",
                "spark.sql.execution.id": "2",
            },
        },
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 10,
            "Task Metrics": {
                "Memory Bytes Spilled": 1024,
                "Disk Bytes Spilled": 512,
                "Shuffle Read Metrics": {
                    "Remote Bytes Read": 1000,
                    "Local Bytes Read": 250,
                },
                "Shuffle Write Metrics": {"Shuffle Bytes Written": 4000},
            },
        },
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 11,
            "Task Metrics": {
                "Memory Bytes Spilled": 2048,
                "Disk Bytes Spilled": 256,
                "Shuffle Read Metrics": {
                    "Remote Bytes Read": 3000,
                    "Local Bytes Read": 750,
                },
                "Shuffle Write Metrics": {"Shuffle Bytes Written": 1500},
            },
        },
        # Unrelated stage 99 must be excluded when filtering by query_job_description.
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 99,
            "Task Metrics": {
                "Memory Bytes Spilled": 99999,
                "Disk Bytes Spilled": 99999,
                "Shuffle Read Metrics": {
                    "Remote Bytes Read": 99999,
                    "Local Bytes Read": 99999,
                },
                "Shuffle Write Metrics": {"Shuffle Bytes Written": 99999},
            },
        },
        # StageCompleted carries stage-level totals and MUST NOT be double-counted.
        {
            "Event": "SparkListenerStageCompleted",
            "Stage Info": {
                "Stage ID": 10,
                "Task Metrics": {
                    "Memory Bytes Spilled": 1024,
                    "Disk Bytes Spilled": 512,
                    "Shuffle Read Metrics": {
                        "Remote Bytes Read": 1000,
                        "Local Bytes Read": 250,
                    },
                    "Shuffle Write Metrics": {"Shuffle Bytes Written": 4000},
                },
            },
        },
    ]
    _write_jsonl(event_log_dir / "local-0001", events)

    summary = parse_event_log_stage_metrics(
        event_log_dir,
        query_job_description="target_query",
    )
    assert summary.source == "event_log"
    assert summary.shuffle_read_bytes == 5000  # (1000 + 250) + (3000 + 750)
    assert summary.shuffle_write_bytes == 5500  # 4000 + 1500
    assert summary.disk_spill_bytes == 768  # 512 + 256
    assert summary.memory_spill_bytes == 3072  # 1024 + 2048
    assert summary.task_count == 2
    assert summary.stage_ids == (10, 11)

    unmatched = parse_event_log_stage_metrics(
        event_log_dir,
        query_job_description="does_not_exist",
    )
    assert unmatched.source == "empty"
    assert unmatched.task_count == 0
    assert unmatched.shuffle_read_bytes == 0

    all_stages = parse_event_log_stage_metrics(event_log_dir)
    assert all_stages.task_count == 3
    assert all_stages.stage_ids == (10, 11, 99)


def test_app_status_store_snapshot_and_delta_fallbacks() -> None:
    """AppStatusStore snapshot supports 1-arg and 5-arg Scala overloads and JVM error fallback."""

    class _MockStage:
        def __init__(
            self,
            sid: int,
            read: int,
            write: int,
            disk: int,
            mem: int,
            tasks: int,
        ) -> None:
            self._sid = sid
            self._read = read
            self._write = write
            self._disk = disk
            self._mem = mem
            self._tasks = tasks

        def stageId(self) -> int:
            return self._sid

        def shuffleReadBytes(self) -> int:
            return self._read

        def shuffleWriteBytes(self) -> int:
            return self._write

        def diskBytesSpilled(self) -> int:
            return self._disk

        def memoryBytesSpilled(self) -> int:
            return self._mem

        def numCompleteTasks(self) -> int:
            return self._tasks

    class _MockScalaSeq:
        def __init__(self, items: list[_MockStage]) -> None:
            self._items = items

        def size(self) -> int:
            return len(self._items)

        def apply(self, idx: int) -> _MockStage:
            return self._items[idx]

    class _MockStore5Arg:
        def __init__(self, items: list[_MockStage]) -> None:
            self._items = items

        def stageList(self, *args: object) -> _MockScalaSeq:
            if len(args) == 1:
                raise RuntimeError("Method stageList([null]) does not exist")
            return _MockScalaSeq(self._items)

    def _default_false(_self: object) -> bool:
        return False

    def _default_empty_doubles(_self: object) -> list[float]:
        return []

    def _default_none(_self: object) -> None:
        return None

    setattr(_MockStore5Arg, "stageList$default$2", _default_false)
    setattr(_MockStore5Arg, "stageList$default$3", _default_false)
    setattr(_MockStore5Arg, "stageList$default$4", _default_empty_doubles)
    setattr(_MockStore5Arg, "stageList$default$5", _default_none)

    def _wrap_spark(store: object) -> SparkSession:
        sc_obj = types.SimpleNamespace(statusStore=lambda: store)
        jsc_obj = types.SimpleNamespace(sc=lambda: sc_obj)
        spark_ctx = types.SimpleNamespace(_jsc=jsc_obj)
        return cast(SparkSession, types.SimpleNamespace(sparkContext=spark_ctx))

    before = capture_app_status_store_snapshot(
        _wrap_spark(_MockStore5Arg([_MockStage(0, 100, 200, 10, 20, 2)]))
    )
    after = capture_app_status_store_snapshot(
        _wrap_spark(
            _MockStore5Arg(
                [
                    _MockStage(0, 100, 200, 10, 20, 2),
                    _MockStage(1, 500, 900, 50, 80, 4),
                ]
            )
        )
    )
    delta = diff_stage_metrics(before, after)
    assert delta.source == "app_status_store"
    assert delta.shuffle_read_bytes == 500
    assert delta.shuffle_write_bytes == 900
    assert delta.disk_spill_bytes == 50
    assert delta.memory_spill_bytes == 80
    assert delta.task_count == 4
    assert delta.stage_ids == (1,)

    # Broken JVM falls back safely to zeros.
    broken_spark = cast(SparkSession, types.SimpleNamespace(sparkContext=types.SimpleNamespace()))
    fallback = capture_app_status_store_snapshot(broken_spark)
    assert fallback.source == "empty"
    assert fallback.shuffle_read_bytes == 0
    assert fallback.task_count == 0


def test_sanitizer_redacts_paths_and_fails_closed_on_secrets_and_databricks_urls() -> None:
    """Path markers are redacted to <REDACTED_PATH>; secrets and Databricks URLs raise."""
    custom_root = Path("/opt/custom_bench_root/workspace")
    raw_plan = (
        "== Physical Plan ==\n"
        f"(1) Scan parquet\n"
        f"Location: InMemoryFileIndex [{_SAMPLE_FILE_USER_URI}, {_SAMPLE_VAR_FOLDERS_URI}]\n"
        f"Extra1: {_SAMPLE_USER_PATH}\n"
        f"Extra2: {_SAMPLE_HOME_PATH}\n"
        f"Extra3: {_SAMPLE_TMP_PATH}\n"
        f"Extra4: file:{custom_root}/claims_monthly/part-000.parquet\n"
        f"Extra5: {custom_root}/fee_schedule.parquet\n"
    )
    sanitized = sanitize_explain_plan(raw_plan, extra_roots=(custom_root,))
    assert_sanitized_text_clean(sanitized)
    assert "<REDACTED_PATH>" in sanitized
    assert "file:" not in sanitized
    assert str(custom_root) not in sanitized

    # Fail-closed on unsanitized paths directly passed to assert_sanitized_text_clean.
    for leaked_path in (
        _SAMPLE_USER_PATH,
        _SAMPLE_HOME_PATH,
        _SAMPLE_FILE_USER_URI,
        _SAMPLE_VAR_FOLDERS_URI,
        _SAMPLE_TMP_PATH,
    ):
        with pytest.raises(ValueError, match="Fail-closed"):
            assert_sanitized_text_clean(f"Location: {leaked_path}")

    # Secrets and concrete Databricks cloud URLs must NEVER be silently scrubbed.
    for forbidden_leak in (
        _SAMPLE_SECRET_SK,
        _SAMPLE_SECRET_AIZA,
        _SAMPLE_SECRET_DAPI,
        _SAMPLE_DBX_URL,
    ):
        with pytest.raises(ValueError, match="Fail-closed"):
            _ = sanitize_explain_plan(f"Property: {forbidden_leak}")
        with pytest.raises(ValueError, match="Fail-closed"):
            assert_sanitized_text_clean(f"Property: {forbidden_leak}")


def test_parse_execution_plan_isolates_final_plan_from_discarded_initial_plan() -> None:
    """AQE Final Plan isolation ignores discarded Initial Plan operators, exchanges, and blocks."""
    aqe_broadcast_conversion_plan = f"""== Physical Plan ==
AdaptiveSparkPlan (20)
+- == Final Plan ==
   * Project (10)
   +- * BroadcastHashJoin Inner BuildRight (9)
      :- * Filter (3)
      :  +- * ColumnarToRow (2)
      :     +- Scan parquet  (1)
      +- BroadcastQueryStage (8), Statistics(sizeInBytes=64.0 KiB, rowCount=500)
         +- BroadcastExchange (7)
            +- * Filter (6)
               +- * ColumnarToRow (5)
                  +- Scan parquet  (4)
+- == Initial Plan ==
   Project (19)
   +- SortMergeJoin(skew=true) Inner (18)
      :- Sort (14)
      :  +- Exchange (13)
      :     +- Filter (12)
      :        +- Scan parquet  (1)
      +- Sort (17)
         +- Exchange (16)
            +- Filter (15)
               +- Scan parquet  (4)

(1) Scan parquet
Location: InMemoryFileIndex [{_SAMPLE_VAR_FOLDERS_URI}/claims.parquet]

(4) Scan parquet
Location: InMemoryFileIndex [{_SAMPLE_FILE_USER_URI}]

(7) BroadcastExchange
Arguments: HashedRelationBroadcastMode(List(input[0, string, false]),false)

(18) SortMergeJoin
Arguments: isSkew=true

(20) AdaptiveSparkPlan
Output [2]: [payer_provider_key#1, total_paid#2]
Arguments: isFinalPlan=true
"""
    parsed = parse_execution_plan(
        aqe_broadcast_conversion_plan,
        source="aqe_update",
        execution_id=42,
    )
    assert parsed.is_final_plan is True
    assert parsed.exchange_count == 0
    assert parsed.broadcast_exchange_count == 1
    assert parsed.has_skew_split_marker is False
    assert "BroadcastHashJoin" in parsed.physical_plan_operators
    assert "BroadcastExchange" in parsed.physical_plan_operators
    assert "BroadcastQueryStage" in parsed.physical_plan_operators
    assert "Scan parquet" in parsed.physical_plan_operators
    assert "SortMergeJoin" not in parsed.physical_plan_operators
    assert "Exchange" not in parsed.physical_plan_operators
    assert_sanitized_text_clean(parsed.sanitized_plan_text)


def test_parse_execution_plan_detects_skew_split_markers_in_final_plan() -> None:
    """Detects both Spark 3.5 SortMergeJoin(skew=true)/AQEShuffleRead skewed and isSkew=true."""
    spark35_skew_plan = """== Physical Plan ==
AdaptiveSparkPlan (15)
+- == Final Plan ==
   * HashAggregate (11)
   +- * SortMergeJoin(skew=true) Inner (10)
      :- * Sort (5)
      :  +- AQEShuffleRead (4)
      :     +- ShuffleQueryStage (3)
      :        +- Exchange (2)
      :           +- Scan parquet  (1)
      +- * Sort (9)
         +- AQEShuffleRead (8)
            +- ShuffleQueryStage (7)
               +- Exchange (6)
                  +- Scan parquet  (1)
+- == Initial Plan ==
   HashAggregate (14)
   +- SortMergeJoin Inner (13)
      +- Exchange (12)

(4) AQEShuffleRead
Arguments: coalesced and skewed

(10) SortMergeJoin(skew=true)
Join type: Inner

(15) AdaptiveSparkPlan
Arguments: isFinalPlan=true
"""
    parsed = parse_execution_plan(spark35_skew_plan, source="aqe_update", execution_id=7)
    assert parsed.is_final_plan is True
    assert parsed.has_skew_split_marker is True
    assert parsed.exchange_count == 2
    assert parsed.broadcast_exchange_count == 0
    assert "SortMergeJoin" in parsed.physical_plan_operators
    assert "SortMergeJoin(skew=true)" not in parsed.physical_plan_operators
    assert "AQEShuffleRead" in parsed.physical_plan_operators

    # Also verify detection when ONLY isSkew=true appears in a Final Plan detail block.
    detail_is_skew_plan = """== Physical Plan ==
AdaptiveSparkPlan (5)
+- == Final Plan ==
   * SortMergeJoin Inner (4)
      +- ShuffleQueryStage (3)
         +- Exchange (2)
            +- Scan parquet  (1)
+- == Initial Plan ==
   SortMergeJoin Inner (4)

(4) SortMergeJoin
Arguments: isSkew=true

(5) AdaptiveSparkPlan
Arguments: isFinalPlan=true
"""
    parsed_is_skew = parse_execution_plan(detail_is_skew_plan)
    assert parsed_is_skew.has_skew_split_marker is True
    assert parsed_is_skew.exchange_count == 1


def test_extract_execution_plan_from_event_log_prefers_latest_aqe_update(tmp_path: Path) -> None:
    """Prefers latest SparkListenerSQLAdaptiveExecutionUpdate over SQLExecutionStart/fallback."""
    event_log_dir = tmp_path / "events"
    initial_plan = """== Physical Plan ==
AdaptiveSparkPlan (5)
+- SortMergeJoin Inner (4)
   +- Exchange (3)

(5) AdaptiveSparkPlan
Arguments: isFinalPlan=false
"""
    intermediate_aqe = """== Physical Plan ==
AdaptiveSparkPlan (8)
+- == Final Plan ==
   * SortMergeJoin Inner (4)
      +- ShuffleQueryStage (3)
         +- Exchange (2)
+- == Initial Plan ==
   SortMergeJoin Inner (7)

(8) AdaptiveSparkPlan
Arguments: isFinalPlan=false
"""
    final_aqe = f"""== Physical Plan ==
AdaptiveSparkPlan (12)
+- == Final Plan ==
   * BroadcastHashJoin Inner BuildRight (9)
      +- BroadcastQueryStage (8)
         +- BroadcastExchange (7)
            +- Scan parquet  (1)
+- == Initial Plan ==
   SortMergeJoin Inner (11)
      +- Exchange (10)

(1) Scan parquet
Location: InMemoryFileIndex [{_SAMPLE_FILE_USER_URI}]

(12) AdaptiveSparkPlan
Arguments: isFinalPlan=true
"""
    events: list[dict[str, object]] = [
        {
            "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart",
            "executionId": 3,
            "physicalPlanDescription": initial_plan,
        },
        {
            "Event": "SparkListenerJobStart",
            "Job ID": 0,
            "Stage IDs": [0],
            "Properties": {
                "spark.job.description": "s2_broadcast_job",
                "spark.sql.execution.id": "3",
            },
        },
        {
            "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate",
            "executionId": 3,
            "physicalPlanDescription": intermediate_aqe,
        },
        {
            "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate",
            "executionId": 3,
            "physicalPlanDescription": final_aqe,
        },
        # Unrelated executionId 4 should not hijack s2_broadcast_job.
        {
            "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart",
            "executionId": 4,
            "physicalPlanDescription": initial_plan,
        },
    ]
    _write_jsonl(event_log_dir / "local-0001", events)

    extracted = extract_execution_plan_from_event_log(
        event_log_dir,
        query_job_description="s2_broadcast_job",
        fallback_plan_text=initial_plan,
    )
    assert extracted.source == "aqe_update"
    assert extracted.execution_id == 3
    assert extracted.is_final_plan is True
    assert extracted.exchange_count == 0
    assert extracted.broadcast_exchange_count == 1
    assert "BroadcastHashJoin" in extracted.physical_plan_operators
    assert "SortMergeJoin" not in extracted.physical_plan_operators
    assert_sanitized_text_clean(extracted.sanitized_plan_text)

    # Fallback when job description has no matching SQL execution event.
    fallback = extract_execution_plan_from_event_log(
        event_log_dir,
        query_job_description="unmatched_job",
        fallback_plan_text=initial_plan,
    )
    assert fallback.source == "dataframe_explain"
    assert fallback.execution_id is None
    assert fallback.is_final_plan is False
    assert fallback.exchange_count == 1


def test_benchmark_package_protocol_and_no_eager_scenario_imports() -> None:
    """SparkBenchmarkRunner satisfies BenchmarkRunnerProtocol and imports s1..s4 lazily."""
    runner = SparkBenchmarkRunner(runtime_config=RuntimeEnvironmentConfig())
    assert isinstance(runner, BenchmarkRunnerProtocol)
    assert len(SCENARIO_VARIANTS) == 4
    assert sum(len(v) for v in SCENARIO_VARIANTS.values()) == 9
    assert set(SCENARIO_BASELINES.keys()) == set(SCENARIO_VARIANTS.keys())
    assert set(SCENARIO_MODULES.keys()) == set(SCENARIO_VARIANTS.keys())
    assert hasattr(benchmarks_pkg, "SparkBenchmarkRunner")

    # AST check: neither __init__.py nor harness.py statically imports s1..s4 modules.
    scenario_module_names = set(SCENARIO_MODULES.values())
    scenario_leaf_names = {mod.rsplit(".", maxsplit=1)[-1] for mod in scenario_module_names}
    benchmarks_dir = Path(benchmarks_pkg.__file__ or "").resolve().parent
    for source_name in ("__init__.py", "harness.py"):
        tree = ast.parse((benchmarks_dir / source_name).read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name not in scenario_module_names
            elif isinstance(node, ast.ImportFrom):
                module_name = node.module or ""
                assert module_name not in scenario_module_names
                if module_name in {"src.benchmarks", "benchmarks", ""}:
                    for alias in node.names:
                        assert alias.name not in scenario_leaf_names

    # Runtime check in a clean subprocess isolated from pytest's collection of test_s1..test_s4.
    probe_code = (
        "import json, sys; "
        "import src.benchmarks as pkg; "
        "from src.benchmarks import SCENARIO_MODULES, SparkBenchmarkRunner; "
        "loaded = [m for m in SCENARIO_MODULES.values() if m in sys.modules]; "
        "print(json.dumps(loaded))"
    )
    proc = subprocess.run(
        [sys.executable, "-c", probe_code],
        check=True,
        capture_output=True,
        text=True,
    )
    loaded_scenarios: object = json.loads(proc.stdout.strip())
    assert loaded_scenarios == []


def test_runner_lazy_dispatcher_teardown_parity_and_artifacts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify lazy dispatch, guaranteed spark.stop(), AppStatusStore fallback, and artifacts."""
    stop_calls: list[str] = []
    valid_sha = "a" * 64

    class _StubSpark:
        def __init__(self, app_name: str) -> None:
            self.app_name = app_name

        def stop(self) -> None:
            stop_calls.append(self.app_name)

    def _fake_create_session(
        app_name: str,
        *,
        work_dir: Path,
        runtime_config: RuntimeEnvironmentConfig | None = None,
        master: str = "local[4]",
        extra_conf: Mapping[str, str] | None = None,
    ) -> tuple[SparkSession, Path]:
        _ = (runtime_config, master, extra_conf)
        ev_dir = work_dir / "event_logs"
        ev_dir.mkdir(parents=True, exist_ok=True)
        return cast(SparkSession, _StubSpark(app_name)), ev_dir

    monkeypatch.setattr(harness_mod, "create_benchmark_spark_session", _fake_create_session)

    # Register a temporary mock S2 module in sys.modules.
    mock_module = types.ModuleType("src.benchmarks.s2_dimension_broadcast")

    def _build_conf(spec: BenchmarkScenarioSpec) -> dict[str, str]:
        threshold = "-1" if spec.variant == "baseline" else "10"
        return {"spark.sql.autoBroadcastJoinThreshold": threshold}

    def _execute(
        spark: SparkSession,
        spec: BenchmarkScenarioSpec,
        data_dir: Path,
        work_dir: Path,
        query_job_description: str,
    ) -> ScenarioExecutionOutput:
        _ = (spark, data_dir)
        ev_dir = work_dir / "event_logs"
        if spec.variant == "baseline":
            # Write event log with TaskEnd + AQE plan.
            _write_jsonl(
                ev_dir / "local-001",
                [
                    {
                        "Event": "SparkListenerJobStart",
                        "Job ID": 0,
                        "Stage IDs": [0],
                        "Properties": {
                            "spark.job.description": query_job_description,
                            "spark.sql.execution.id": "0",
                        },
                    },
                    {
                        "Event": "SparkListenerTaskEnd",
                        "Stage ID": 0,
                        "Task Metrics": {
                            "Memory Bytes Spilled": 0,
                            "Disk Bytes Spilled": 64,
                            "Shuffle Read Metrics": {
                                "Remote Bytes Read": 1000,
                                "Local Bytes Read": 200,
                            },
                            "Shuffle Write Metrics": {"Shuffle Bytes Written": 1200},
                        },
                    },
                    {
                        "Event": "SparkListenerSQLAdaptiveExecutionUpdate",
                        "executionId": 0,
                        "physicalPlanDescription": (
                            "== Physical Plan ==\n"
                            "AdaptiveSparkPlan (3)\n"
                            "+- == Final Plan ==\n"
                            "   * SortMergeJoin Inner (2)\n"
                            "      +- Exchange (1)\n"
                            "+- == Initial Plan ==\n"
                            "   SortMergeJoin Inner (2)\n\n"
                            f"(1) Exchange\nLocation: {_SAMPLE_FILE_USER_URI}\n\n"
                            "(3) AdaptiveSparkPlan\nArguments: isFinalPlan=true\n"
                        ),
                    },
                ],
            )
            return ScenarioExecutionOutput(
                output_row_count=42,
                output_checksum_sha256=valid_sha,
                wall_clock_seconds=2.0,
                query_job_description=query_job_description,
            )

        # Broadcast variant: leave event log empty to exercise AppStatusStore + fallback explain.
        return ScenarioExecutionOutput(
            output_row_count=42,
            output_checksum_sha256=valid_sha,
            wall_clock_seconds=0.5,
            query_job_description=query_job_description,
            fallback_explain_formatted=(
                "== Physical Plan ==\n"
                "* BroadcastHashJoin Inner BuildRight (2)\n"
                "+- BroadcastExchange (1)\n"
            ),
            app_status_delta=StageMetricsSummary(
                shuffle_read_bytes=120,
                shuffle_write_bytes=0,
                disk_spill_bytes=0,
                memory_spill_bytes=0,
                task_count=2,
                stage_ids=(0,),
                source="app_status_store",
            ),
            delta_metrics=DeltaMetricsSnapshot(
                delta_files_scanned=2,
                delta_files_skipped=6,
                delta_commit_version=3,
            ),
        )

    mock_module.__dict__["build_spark_conf"] = _build_conf
    mock_module.__dict__["execute_scenario"] = _execute
    monkeypatch.setitem(sys.modules, "src.benchmarks.s2_dimension_broadcast", mock_module)

    runner = SparkBenchmarkRunner(runtime_config=RuntimeEnvironmentConfig())

    # Invalid variant for scenario raises ValueError immediately.
    with pytest.raises(ValueError, match="Invalid variant"):
        _ = runner.run_scenario(
            BenchmarkScenarioSpec(
                scenario_id="S2_DIMENSION_BROADCAST",
                variant="liquid_merge",
                data_profile="ci_mini",
            ),
            tmp_path,
        )

    artifacts_dir = tmp_path / "artifacts"
    receipts, plans = runner.run_all_scenarios(
        "ci_mini",
        tmp_path,
        artifacts_dir=artifacts_dir,
        scenarios=("S2_DIMENSION_BROADCAST",),
    )
    assert len(receipts) == 2
    assert len(stop_calls) == 2

    baseline_receipt, broadcast_receipt = receipts
    assert baseline_receipt.variant == "baseline"
    assert baseline_receipt.shuffle_read_bytes == 1200
    assert baseline_receipt.shuffle_write_bytes == 1200
    assert baseline_receipt.disk_spill_bytes == 64
    assert baseline_receipt.speedup_vs_baseline == 1.0

    # Broadcast variant used AppStatusStore fallback + Delta metrics + speedup = 2.0 / 0.5 = 4.0.
    assert broadcast_receipt.variant == "broadcast"
    assert broadcast_receipt.shuffle_read_bytes == 120
    assert broadcast_receipt.delta_files_scanned == 2
    assert broadcast_receipt.delta_files_skipped == 6
    assert broadcast_receipt.delta_commit_version == 3
    assert broadcast_receipt.speedup_vs_baseline == 4.0
    assert plans[("S2_DIMENSION_BROADCAST", "broadcast")].broadcast_exchange_count == 1

    # Artifacts written and clean.
    receipts_json_path = artifacts_dir / "ci_mini_receipts.json"
    baseline_plan_path = artifacts_dir / "plans" / "s2_dimension_broadcast_baseline.explain.txt"
    broadcast_plan_path = artifacts_dir / "plans" / "s2_dimension_broadcast_broadcast.explain.txt"
    assert receipts_json_path.is_file()
    assert baseline_plan_path.is_file()
    assert broadcast_plan_path.is_file()
    assert_sanitized_text_clean(receipts_json_path.read_text(encoding="utf-8"))
    assert_sanitized_text_clean(baseline_plan_path.read_text(encoding="utf-8"))
    assert_sanitized_text_clean(broadcast_plan_path.read_text(encoding="utf-8"))

    # Verify checksum mismatch raises ValueError.
    def _execute_mismatch(
        spark: SparkSession,
        spec: BenchmarkScenarioSpec,
        data_dir: Path,
        work_dir: Path,
        query_job_description: str,
    ) -> ScenarioExecutionOutput:
        _ = (spark, data_dir, work_dir)
        return ScenarioExecutionOutput(
            output_row_count=42,
            output_checksum_sha256=("a" * 64) if spec.variant == "baseline" else ("b" * 64),
            wall_clock_seconds=1.0,
            query_job_description=query_job_description,
        )

    mock_module.__dict__["execute_scenario"] = _execute_mismatch
    with pytest.raises(ValueError, match="SHA-256 parity mismatch"):
        _ = runner.run_all_scenarios(
            "ci_mini",
            tmp_path,
            scenarios=("S2_DIMENSION_BROADCAST",),
        )

    # Verify spark.stop() is ALWAYS invoked even if execute_scenario raises.
    stop_count_before = len(stop_calls)

    def _execute_boom(
        spark: SparkSession,
        spec: BenchmarkScenarioSpec,
        data_dir: Path,
        work_dir: Path,
        query_job_description: str,
    ) -> ScenarioExecutionOutput:
        _ = (spark, spec, data_dir, work_dir, query_job_description)
        raise RuntimeError("simulated query failure")

    mock_module.__dict__["execute_scenario"] = _execute_boom
    with pytest.raises(RuntimeError, match="simulated query failure"):
        _ = runner.run_scenario(
            BenchmarkScenarioSpec(
                scenario_id="S2_DIMENSION_BROADCAST",
                variant="baseline",
                data_profile="ci_mini",
            ),
            tmp_path,
        )
    assert len(stop_calls) == stop_count_before + 1


def test_ensure_benchmark_dataset_handles_absolute_path_and_is_idempotent(tmp_path: Path) -> None:
    """ensure_benchmark_dataset generates into absolute tmp_path without relative-path error."""
    target_dir = tmp_path / "ci_mini_dataset"
    resolved_dir = ensure_benchmark_dataset("ci_mini", target_dir)
    assert resolved_dir == target_dir

    partitions = discover_claim_month_partitions(target_dir)
    assert len(partitions) == 3
    assert (target_dir / "encounters.parquet").is_file()
    assert (target_dir / "fee_schedule.parquet").is_file()
    assert (target_dir / "concept.parquet").is_file()
    assert (target_dir / "concept_ancestor.parquet").is_file()

    # Second call should skip regeneration cleanly (mtime unchanged).
    mtime_before = (target_dir / "fee_schedule.parquet").stat().st_mtime_ns
    _ = ensure_benchmark_dataset("ci_mini", target_dir)
    mtime_after = (target_dir / "fee_schedule.parquet").stat().st_mtime_ns
    assert mtime_after == mtime_before


def test_harness_cli_main_prints_summary_table(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """CLI entrypoint invokes ensure_benchmark_dataset, run_all_scenarios, and prints summary."""
    fake_receipts = [
        BenchmarkRunReceipt(
            scenario_id="S2_DIMENSION_BROADCAST",
            variant="baseline",
            data_profile="ci_mini",
            wall_clock_seconds=2.0,
            shuffle_read_bytes=1024,
            shuffle_write_bytes=2048,
            disk_spill_bytes=0,
            output_row_count=100,
            output_checksum_sha256="a" * 64,
            physical_plan_operators=("AdaptiveSparkPlan", "SortMergeJoin"),
            speedup_vs_baseline=1.0,
        ),
        BenchmarkRunReceipt(
            scenario_id="S2_DIMENSION_BROADCAST",
            variant="broadcast",
            data_profile="ci_mini",
            wall_clock_seconds=0.5,
            shuffle_read_bytes=0,
            shuffle_write_bytes=0,
            disk_spill_bytes=0,
            output_row_count=100,
            output_checksum_sha256="a" * 64,
            physical_plan_operators=("AdaptiveSparkPlan", "BroadcastHashJoin"),
            speedup_vs_baseline=4.0,
        ),
    ]

    def _fake_ensure(profile: str, data_dir: Path, *, seed: int = 202701) -> Path:
        _ = (profile, seed)
        return data_dir

    def _fake_run_all(
        self: SparkBenchmarkRunner,
        data_profile: str,
        data_dir: Path,
        *,
        artifacts_dir: Path | None = None,
        scenarios: object = None,
    ) -> tuple[list[BenchmarkRunReceipt], dict[object, object]]:
        _ = (self, data_profile, data_dir, artifacts_dir, scenarios)
        return fake_receipts, {}

    monkeypatch.setattr(harness_mod, "ensure_benchmark_dataset", _fake_ensure)
    monkeypatch.setattr(SparkBenchmarkRunner, "run_all_scenarios", _fake_run_all)

    exit_code = harness_mod.main(
        [
            "--profile",
            "ci_mini",
            "--data-dir",
            str(tmp_path / "data"),
            "--scenarios",
            "S2_DIMENSION_BROADCAST",
            "--master",
            "local[2]",
        ]
    )
    assert exit_code == 0
    stdout = capsys.readouterr().out
    assert "S2_DIMENSION_BROADCAST" in stdout
    assert "4.0000x" in stdout
    assert "aaaaaaaaaaaa" in stdout


# ---------------------------------------------------------------------------
# Live OpenJDK 17 PySpark/Delta end-to-end tests
# ---------------------------------------------------------------------------


@pytest.mark.live
def test_live_spark_event_log_aqe_skew_and_teardown(tmp_path: Path) -> None:
    """Live Spark 3.5.10 AQE skew split, event-log metrics, Decimal hashing, and teardown."""
    work_dir = tmp_path / "live_skew_work"
    runtime_cfg = RuntimeEnvironmentConfig(spark_driver_memory="2g", spark_shuffle_partitions=8)

    spark, event_log_dir = create_benchmark_spark_session(
        app_name="m2-live-skew-test",
        work_dir=work_dir,
        runtime_config=runtime_cfg,
        master="local[2]",
        extra_conf={
            # Attempt to override ANSI/UTC to verify create_benchmark_spark_session re-asserts them.
            "spark.sql.ansi.enabled": "false",
            "spark.sql.session.timeZone": "America/New_York",
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.forceOptimizeSkewedJoin": "true",
            "spark.sql.adaptive.advisoryPartitionSizeInBytes": "4096",
            "spark.sql.adaptive.coalescePartitions.minPartitionSize": "1",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
            "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "4096",
            "spark.sql.autoBroadcastJoinThreshold": "-1",
        },
    )
    job_desc = "live_skew_aqe_probe"
    try:
        assert spark.conf.get("spark.sql.ansi.enabled") == "true"
        assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
        assert spark.conf.get("spark.ui.enabled") == "false"
        assert spark.conf.get("spark.eventLog.enabled") == "true"
        assert spark.conf.get("spark.eventLog.compress") == "false"

        # Verify materialize_and_hash rejects real Spark floating-point columns.
        bad_float_df = spark.createDataFrame([(1, 1.5)], ["id", "ratio"])
        with pytest.raises(TypeError, match="Floating-point column"):
            _ = materialize_and_hash(bad_float_df, columns=("id", "ratio"), key_columns=("id",))

        fact_df = (
            spark.range(0, 20_000, numPartitions=8)
            .withColumn(
                "payer_provider_key",
                F.when(F.col("id") < 18_000, F.lit("SYN-PAY-001|SYN-PRV-001")).otherwise(
                    F.concat(F.lit("SYN-PAY-002|SYN-PRV-"), (F.col("id") % 50).cast("string"))
                ),
            )
            .withColumn(
                "payload_pad",
                F.concat(F.col("id").cast("string"), F.repeat(F.lit("x"), 200)),
            )
            .withColumn(
                "paid_amount",
                (F.lit(100) + (F.col("id") % 25)).cast(MONEY_DECIMAL_TYPE),
            )
        )
        dim_rows = [("SYN-PAY-001|SYN-PRV-001", Decimal("150.00"))] + [
            (f"SYN-PAY-002|SYN-PRV-{idx}", Decimal("120.00")) for idx in range(50)
        ]
        dim_schema = StructType(
            [
                StructField("payer_provider_key", StringType(), nullable=False),
                StructField("contracted_rate_amount", MONEY_DECIMAL_TYPE, nullable=False),
            ]
        )
        dim_df = spark.createDataFrame(dim_rows, schema=dim_schema).repartition(4)

        joined_df = (
            fact_df.join(dim_df, on="payer_provider_key", how="inner")
            .agg(
                F.count("payload_pad").cast(LongType()).alias("matched_rows"),
                F.sum("paid_amount").cast(MONEY_DECIMAL_TYPE).alias("total_paid_amount"),
            )
            .select("matched_rows", "total_paid_amount")
        )

        exec_output = execute_and_measure_dataframe(
            spark,
            joined_df,
            columns=("matched_rows", "total_paid_amount"),
            key_columns=("matched_rows",),
            money_columns=("total_paid_amount",),
            query_job_description=job_desc,
        )
    finally:
        spark.stop()

    assert SparkSession.getActiveSession() is None
    assert exec_output.output_row_count == 1
    assert len(exec_output.output_checksum_sha256) == 64
    assert exec_output.wall_clock_seconds >= 0.0
    assert exec_output.app_status_delta is not None
    assert exec_output.app_status_delta.source == "app_status_store"
    assert exec_output.app_status_delta.shuffle_write_bytes > 0

    stage_metrics = parse_event_log_stage_metrics(event_log_dir, query_job_description=job_desc)
    assert stage_metrics.source == "event_log"
    assert stage_metrics.task_count > 0
    assert stage_metrics.shuffle_read_bytes > 0
    assert stage_metrics.shuffle_write_bytes > 0

    extracted_plan = extract_execution_plan_from_event_log(
        event_log_dir,
        query_job_description=job_desc,
        fallback_plan_text=exec_output.fallback_explain_formatted,
        extra_roots=(work_dir,),
    )
    assert extracted_plan.source == "aqe_update"
    assert extracted_plan.is_final_plan is True
    assert extracted_plan.has_skew_split_marker is True
    assert "SortMergeJoin" in extracted_plan.physical_plan_operators
    assert "AQEShuffleRead" in extracted_plan.physical_plan_operators
    assert extracted_plan.exchange_count >= 2
    assert extracted_plan.broadcast_exchange_count == 0
    assert_sanitized_text_clean(extracted_plan.sanitized_plan_text)


@pytest.mark.live
def test_live_spark_runner_e2e_broadcast_join_and_parquet_reader(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Live SparkBenchmarkRunner executes a broadcast join on generated ci_mini Parquet cleanly."""
    data_dir = ensure_benchmark_dataset("ci_mini", tmp_path / "ci_mini_live")

    mock_module = types.ModuleType("src.benchmarks.s2_dimension_broadcast")

    def _build_conf(spec: BenchmarkScenarioSpec) -> dict[str, str]:
        _ = spec
        return {
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.shuffle.partitions": "4",
        }

    def _execute(
        spark: SparkSession,
        spec: BenchmarkScenarioSpec,
        dataset_dir: Path,
        work_dir: Path,
        query_job_description: str,
    ) -> ScenarioExecutionOutput:
        _ = (spec, work_dir)
        claims_df = read_claims_parquet(spark, dataset_dir)
        fee_df = spark.read.parquet(str(dataset_dir / "fee_schedule.parquet")).select(
            "payer_provider_key",
            "contracted_rate_amount",
        )
        agg_df = (
            claims_df.join(F.broadcast(fee_df), on="payer_provider_key", how="inner")
            .groupBy("payer_id")
            .agg(
                F.count("*").alias("claim_count"),
                F.sum("paid_amount").cast(MONEY_DECIMAL_TYPE).alias("total_paid_amount"),
            )
            .select("payer_id", "claim_count", "total_paid_amount")
        )
        return execute_and_measure_dataframe(
            spark,
            agg_df,
            columns=("payer_id", "claim_count", "total_paid_amount"),
            key_columns=("payer_id",),
            money_columns=("total_paid_amount",),
            query_job_description=query_job_description,
        )

    mock_module.__dict__["build_spark_conf"] = _build_conf
    mock_module.__dict__["execute_scenario"] = _execute
    monkeypatch.setitem(sys.modules, "src.benchmarks.s2_dimension_broadcast", mock_module)

    runner = SparkBenchmarkRunner(
        runtime_config=RuntimeEnvironmentConfig(
            spark_driver_memory="2g",
            spark_shuffle_partitions=4,
        ),
        master="local[2]",
    )
    spec = BenchmarkScenarioSpec(
        scenario_id="S2_DIMENSION_BROADCAST",
        variant="broadcast",
        data_profile="ci_mini",
    )
    receipt, plan = runner.run_scenario_with_plan(spec, data_dir)

    assert SparkSession.getActiveSession() is None
    assert isinstance(receipt, BenchmarkRunReceipt)
    assert receipt.output_row_count > 0
    assert len(receipt.output_checksum_sha256) == 64
    assert "BroadcastHashJoin" in receipt.physical_plan_operators
    assert "BroadcastExchange" in receipt.physical_plan_operators
    assert plan.broadcast_exchange_count == 1
    assert plan.is_final_plan is True
    assert_sanitized_text_clean(plan.sanitized_plan_text)
