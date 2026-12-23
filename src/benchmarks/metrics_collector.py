"""Metrics collection, canonical NDJSON SHA-256 hashing, and Spark event-log parsing."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Literal, cast

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import ArrayType, DecimalType, MapType, StructType

MONEY_DECIMAL_TYPE = DecimalType(18, 2)

_TWO_DECIMAL_PLACES = Decimal("0.01")
_ZERO_MONEY = Decimal("0.00")
_SPARK_FLOATING_TYPE_NAMES: frozenset[str] = frozenset({"float", "double"})
_COMPRESSED_LOG_SUFFIXES: frozenset[str] = frozenset({".lz4", ".snappy", ".zstd", ".gz", ".zip"})

_SortAtom = tuple[int, int, int, Decimal, str]


def _empty_metadata() -> dict[str, object]:
    return {}


@dataclass(frozen=True, slots=True)
class DeltaMetricsSnapshot:
    """Delta Lake file-skipping, commit version, and clustering telemetry."""

    delta_files_scanned: int | None = None
    delta_files_skipped: int | None = None
    delta_commit_version: int | None = None
    total_active_files: int | None = None
    clustering_columns: tuple[str, ...] = ()
    uc_auto_parity_note: str | None = None


@dataclass(frozen=True, slots=True)
class StageMetricsSummary:
    """Aggregated Spark shuffle and spill metrics from event logs or AppStatusStore."""

    shuffle_read_bytes: int
    shuffle_write_bytes: int
    disk_spill_bytes: int
    memory_spill_bytes: int = 0
    task_count: int = 0
    stage_ids: tuple[int, ...] = ()
    source: Literal["event_log", "app_status_store", "empty"] = "event_log"


@dataclass(frozen=True, slots=True)
class ScenarioExecutionOutput:
    """Structured return payload from executing a single benchmark scenario variant."""

    output_row_count: int
    output_checksum_sha256: str
    wall_clock_seconds: float
    query_job_description: str
    fallback_explain_formatted: str = ""
    app_status_delta: StageMetricsSummary | None = None
    delta_metrics: DeltaMetricsSnapshot | None = None
    metadata: dict[str, object] = field(default_factory=_empty_metadata)


def _normalize_zero_decimal(value: Decimal) -> Decimal:
    if not value.is_finite():
        raise ValueError(f"Non-finite Decimal value encountered: {value!r}")
    quantized = value.quantize(_TWO_DECIMAL_PLACES)
    return _ZERO_MONEY if quantized == _ZERO_MONEY else quantized


def _format_utc_datetime(value: datetime) -> str:
    utc_dt = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return utc_dt.isoformat()


def _canonicalize_json_value(value: object) -> object:
    """Convert a Python row value into a deterministic JSON value, rejecting all floats."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        raise TypeError("Float values are forbidden in canonical benchmark hashing; use Decimal")
    if isinstance(value, Decimal):
        quantized = _normalize_zero_decimal(value)
        return f"{quantized:.2f}"
    if isinstance(value, int):
        return value
    if isinstance(value, datetime):
        return _format_utc_datetime(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        return value
    if isinstance(value, Mapping):
        mapping_value = cast(Mapping[object, object], value)
        return {
            str(k): _canonicalize_json_value(v)
            for k, v in sorted(mapping_value.items(), key=lambda item: str(item[0]))
        }
    if isinstance(value, list | tuple):
        seq_value = cast(Sequence[object], value)
        return [_canonicalize_json_value(item) for item in seq_value]
    return str(value)


def _sort_atom(value: object) -> _SortAtom:
    """Map a field value to a totally ordered tuple enforcing explicit NULLS LAST semantics."""
    if value is None:
        return (1, 0, 0, _ZERO_MONEY, "")
    if isinstance(value, bool):
        return (0, 1, 1 if value else 0, _ZERO_MONEY, "")
    if isinstance(value, float):
        raise TypeError("Float values are forbidden in canonical benchmark hashing; use Decimal")
    if isinstance(value, int):
        return (0, 2, value, _ZERO_MONEY, "")
    if isinstance(value, Decimal):
        return (0, 3, 0, _normalize_zero_decimal(value), "")
    if isinstance(value, datetime):
        return (0, 4, 0, _ZERO_MONEY, _format_utc_datetime(value))
    if isinstance(value, date):
        return (0, 5, 0, _ZERO_MONEY, value.isoformat())
    if isinstance(value, str):
        return (0, 6, 0, _ZERO_MONEY, value)
    canonical = _canonicalize_json_value(value)
    serialized = json.dumps(canonical, separators=(",", ":"), ensure_ascii=False, sort_keys=True)
    return (0, 7, 0, _ZERO_MONEY, serialized)


def compute_canonical_ndjson_sha256(
    rows: Sequence[Mapping[str, object]],
    columns: Sequence[str],
    key_columns: Sequence[str],
) -> str:
    """Compute a deterministic lowercase SHA-256 hex digest over canonical compact NDJSON rows.

    Rows are deterministically sorted by ``key_columns`` followed by remaining ``columns`` with
    explicit NULLS LAST semantics. All ``Decimal`` fields are quantized to exact 2 decimal places
    with ``-0.00`` normalized to ``0.00``. Any Python ``float`` value raises ``TypeError``.
    """
    col_tuple = tuple(columns)
    key_tuple = tuple(key_columns)

    missing_keys = [col for col in key_tuple if col not in col_tuple]
    if missing_keys:
        raise ValueError(f"key_columns {missing_keys} are not present in columns {col_tuple}")

    sort_cols = key_tuple + tuple(col for col in col_tuple if col not in key_tuple)
    sorted_rows = sorted(
        rows,
        key=lambda row: tuple(_sort_atom(row[col]) for col in sort_cols),
    )

    lines: list[str] = []
    for row in sorted_rows:
        canonical_record = {col: _canonicalize_json_value(row[col]) for col in col_tuple}
        lines.append(
            json.dumps(
                canonical_record,
                separators=(",", ":"),
                ensure_ascii=False,
                sort_keys=False,
            )
        )

    payload = "\n".join(lines).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _contains_floating_datatype(dtype: object) -> bool:
    """Recursively detect Spark floating-point types without requiring FloatType/DoubleType."""
    type_name_fn = getattr(dtype, "typeName", None)
    if callable(type_name_fn):
        type_name = str(type_name_fn()).lower()
        if type_name in _SPARK_FLOATING_TYPE_NAMES:
            return True
    if isinstance(dtype, StructType):
        return any(_contains_floating_datatype(field.dataType) for field in dtype.fields)
    if isinstance(dtype, ArrayType):
        return _contains_floating_datatype(dtype.elementType)
    if isinstance(dtype, MapType):
        return _contains_floating_datatype(dtype.keyType) or _contains_floating_datatype(
            dtype.valueType
        )
    return False


def materialize_and_hash(
    df: DataFrame,
    *,
    columns: Sequence[str],
    key_columns: Sequence[str],
    money_columns: Sequence[str] = (),
) -> tuple[int, str]:
    """Validate schema precision, execute a single ``df.collect()`` action, and hash rows."""
    expected_columns = tuple(columns)
    actual_columns = tuple(df.columns)
    if actual_columns != expected_columns:
        raise ValueError(
            f"DataFrame column order mismatch: expected {expected_columns}, got {actual_columns}"
        )

    key_tuple = tuple(key_columns)
    missing_keys = [col for col in key_tuple if col not in expected_columns]
    if missing_keys:
        raise ValueError(f"key_columns {missing_keys} are not in expected columns")

    money_tuple = tuple(money_columns)
    missing_money = [col for col in money_tuple if col not in expected_columns]
    if missing_money:
        raise ValueError(f"money_columns {missing_money} are not in expected columns")

    schema = df.schema
    for field_spec in schema.fields:
        if _contains_floating_datatype(field_spec.dataType):
            raise TypeError(
                f"Floating-point column {field_spec.name!r} ({field_spec.dataType.simpleString()}) "
                "is forbidden in benchmark outputs"
            )

    for money_col in money_tuple:
        actual_dtype = schema[money_col].dataType
        if actual_dtype != MONEY_DECIMAL_TYPE:
            expected_type_str = MONEY_DECIMAL_TYPE.simpleString()
            raise TypeError(
                f"Monetary column {money_col!r} must have type {expected_type_str}, "
                f"got {actual_dtype.simpleString()}"
            )

    collected_rows = df.collect()
    row_dicts: list[dict[str, object]] = []
    for row in collected_rows:
        as_dict_fn = getattr(row, "asDict", None)
        if callable(as_dict_fn):
            row_dicts.append(dict(cast(Mapping[str, object], as_dict_fn(recursive=True))))
        else:
            row_dicts.append(dict(cast(Mapping[str, object], row)))

    checksum = compute_canonical_ndjson_sha256(row_dicts, expected_columns, key_tuple)
    return len(row_dicts), checksum


def _as_non_negative_int(value: object) -> int:
    if isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return max(0, value)
    if isinstance(value, str):
        try:
            return max(0, int(value))
        except ValueError:
            return 0
    return 0


def _read_stage_attr(stage: object, attr_name: str) -> int:
    member = getattr(stage, attr_name, 0)
    raw = member() if callable(member) else member
    return _as_non_negative_int(raw)


def _fetch_status_store_stages(status_store: object) -> list[object]:
    """Fetch stage summaries from Spark AppStatusStore across Spark 3.5+ and mock overloads."""
    stage_list_fn = getattr(status_store, "stageList", None)
    if not callable(stage_list_fn):
        raise AttributeError("AppStatusStore.stageList is unavailable")
    raw_stages: object
    try:
        raw_stages = stage_list_fn(None)
    except Exception:
        default2 = getattr(status_store, "stageList$default$2")()
        default3 = getattr(status_store, "stageList$default$3")()
        default4 = getattr(status_store, "stageList$default$4")()
        default5 = getattr(status_store, "stageList$default$5")()
        raw_stages = stage_list_fn(None, default2, default3, default4, default5)

    if raw_stages is None:
        return []

    size_fn = getattr(raw_stages, "size", None)
    apply_fn = getattr(raw_stages, "apply", None)
    if callable(size_fn) and callable(apply_fn):
        count = _as_non_negative_int(size_fn())
        return [apply_fn(idx) for idx in range(count)]

    if isinstance(raw_stages, Iterable):
        return list(cast(Iterable[object], raw_stages))

    return []


def capture_app_status_store_snapshot(spark: SparkSession) -> StageMetricsSummary:
    """Read cumulative stage metrics from Spark AppStatusStore, falling back safely to zeros."""
    try:
        jsc = getattr(spark.sparkContext, "_jsc", None)
        if jsc is None:
            raise AttributeError("SparkContext._jsc is unavailable")
        status_store = jsc.sc().statusStore()
        stages = _fetch_status_store_stages(status_store)
    except Exception:
        return StageMetricsSummary(
            shuffle_read_bytes=0,
            shuffle_write_bytes=0,
            disk_spill_bytes=0,
            memory_spill_bytes=0,
            task_count=0,
            stage_ids=(),
            source="empty",
        )

    shuffle_read_bytes = 0
    shuffle_write_bytes = 0
    disk_spill_bytes = 0
    memory_spill_bytes = 0
    task_count = 0
    stage_ids: set[int] = set()

    for stage in stages:
        try:
            stage_ids.add(_read_stage_attr(stage, "stageId"))
            shuffle_read_bytes += _read_stage_attr(stage, "shuffleReadBytes")
            shuffle_write_bytes += _read_stage_attr(stage, "shuffleWriteBytes")
            disk_spill_bytes += _read_stage_attr(stage, "diskBytesSpilled")
            memory_spill_bytes += _read_stage_attr(stage, "memoryBytesSpilled")
            task_count += _read_stage_attr(stage, "numCompleteTasks")
        except Exception:
            continue

    return StageMetricsSummary(
        shuffle_read_bytes=shuffle_read_bytes,
        shuffle_write_bytes=shuffle_write_bytes,
        disk_spill_bytes=disk_spill_bytes,
        memory_spill_bytes=memory_spill_bytes,
        task_count=task_count,
        stage_ids=tuple(sorted(stage_ids)),
        source="app_status_store",
    )


def diff_stage_metrics(
    before: StageMetricsSummary,
    after: StageMetricsSummary,
) -> StageMetricsSummary:
    """Compute a non-negative delta between two cumulative ``StageMetricsSummary`` snapshots."""
    delta_stage_ids = tuple(sorted(set(after.stage_ids) - set(before.stage_ids)))
    delta_tasks = max(0, after.task_count - before.task_count)
    if not delta_stage_ids and delta_tasks > 0:
        delta_stage_ids = after.stage_ids

    resolved_source: Literal["event_log", "app_status_store", "empty"] = (
        "empty" if (before.source == "empty" and after.source == "empty") else after.source
    )

    return StageMetricsSummary(
        shuffle_read_bytes=max(0, after.shuffle_read_bytes - before.shuffle_read_bytes),
        shuffle_write_bytes=max(0, after.shuffle_write_bytes - before.shuffle_write_bytes),
        disk_spill_bytes=max(0, after.disk_spill_bytes - before.disk_spill_bytes),
        memory_spill_bytes=max(0, after.memory_spill_bytes - before.memory_spill_bytes),
        task_count=delta_tasks,
        stage_ids=delta_stage_ids,
        source=resolved_source,
    )


def _capture_formatted_explain_without_action(spark: SparkSession, df: DataFrame) -> str:
    """Capture Spark's formatted physical plan on the driver without triggering any Spark job."""
    try:
        jvm = getattr(spark, "_jvm", None)
        jdf = getattr(df, "_jdf", None)
        if jvm is not None and jdf is not None:
            explain_mode = jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
            return str(jdf.queryExecution().explainString(explain_mode))
    except Exception:
        return ""
    return ""


def execute_and_measure_dataframe(
    spark: SparkSession,
    df: DataFrame,
    *,
    columns: Sequence[str],
    key_columns: Sequence[str],
    money_columns: Sequence[str] = (),
    query_job_description: str,
    delta_metrics: DeltaMetricsSnapshot | None = None,
    metadata: Mapping[str, object] | None = None,
) -> ScenarioExecutionOutput:
    """Execute, time, hash, and tag a DataFrame query with zero extra Spark actions."""
    fallback_explain = _capture_formatted_explain_without_action(spark, df)
    before_snapshot = capture_app_status_store_snapshot(spark)

    spark.sparkContext.setJobDescription(query_job_description)
    try:
        start_time = time.perf_counter()
        output_row_count, output_checksum_sha256 = materialize_and_hash(
            df,
            columns=columns,
            key_columns=key_columns,
            money_columns=money_columns,
        )
        wall_clock_seconds = max(0.0, time.perf_counter() - start_time)
    finally:
        spark.sparkContext.setJobDescription(cast(str, None))

    after_snapshot = capture_app_status_store_snapshot(spark)
    app_status_delta = diff_stage_metrics(before_snapshot, after_snapshot)

    return ScenarioExecutionOutput(
        output_row_count=output_row_count,
        output_checksum_sha256=output_checksum_sha256,
        wall_clock_seconds=wall_clock_seconds,
        query_job_description=query_job_description,
        fallback_explain_formatted=fallback_explain,
        app_status_delta=app_status_delta,
        delta_metrics=delta_metrics,
        metadata=dict(metadata) if metadata is not None else {},
    )


def _iter_event_log_files(event_log_dir: Path) -> list[Path]:
    if not event_log_dir.is_dir():
        return []
    files: list[Path] = []
    for entry in sorted(event_log_dir.iterdir(), key=lambda path: path.name):
        if not entry.is_file():
            continue
        if entry.name.startswith("."):
            continue
        if entry.suffix.lower() in _COMPRESSED_LOG_SUFFIXES:
            continue
        files.append(entry)
    return files


def _read_jsonl_events(event_log_dir: Path) -> list[dict[str, object]]:
    events: list[dict[str, object]] = []
    for log_file in _iter_event_log_files(event_log_dir):
        try:
            content = log_file.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        for raw_line in content.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            try:
                parsed: object = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict):
                events.append(cast(dict[str, object], parsed))
    return events


def parse_event_log_stage_metrics(
    event_log_dir: Path,
    *,
    query_job_description: str | None = None,
) -> StageMetricsSummary:
    """Aggregate shuffle and spill bytes exclusively from ``SparkListenerTaskEnd`` events.

    Never reads ``SparkListenerStageCompleted`` to prevent double-counting. When
    ``query_job_description`` is supplied, only stages belonging to matching
    ``SparkListenerJobStart`` events are summed.
    """
    events = _read_jsonl_events(event_log_dir)
    if not events:
        return StageMetricsSummary(
            shuffle_read_bytes=0,
            shuffle_write_bytes=0,
            disk_spill_bytes=0,
            memory_spill_bytes=0,
            task_count=0,
            stage_ids=(),
            source="empty",
        )

    matched_stage_ids: set[int] = set()
    if query_job_description is not None:
        for event in events:
            if event.get("Event") != "SparkListenerJobStart":
                continue
            props_raw = event.get("Properties")
            if not isinstance(props_raw, dict):
                continue
            props = cast(dict[str, object], props_raw)
            if props.get("spark.job.description") != query_job_description:
                continue
            stage_ids_raw = event.get("Stage IDs")
            if isinstance(stage_ids_raw, list):
                for raw_sid in cast(list[object], stage_ids_raw):
                    if isinstance(raw_sid, int) and not isinstance(raw_sid, bool):
                        matched_stage_ids.add(raw_sid)

        if not matched_stage_ids:
            return StageMetricsSummary(
                shuffle_read_bytes=0,
                shuffle_write_bytes=0,
                disk_spill_bytes=0,
                memory_spill_bytes=0,
                task_count=0,
                stage_ids=(),
                source="empty",
            )

    shuffle_read_bytes = 0
    shuffle_write_bytes = 0
    disk_spill_bytes = 0
    memory_spill_bytes = 0
    task_count = 0
    observed_stage_ids: set[int] = set()

    for event in events:
        if event.get("Event") != "SparkListenerTaskEnd":
            continue
        stage_id_raw = event.get("Stage ID")
        if not isinstance(stage_id_raw, int) or isinstance(stage_id_raw, bool):
            continue
        if query_job_description is not None and stage_id_raw not in matched_stage_ids:
            continue

        task_metrics_raw = event.get("Task Metrics")
        if not isinstance(task_metrics_raw, dict):
            continue
        task_metrics = cast(dict[str, object], task_metrics_raw)

        shuffle_read_raw = task_metrics.get("Shuffle Read Metrics")
        if isinstance(shuffle_read_raw, dict):
            shuffle_read = cast(dict[str, object], shuffle_read_raw)
            shuffle_read_bytes += _as_non_negative_int(
                shuffle_read.get("Remote Bytes Read")
            ) + _as_non_negative_int(shuffle_read.get("Local Bytes Read"))

        shuffle_write_raw = task_metrics.get("Shuffle Write Metrics")
        if isinstance(shuffle_write_raw, dict):
            shuffle_write = cast(dict[str, object], shuffle_write_raw)
            shuffle_write_bytes += _as_non_negative_int(shuffle_write.get("Shuffle Bytes Written"))

        disk_spill_bytes += _as_non_negative_int(task_metrics.get("Disk Bytes Spilled"))
        memory_spill_bytes += _as_non_negative_int(task_metrics.get("Memory Bytes Spilled"))
        task_count += 1
        observed_stage_ids.add(stage_id_raw)

    if task_count == 0:
        return StageMetricsSummary(
            shuffle_read_bytes=0,
            shuffle_write_bytes=0,
            disk_spill_bytes=0,
            memory_spill_bytes=0,
            task_count=0,
            stage_ids=(),
            source="empty",
        )

    return StageMetricsSummary(
        shuffle_read_bytes=shuffle_read_bytes,
        shuffle_write_bytes=shuffle_write_bytes,
        disk_spill_bytes=disk_spill_bytes,
        memory_spill_bytes=memory_spill_bytes,
        task_count=task_count,
        stage_ids=tuple(sorted(observed_stage_ids)),
        source="event_log",
    )


__all__ = [
    "MONEY_DECIMAL_TYPE",
    "DeltaMetricsSnapshot",
    "ScenarioExecutionOutput",
    "StageMetricsSummary",
    "capture_app_status_store_snapshot",
    "compute_canonical_ndjson_sha256",
    "diff_stage_metrics",
    "execute_and_measure_dataframe",
    "materialize_and_hash",
    "parse_event_log_stage_metrics",
]
