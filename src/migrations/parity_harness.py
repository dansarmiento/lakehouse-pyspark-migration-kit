"""DuckDB reference engine, PySpark/Delta migration engine, and numerical parity harness."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false
# pyright: reportUnknownParameterType=false

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession

from src.contracts.schemas import (
    OmopCohortRollupSpec,
    OmopRollupRow,
    ParityVerificationReport,
)
from src.data_gen.omop_vocab import OMOP_ROOT_CONCEPTS, VOCABULARY_VERSION
from src.migrations.co45_underpayment import run_co45_underpayment_pyspark
from src.migrations.omop_rollup import (
    create_migration_spark_session,
    ensure_spark_utc_ansi,
    run_omop_rollup_pyspark,
)
from src.migrations.rcm_bitemporal import (
    discover_claim_month_partitions,
    run_rcm_bitemporal_close_pyspark,
)
from src.migrations.transforms import (
    CANONICAL_WORKLOAD_IDS,
    CO45_UNDERPAYMENT_COLUMNS,
    CO45_UNDERPAYMENT_KEY_COLUMNS,
    CO45_UNDERPAYMENT_MONEY_COLUMNS,
    MONEY_DECIMAL_TYPE,
    OMOP_ROLLUP_COLUMNS,
    OMOP_ROLLUP_KEY_COLUMNS,
    OMOP_ROLLUP_MONEY_COLUMNS,
    RCM_CLOSE_COLUMNS,
    RCM_CLOSE_KEY_COLUMNS,
    RCM_CLOSE_MONEY_COLUMNS,
    WORKLOAD_CO45_UNDERPAYMENT,
    WORKLOAD_OMOP_ROLLUP,
    WORKLOAD_RCM_CLOSE,
    WorkloadId,
    compute_close_month_cutoff_utc,
)

SQL_REFERENCE_DIR: Path = Path(__file__).resolve().parents[2] / "sql" / "duckdb_reference"

_TWO_DECIMAL_PLACES = Decimal("0.01")
_ZERO_MONEY = Decimal("0.00")
_PA_MONEY_DECIMAL_TYPE = pa.decimal128(18, 2)
_SPARK_FLOATING_TYPE_NAMES: frozenset[str] = frozenset({"float", "double"})

_SortAtom = tuple[int, int, int, Decimal, str]


@dataclass(frozen=True, slots=True)
class _WorkloadMetadata:
    workload_id: WorkloadId
    columns: tuple[str, ...]
    key_columns: tuple[str, ...]
    money_columns: tuple[str, ...]
    billed_column: str | None
    paid_column: str | None
    co45_column: str | None


@dataclass(frozen=True, slots=True)
class _LoadedDataset:
    rows: list[dict[str, object]]
    actual_columns: tuple[str, ...]
    columns_match: bool
    schema_precision_ok: bool


_WORKLOAD_REGISTRY: dict[str, _WorkloadMetadata] = {
    WORKLOAD_OMOP_ROLLUP: _WorkloadMetadata(
        workload_id=WORKLOAD_OMOP_ROLLUP,
        columns=OMOP_ROLLUP_COLUMNS,
        key_columns=OMOP_ROLLUP_KEY_COLUMNS,
        money_columns=OMOP_ROLLUP_MONEY_COLUMNS,
        billed_column=None,
        paid_column="total_paid_amount",
        co45_column=None,
    ),
    WORKLOAD_RCM_CLOSE: _WorkloadMetadata(
        workload_id=WORKLOAD_RCM_CLOSE,
        columns=RCM_CLOSE_COLUMNS,
        key_columns=RCM_CLOSE_KEY_COLUMNS,
        money_columns=RCM_CLOSE_MONEY_COLUMNS,
        billed_column="total_billed_amount",
        paid_column="total_paid_amount",
        co45_column="total_co45_underpayment_amount",
    ),
    WORKLOAD_CO45_UNDERPAYMENT: _WorkloadMetadata(
        workload_id=WORKLOAD_CO45_UNDERPAYMENT,
        columns=CO45_UNDERPAYMENT_COLUMNS,
        key_columns=CO45_UNDERPAYMENT_KEY_COLUMNS,
        money_columns=CO45_UNDERPAYMENT_MONEY_COLUMNS,
        billed_column="total_billed_amount",
        paid_column="total_paid_amount",
        co45_column="total_co45_underpayment_amount",
    ),
}


def _resolve_workload_metadata(workload_id: str) -> _WorkloadMetadata:
    meta = _WORKLOAD_REGISTRY.get(workload_id)
    if meta is None:
        raise ValueError(
            f"Unknown workload_id {workload_id!r}; expected one of {CANONICAL_WORKLOAD_IDS}"
        )
    return meta


def _normalize_zero_decimal(value: Decimal) -> Decimal:
    quantized = value.quantize(_TWO_DECIMAL_PLACES)
    return _ZERO_MONEY if quantized == _ZERO_MONEY else quantized


def _to_quantized_decimal(value: object) -> Decimal:
    """Safely convert numeric/Decimal values to 2dp Decimal for parity delta reporting."""
    if value is None:
        return _ZERO_MONEY
    if isinstance(value, bool):
        raise TypeError("Monetary field cannot be a boolean value")
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"Non-finite monetary Decimal encountered: {value!r}")
        return _normalize_zero_decimal(value)
    if isinstance(value, int):
        return _normalize_zero_decimal(Decimal(value))
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"Non-finite monetary float encountered: {value!r}")
        return _normalize_zero_decimal(Decimal(str(value)))
    if isinstance(value, str):
        try:
            dec = Decimal(value)
        except InvalidOperation as exc:
            raise ValueError(f"Invalid monetary string value: {value!r}") from exc
        if not dec.is_finite():
            raise ValueError(f"Non-finite monetary string encountered: {value!r}")
        return _normalize_zero_decimal(dec)
    raise TypeError(f"Unsupported monetary value type: {type(value).__name__}")


def _format_utc_datetime(value: datetime) -> str:
    utc_dt = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return utc_dt.isoformat()


def _sort_atom(value: object) -> _SortAtom:
    """Map any row field value to a totally ordered tuple enforcing NULLS LAST."""
    if value is None:
        return (1, 0, 0, _ZERO_MONEY, "")
    if isinstance(value, bool):
        return (0, 1, 1 if value else 0, _ZERO_MONEY, "")
    if isinstance(value, int):
        return (0, 2, value, _ZERO_MONEY, "")
    if isinstance(value, Decimal):
        if value.is_finite():
            return (0, 3, 0, _normalize_zero_decimal(value), "")
        return (0, 8, 0, _ZERO_MONEY, str(value))
    if isinstance(value, datetime):
        return (0, 4, 0, _ZERO_MONEY, _format_utc_datetime(value))
    if isinstance(value, date):
        return (0, 5, 0, _ZERO_MONEY, value.isoformat())
    if isinstance(value, str):
        return (0, 6, 0, _ZERO_MONEY, value)
    if isinstance(value, float):
        if math.isfinite(value):
            return (0, 7, 0, Decimal(str(value)), "")
        return (0, 8, 0, _ZERO_MONEY, str(value))
    return (0, 8, 0, _ZERO_MONEY, str(value))


def _canonicalize_json_value(value: object) -> object:
    """Convert a Python row value into its deterministic canonical JSON representation."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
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
    if isinstance(value, float):
        return value
    return str(value)


def compute_canonical_rows_sha256(
    rows: Sequence[Mapping[str, object]],
    columns: Sequence[str],
    key_columns: Sequence[str],
) -> str:
    """Compute a deterministic lowercase SHA-256 digest over canonical UTF-8 NDJSON rows.

    Rows are sorted deterministically by ``key_columns`` (with remaining ``columns`` as
    tie-breakers) using explicit NULLS LAST semantics, then serialized in exact ``columns``
    order with 2-decimal-place quantized ``Decimal`` strings and UTC ISO-8601 timestamps.
    """
    col_tuple = tuple(columns)
    key_tuple = tuple(key_columns)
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


def _discover_parquet_files(path: Path) -> list[Path]:
    if path.is_file():
        if path.suffix != ".parquet":
            raise FileNotFoundError(f"Expected a .parquet file, got: {path}")
        return [path]
    if path.is_dir():
        files = sorted(candidate for candidate in path.rglob("*.parquet") if candidate.is_file())
        if not files:
            raise FileNotFoundError(f"No Parquet files found under {path}")
        return files
    raise FileNotFoundError(f"Output path does not exist: {path}")


def _read_parquet_dataset(
    path: Path,
    expected_columns: tuple[str, ...],
    money_columns: tuple[str, ...],
) -> _LoadedDataset:
    parquet_files = _discover_parquet_files(path)
    tables = [pq.read_table(parquet_file) for parquet_file in parquet_files]
    table = tables[0] if len(tables) == 1 else pa.concat_tables(tables)

    schema = table.schema
    actual_columns = tuple(schema.names)
    columns_match = actual_columns == expected_columns
    has_floating_col = any(pa.types.is_floating(field.type) for field in schema)
    money_precision_ok = columns_match and all(
        schema.field(col).type == _PA_MONEY_DECIMAL_TYPE for col in money_columns
    )
    schema_precision_ok = columns_match and (not has_floating_col) and money_precision_ok

    raw_rows: list[dict[str, object]] = [dict(row) for row in table.to_pylist()]
    return _LoadedDataset(
        rows=raw_rows,
        actual_columns=actual_columns,
        columns_match=columns_match,
        schema_precision_ok=schema_precision_ok,
    )


def _read_delta_dataset(
    path: Path,
    expected_columns: tuple[str, ...],
    money_columns: tuple[str, ...],
    *,
    spark: SparkSession | None = None,
) -> _LoadedDataset:
    created_spark = spark is None
    active_spark = (
        create_migration_spark_session(app_name="lakehouse-parity-delta-reader")
        if spark is None
        else spark
    )

    try:
        ensure_spark_utc_ansi(active_spark)
        df = active_spark.read.format("delta").load(str(path))
        actual_columns = tuple(df.columns)
        columns_match = actual_columns == expected_columns
        has_floating_col = any(
            field.dataType.typeName() in _SPARK_FLOATING_TYPE_NAMES for field in df.schema.fields
        )
        money_precision_ok = columns_match and all(
            df.schema[col].dataType == MONEY_DECIMAL_TYPE for col in money_columns
        )
        schema_precision_ok = columns_match and (not has_floating_col) and money_precision_ok

        raw_rows: list[dict[str, object]] = [
            dict(row.asDict(recursive=True)) for row in df.collect()
        ]
        return _LoadedDataset(
            rows=raw_rows,
            actual_columns=actual_columns,
            columns_match=columns_match,
            schema_precision_ok=schema_precision_ok,
        )
    finally:
        if created_spark:
            active_spark.stop()


def _index_rows_by_key(
    rows: Sequence[Mapping[str, object]],
    key_columns: tuple[str, ...],
    columns: tuple[str, ...],
) -> dict[tuple[tuple[_SortAtom, ...], int], Mapping[str, object]]:
    sort_cols = key_columns + tuple(col for col in columns if col not in key_columns)
    sorted_rows = sorted(
        rows,
        key=lambda row: tuple(_sort_atom(row[col]) for col in sort_cols),
    )
    indexed: dict[tuple[tuple[_SortAtom, ...], int], Mapping[str, object]] = {}
    counts: dict[tuple[_SortAtom, ...], int] = {}
    for row in sorted_rows:
        key_sig = tuple(_sort_atom(row[col]) for col in key_columns)
        occ = counts.get(key_sig, 0)
        counts[key_sig] = occ + 1
        indexed[(key_sig, occ)] = row
    return indexed


def _sum_money_column(
    rows: Sequence[Mapping[str, object]],
    column_name: str | None,
    available_columns: tuple[str, ...],
) -> Decimal:
    if column_name is None or column_name not in available_columns:
        return _ZERO_MONEY
    total = _ZERO_MONEY
    for row in rows:
        total += _to_quantized_decimal(row.get(column_name))
    return _normalize_zero_decimal(total)


def verify_workload_parity(
    workload_id: str,
    reference_dir: Path,
    candidate_dir: Path,
    *,
    spark: SparkSession | None = None,
) -> ParityVerificationReport:
    """Verify exact numerical, schema, and SHA-256 content parity between DuckDB and candidate."""
    meta = _resolve_workload_metadata(workload_id)

    ref_ds = _read_parquet_dataset(reference_dir, meta.columns, meta.money_columns)
    if (candidate_dir / "_delta_log").exists():
        cand_ds = _read_delta_dataset(
            candidate_dir,
            meta.columns,
            meta.money_columns,
            spark=spark,
        )
    else:
        cand_ds = _read_parquet_dataset(candidate_dir, meta.columns, meta.money_columns)

    reference_row_count = len(ref_ds.rows)
    candidate_row_count = len(cand_ds.rows)
    row_count_delta = candidate_row_count - reference_row_count
    schema_precision_verified = ref_ds.schema_precision_ok and cand_ds.schema_precision_ok

    total_billed_delta = _normalize_zero_decimal(
        _sum_money_column(cand_ds.rows, meta.billed_column, cand_ds.actual_columns)
        - _sum_money_column(ref_ds.rows, meta.billed_column, ref_ds.actual_columns)
    )
    total_paid_delta = _normalize_zero_decimal(
        _sum_money_column(cand_ds.rows, meta.paid_column, cand_ds.actual_columns)
        - _sum_money_column(ref_ds.rows, meta.paid_column, ref_ds.actual_columns)
    )
    total_co45_delta = _normalize_zero_decimal(
        _sum_money_column(cand_ds.rows, meta.co45_column, cand_ds.actual_columns)
        - _sum_money_column(ref_ds.rows, meta.co45_column, ref_ds.actual_columns)
    )

    keys_and_money_present = (
        all(col in ref_ds.actual_columns for col in meta.key_columns)
        and all(col in cand_ds.actual_columns for col in meta.key_columns)
        and all(col in ref_ds.actual_columns for col in meta.money_columns)
        and all(col in cand_ds.actual_columns for col in meta.money_columns)
    )

    max_monetary_abs_delta = _ZERO_MONEY
    if keys_and_money_present:
        ref_by_key = _index_rows_by_key(ref_ds.rows, meta.key_columns, ref_ds.actual_columns)
        cand_by_key = _index_rows_by_key(cand_ds.rows, meta.key_columns, cand_ds.actual_columns)
        union_keys = set(ref_by_key.keys()) | set(cand_by_key.keys())
        for composite_key in union_keys:
            ref_row = ref_by_key.get(composite_key)
            cand_row = cand_by_key.get(composite_key)
            for money_col in meta.money_columns:
                ref_val = (
                    _to_quantized_decimal(ref_row[money_col])
                    if ref_row is not None
                    else _ZERO_MONEY
                )
                cand_val = (
                    _to_quantized_decimal(cand_row[money_col])
                    if cand_row is not None
                    else _ZERO_MONEY
                )
                abs_diff = abs(cand_val - ref_val)
                if abs_diff > max_monetary_abs_delta:
                    max_monetary_abs_delta = abs_diff
    else:
        for delta in (total_billed_delta, total_paid_delta, total_co45_delta):
            if abs(delta) > max_monetary_abs_delta:
                max_monetary_abs_delta = abs(delta)

    max_monetary_abs_delta = _normalize_zero_decimal(max_monetary_abs_delta)

    if ref_ds.columns_match and cand_ds.columns_match:
        ref_sha = compute_canonical_rows_sha256(ref_ds.rows, meta.columns, meta.key_columns)
        cand_sha = compute_canonical_rows_sha256(cand_ds.rows, meta.columns, meta.key_columns)
        deterministic_content_sha256_match = ref_sha == cand_sha
    else:
        deterministic_content_sha256_match = False

    passed = (
        row_count_delta == 0
        and max_monetary_abs_delta == _ZERO_MONEY
        and total_billed_delta == _ZERO_MONEY
        and total_paid_delta == _ZERO_MONEY
        and total_co45_delta == _ZERO_MONEY
        and deterministic_content_sha256_match is True
        and schema_precision_verified is True
    )

    return ParityVerificationReport(
        workload_id=meta.workload_id,
        reference_engine="duckdb",
        candidate_engine="pyspark_delta",
        reference_row_count=reference_row_count,
        candidate_row_count=candidate_row_count,
        row_count_delta=row_count_delta,
        max_monetary_abs_delta=max_monetary_abs_delta,
        total_billed_delta=total_billed_delta,
        total_paid_delta=total_paid_delta,
        total_co45_delta=total_co45_delta,
        deterministic_content_sha256_match=deterministic_content_sha256_match,
        schema_precision_verified=schema_precision_verified,
        passed=passed,
    )


def _load_reference_sql(filename: str) -> str:
    sql_path = SQL_REFERENCE_DIR / filename
    if not sql_path.is_file():
        raise FileNotFoundError(f"DuckDB reference SQL file not found: {sql_path}")
    return sql_path.read_text(encoding="utf-8")


def _write_arrow_parquet_output(table: pa.Table, output_dir: Path) -> Path:
    if output_dir.suffix == ".parquet":
        output_dir.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, output_dir, compression="snappy")
        return output_dir

    output_dir.mkdir(parents=True, exist_ok=True)
    for stale_file in output_dir.glob("*.parquet"):
        stale_file.unlink()
    pq.write_table(table, output_dir / "part-000.parquet", compression="snappy")
    return output_dir


def _verify_arrow_output_schema(
    table: pa.Table,
    expected_columns: tuple[str, ...],
    money_columns: tuple[str, ...],
) -> None:
    actual_columns = tuple(table.schema.names)
    if actual_columns != expected_columns:
        raise ValueError(f"Expected Arrow columns {expected_columns}, got {actual_columns}")
    for field in table.schema:
        if pa.types.is_floating(field.type):
            raise TypeError(f"Unexpected floating-point Arrow column {field.name!r}: {field.type}")
    for money_col in money_columns:
        actual_type = table.schema.field(money_col).type
        if actual_type != _PA_MONEY_DECIMAL_TYPE:
            raise TypeError(
                f"Expected Arrow column {money_col!r} to have {_PA_MONEY_DECIMAL_TYPE}, "
                f"got {actual_type}"
            )


def _discover_claims_parquet_files(input_dir: Path) -> list[Path]:
    claims_root = input_dir / "claims_monthly"
    parquet_files = (
        sorted(path for path in claims_root.rglob("*.parquet") if path.is_file())
        if claims_root.exists()
        else []
    )
    if not parquet_files:
        raise FileNotFoundError(f"No claims Parquet files found under {claims_root}")
    return parquet_files


def _open_utc_duckdb_connection() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone = 'UTC'")
    tz_rows = con.execute("SELECT current_setting('TimeZone')").fetchall()
    if not tz_rows or str(tz_rows[0][0]) != "UTC":
        con.close()
        raise RuntimeError(f"Expected DuckDB TimeZone='UTC', got {tz_rows!r}")
    return con


def _resolve_default_as_of_close_month(
    input_dir: Path,
    con: duckdb.DuckDBPyConnection,
    as_of_close_month: str | None,
) -> str:
    if as_of_close_month is not None:
        return as_of_close_month

    try:
        partitions = discover_claim_month_partitions(input_dir)
        return partitions[-1][0]
    except FileNotFoundError:
        rows = con.execute("SELECT MAX(close_month) FROM claims").fetchall()
        if not rows or rows[0][0] is None:
            raise FileNotFoundError(
                f"Unable to infer max close_month under {input_dir / 'claims_monthly'}"
            ) from None
        return str(rows[0][0])


class DuckDbReferenceEngine:
    """Reference SQL execution engine backed by in-memory UTC DuckDB and Arrow Decimal128."""

    @property
    def engine_name(self) -> str:
        """Return the canonical reference engine identifier."""
        return "duckdb"

    def run_rcm_monthly_close(
        self,
        input_dir: Path,
        output_dir: Path,
        *,
        as_of_close_month: str | None = None,
    ) -> Path:
        """Execute bi-temporal RCM monthly close SQL in DuckDB and write Decimal(18, 2) Parquet."""
        claims_files = _discover_claims_parquet_files(input_dir)
        sql_text = _load_reference_sql("rcm_bitemporal_close.sql")

        con = _open_utc_duckdb_connection()
        try:
            con.read_parquet(
                [str(path) for path in claims_files],
                hive_partitioning=False,
            ).create_view("claims", replace=True)

            resolved_as_of = _resolve_default_as_of_close_month(
                input_dir=input_dir,
                con=con,
                as_of_close_month=as_of_close_month,
            )
            cutoff_ts_utc = compute_close_month_cutoff_utc(resolved_as_of)

            arrow_table = con.sql(
                sql_text,
                params={
                    "as_of_close_month": resolved_as_of,
                    "cutoff_ts_utc": cutoff_ts_utc,
                },
            ).to_arrow_table()
        finally:
            con.close()

        _verify_arrow_output_schema(arrow_table, RCM_CLOSE_COLUMNS, RCM_CLOSE_MONEY_COLUMNS)
        return _write_arrow_parquet_output(arrow_table, output_dir)

    def run_omop_cohort_rollup(
        self,
        input_dir: Path,
        spec: OmopCohortRollupSpec,
        *,
        output_dir: Path | None = None,
    ) -> list[OmopRollupRow]:
        """Execute OMOP concept-ancestor cohort rollup SQL in DuckDB with small-cell suppression."""
        encounters_path = input_dir / "encounters.parquet"
        concept_path = input_dir / "concept.parquet"
        concept_ancestor_path = input_dir / "concept_ancestor.parquet"
        for required_path in (encounters_path, concept_path, concept_ancestor_path):
            if not required_path.is_file():
                raise FileNotFoundError(f"Required input Parquet file not found: {required_path}")

        claims_files = _discover_claims_parquet_files(input_dir)
        sql_text = _load_reference_sql("omop_ancestor_rollup.sql")

        con = _open_utc_duckdb_connection()
        try:
            con.read_parquet(str(concept_path), hive_partitioning=False).create_view(
                "concept",
                replace=True,
            )
            con.read_parquet(str(concept_ancestor_path), hive_partitioning=False).create_view(
                "concept_ancestor",
                replace=True,
            )
            con.read_parquet(str(encounters_path), hive_partitioning=False).create_view(
                "encounters",
                replace=True,
            )
            con.read_parquet(
                [str(path) for path in claims_files],
                hive_partitioning=False,
            ).create_view("claims", replace=True)

            arrow_table = con.sql(
                sql_text,
                params={
                    "ancestor_concept_ids": list(dict.fromkeys(spec.ancestor_concept_ids)),
                    "vocabulary_version": spec.vocabulary_version,
                    "min_cell_size": spec.min_cell_size,
                    "care_setting_filter": spec.care_setting_filter,
                },
            ).to_arrow_table()
        finally:
            con.close()

        _verify_arrow_output_schema(arrow_table, OMOP_ROLLUP_COLUMNS, OMOP_ROLLUP_MONEY_COLUMNS)
        if output_dir is not None:
            _ = _write_arrow_parquet_output(arrow_table, output_dir)

        rows: list[OmopRollupRow] = []
        for raw_row in arrow_table.to_pylist():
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

    def run_co45_underpayment(self, input_dir: Path, output_dir: Path) -> Path:
        """Execute CO-45 underpayment isolation SQL in DuckDB and write Decimal(18, 2) Parquet."""
        fee_schedule_path = input_dir / "fee_schedule.parquet"
        if not fee_schedule_path.is_file():
            raise FileNotFoundError(f"Required fee_schedule Parquet not found: {fee_schedule_path}")

        claims_files = _discover_claims_parquet_files(input_dir)
        sql_text = _load_reference_sql("rcm_co45_underpayment.sql")

        con = _open_utc_duckdb_connection()
        try:
            con.read_parquet(
                [str(path) for path in claims_files],
                hive_partitioning=False,
            ).create_view("claims", replace=True)
            con.read_parquet(str(fee_schedule_path), hive_partitioning=False).create_view(
                "fee_schedule",
                replace=True,
            )

            arrow_table = con.sql(sql_text).to_arrow_table()
        finally:
            con.close()

        _verify_arrow_output_schema(
            arrow_table,
            CO45_UNDERPAYMENT_COLUMNS,
            CO45_UNDERPAYMENT_MONEY_COLUMNS,
        )
        return _write_arrow_parquet_output(arrow_table, output_dir)

    def verify_parity(
        self,
        workload_id: str,
        reference_dir: Path,
        candidate_dir: Path,
    ) -> ParityVerificationReport:
        """Compare candidate output against DuckDB reference output."""
        return verify_workload_parity(workload_id, reference_dir, candidate_dir)


class PySparkDeltaMigrationEngine:
    """Candidate PySpark/Delta migration engine conforming to MigrationEngineProtocol."""

    def __init__(self, spark: SparkSession | None = None) -> None:
        self._spark = spark

    @property
    def engine_name(self) -> str:
        """Return the canonical candidate engine identifier."""
        return "pyspark_delta"

    def run_rcm_monthly_close(
        self,
        input_dir: Path,
        output_dir: Path,
        *,
        as_of_close_month: str | None = None,
        ledger_dir: Path | None = None,
    ) -> Path:
        """Execute bi-temporal RCM monthly close in PySpark/Delta and return Gold Delta path."""
        return run_rcm_bitemporal_close_pyspark(
            input_dir=input_dir,
            output_dir=output_dir,
            as_of_close_month=as_of_close_month,
            ledger_dir=ledger_dir,
            spark=self._spark,
        )

    def run_omop_cohort_rollup(
        self,
        input_dir: Path,
        spec: OmopCohortRollupSpec,
        *,
        output_dir: Path | None = None,
    ) -> list[OmopRollupRow]:
        """Execute OMOP concept-ancestor cohort rollup in PySpark/Delta."""
        return run_omop_rollup_pyspark(
            input_dir=input_dir,
            spec=spec,
            output_dir=output_dir,
            spark=self._spark,
        )

    def run_co45_underpayment(self, input_dir: Path, output_dir: Path) -> Path:
        """Execute CO-45 underpayment isolation in PySpark/Delta and return Gold Delta path."""
        return run_co45_underpayment_pyspark(
            input_dir=input_dir,
            output_dir=output_dir,
            spark=self._spark,
        )

    def verify_parity(
        self,
        workload_id: str,
        reference_dir: Path,
        candidate_dir: Path,
    ) -> ParityVerificationReport:
        """Compare PySpark/Delta candidate output against DuckDB reference output."""
        return verify_workload_parity(
            workload_id=workload_id,
            reference_dir=reference_dir,
            candidate_dir=candidate_dir,
            spark=self._spark,
        )


def run_all_parity_checks(
    input_dir: Path,
    work_dir: Path,
    *,
    omop_spec: OmopCohortRollupSpec | None = None,
    as_of_close_month: str | None = None,
    spark: SparkSession | None = None,
) -> dict[str, ParityVerificationReport]:
    """Execute all 3 canonical workloads on DuckDB and PySpark/Delta and verify exact parity."""
    resolved_spec = (
        OmopCohortRollupSpec(
            ancestor_concept_ids=tuple(concept_id for concept_id, _, _ in OMOP_ROOT_CONCEPTS),
            min_cell_size=10,
            vocabulary_version=VOCABULARY_VERSION,
        )
        if omop_spec is None
        else omop_spec
    )

    created_spark = spark is None
    active_spark = (
        create_migration_spark_session(app_name="lakehouse-parity-suite")
        if spark is None
        else spark
    )

    try:
        ensure_spark_utc_ansi(active_spark)
        duckdb_engine = DuckDbReferenceEngine()
        pyspark_engine = PySparkDeltaMigrationEngine(spark=active_spark)

        ref_root = work_dir / "reference"
        cand_root = work_dir / "candidate"
        reports: dict[str, ParityVerificationReport] = {}

        ref_omop_dir = ref_root / WORKLOAD_OMOP_ROLLUP
        cand_omop_dir = cand_root / WORKLOAD_OMOP_ROLLUP
        _ = duckdb_engine.run_omop_cohort_rollup(
            input_dir=input_dir,
            spec=resolved_spec,
            output_dir=ref_omop_dir,
        )
        _ = pyspark_engine.run_omop_cohort_rollup(
            input_dir=input_dir,
            spec=resolved_spec,
            output_dir=cand_omop_dir,
        )
        reports[WORKLOAD_OMOP_ROLLUP] = verify_workload_parity(
            WORKLOAD_OMOP_ROLLUP,
            ref_omop_dir,
            cand_omop_dir,
            spark=active_spark,
        )

        ref_rcm_dir = ref_root / WORKLOAD_RCM_CLOSE
        cand_rcm_dir = cand_root / WORKLOAD_RCM_CLOSE
        _ = duckdb_engine.run_rcm_monthly_close(
            input_dir=input_dir,
            output_dir=ref_rcm_dir,
            as_of_close_month=as_of_close_month,
        )
        _ = pyspark_engine.run_rcm_monthly_close(
            input_dir=input_dir,
            output_dir=cand_rcm_dir,
            as_of_close_month=as_of_close_month,
        )
        reports[WORKLOAD_RCM_CLOSE] = verify_workload_parity(
            WORKLOAD_RCM_CLOSE,
            ref_rcm_dir,
            cand_rcm_dir,
            spark=active_spark,
        )

        ref_co45_dir = ref_root / WORKLOAD_CO45_UNDERPAYMENT
        cand_co45_dir = cand_root / WORKLOAD_CO45_UNDERPAYMENT
        _ = duckdb_engine.run_co45_underpayment(input_dir=input_dir, output_dir=ref_co45_dir)
        _ = pyspark_engine.run_co45_underpayment(input_dir=input_dir, output_dir=cand_co45_dir)
        reports[WORKLOAD_CO45_UNDERPAYMENT] = verify_workload_parity(
            WORKLOAD_CO45_UNDERPAYMENT,
            ref_co45_dir,
            cand_co45_dir,
            spark=active_spark,
        )

        return reports
    finally:
        if created_spark:
            active_spark.stop()


__all__ = [
    "SQL_REFERENCE_DIR",
    "DuckDbReferenceEngine",
    "PySparkDeltaMigrationEngine",
    "compute_canonical_rows_sha256",
    "run_all_parity_checks",
    "verify_workload_parity",
]
