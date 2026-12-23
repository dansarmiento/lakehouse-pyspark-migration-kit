"""Lakeflow Spark Declarative Pipelines (SDP) entrypoint for the RCM/OMOP medallion topology.

Imports declarative table metadata from ``src.migrations.lakeflow_spec`` and pure DataFrame
transforms from ``src.migrations.transforms``. Dynamically resolves ``pyspark.pipelines``
(primary) or ``dlt`` (fallback) via ``importlib`` behind a strict ``typing.Protocol``,
falling back cleanly to an inspectable offline dry-run adapter when executed outside a
Databricks Lakeflow runtime.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from types import ModuleType
from typing import Literal, Protocol, TypeVar, cast, runtime_checkable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.contracts.schemas import OmopCohortRollupSpec
from src.data_gen.omop_vocab import OMOP_ROOT_CONCEPTS, VOCABULARY_VERSION
from src.migrations.lakeflow_spec import (
    LakeflowExpectation,
    LakeflowPipelineSpec,
    LakeflowTableKind,
    LakeflowTableSpec,
    MedallionLayer,
    build_lakeflow_pipeline_spec,
    validate_lakeflow_transform_bindings,
)
from src.migrations.transforms import (
    transform_co45_underpayment,
    transform_omop_ancestor_rollup,
    transform_rcm_bitemporal_close,
)

PipelineBackendName = Literal["pyspark.pipelines", "dlt", "offline_dry_run"]
_TableFn = TypeVar("_TableFn", bound=Callable[[], DataFrame])
_ModuleLoader = Callable[[str], ModuleType]
_TransformFn = Callable[..., DataFrame]

DEFAULT_SOURCE_DATA_ROOT = "data/generated/ci_mini"
DEFAULT_CLOSE_MONTH = "2026-03"
DEFAULT_MIN_CELL_SIZE = 10
DEFAULT_ANCESTOR_CONCEPT_IDS: tuple[int, ...] = tuple(
    concept_id for concept_id, _, _ in OMOP_ROOT_CONCEPTS
)

_BRONZE_RELATIVE_SUBPATHS: Mapping[str, str] = {
    "bronze_claims_raw": "claims_monthly",
    "bronze_encounters_raw": "encounters.parquet",
    "bronze_fee_schedule_raw": "fee_schedule.parquet",
    "bronze_omop_concept_raw": "concept.parquet",
    "bronze_omop_concept_ancestor_raw": "concept_ancestor.parquet",
}

GOLD_TRANSFORM_CALLABLES: Mapping[str, _TransformFn] = {
    "transform_omop_ancestor_rollup": transform_omop_ancestor_rollup,
    "transform_rcm_bitemporal_close": transform_rcm_bitemporal_close,
    "transform_co45_underpayment": transform_co45_underpayment,
}


@runtime_checkable
class DeclarativePipelineRuntimeProtocol(Protocol):
    """Runtime-neutral protocol abstracting ``pyspark.pipelines``, ``dlt``, and offline dry-run."""

    @property
    def backend_name(self) -> PipelineBackendName:
        """Return the active declarative pipeline backend identifier."""
        ...

    def table(
        self,
        *,
        name: str,
        comment: str,
        table_properties: Mapping[str, str],
        cluster_by: Sequence[str] = (),
    ) -> Callable[[_TableFn], _TableFn]:
        """Register a streaming table dataset."""
        ...

    def materialized_view(
        self,
        *,
        name: str,
        comment: str,
        table_properties: Mapping[str, str],
        cluster_by: Sequence[str] = (),
    ) -> Callable[[_TableFn], _TableFn]:
        """Register a materialized view dataset."""
        ...

    def expect(self, name: str, sql_predicate: str) -> Callable[[_TableFn], _TableFn]:
        """Attach a WARN data-quality expectation."""
        ...

    def expect_or_drop(self, name: str, sql_predicate: str) -> Callable[[_TableFn], _TableFn]:
        """Attach a DROP data-quality expectation."""
        ...

    def expect_or_fail(self, name: str, sql_predicate: str) -> Callable[[_TableFn], _TableFn]:
        """Attach a FAIL data-quality expectation."""
        ...

    def read(self, table_name: str) -> DataFrame:
        """Read a batch dataset managed by the pipeline."""
        ...

    def read_stream(self, table_name: str) -> DataFrame:
        """Read a streaming dataset managed by the pipeline."""
        ...


@dataclass(frozen=True, slots=True)
class RegisteredPipelineTable:
    """Immutable registration record emitted for every medallion dataset."""

    table_name: str
    layer: MedallionLayer
    kind: LakeflowTableKind
    comment: str
    source_tables: tuple[str, ...]
    cluster_by: tuple[str, ...]
    expectations: tuple[LakeflowExpectation, ...]
    table_properties: dict[str, str]
    transform_callable_name: str | None
    transform_callable: _TransformFn | None
    dataset_fn_name: str
    backend_name: PipelineBackendName


@dataclass(frozen=True, slots=True)
class PipelineRegistrationResult:
    """Summary of all tables, expectations, and Gold transform bindings registered at load."""

    pipeline_spec: LakeflowPipelineSpec
    backend_name: PipelineBackendName
    registered_tables: dict[str, RegisteredPipelineTable]
    transform_bindings: dict[str, str]


def _require_active_spark() -> SparkSession:
    spark = SparkSession.getActiveSession()
    if spark is None:
        raise RuntimeError(
            "No active SparkSession available; invoke medallion dataset functions inside a "
            "Databricks Lakeflow SDP or local Spark runtime."
        )
    return spark


def _get_spark_conf_str(key: str, default: str) -> str:
    spark = SparkSession.getActiveSession()
    if spark is None:
        return default
    raw_value = spark.conf.get(key, default)
    if raw_value is None:
        return default
    cleaned = raw_value.strip()
    return cleaned if cleaned else default


def _build_bronze_reader(table_name: str) -> Callable[[], DataFrame]:
    rel_subpath = _BRONZE_RELATIVE_SUBPATHS[table_name]

    def _load_bronze() -> DataFrame:
        spark = _require_active_spark()
        source_root = _get_spark_conf_str("lakehouse.source_data_root", DEFAULT_SOURCE_DATA_ROOT)
        source_path = f"{source_root.rstrip('/')}/{rel_subpath}"
        if table_name == "bronze_claims_raw":
            return spark.read.option("recursiveFileLookup", "true").parquet(source_path)
        return spark.read.parquet(source_path)

    _load_bronze.__name__ = table_name
    return _load_bronze


class _DynamicModulePipelineAdapter:
    """Adapter delegating declarative registration to ``pyspark.pipelines`` or ``dlt``."""

    def __init__(
        self,
        module: ModuleType,
        backend_name: Literal["pyspark.pipelines", "dlt"],
    ) -> None:
        self._module: ModuleType = module
        self._backend_name: Literal["pyspark.pipelines", "dlt"] = backend_name

    @property
    def backend_name(self) -> PipelineBackendName:
        return self._backend_name

    def _resolve_decorator(
        self,
        attr_name: str,
        fallback_attr: str | None = None,
    ) -> Callable[..., Callable[[_TableFn], _TableFn]]:
        candidate: object = getattr(self._module, attr_name, None)
        if candidate is None and fallback_attr is not None:
            candidate = getattr(self._module, fallback_attr, None)
        if not callable(candidate):
            raise AttributeError(
                f"Pipeline backend {self._backend_name!r} does not expose callable {attr_name!r}"
            )
        return cast(Callable[..., Callable[[_TableFn], _TableFn]], candidate)

    def _build_dataset_kwargs(
        self,
        *,
        name: str,
        comment: str,
        table_properties: Mapping[str, str],
        cluster_by: Sequence[str],
    ) -> dict[str, object]:
        kwargs: dict[str, object] = {
            "name": name,
            "comment": comment,
            "table_properties": dict(table_properties),
        }
        if cluster_by:
            kwargs["cluster_by"] = list(cluster_by)
        return kwargs

    def table(
        self,
        *,
        name: str,
        comment: str,
        table_properties: Mapping[str, str],
        cluster_by: Sequence[str] = (),
    ) -> Callable[[_TableFn], _TableFn]:
        decorator_factory = self._resolve_decorator("table")
        kwargs = self._build_dataset_kwargs(
            name=name,
            comment=comment,
            table_properties=table_properties,
            cluster_by=cluster_by,
        )
        return decorator_factory(**kwargs)

    def materialized_view(
        self,
        *,
        name: str,
        comment: str,
        table_properties: Mapping[str, str],
        cluster_by: Sequence[str] = (),
    ) -> Callable[[_TableFn], _TableFn]:
        decorator_factory = self._resolve_decorator("materialized_view", fallback_attr="table")
        kwargs = self._build_dataset_kwargs(
            name=name,
            comment=comment,
            table_properties=table_properties,
            cluster_by=cluster_by,
        )
        return decorator_factory(**kwargs)

    def expect(self, name: str, sql_predicate: str) -> Callable[[_TableFn], _TableFn]:
        return self._resolve_decorator("expect")(name, sql_predicate)

    def expect_or_drop(self, name: str, sql_predicate: str) -> Callable[[_TableFn], _TableFn]:
        return self._resolve_decorator("expect_or_drop")(name, sql_predicate)

    def expect_or_fail(self, name: str, sql_predicate: str) -> Callable[[_TableFn], _TableFn]:
        return self._resolve_decorator("expect_or_fail")(name, sql_predicate)

    def read(self, table_name: str) -> DataFrame:
        reader_obj: object = getattr(self._module, "read", None)
        if callable(reader_obj):
            reader_fn = cast(Callable[[str], DataFrame], reader_obj)
            return reader_fn(table_name)
        return _require_active_spark().read.table(table_name)

    def read_stream(self, table_name: str) -> DataFrame:
        reader_obj: object = getattr(self._module, "read_stream", None)
        if callable(reader_obj):
            reader_fn = cast(Callable[[str], DataFrame], reader_obj)
            return reader_fn(table_name)
        return _require_active_spark().readStream.table(table_name)


class OfflineDryRunPipelineAdapter:
    """In-memory registration adapter enabling offline import, AST checks, and dry-run testing."""

    def __init__(self) -> None:
        self._datasets: dict[str, dict[str, object]] = {}
        self._fn_expectations: dict[int, list[tuple[str, str, str]]] = {}

    @property
    def backend_name(self) -> PipelineBackendName:
        return "offline_dry_run"

    @property
    def registered_dataset_metadata(self) -> Mapping[str, Mapping[str, object]]:
        return self._datasets

    def _register(
        self,
        *,
        dataset_kind: LakeflowTableKind,
        name: str,
        comment: str,
        table_properties: Mapping[str, str],
        cluster_by: Sequence[str],
    ) -> Callable[[_TableFn], _TableFn]:
        def _decorator(fn: _TableFn) -> _TableFn:
            attached_expectations = tuple(self._fn_expectations.get(id(fn), ()))
            self._datasets[name] = {
                "name": name,
                "kind": dataset_kind,
                "comment": comment,
                "table_properties": dict(table_properties),
                "cluster_by": tuple(cluster_by),
                "expectations": attached_expectations,
                "fn_name": fn.__name__,
            }
            return fn

        return _decorator

    def _record_expectation(
        self,
        action: Literal["WARN", "DROP", "FAIL"],
        name: str,
        sql_predicate: str,
    ) -> Callable[[_TableFn], _TableFn]:
        def _decorator(fn: _TableFn) -> _TableFn:
            entries = self._fn_expectations.setdefault(id(fn), [])
            entries.append((action, name, sql_predicate))
            for record in self._datasets.values():
                if record.get("fn_name") == fn.__name__:
                    record["expectations"] = tuple(entries)
            return fn

        return _decorator

    def table(
        self,
        *,
        name: str,
        comment: str,
        table_properties: Mapping[str, str],
        cluster_by: Sequence[str] = (),
    ) -> Callable[[_TableFn], _TableFn]:
        return self._register(
            dataset_kind="STREAMING_TABLE",
            name=name,
            comment=comment,
            table_properties=table_properties,
            cluster_by=cluster_by,
        )

    def materialized_view(
        self,
        *,
        name: str,
        comment: str,
        table_properties: Mapping[str, str],
        cluster_by: Sequence[str] = (),
    ) -> Callable[[_TableFn], _TableFn]:
        return self._register(
            dataset_kind="MATERIALIZED_VIEW",
            name=name,
            comment=comment,
            table_properties=table_properties,
            cluster_by=cluster_by,
        )

    def expect(self, name: str, sql_predicate: str) -> Callable[[_TableFn], _TableFn]:
        return self._record_expectation("WARN", name, sql_predicate)

    def expect_or_drop(self, name: str, sql_predicate: str) -> Callable[[_TableFn], _TableFn]:
        return self._record_expectation("DROP", name, sql_predicate)

    def expect_or_fail(self, name: str, sql_predicate: str) -> Callable[[_TableFn], _TableFn]:
        return self._record_expectation("FAIL", name, sql_predicate)

    def read(self, table_name: str) -> DataFrame:
        raise RuntimeError(
            f"Offline dry-run adapter cannot execute read({table_name!r}) outside a "
            "Databricks Lakeflow SDP runtime."
        )

    def read_stream(self, table_name: str) -> DataFrame:
        raise RuntimeError(
            f"Offline dry-run adapter cannot execute read_stream({table_name!r}) outside a "
            "Databricks Lakeflow SDP runtime."
        )


def load_pipeline_runtime(
    module_loader: _ModuleLoader | None = None,
) -> DeclarativePipelineRuntimeProtocol:
    """Resolve ``pyspark.pipelines`` (primary), ``dlt`` (fallback), or offline dry-run adapter."""
    loader = module_loader if module_loader is not None else importlib.import_module
    candidates: tuple[Literal["pyspark.pipelines", "dlt"], ...] = ("pyspark.pipelines", "dlt")
    for candidate_name in candidates:
        try:
            module = loader(candidate_name)
        except ModuleNotFoundError:
            continue
        return _DynamicModulePipelineAdapter(module=module, backend_name=candidate_name)
    return OfflineDryRunPipelineAdapter()


def _apply_expectations[TableFn: Callable[[], DataFrame]](
    runtime: DeclarativePipelineRuntimeProtocol,
    expectations: Sequence[LakeflowExpectation],
    fn: TableFn,
) -> TableFn:
    decorated: TableFn = fn
    for exp in expectations:
        if exp.on_violation == "WARN":
            decorated = runtime.expect(exp.name, exp.sql_predicate)(decorated)
        elif exp.on_violation == "DROP":
            decorated = runtime.expect_or_drop(exp.name, exp.sql_predicate)(decorated)
        else:
            decorated = runtime.expect_or_fail(exp.name, exp.sql_predicate)(decorated)
    return decorated


def _build_dataset_callable(
    table_spec: LakeflowTableSpec,
    runtime: DeclarativePipelineRuntimeProtocol,
) -> tuple[Callable[[], DataFrame], _TransformFn | None]:
    name = table_spec.table_name

    if table_spec.layer == "BRONZE":
        return _build_bronze_reader(name), None

    if name == "silver_claims_bitemporal":

        def silver_claims_bitemporal() -> DataFrame:
            return runtime.read_stream("bronze_claims_raw").dropDuplicates(
                ["claim_line_id", "valid_from"]
            )

        return silver_claims_bitemporal, None

    if name == "silver_encounters_clean":

        def silver_encounters_clean() -> DataFrame:
            return runtime.read_stream("bronze_encounters_raw").dropDuplicates(["encounter_id"])

        return silver_encounters_clean, None

    if name == "silver_fee_schedule_current":

        def silver_fee_schedule_current() -> DataFrame:
            return runtime.read("bronze_fee_schedule_raw").dropDuplicates(
                ["payer_provider_key", "effective_from"]
            )

        return silver_fee_schedule_current, None

    if name == "silver_omop_vocabulary":

        def silver_omop_vocabulary() -> DataFrame:
            concepts = runtime.read("bronze_omop_concept_raw").dropDuplicates(
                ["concept_id", "vocabulary_version"]
            )
            ancestors = runtime.read("bronze_omop_concept_ancestor_raw").dropDuplicates(
                ["ancestor_concept_id", "descendant_concept_id"]
            )
            return ancestors.join(
                concepts,
                ancestors["ancestor_concept_id"] == concepts["concept_id"],
                how="inner",
            ).select(
                ancestors["ancestor_concept_id"],
                ancestors["descendant_concept_id"],
                concepts["concept_id"],
                concepts["concept_name"],
                concepts["vocabulary_version"],
            )

        return silver_omop_vocabulary, None

    if name == "gold_omop_ancestor_rollup":

        def gold_omop_ancestor_rollup() -> DataFrame:
            vocab_df = runtime.read("silver_omop_vocabulary")
            concept_df = vocab_df.select(
                F.col("concept_id"),
                F.col("concept_name"),
                F.col("vocabulary_version"),
            ).dropDuplicates(["concept_id", "vocabulary_version"])
            concept_ancestor_df = vocab_df.select(
                F.col("ancestor_concept_id"),
                F.col("descendant_concept_id"),
            ).dropDuplicates(["ancestor_concept_id", "descendant_concept_id"])
            min_cell_size = int(
                _get_spark_conf_str("lakehouse.small_cell_min_size", str(DEFAULT_MIN_CELL_SIZE))
            )
            spec = OmopCohortRollupSpec(
                ancestor_concept_ids=DEFAULT_ANCESTOR_CONCEPT_IDS,
                min_cell_size=min_cell_size,
                vocabulary_version=VOCABULARY_VERSION,
            )
            return transform_omop_ancestor_rollup(
                encounters_df=runtime.read("silver_encounters_clean"),
                claims_df=runtime.read("silver_claims_bitemporal"),
                concept_df=concept_df,
                concept_ancestor_df=concept_ancestor_df,
                spec=spec,
            )

        return gold_omop_ancestor_rollup, transform_omop_ancestor_rollup

    if name == "gold_rcm_bitemporal_close":

        def gold_rcm_bitemporal_close() -> DataFrame:
            as_of_close_month = _get_spark_conf_str(
                "lakehouse.as_of_close_month",
                DEFAULT_CLOSE_MONTH,
            )
            return transform_rcm_bitemporal_close(
                claims_df=runtime.read("silver_claims_bitemporal"),
                as_of_close_month=as_of_close_month,
            )

        return gold_rcm_bitemporal_close, transform_rcm_bitemporal_close

    if name == "gold_rcm_co45_underpayment":

        def gold_rcm_co45_underpayment() -> DataFrame:
            return transform_co45_underpayment(
                claims_df=runtime.read("silver_claims_bitemporal"),
                fee_schedule_df=runtime.read("silver_fee_schedule_current"),
            )

        return gold_rcm_co45_underpayment, transform_co45_underpayment

    raise ValueError(f"Unsupported medallion table specification: {name!r}")


def register_medallion_pipeline(
    runtime: DeclarativePipelineRuntimeProtocol | None = None,
) -> PipelineRegistrationResult:
    """Register all Bronze, Silver, and Gold medallion tables against the active runtime."""
    active_runtime = runtime if runtime is not None else load_pipeline_runtime()
    pipeline_spec = build_lakeflow_pipeline_spec()
    transform_bindings = validate_lakeflow_transform_bindings()
    registered_tables: dict[str, RegisteredPipelineTable] = {}

    for table_spec in pipeline_spec.tables:
        dataset_fn, transform_fn = _build_dataset_callable(table_spec, active_runtime)
        if table_spec.transform_callable_name is not None:
            expected_fn = GOLD_TRANSFORM_CALLABLES.get(table_spec.transform_callable_name)
            if expected_fn is None or transform_fn is not expected_fn:
                raise LookupError(
                    f"Gold table {table_spec.table_name!r} transform mismatch: expected "
                    f"{table_spec.transform_callable_name!r}"
                )

        decorated_fn = _apply_expectations(active_runtime, table_spec.expectations, dataset_fn)
        if table_spec.kind == "MATERIALIZED_VIEW":
            _ = active_runtime.materialized_view(
                name=table_spec.table_name,
                comment=table_spec.description,
                table_properties=table_spec.table_properties,
                cluster_by=table_spec.cluster_by,
            )(decorated_fn)
        else:
            _ = active_runtime.table(
                name=table_spec.table_name,
                comment=table_spec.description,
                table_properties=table_spec.table_properties,
                cluster_by=table_spec.cluster_by,
            )(decorated_fn)

        registered_tables[table_spec.table_name] = RegisteredPipelineTable(
            table_name=table_spec.table_name,
            layer=table_spec.layer,
            kind=table_spec.kind,
            comment=table_spec.description,
            source_tables=table_spec.source_tables,
            cluster_by=table_spec.cluster_by,
            expectations=table_spec.expectations,
            table_properties=dict(table_spec.table_properties),
            transform_callable_name=table_spec.transform_callable_name,
            transform_callable=transform_fn,
            dataset_fn_name=dataset_fn.__name__,
            backend_name=active_runtime.backend_name,
        )

    return PipelineRegistrationResult(
        pipeline_spec=pipeline_spec,
        backend_name=active_runtime.backend_name,
        registered_tables=registered_tables,
        transform_bindings=transform_bindings,
    )


PIPELINE_RUNTIME: DeclarativePipelineRuntimeProtocol = load_pipeline_runtime()
PIPELINE_REGISTRATION: PipelineRegistrationResult = register_medallion_pipeline(PIPELINE_RUNTIME)
PIPELINE_SPEC: LakeflowPipelineSpec = PIPELINE_REGISTRATION.pipeline_spec
TRANSFORM_BINDINGS: dict[str, str] = PIPELINE_REGISTRATION.transform_bindings
REGISTERED_TABLES: dict[str, RegisteredPipelineTable] = PIPELINE_REGISTRATION.registered_tables


__all__ = [
    "DEFAULT_ANCESTOR_CONCEPT_IDS",
    "DEFAULT_CLOSE_MONTH",
    "DEFAULT_MIN_CELL_SIZE",
    "DEFAULT_SOURCE_DATA_ROOT",
    "GOLD_TRANSFORM_CALLABLES",
    "PIPELINE_REGISTRATION",
    "PIPELINE_RUNTIME",
    "PIPELINE_SPEC",
    "REGISTERED_TABLES",
    "TRANSFORM_BINDINGS",
    "DeclarativePipelineRuntimeProtocol",
    "OfflineDryRunPipelineAdapter",
    "PipelineBackendName",
    "PipelineRegistrationResult",
    "RegisteredPipelineTable",
    "load_pipeline_runtime",
    "register_medallion_pipeline",
]
