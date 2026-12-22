"""Pure Pydantic v2 declarative Lakeflow Spark Declarative Pipelines medallion catalog.

Zero ``dlt`` import law: this module declares the Bronze -> Silver -> Gold medallion
topology, data-quality expectations, Liquid Clustering keys, Unity Catalog
``CLUSTER BY AUTO`` target parity metadata, and canonical transform bindings without
importing Databricks-only runtime modules.
"""

from __future__ import annotations

from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.migrations import transforms as migration_transforms
from src.migrations.transforms import (
    CANONICAL_WORKLOAD_IDS,
    WORKLOAD_CO45_UNDERPAYMENT,
    WORKLOAD_OMOP_ROLLUP,
    WORKLOAD_RCM_CLOSE,
    WorkloadId,
)

LakeflowTableKind = Literal["STREAMING_TABLE", "MATERIALIZED_VIEW", "VIEW"]
MedallionLayer = Literal["BRONZE", "SILVER", "GOLD"]
ExpectationAction = Literal["WARN", "DROP", "FAIL"]

_LEGACY_LAYOUT_TOKENS: tuple[str, ...] = (
    "PARTITIONED " + "BY",
    "ZORDER " + "BY",
)


def _empty_str_dict() -> dict[str, str]:
    return {}


class LakeflowExpectation(BaseModel):
    """Declarative Lakeflow data-quality expectation attached to a medallion table."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str = Field(min_length=1)
    sql_predicate: str = Field(min_length=1)
    on_violation: ExpectationAction = "FAIL"
    description: str = Field(min_length=1)


class LakeflowTableSpec(BaseModel):
    """Declarative Bronze, Silver, or Gold Lakeflow table specification."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    table_name: str = Field(min_length=1)
    layer: MedallionLayer
    kind: LakeflowTableKind
    description: str = Field(min_length=1)
    source_tables: tuple[str, ...] = ()
    workload_id: WorkloadId | None = None
    transform_callable_name: str | None = None
    cluster_by: tuple[str, ...] = ()
    primary_keys: tuple[str, ...] = ()
    expectations: tuple[LakeflowExpectation, ...] = ()
    table_properties: dict[str, str] = Field(default_factory=_empty_str_dict)

    @model_validator(mode="after")
    def _validate_table_spec(self) -> Self:
        if len(set(self.cluster_by)) != len(self.cluster_by):
            raise ValueError(f"cluster_by contains duplicate columns for {self.table_name!r}")
        if len(set(self.primary_keys)) != len(self.primary_keys):
            raise ValueError(f"primary_keys contains duplicate columns for {self.table_name!r}")

        searchable_texts = [
            self.description,
            *self.table_properties.keys(),
            *self.table_properties.values(),
        ]
        for text in searchable_texts:
            upper_text = text.upper()
            for token in _LEGACY_LAYOUT_TOKENS:
                if token in upper_text:
                    raise ValueError(
                        f"Legacy layout directive {token!r} is forbidden in {self.table_name!r}; "
                        "use Liquid Clustering (cluster_by) and Unity Catalog CLUSTER BY AUTO"
                    )

        if self.layer == "SILVER" and not self.source_tables:
            raise ValueError(f"Silver table {self.table_name!r} must declare source_tables")
        if self.layer == "GOLD":
            if not self.source_tables:
                raise ValueError(f"Gold table {self.table_name!r} must declare source_tables")
            if self.workload_id is None:
                raise ValueError(f"Gold table {self.table_name!r} must declare workload_id")
            if not self.transform_callable_name:
                raise ValueError(
                    f"Gold table {self.table_name!r} must declare transform_callable_name"
                )
        return self


class LakeflowPipelineSpec(BaseModel):
    """Declarative Lakeflow medallion pipeline specification for local and Unity Catalog targets."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    pipeline_name: str = Field(min_length=1)
    target_catalog: str = Field(min_length=1)
    target_schema: str = Field(min_length=1)
    spark_conf: dict[str, str]
    unity_catalog_clustering_policy: str = Field(min_length=1)
    tables: tuple[LakeflowTableSpec, ...]

    @model_validator(mode="after")
    def _validate_pipeline_topology(self) -> Self:
        table_names = [table.table_name for table in self.tables]
        if len(set(table_names)) != len(table_names):
            raise ValueError("LakeflowPipelineSpec contains duplicate table_name entries")

        known_tables = set(table_names)
        for table in self.tables:
            for upstream in table.source_tables:
                if upstream not in known_tables:
                    raise ValueError(
                        f"Table {table.table_name!r} references unknown upstream table {upstream!r}"
                    )

        present_layers = {table.layer for table in self.tables}
        expected_layers: set[MedallionLayer] = {"BRONZE", "SILVER", "GOLD"}
        if present_layers != expected_layers:
            raise ValueError(
                f"LakeflowPipelineSpec must include all layers {sorted(expected_layers)}, "
                f"got {sorted(present_layers)}"
            )

        gold_workloads = {
            table.workload_id
            for table in self.tables
            if table.layer == "GOLD" and table.workload_id is not None
        }
        missing_workloads = [w for w in CANONICAL_WORKLOAD_IDS if w not in gold_workloads]
        if missing_workloads:
            raise ValueError(
                f"LakeflowPipelineSpec is missing canonical Gold workloads: {missing_workloads}"
            )
        return self


def build_lakeflow_pipeline_spec() -> LakeflowPipelineSpec:
    """Build the canonical Bronze -> Silver -> Gold Lakeflow pipeline catalog."""
    tables: tuple[LakeflowTableSpec, ...] = (
        LakeflowTableSpec(
            table_name="bronze_claims_raw",
            layer="BRONZE",
            kind="STREAMING_TABLE",
            description=(
                "Raw monthly synthetic RCM claim ledger ingestion from claims_monthly Parquet "
                "drops preserving DECIMAL(18, 2) monetary columns and UTC timestamps."
            ),
            primary_keys=("claim_line_id", "valid_from"),
            expectations=(
                LakeflowExpectation(
                    name="synthetic_claim_prefix",
                    sql_predicate="claim_line_id LIKE 'SYN-CLM-%'",
                    on_violation="FAIL",
                    description="Enforce zero-PHI synthetic claim line identifier prefix.",
                ),
            ),
            table_properties={
                "quality": "bronze",
                "lakehouse.monetary_precision": "DECIMAL(18,2)",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
        LakeflowTableSpec(
            table_name="bronze_encounters_raw",
            layer="BRONZE",
            kind="STREAMING_TABLE",
            description=(
                "Raw synthetic clinical encounters ingestion linked to OMOP standard concepts "
                "with UTC admit and discharge timestamps."
            ),
            primary_keys=("encounter_id",),
            expectations=(
                LakeflowExpectation(
                    name="synthetic_encounter_prefix",
                    sql_predicate="encounter_id LIKE 'SYN-ENC-%'",
                    on_violation="FAIL",
                    description="Enforce zero-PHI synthetic encounter identifier prefix.",
                ),
            ),
            table_properties={
                "quality": "bronze",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
        LakeflowTableSpec(
            table_name="bronze_fee_schedule_raw",
            layer="BRONZE",
            kind="STREAMING_TABLE",
            description=(
                "Raw payer-provider contracted fee schedules and underpayment tolerances "
                "with DECIMAL(18, 2) currency precision."
            ),
            primary_keys=("payer_provider_key", "effective_from"),
            table_properties={
                "quality": "bronze",
                "lakehouse.monetary_precision": "DECIMAL(18,2)",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
        LakeflowTableSpec(
            table_name="bronze_omop_concept_raw",
            layer="BRONZE",
            kind="STREAMING_TABLE",
            description="Raw OMOP CDM standard vocabulary concepts table.",
            primary_keys=("concept_id", "vocabulary_version"),
            table_properties={
                "quality": "bronze",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
        LakeflowTableSpec(
            table_name="bronze_omop_concept_ancestor_raw",
            layer="BRONZE",
            kind="STREAMING_TABLE",
            description="Raw OMOP CDM concept-ancestor transitive hierarchy closure table.",
            primary_keys=("ancestor_concept_id", "descendant_concept_id"),
            table_properties={
                "quality": "bronze",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
        LakeflowTableSpec(
            table_name="silver_claims_bitemporal",
            layer="SILVER",
            kind="STREAMING_TABLE",
            description=(
                "Bi-temporal SCD-2 RCM claim ledger maintained via single-commit atomic Delta "
                "MERGE on (claim_line_id, valid_from) with Liquid Clustering on "
                "(close_month, payer_id, clinic_id) for OSS Delta and Unity Catalog "
                "CLUSTER BY AUTO target parity on Databricks Managed Delta."
            ),
            source_tables=("bronze_claims_raw",),
            cluster_by=("close_month", "payer_id", "clinic_id"),
            primary_keys=("claim_line_id", "valid_from"),
            expectations=(
                LakeflowExpectation(
                    name="synthetic_claim_and_patient_prefixes",
                    sql_predicate=(
                        "claim_line_id LIKE 'SYN-CLM-%' AND synthetic_patient_id LIKE 'SYN-PAT-%'"
                    ),
                    on_violation="FAIL",
                    description="Guarantee zero-PHI synthetic prefixes on every Silver claim row.",
                ),
                LakeflowExpectation(
                    name="posting_on_or_after_service_date",
                    sql_predicate="posting_date >= service_date",
                    on_violation="FAIL",
                    description="Enforce posting_date >= service_date temporal invariant.",
                ),
                LakeflowExpectation(
                    name="valid_bitemporal_window",
                    sql_predicate="valid_to IS NULL OR valid_to >= valid_from",
                    on_violation="FAIL",
                    description="Enforce valid_to IS NULL or valid_to >= valid_from SCD-2 window.",
                ),
                LakeflowExpectation(
                    name="non_negative_decimal_balances",
                    sql_predicate=(
                        "billed_amount >= CAST(0.00 AS DECIMAL(18, 2)) "
                        "AND allowed_amount >= CAST(0.00 AS DECIMAL(18, 2)) "
                        "AND paid_amount >= CAST(0.00 AS DECIMAL(18, 2))"
                    ),
                    on_violation="FAIL",
                    description="Enforce exact DECIMAL(18, 2) non-negative monetary balances.",
                ),
            ),
            table_properties={
                "quality": "silver",
                "delta.enableChangeDataFeed": "true",
                "delta.enableDeletionVectors": "true",
                "lakehouse.monetary_precision": "DECIMAL(18,2)",
                "lakehouse.scd_type": "SCD2_BITEMPORAL_SINGLE_COMMIT_MERGE",
                "lakehouse.clustering.local_keys": "close_month,payer_id,clinic_id",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
        LakeflowTableSpec(
            table_name="silver_encounters_clean",
            layer="SILVER",
            kind="STREAMING_TABLE",
            description=(
                "Conformed clinical encounters validated for UTC admit/discharge ordering "
                "with Liquid Clustering and Unity Catalog CLUSTER BY AUTO target parity."
            ),
            source_tables=("bronze_encounters_raw",),
            cluster_by=("primary_concept_id", "care_setting", "clinic_id"),
            primary_keys=("encounter_id",),
            expectations=(
                LakeflowExpectation(
                    name="discharge_on_or_after_admit",
                    sql_predicate="discharge_ts >= admit_ts",
                    on_violation="FAIL",
                    description="Enforce discharge_ts >= admit_ts encounter interval invariant.",
                ),
                LakeflowExpectation(
                    name="positive_primary_concept_id",
                    sql_predicate="primary_concept_id > 0",
                    on_violation="FAIL",
                    description="Enforce positive OMOP standard concept identifier.",
                ),
            ),
            table_properties={
                "quality": "silver",
                "delta.enableDeletionVectors": "true",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
        LakeflowTableSpec(
            table_name="silver_fee_schedule_current",
            layer="SILVER",
            kind="MATERIALIZED_VIEW",
            description=(
                "Validated payer-provider fee schedule dimension with effective date bounds "
                "and Unity Catalog CLUSTER BY AUTO target parity."
            ),
            source_tables=("bronze_fee_schedule_raw",),
            cluster_by=("payer_provider_key", "effective_from"),
            primary_keys=("payer_provider_key", "effective_from"),
            expectations=(
                LakeflowExpectation(
                    name="valid_fee_effective_window",
                    sql_predicate="effective_to >= effective_from",
                    on_violation="FAIL",
                    description="Enforce effective_to >= effective_from fee schedule bounds.",
                ),
            ),
            table_properties={
                "quality": "silver",
                "lakehouse.monetary_precision": "DECIMAL(18,2)",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
        LakeflowTableSpec(
            table_name="silver_omop_vocabulary",
            layer="SILVER",
            kind="MATERIALIZED_VIEW",
            description=(
                "Deduplicated OMOP vocabulary concept and ancestor hierarchy lookup view "
                "with Unity Catalog CLUSTER BY AUTO target parity."
            ),
            source_tables=("bronze_omop_concept_raw", "bronze_omop_concept_ancestor_raw"),
            cluster_by=("ancestor_concept_id", "descendant_concept_id"),
            primary_keys=("ancestor_concept_id", "descendant_concept_id"),
            expectations=(
                LakeflowExpectation(
                    name="positive_hierarchy_concept_ids",
                    sql_predicate="ancestor_concept_id > 0 AND descendant_concept_id > 0",
                    on_violation="FAIL",
                    description="Enforce positive OMOP concept identifiers across DAG edges.",
                ),
            ),
            table_properties={
                "quality": "silver",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
        LakeflowTableSpec(
            table_name="gold_omop_ancestor_rollup",
            layer="GOLD",
            kind="MATERIALIZED_VIEW",
            description=(
                "Privacy-preserving OMOP concept-ancestor cohort rollups enforcing small-cell "
                "suppression (min_cell_size=10) and exact DECIMAL(18, 2) active patient spend, "
                "targeting Unity Catalog CLUSTER BY AUTO parity."
            ),
            source_tables=(
                "silver_encounters_clean",
                "silver_claims_bitemporal",
                "silver_omop_vocabulary",
            ),
            workload_id=WORKLOAD_OMOP_ROLLUP,
            transform_callable_name="transform_omop_ancestor_rollup",
            cluster_by=("ancestor_concept_id",),
            primary_keys=("ancestor_concept_id",),
            expectations=(
                LakeflowExpectation(
                    name="small_cell_suppression_enforced",
                    sql_predicate=(
                        "(suppressed = true AND distinct_patient_count IS NULL) "
                        "OR (suppressed = false AND distinct_patient_count IS NOT NULL)"
                    ),
                    on_violation="FAIL",
                    description="Guarantee suppressed cells emit NULL distinct_patient_count.",
                ),
            ),
            table_properties={
                "quality": "gold",
                "lakehouse.workload_id": WORKLOAD_OMOP_ROLLUP,
                "lakehouse.small_cell_min_size": "10",
                "lakehouse.monetary_precision": "DECIMAL(18,2)",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
        LakeflowTableSpec(
            table_name="gold_rcm_bitemporal_close",
            layer="GOLD",
            kind="MATERIALIZED_VIEW",
            description=(
                "Non-retroactive point-in-time monthly RCM financial close balances aggregated "
                "from silver_claims_bitemporal with exact DECIMAL(18, 2) totals and Unity Catalog "
                "CLUSTER BY AUTO target parity."
            ),
            source_tables=("silver_claims_bitemporal",),
            workload_id=WORKLOAD_RCM_CLOSE,
            transform_callable_name="transform_rcm_bitemporal_close",
            cluster_by=("as_of_close_month", "clinic_id", "payer_id"),
            primary_keys=("as_of_close_month", "service_month", "clinic_id", "payer_id"),
            expectations=(
                LakeflowExpectation(
                    name="positive_claim_line_count",
                    sql_predicate="claim_line_count > 0",
                    on_violation="FAIL",
                    description="Every emitted close cohort row must represent >= 1 claim line.",
                ),
                LakeflowExpectation(
                    name="non_negative_co45_underpayment",
                    sql_predicate=(
                        "total_co45_underpayment_amount >= CAST(0.00 AS DECIMAL(18, 2))"
                    ),
                    on_violation="FAIL",
                    description="CO-45 underpayment totals must be non-negative DECIMAL(18, 2).",
                ),
            ),
            table_properties={
                "quality": "gold",
                "lakehouse.workload_id": WORKLOAD_RCM_CLOSE,
                "lakehouse.bitemporal_non_retroactive": "true",
                "lakehouse.monetary_precision": "DECIMAL(18,2)",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
        LakeflowTableSpec(
            table_name="gold_rcm_co45_underpayment",
            layer="GOLD",
            kind="MATERIALIZED_VIEW",
            description=(
                "Active CO-45 underpayment isolation joined against effective payer-provider "
                "fee schedule tolerances with exact DECIMAL(18, 2) totals and Unity Catalog "
                "CLUSTER BY AUTO target parity."
            ),
            source_tables=("silver_claims_bitemporal", "silver_fee_schedule_current"),
            workload_id=WORKLOAD_CO45_UNDERPAYMENT,
            transform_callable_name="transform_co45_underpayment",
            cluster_by=("close_month", "payer_id", "provider_id"),
            primary_keys=("close_month", "payer_id", "provider_id", "payer_provider_key"),
            expectations=(
                LakeflowExpectation(
                    name="exceeds_tolerance_bounded_by_underpaid_count",
                    sql_predicate="exceeds_tolerance_claim_count <= underpaid_claim_count",
                    on_violation="FAIL",
                    description=(
                        "Claims exceeding tolerance cannot exceed total underpaid claims."
                    ),
                ),
                LakeflowExpectation(
                    name="positive_co45_underpayment_amount",
                    sql_predicate=("total_co45_underpayment_amount > CAST(0.00 AS DECIMAL(18, 2))"),
                    on_violation="FAIL",
                    description="Emitted CO-45 underpayment groups must carry positive shortfall.",
                ),
            ),
            table_properties={
                "quality": "gold",
                "lakehouse.workload_id": WORKLOAD_CO45_UNDERPAYMENT,
                "lakehouse.monetary_precision": "DECIMAL(18,2)",
                "lakehouse.clustering.unity_catalog_target": "CLUSTER BY AUTO",
            },
        ),
    )

    return LakeflowPipelineSpec(
        pipeline_name="lakehouse_healthcare_rcm_omop_medallion",
        target_catalog="healthcare_lakehouse",
        target_schema="rcm_omop_medallion",
        spark_conf={
            "spark.sql.ansi.enabled": "true",
            "spark.sql.session.timeZone": "UTC",
            "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",
        },
        unity_catalog_clustering_policy=(
            "OSS Delta declares explicit Liquid Clustering keys via cluster_by; Databricks "
            "Unity Catalog Managed Delta deployments target CLUSTER BY AUTO parity with zero "
            "legacy static partitioning or manual Z-ordering."
        ),
        tables=tables,
    )


def get_lakeflow_table_specs() -> tuple[LakeflowTableSpec, ...]:
    """Return all declared Bronze, Silver, and Gold Lakeflow table specifications."""
    return build_lakeflow_pipeline_spec().tables


def validate_lakeflow_transform_bindings() -> dict[str, str]:
    """Resolve every Gold table's transform_callable_name against src.migrations.transforms."""
    bindings: dict[str, str] = {}
    for table in get_lakeflow_table_specs():
        if table.layer != "GOLD":
            continue
        callable_name = table.transform_callable_name
        if not callable_name:
            raise ValueError(f"Gold table {table.table_name!r} is missing transform_callable_name")
        target_obj: object = getattr(migration_transforms, callable_name, None)
        if not callable(target_obj):
            raise LookupError(
                f"Gold table {table.table_name!r} references missing or non-callable transform "
                f"{callable_name!r} in src.migrations.transforms"
            )
        bindings[table.table_name] = callable_name

    if len(bindings) != len(CANONICAL_WORKLOAD_IDS):
        raise ValueError(
            f"Expected {len(CANONICAL_WORKLOAD_IDS)} Gold transform bindings, got {len(bindings)}"
        )
    return bindings


__all__ = [
    "ExpectationAction",
    "LakeflowExpectation",
    "LakeflowPipelineSpec",
    "LakeflowTableKind",
    "LakeflowTableSpec",
    "MedallionLayer",
    "build_lakeflow_pipeline_spec",
    "get_lakeflow_table_specs",
    "validate_lakeflow_transform_bindings",
]
