"""UTC DuckDB analytics service, parity/benchmark receipt loaders, and parity export CLI.

Zero-Spark HTTP Law: HTTP/query service methods execute exclusively over pre-generated
Parquet/JSON artifacts in UTC DuckDB and NEVER create or invoke a SparkSession.
SparkSession execution exists strictly inside the offline CLI entrypoint
``--export-parity-receipts`` with explicit ``try/finally: spark.stop()`` teardown.
"""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import argparse
import json
import re
import tempfile
import threading
from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Literal, cast

import duckdb
from pydantic import BaseModel, ConfigDict, Field

from src.app.identity import enforce_clinic_payer_scope
from src.benchmarks.plan_inspector import assert_sanitized_text_clean, parse_execution_plan
from src.contracts.schemas import (
    BenchmarkRunReceipt,
    BenchmarkScenarioId,
    BenchmarkVariant,
    CareSetting,
    DataProfile,
    MoneyDecimal,
    OboPrincipalContext,
    OmopRollupRow,
    ParityVerificationReport,
)
from src.data_gen.generator import build_scale_spec, generate_dataset
from src.data_gen.omop_vocab import OMOP_ROOT_CONCEPTS, VOCABULARY_VERSION
from src.migrations.lakeflow_spec import LakeflowPipelineSpec, build_lakeflow_pipeline_spec

REPO_ROOT: Path = Path(__file__).resolve().parents[2]
DEFAULT_CI_MINI_DATA_DIR: Path = REPO_ROOT / "data" / "generated" / "ci_mini"
DEFAULT_PARITY_RECEIPTS_PATH: Path = (
    REPO_ROOT / "docs" / "migrations" / "parity_ci_mini_receipts.json"
)
DEFAULT_BENCHMARK_RECEIPTS_PATH: Path = (
    REPO_ROOT / "docs" / "benchmarks" / "benchmark_1m_receipts.json"
)
DEFAULT_EXPLAIN_PLANS_DIR: Path = REPO_ROOT / "docs" / "benchmarks" / "plans"

MIN_PRIVACY_CELL_SIZE = 10
_ZERO_MONEY = Decimal("0.00")
_TWO_DP = Decimal("0.01")
_CLOSE_MONTH_RE = re.compile(r"^([0-9]{4})-(0[1-9]|1[0-2])$")
_VALID_CARE_SETTINGS: frozenset[str] = frozenset({"INPATIENT", "OUTPATIENT", "ED"})
_DEFAULT_ANCESTOR_CONCEPT_IDS: tuple[int, ...] = tuple(
    concept_id for concept_id, _, _ in OMOP_ROOT_CONCEPTS
)

_SCENARIO_BY_PREFIX: tuple[tuple[str, BenchmarkScenarioId], ...] = (
    ("s1_join_skew_", "S1_JOIN_SKEW"),
    ("s2_dimension_broadcast_", "S2_DIMENSION_BROADCAST"),
    ("s3_delta_liquid_merge_", "S3_DELTA_LIQUID_MERGE"),
    ("s4_window_analytics_", "S4_WINDOW_ANALYTICS"),
)
_VALID_VARIANTS: frozenset[str] = frozenset(
    {
        "baseline",
        "salted",
        "aqe_skew",
        "broadcast",
        "static_partition",
        "liquid_merge",
        "optimized_window",
    }
)


class ParityOverviewResponse(BaseModel):
    """Combined parity verification receipts and live Lakeflow medallion catalog."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    data_profile: DataProfile = "ci_mini"
    all_passed: bool
    workloads: tuple[ParityVerificationReport, ...]
    lakeflow_pipeline: LakeflowPipelineSpec


class OmopCohortQueryResponse(BaseModel):
    """RLS-scoped OMOP concept-ancestor cohort rollup response with small-cell suppression."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    principal_email: str
    auth_mode: Literal["DATABRICKS_OBO", "LOCAL_DEV_MOCK"]
    vocabulary_version: str
    min_cell_size: int = Field(ge=MIN_PRIVACY_CELL_SIZE)
    care_setting_filter: CareSetting | None
    applied_clinic_ids: tuple[str, ...]
    applied_payer_ids: tuple[str, ...]
    suppressed_cohort_count: int = Field(ge=0)
    total_encounter_count: int = Field(ge=0)
    total_paid_amount: MoneyDecimal
    rows: tuple[OmopRollupRow, ...]


class RcmCloseRow(BaseModel):
    """Single bi-temporal RCM monthly close aggregate row with exact Decimal(18, 2) balances."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    as_of_close_month: str
    service_month: str
    clinic_id: str
    payer_id: str
    claim_line_count: int = Field(ge=0)
    total_billed_amount: MoneyDecimal
    total_allowed_amount: MoneyDecimal
    total_paid_amount: MoneyDecimal
    total_contractual_adj_amount: MoneyDecimal
    total_co45_underpayment_amount: MoneyDecimal


class RcmCloseQueryResponse(BaseModel):
    """RLS-scoped bi-temporal RCM monthly close analytics response."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    principal_email: str
    auth_mode: Literal["DATABRICKS_OBO", "LOCAL_DEV_MOCK"]
    as_of_close_month: str
    available_close_months: tuple[str, ...]
    available_clinics: tuple[str, ...]
    available_payers: tuple[str, ...]
    applied_clinic_ids: tuple[str, ...]
    applied_payer_ids: tuple[str, ...]
    row_count: int = Field(ge=0)
    total_claim_lines: int = Field(ge=0)
    total_billed_amount: MoneyDecimal
    total_allowed_amount: MoneyDecimal
    total_paid_amount: MoneyDecimal
    total_contractual_adj_amount: MoneyDecimal
    total_co45_underpayment_amount: MoneyDecimal
    rows: tuple[RcmCloseRow, ...]


class Co45UnderpaymentRow(BaseModel):
    """Single active CO-45 underpayment row joined against fee-schedule tolerances."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    close_month: str
    payer_id: str
    provider_id: str
    payer_provider_key: str
    underpaid_claim_count: int = Field(ge=0)
    exceeds_tolerance_claim_count: int = Field(ge=0)
    total_billed_amount: MoneyDecimal
    total_allowed_amount: MoneyDecimal
    total_paid_amount: MoneyDecimal
    total_contractual_adj_amount: MoneyDecimal
    total_co45_underpayment_amount: MoneyDecimal


class Co45UnderpaymentQueryResponse(BaseModel):
    """RLS-scoped CO-45 underpayment analytics response."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    principal_email: str
    auth_mode: Literal["DATABRICKS_OBO", "LOCAL_DEV_MOCK"]
    close_month_filter: str | None
    available_close_months: tuple[str, ...]
    applied_clinic_ids: tuple[str, ...]
    applied_payer_ids: tuple[str, ...]
    row_count: int = Field(ge=0)
    total_underpaid_claims: int = Field(ge=0)
    total_exceeds_tolerance_claims: int = Field(ge=0)
    total_billed_amount: MoneyDecimal
    total_allowed_amount: MoneyDecimal
    total_paid_amount: MoneyDecimal
    total_contractual_adj_amount: MoneyDecimal
    total_co45_underpayment_amount: MoneyDecimal
    rows: tuple[Co45UnderpaymentRow, ...]


class SanitizedExplainPlan(BaseModel):
    """Verified sanitized Spark EXPLAIN FORMATTED physical plan artifact."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    plan_id: str
    filename: str
    scenario_id: BenchmarkScenarioId
    variant: BenchmarkVariant
    sanitized_plan_text: str
    physical_plan_operators: tuple[str, ...]
    is_final_plan: bool
    exchange_count: int = Field(ge=0)
    broadcast_exchange_count: int = Field(ge=0)
    has_skew_split_marker: bool


class BenchmarkSummaryResponse(BaseModel):
    """Benchmark 1.2M receipts summary paired with available sanitized EXPLAIN plan IDs."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    data_profile: DataProfile = "benchmark_1m"
    receipt_count: int = Field(ge=0)
    receipts: tuple[BenchmarkRunReceipt, ...]
    available_plan_ids: tuple[str, ...]


def _compute_close_month_cutoff_utc(as_of_close_month: str) -> datetime:
    match = _CLOSE_MONTH_RE.fullmatch(as_of_close_month)
    if match is None:
        raise ValueError(
            f"close_month must match YYYY-MM with month 01..12; got {as_of_close_month!r}"
        )
    year = int(match.group(1))
    month = int(match.group(2))
    if year < 1:
        raise ValueError(f"close_month year must be >= 0001; got {as_of_close_month!r}")
    if month == 12:
        return datetime(year + 1, 1, 1, 0, 0, 0, tzinfo=UTC)
    return datetime(year, month + 1, 1, 0, 0, 0, tzinfo=UTC)


def _quantize_money(value: object, field_name: str) -> Decimal:
    if not isinstance(value, Decimal):
        raise TypeError(f"Expected exact Decimal for {field_name}, got {type(value).__name__}")
    quantized = value.quantize(_TWO_DP)
    return _ZERO_MONEY if quantized == _ZERO_MONEY else quantized


def _open_utc_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone = 'UTC'")
    tz_rows = con.execute("SELECT current_setting('TimeZone')").fetchall()
    if not tz_rows or str(tz_rows[0][0]) != "UTC":
        con.close()
        raise RuntimeError(f"Expected DuckDB TimeZone='UTC', got {tz_rows!r}")
    return con


def _parse_plan_filename(filename: str) -> tuple[str, BenchmarkScenarioId, BenchmarkVariant] | None:
    suffix = ".explain.txt"
    if not filename.endswith(suffix):
        return None
    plan_id = filename[: -len(suffix)]
    for prefix, scenario_id in _SCENARIO_BY_PREFIX:
        if plan_id.startswith(prefix):
            variant_str = plan_id[len(prefix) :]
            if variant_str in _VALID_VARIANTS:
                return plan_id, scenario_id, cast(BenchmarkVariant, variant_str)
    return None


class LakehouseAnalyticsService:
    """UTC DuckDB analytics and artifact service for FastAPI routes (zero SparkSession)."""

    def __init__(
        self,
        *,
        data_dir: Path | None = None,
        parity_receipts_path: Path | None = None,
        benchmark_receipts_path: Path | None = None,
        explain_plans_dir: Path | None = None,
        seed: int = 202701,
    ) -> None:
        self._data_dir: Path = data_dir if data_dir is not None else DEFAULT_CI_MINI_DATA_DIR
        self._parity_receipts_path: Path = (
            parity_receipts_path
            if parity_receipts_path is not None
            else DEFAULT_PARITY_RECEIPTS_PATH
        )
        self._benchmark_receipts_path: Path = (
            benchmark_receipts_path
            if benchmark_receipts_path is not None
            else DEFAULT_BENCHMARK_RECEIPTS_PATH
        )
        self._explain_plans_dir: Path = (
            explain_plans_dir if explain_plans_dir is not None else DEFAULT_EXPLAIN_PLANS_DIR
        )
        self._seed: int = seed
        self._data_lock: threading.Lock = threading.Lock()

    @property
    def data_dir(self) -> Path:
        """Return the directory housing deterministic ci_mini Parquet files."""
        return self._data_dir

    def _has_complete_ci_mini_dataset(self) -> bool:
        required_files = (
            self._data_dir / "encounters.parquet",
            self._data_dir / "fee_schedule.parquet",
            self._data_dir / "concept.parquet",
            self._data_dir / "concept_ancestor.parquet",
        )
        if not all(path.is_file() for path in required_files):
            return False
        claims_root = self._data_dir / "claims_monthly"
        if not claims_root.is_dir():
            return False
        return any(path.is_file() for path in claims_root.rglob("*.parquet"))

    def ensure_data_ready(self) -> Path:
        """Ensure deterministic ci_mini Parquet data exists, auto-generating if absent."""
        if self._has_complete_ci_mini_dataset():
            return self._data_dir

        with self._data_lock:
            if self._has_complete_ci_mini_dataset():
                return self._data_dir

            resolved_target = self._data_dir.resolve()
            leaf_dir = Path(resolved_target.name)
            spec = build_scale_spec("ci_mini", leaf_dir, seed=self._seed)
            _ = generate_dataset(spec, base_dir=resolved_target.parent)
            return self._data_dir

    def _discover_claims_files(self) -> tuple[list[Path], tuple[str, ...]]:
        data_dir = self.ensure_data_ready()
        claims_root = data_dir / "claims_monthly"
        parquet_files = sorted(path for path in claims_root.rglob("*.parquet") if path.is_file())
        if not parquet_files:
            raise FileNotFoundError(f"No claims Parquet files found under {claims_root}")

        close_months: list[str] = []
        for entry in sorted(claims_root.iterdir(), key=lambda p: p.name):
            if entry.is_dir() and entry.name.startswith("close_month="):
                month_label = entry.name.split("=", 1)[1]
                if _CLOSE_MONTH_RE.fullmatch(month_label):
                    close_months.append(month_label)
        return parquet_files, tuple(close_months)

    def load_parity_receipts(self) -> list[ParityVerificationReport]:
        """Load and validate C4 ParityVerificationReport receipts from JSON."""
        if not self._parity_receipts_path.is_file():
            raise FileNotFoundError(
                f"Parity receipts artifact not found: {self._parity_receipts_path}"
            )
        raw_obj: object = json.loads(self._parity_receipts_path.read_text(encoding="utf-8"))
        if not isinstance(raw_obj, list):
            raise ValueError("Parity receipts JSON must be a list of ParityVerificationReport")
        return [
            ParityVerificationReport.model_validate(item) for item in cast(list[object], raw_obj)
        ]

    def get_lakeflow_pipeline_spec(self) -> LakeflowPipelineSpec:
        """Return the live declarative Lakeflow medallion pipeline catalog."""
        return build_lakeflow_pipeline_spec()

    def get_parity_overview(self) -> ParityOverviewResponse:
        """Return validated ci_mini parity receipts paired with the live Lakeflow catalog."""
        reports = tuple(self.load_parity_receipts())
        all_passed = bool(reports) and all(report.passed for report in reports)
        return ParityOverviewResponse(
            data_profile="ci_mini",
            all_passed=all_passed,
            workloads=reports,
            lakeflow_pipeline=self.get_lakeflow_pipeline_spec(),
        )

    def query_omop_cohort_rollup(
        self,
        principal: OboPrincipalContext,
        *,
        care_setting: CareSetting | None = None,
        clinic_id: str | None = None,
        payer_id: str | None = None,
        min_cell_size: int = MIN_PRIVACY_CELL_SIZE,
        ancestor_concept_ids: Sequence[int] | None = None,
    ) -> OmopCohortQueryResponse:
        """Execute RLS-scoped OMOP concept-ancestor cohort rollup in UTC DuckDB."""
        if isinstance(min_cell_size, bool) or min_cell_size < MIN_PRIVACY_CELL_SIZE:
            raise ValueError(
                f"min_cell_size must be an integer >= {MIN_PRIVACY_CELL_SIZE} for small-cell "
                "privacy suppression"
            )
        if care_setting is not None and care_setting not in _VALID_CARE_SETTINGS:
            raise ValueError(
                f"Unsupported care_setting {care_setting!r}; expected one of "
                f"{sorted(_VALID_CARE_SETTINGS)}"
            )

        effective_clinics, effective_payers = enforce_clinic_payer_scope(
            principal,
            clinic_id=clinic_id,
            payer_id=payer_id,
        )

        requested_ancestors = (
            list(_DEFAULT_ANCESTOR_CONCEPT_IDS)
            if ancestor_concept_ids is None
            else list(dict.fromkeys(int(cid) for cid in ancestor_concept_ids))
        )
        if not requested_ancestors or any(cid <= 0 for cid in requested_ancestors):
            raise ValueError("ancestor_concept_ids must contain positive integers")

        # Fail closed with zero data rows when principal has empty clinic or payer scope.
        if not effective_clinics or not effective_payers:
            return OmopCohortQueryResponse(
                principal_email=principal.user_email,
                auth_mode=principal.auth_mode,
                vocabulary_version=VOCABULARY_VERSION,
                min_cell_size=min_cell_size,
                care_setting_filter=care_setting,
                applied_clinic_ids=effective_clinics,
                applied_payer_ids=effective_payers,
                suppressed_cohort_count=0,
                total_encounter_count=0,
                total_paid_amount=_ZERO_MONEY,
                rows=(),
            )

        data_dir = self.ensure_data_ready()
        claims_files, _ = self._discover_claims_files()

        sql_query = """
        WITH requested_ancestors AS (
            SELECT DISTINCT
                CAST(unnested.ancestor_id AS BIGINT) AS ancestor_concept_id
            FROM (
                SELECT UNNEST(CAST($ancestor_concept_ids AS BIGINT[])) AS ancestor_id
            ) AS unnested
        )
        , anchors AS (
            SELECT
                CAST(c.concept_id AS BIGINT) AS ancestor_concept_id
                , CAST(MIN(c.concept_name) AS VARCHAR) AS ancestor_concept_name
            FROM concept AS c
            INNER JOIN requested_ancestors AS ra
                ON CAST(c.concept_id AS BIGINT) = ra.ancestor_concept_id
            WHERE c.vocabulary_version = CAST($vocabulary_version AS VARCHAR)
            GROUP BY
                CAST(c.concept_id AS BIGINT)
        )
        , edges AS (
            SELECT DISTINCT
                CAST(ca.ancestor_concept_id AS BIGINT) AS ancestor_concept_id
                , CAST(ca.descendant_concept_id AS BIGINT) AS descendant_concept_id
            FROM concept_ancestor AS ca
            INNER JOIN requested_ancestors AS ra
                ON CAST(ca.ancestor_concept_id AS BIGINT) = ra.ancestor_concept_id
        )
        , scoped_encounters AS (
            SELECT
                CAST(e.encounter_id AS VARCHAR) AS encounter_id
                , CAST(e.synthetic_patient_id AS VARCHAR) AS synthetic_patient_id
                , CAST(e.primary_concept_id AS BIGINT) AS primary_concept_id
            FROM encounters AS e
            WHERE e.clinic_id = ANY(CAST($allowed_clinics AS VARCHAR[]))
                AND e.payer_id = ANY(CAST($allowed_payers AS VARCHAR[]))
                AND (
                    CAST($care_setting_filter AS VARCHAR) IS NULL
                    OR e.care_setting = CAST($care_setting_filter AS VARCHAR)
                )
        )
        , matched_encounters AS (
            SELECT
                ed.ancestor_concept_id
                , ed.descendant_concept_id
                , se.synthetic_patient_id
                , se.encounter_id
            FROM edges AS ed
            INNER JOIN scoped_encounters AS se
                ON ed.descendant_concept_id = se.primary_concept_id
        )
        , encounter_metrics AS (
            SELECT
                me.ancestor_concept_id
                , CAST(COUNT(DISTINCT me.descendant_concept_id) AS BIGINT)
                    AS matched_descendant_concepts
                , CAST(COUNT(DISTINCT me.synthetic_patient_id) AS BIGINT) AS raw_patient_count
                , CAST(COUNT(DISTINCT me.encounter_id) AS BIGINT) AS encounter_count
            FROM matched_encounters AS me
            GROUP BY
                me.ancestor_concept_id
        )
        , patient_active_paid AS (
            SELECT
                CAST(cl.synthetic_patient_id AS VARCHAR) AS synthetic_patient_id
                , CAST(
                    SUM(CAST(cl.paid_amount AS DECIMAL(18, 2)))
                    AS DECIMAL(18, 2)
                ) AS patient_paid_amount
            FROM claims AS cl
            WHERE cl.valid_to IS NULL
                AND cl.clinic_id = ANY(CAST($allowed_clinics AS VARCHAR[]))
                AND cl.payer_id = ANY(CAST($allowed_payers AS VARCHAR[]))
            GROUP BY
                CAST(cl.synthetic_patient_id AS VARCHAR)
        )
        , cohort_patients AS (
            SELECT DISTINCT
                me.ancestor_concept_id
                , me.synthetic_patient_id
            FROM matched_encounters AS me
        )
        , spend_metrics AS (
            SELECT
                cp.ancestor_concept_id
                , CAST(
                    COALESCE(SUM(pap.patient_paid_amount), CAST(0.00 AS DECIMAL(18, 2)))
                    AS DECIMAL(18, 2)
                ) AS total_paid_amount
            FROM cohort_patients AS cp
            LEFT JOIN patient_active_paid AS pap
                ON cp.synthetic_patient_id = pap.synthetic_patient_id
            GROUP BY
                cp.ancestor_concept_id
        )
        , combined AS (
            SELECT
                a.ancestor_concept_id
                , a.ancestor_concept_name
                , CAST(COALESCE(em.matched_descendant_concepts, 0) AS BIGINT)
                    AS matched_descendant_concepts
                , CAST(COALESCE(em.raw_patient_count, 0) AS BIGINT) AS raw_patient_count
                , CAST(COALESCE(em.encounter_count, 0) AS BIGINT) AS encounter_count
                , CAST(
                    COALESCE(sm.total_paid_amount, CAST(0.00 AS DECIMAL(18, 2)))
                    AS DECIMAL(18, 2)
                ) AS total_paid_amount
            FROM anchors AS a
            LEFT JOIN encounter_metrics AS em
                ON a.ancestor_concept_id = em.ancestor_concept_id
            LEFT JOIN spend_metrics AS sm
                ON a.ancestor_concept_id = sm.ancestor_concept_id
        )
        SELECT
            c.ancestor_concept_id
            , c.ancestor_concept_name
            , c.matched_descendant_concepts
            , CASE
                WHEN c.raw_patient_count > 0
                    AND c.raw_patient_count < CAST($min_cell_size AS BIGINT)
                    THEN CAST(NULL AS BIGINT)
                ELSE c.raw_patient_count
            END AS distinct_patient_count
            , CAST(
                c.raw_patient_count > 0
                AND c.raw_patient_count < CAST($min_cell_size AS BIGINT)
                AS BOOLEAN
            ) AS suppressed
            , c.encounter_count
            , c.total_paid_amount
        FROM combined AS c
        ORDER BY
            c.ancestor_concept_id ASC NULLS LAST
        """

        con = _open_utc_duckdb()
        try:
            con.read_parquet(
                str(data_dir / "concept.parquet"),
                hive_partitioning=False,
            ).create_view("concept", replace=True)
            con.read_parquet(
                str(data_dir / "concept_ancestor.parquet"),
                hive_partitioning=False,
            ).create_view("concept_ancestor", replace=True)
            con.read_parquet(
                str(data_dir / "encounters.parquet"),
                hive_partitioning=False,
            ).create_view("encounters", replace=True)
            con.read_parquet(
                [str(path) for path in claims_files],
                hive_partitioning=False,
            ).create_view("claims", replace=True)

            arrow_table = con.sql(
                sql_query,
                params={
                    "ancestor_concept_ids": requested_ancestors,
                    "vocabulary_version": VOCABULARY_VERSION,
                    "allowed_clinics": list(effective_clinics),
                    "allowed_payers": list(effective_payers),
                    "care_setting_filter": care_setting,
                    "min_cell_size": min_cell_size,
                },
            ).to_arrow_table()
        finally:
            con.close()

        rows: list[OmopRollupRow] = []
        total_encounters = 0
        total_paid = _ZERO_MONEY
        suppressed_count = 0

        for raw_row in arrow_table.to_pylist():
            paid_dec = _quantize_money(raw_row["total_paid_amount"], "total_paid_amount")
            raw_pat = raw_row["distinct_patient_count"]
            row_model = OmopRollupRow(
                ancestor_concept_id=int(raw_row["ancestor_concept_id"]),
                ancestor_concept_name=str(raw_row["ancestor_concept_name"]),
                matched_descendant_concepts=int(raw_row["matched_descendant_concepts"]),
                distinct_patient_count=None if raw_pat is None else int(raw_pat),
                suppressed=bool(raw_row["suppressed"]),
                encounter_count=int(raw_row["encounter_count"]),
                total_paid_amount=paid_dec,
            )
            rows.append(row_model)
            total_encounters += row_model.encounter_count
            total_paid += row_model.total_paid_amount
            if row_model.suppressed:
                suppressed_count += 1

        return OmopCohortQueryResponse(
            principal_email=principal.user_email,
            auth_mode=principal.auth_mode,
            vocabulary_version=VOCABULARY_VERSION,
            min_cell_size=min_cell_size,
            care_setting_filter=care_setting,
            applied_clinic_ids=effective_clinics,
            applied_payer_ids=effective_payers,
            suppressed_cohort_count=suppressed_count,
            total_encounter_count=total_encounters,
            total_paid_amount=_quantize_money(total_paid, "total_paid_amount"),
            rows=tuple(rows),
        )

    def query_rcm_monthly_close(
        self,
        principal: OboPrincipalContext,
        *,
        close_month: str | None = None,
        clinic_id: str | None = None,
        payer_id: str | None = None,
    ) -> RcmCloseQueryResponse:
        """Execute RLS-scoped bi-temporal RCM monthly close analytics in UTC DuckDB."""
        effective_clinics, effective_payers = enforce_clinic_payer_scope(
            principal,
            clinic_id=clinic_id,
            payer_id=payer_id,
        )

        claims_files, available_close_months = self._discover_claims_files()
        if not available_close_months:
            raise FileNotFoundError("No close_month partitions discovered in ci_mini claims")

        resolved_close_month = (
            close_month.strip()
            if close_month is not None and close_month.strip()
            else available_close_months[-1]
        )
        cutoff_ts_utc = _compute_close_month_cutoff_utc(resolved_close_month)

        available_clinics = tuple(sorted(set(principal.allowed_clinic_ids)))
        available_payers = tuple(sorted(set(principal.allowed_payer_ids)))

        if not effective_clinics or not effective_payers:
            return RcmCloseQueryResponse(
                principal_email=principal.user_email,
                auth_mode=principal.auth_mode,
                as_of_close_month=resolved_close_month,
                available_close_months=available_close_months,
                available_clinics=available_clinics,
                available_payers=available_payers,
                applied_clinic_ids=effective_clinics,
                applied_payer_ids=effective_payers,
                row_count=0,
                total_claim_lines=0,
                total_billed_amount=_ZERO_MONEY,
                total_allowed_amount=_ZERO_MONEY,
                total_paid_amount=_ZERO_MONEY,
                total_contractual_adj_amount=_ZERO_MONEY,
                total_co45_underpayment_amount=_ZERO_MONEY,
                rows=(),
            )

        sql_query = """
        WITH filtered_claims AS (
            SELECT
                CAST(strftime(cl.service_date, '%Y-%m') AS VARCHAR) AS service_month
                , CAST(cl.clinic_id AS VARCHAR) AS clinic_id
                , CAST(cl.payer_id AS VARCHAR) AS payer_id
                , CAST(cl.billed_amount AS DECIMAL(18, 2)) AS billed_amount
                , CAST(cl.allowed_amount AS DECIMAL(18, 2)) AS allowed_amount
                , CAST(cl.paid_amount AS DECIMAL(18, 2)) AS paid_amount
                , CAST(cl.contractual_adj_amount AS DECIMAL(18, 2)) AS contractual_adj_amount
                , CAST(cl.carc_code AS VARCHAR) AS carc_code
            FROM claims AS cl
            WHERE cl.clinic_id = ANY(CAST($allowed_clinics AS VARCHAR[]))
                AND cl.payer_id = ANY(CAST($allowed_payers AS VARCHAR[]))
                AND cl.close_month <= CAST($as_of_close_month AS VARCHAR)
                AND cl.valid_from < CAST($cutoff_ts_utc AS TIMESTAMPTZ)
                AND (
                    cl.valid_to IS NULL
                    OR cl.valid_to >= CAST($cutoff_ts_utc AS TIMESTAMPTZ)
                )
        )
        SELECT
            CAST($as_of_close_month AS VARCHAR) AS as_of_close_month
            , fc.service_month
            , fc.clinic_id
            , fc.payer_id
            , CAST(COUNT(*) AS BIGINT) AS claim_line_count
            , CAST(SUM(fc.billed_amount) AS DECIMAL(18, 2)) AS total_billed_amount
            , CAST(SUM(fc.allowed_amount) AS DECIMAL(18, 2)) AS total_allowed_amount
            , CAST(SUM(fc.paid_amount) AS DECIMAL(18, 2)) AS total_paid_amount
            , CAST(SUM(fc.contractual_adj_amount) AS DECIMAL(18, 2))
                AS total_contractual_adj_amount
            , CAST(
                SUM(
                    CASE
                        WHEN fc.carc_code = 'CO-45' AND fc.allowed_amount > fc.paid_amount
                            THEN CAST(fc.allowed_amount - fc.paid_amount AS DECIMAL(18, 2))
                        ELSE CAST(0.00 AS DECIMAL(18, 2))
                    END
                )
                AS DECIMAL(18, 2)
            ) AS total_co45_underpayment_amount
        FROM filtered_claims AS fc
        GROUP BY
            fc.service_month
            , fc.clinic_id
            , fc.payer_id
        ORDER BY
            as_of_close_month ASC NULLS LAST
            , fc.service_month ASC NULLS LAST
            , fc.clinic_id ASC NULLS LAST
            , fc.payer_id ASC NULLS LAST
        """

        con = _open_utc_duckdb()
        try:
            con.read_parquet(
                [str(path) for path in claims_files],
                hive_partitioning=False,
            ).create_view("claims", replace=True)

            arrow_table = con.sql(
                sql_query,
                params={
                    "allowed_clinics": list(effective_clinics),
                    "allowed_payers": list(effective_payers),
                    "as_of_close_month": resolved_close_month,
                    "cutoff_ts_utc": cutoff_ts_utc,
                },
            ).to_arrow_table()
        finally:
            con.close()

        rows: list[RcmCloseRow] = []
        total_claims = 0
        total_billed = _ZERO_MONEY
        total_allowed = _ZERO_MONEY
        total_paid = _ZERO_MONEY
        total_adj = _ZERO_MONEY
        total_co45 = _ZERO_MONEY

        for raw_row in arrow_table.to_pylist():
            row_model = RcmCloseRow(
                as_of_close_month=str(raw_row["as_of_close_month"]),
                service_month=str(raw_row["service_month"]),
                clinic_id=str(raw_row["clinic_id"]),
                payer_id=str(raw_row["payer_id"]),
                claim_line_count=int(raw_row["claim_line_count"]),
                total_billed_amount=_quantize_money(
                    raw_row["total_billed_amount"], "total_billed_amount"
                ),
                total_allowed_amount=_quantize_money(
                    raw_row["total_allowed_amount"], "total_allowed_amount"
                ),
                total_paid_amount=_quantize_money(
                    raw_row["total_paid_amount"], "total_paid_amount"
                ),
                total_contractual_adj_amount=_quantize_money(
                    raw_row["total_contractual_adj_amount"],
                    "total_contractual_adj_amount",
                ),
                total_co45_underpayment_amount=_quantize_money(
                    raw_row["total_co45_underpayment_amount"],
                    "total_co45_underpayment_amount",
                ),
            )
            rows.append(row_model)
            total_claims += row_model.claim_line_count
            total_billed += row_model.total_billed_amount
            total_allowed += row_model.total_allowed_amount
            total_paid += row_model.total_paid_amount
            total_adj += row_model.total_contractual_adj_amount
            total_co45 += row_model.total_co45_underpayment_amount

        return RcmCloseQueryResponse(
            principal_email=principal.user_email,
            auth_mode=principal.auth_mode,
            as_of_close_month=resolved_close_month,
            available_close_months=available_close_months,
            available_clinics=available_clinics,
            available_payers=available_payers,
            applied_clinic_ids=effective_clinics,
            applied_payer_ids=effective_payers,
            row_count=len(rows),
            total_claim_lines=total_claims,
            total_billed_amount=_quantize_money(total_billed, "total_billed_amount"),
            total_allowed_amount=_quantize_money(total_allowed, "total_allowed_amount"),
            total_paid_amount=_quantize_money(total_paid, "total_paid_amount"),
            total_contractual_adj_amount=_quantize_money(total_adj, "total_contractual_adj_amount"),
            total_co45_underpayment_amount=_quantize_money(
                total_co45, "total_co45_underpayment_amount"
            ),
            rows=tuple(rows),
        )

    def query_co45_underpayments(
        self,
        principal: OboPrincipalContext,
        *,
        close_month: str | None = None,
        clinic_id: str | None = None,
        payer_id: str | None = None,
        limit: int | None = None,
    ) -> Co45UnderpaymentQueryResponse:
        """Execute RLS-scoped active CO-45 underpayment analytics in UTC DuckDB."""
        if limit is not None and (isinstance(limit, bool) or limit < 1):
            raise ValueError("limit must be a positive integer when specified")

        effective_clinics, effective_payers = enforce_clinic_payer_scope(
            principal,
            clinic_id=clinic_id,
            payer_id=payer_id,
        )

        resolved_close_month: str | None = None
        if close_month is not None and close_month.strip():
            resolved_close_month = close_month.strip()
            _ = _compute_close_month_cutoff_utc(resolved_close_month)

        data_dir = self.ensure_data_ready()
        claims_files, available_close_months = self._discover_claims_files()

        if not effective_clinics or not effective_payers:
            return Co45UnderpaymentQueryResponse(
                principal_email=principal.user_email,
                auth_mode=principal.auth_mode,
                close_month_filter=resolved_close_month,
                available_close_months=available_close_months,
                applied_clinic_ids=effective_clinics,
                applied_payer_ids=effective_payers,
                row_count=0,
                total_underpaid_claims=0,
                total_exceeds_tolerance_claims=0,
                total_billed_amount=_ZERO_MONEY,
                total_allowed_amount=_ZERO_MONEY,
                total_paid_amount=_ZERO_MONEY,
                total_contractual_adj_amount=_ZERO_MONEY,
                total_co45_underpayment_amount=_ZERO_MONEY,
                rows=(),
            )

        sql_query = """
        WITH active_co45_claims AS (
            SELECT
                CAST(cl.close_month AS VARCHAR) AS close_month
                , CAST(cl.payer_id AS VARCHAR) AS payer_id
                , CAST(cl.provider_id AS VARCHAR) AS provider_id
                , CAST(cl.payer_provider_key AS VARCHAR) AS payer_provider_key
                , cl.service_date
                , CAST(cl.billed_amount AS DECIMAL(18, 2)) AS billed_amount
                , CAST(cl.allowed_amount AS DECIMAL(18, 2)) AS allowed_amount
                , CAST(cl.paid_amount AS DECIMAL(18, 2)) AS paid_amount
                , CAST(cl.contractual_adj_amount AS DECIMAL(18, 2)) AS contractual_adj_amount
            FROM claims AS cl
            WHERE cl.valid_to IS NULL
                AND cl.carc_code = 'CO-45'
                AND CAST(cl.allowed_amount AS DECIMAL(18, 2))
                    > CAST(cl.paid_amount AS DECIMAL(18, 2))
                AND cl.clinic_id = ANY(CAST($allowed_clinics AS VARCHAR[]))
                AND cl.payer_id = ANY(CAST($allowed_payers AS VARCHAR[]))
                AND (
                    CAST($close_month_filter AS VARCHAR) IS NULL
                    OR cl.close_month = CAST($close_month_filter AS VARCHAR)
                )
        )
        , fee_schedule_window AS (
            SELECT
                CAST(fs.payer_provider_key AS VARCHAR) AS payer_provider_key
                , CAST(fs.underpayment_tolerance_amount AS DECIMAL(18, 2))
                    AS underpayment_tolerance_amount
                , fs.effective_from
                , fs.effective_to
            FROM fee_schedule AS fs
        )
        , joined_underpayments AS (
            SELECT
                ac.close_month
                , ac.payer_id
                , ac.provider_id
                , ac.payer_provider_key
                , ac.billed_amount
                , ac.allowed_amount
                , ac.paid_amount
                , ac.contractual_adj_amount
                , CAST(ac.allowed_amount - ac.paid_amount AS DECIMAL(18, 2))
                    AS underpayment_amount
                , fw.underpayment_tolerance_amount
            FROM active_co45_claims AS ac
            INNER JOIN fee_schedule_window AS fw
                ON ac.payer_provider_key = fw.payer_provider_key
                AND ac.service_date BETWEEN fw.effective_from AND fw.effective_to
        )
        SELECT
            ju.close_month
            , ju.payer_id
            , ju.provider_id
            , ju.payer_provider_key
            , CAST(COUNT(*) AS BIGINT) AS underpaid_claim_count
            , CAST(
                SUM(
                    CASE
                        WHEN ju.underpayment_amount > ju.underpayment_tolerance_amount
                            THEN CAST(1 AS BIGINT)
                        ELSE CAST(0 AS BIGINT)
                    END
                )
                AS BIGINT
            ) AS exceeds_tolerance_claim_count
            , CAST(SUM(ju.billed_amount) AS DECIMAL(18, 2)) AS total_billed_amount
            , CAST(SUM(ju.allowed_amount) AS DECIMAL(18, 2)) AS total_allowed_amount
            , CAST(SUM(ju.paid_amount) AS DECIMAL(18, 2)) AS total_paid_amount
            , CAST(SUM(ju.contractual_adj_amount) AS DECIMAL(18, 2))
                AS total_contractual_adj_amount
            , CAST(SUM(ju.underpayment_amount) AS DECIMAL(18, 2))
                AS total_co45_underpayment_amount
        FROM joined_underpayments AS ju
        GROUP BY
            ju.close_month
            , ju.payer_id
            , ju.provider_id
            , ju.payer_provider_key
        ORDER BY
            total_co45_underpayment_amount DESC NULLS LAST
            , ju.close_month ASC NULLS LAST
            , ju.payer_id ASC NULLS LAST
            , ju.provider_id ASC NULLS LAST
            , ju.payer_provider_key ASC NULLS LAST
        """

        con = _open_utc_duckdb()
        try:
            con.read_parquet(
                [str(path) for path in claims_files],
                hive_partitioning=False,
            ).create_view("claims", replace=True)
            con.read_parquet(
                str(data_dir / "fee_schedule.parquet"),
                hive_partitioning=False,
            ).create_view("fee_schedule", replace=True)

            arrow_table = con.sql(
                sql_query,
                params={
                    "allowed_clinics": list(effective_clinics),
                    "allowed_payers": list(effective_payers),
                    "close_month_filter": resolved_close_month,
                },
            ).to_arrow_table()
        finally:
            con.close()

        all_rows: list[Co45UnderpaymentRow] = []
        total_underpaid = 0
        total_exceeds = 0
        total_billed = _ZERO_MONEY
        total_allowed = _ZERO_MONEY
        total_paid = _ZERO_MONEY
        total_adj = _ZERO_MONEY
        total_co45 = _ZERO_MONEY

        for raw_row in arrow_table.to_pylist():
            row_model = Co45UnderpaymentRow(
                close_month=str(raw_row["close_month"]),
                payer_id=str(raw_row["payer_id"]),
                provider_id=str(raw_row["provider_id"]),
                payer_provider_key=str(raw_row["payer_provider_key"]),
                underpaid_claim_count=int(raw_row["underpaid_claim_count"]),
                exceeds_tolerance_claim_count=int(raw_row["exceeds_tolerance_claim_count"]),
                total_billed_amount=_quantize_money(
                    raw_row["total_billed_amount"], "total_billed_amount"
                ),
                total_allowed_amount=_quantize_money(
                    raw_row["total_allowed_amount"], "total_allowed_amount"
                ),
                total_paid_amount=_quantize_money(
                    raw_row["total_paid_amount"], "total_paid_amount"
                ),
                total_contractual_adj_amount=_quantize_money(
                    raw_row["total_contractual_adj_amount"],
                    "total_contractual_adj_amount",
                ),
                total_co45_underpayment_amount=_quantize_money(
                    raw_row["total_co45_underpayment_amount"],
                    "total_co45_underpayment_amount",
                ),
            )
            all_rows.append(row_model)
            total_underpaid += row_model.underpaid_claim_count
            total_exceeds += row_model.exceeds_tolerance_claim_count
            total_billed += row_model.total_billed_amount
            total_allowed += row_model.total_allowed_amount
            total_paid += row_model.total_paid_amount
            total_adj += row_model.total_contractual_adj_amount
            total_co45 += row_model.total_co45_underpayment_amount

        returned_rows = tuple(all_rows[:limit] if limit is not None else all_rows)
        return Co45UnderpaymentQueryResponse(
            principal_email=principal.user_email,
            auth_mode=principal.auth_mode,
            close_month_filter=resolved_close_month,
            available_close_months=available_close_months,
            applied_clinic_ids=effective_clinics,
            applied_payer_ids=effective_payers,
            row_count=len(all_rows),
            total_underpaid_claims=total_underpaid,
            total_exceeds_tolerance_claims=total_exceeds,
            total_billed_amount=_quantize_money(total_billed, "total_billed_amount"),
            total_allowed_amount=_quantize_money(total_allowed, "total_allowed_amount"),
            total_paid_amount=_quantize_money(total_paid, "total_paid_amount"),
            total_contractual_adj_amount=_quantize_money(total_adj, "total_contractual_adj_amount"),
            total_co45_underpayment_amount=_quantize_money(
                total_co45, "total_co45_underpayment_amount"
            ),
            rows=returned_rows,
        )

    def load_benchmark_receipts(self) -> list[BenchmarkRunReceipt]:
        """Load and validate C5 BenchmarkRunReceipt artifacts from benchmark_1m_receipts.json."""
        if not self._benchmark_receipts_path.is_file():
            raise FileNotFoundError(
                f"Benchmark receipts artifact not found: {self._benchmark_receipts_path}"
            )
        raw_obj: object = json.loads(self._benchmark_receipts_path.read_text(encoding="utf-8"))
        if not isinstance(raw_obj, list):
            raise ValueError("Benchmark receipts JSON must be a list of BenchmarkRunReceipt")
        return [BenchmarkRunReceipt.model_validate(item) for item in cast(list[object], raw_obj)]

    def _discover_plan_files(
        self,
    ) -> dict[str, tuple[Path, BenchmarkScenarioId, BenchmarkVariant]]:
        if not self._explain_plans_dir.is_dir():
            raise FileNotFoundError(
                f"Sanitized EXPLAIN plans directory not found: {self._explain_plans_dir}"
            )
        plans: dict[str, tuple[Path, BenchmarkScenarioId, BenchmarkVariant]] = {}
        for path in sorted(self._explain_plans_dir.iterdir(), key=lambda p: p.name):
            if not path.is_file():
                continue
            parsed = _parse_plan_filename(path.name)
            if parsed is None:
                continue
            plan_id, scenario_id, variant = parsed
            plans[plan_id] = (path, scenario_id, variant)
        return plans

    def _load_verified_explain_plan(
        self,
        plan_id: str,
        path: Path,
        scenario_id: BenchmarkScenarioId,
        variant: BenchmarkVariant,
    ) -> SanitizedExplainPlan:
        raw_text = path.read_text(encoding="utf-8")
        # Fail closed before serving any EXPLAIN artifact.
        assert_sanitized_text_clean(raw_text)
        extracted = parse_execution_plan(raw_text, source="dataframe_explain")
        return SanitizedExplainPlan(
            plan_id=plan_id,
            filename=path.name,
            scenario_id=scenario_id,
            variant=variant,
            sanitized_plan_text=extracted.sanitized_plan_text,
            physical_plan_operators=extracted.physical_plan_operators,
            is_final_plan=extracted.is_final_plan,
            exchange_count=extracted.exchange_count,
            broadcast_exchange_count=extracted.broadcast_exchange_count,
            has_skew_split_marker=extracted.has_skew_split_marker,
        )

    def list_explain_plans(self) -> list[SanitizedExplainPlan]:
        """Load and fail-closed verify all sanitized EXPLAIN FORMATTED benchmark plans."""
        discovered = self._discover_plan_files()
        return [
            self._load_verified_explain_plan(plan_id, path, scenario_id, variant)
            for plan_id, (path, scenario_id, variant) in discovered.items()
        ]

    def get_explain_plan(
        self,
        scenario_id: BenchmarkScenarioId,
        variant: BenchmarkVariant,
    ) -> SanitizedExplainPlan:
        """Load and verify a single sanitized EXPLAIN plan by (scenario_id, variant)."""
        plan_id = f"{scenario_id.lower()}_{variant.lower()}"
        return self.get_explain_plan_by_id(plan_id)

    def get_explain_plan_by_id(self, plan_id: str) -> SanitizedExplainPlan:
        """Load and verify a single sanitized EXPLAIN plan by canonical plan_id."""
        cleaned_id = plan_id.strip().lower()
        discovered = self._discover_plan_files()
        entry = discovered.get(cleaned_id)
        if entry is None:
            raise FileNotFoundError(f"Unknown sanitized EXPLAIN plan_id: {plan_id!r}")
        path, scenario_id, variant = entry
        return self._load_verified_explain_plan(cleaned_id, path, scenario_id, variant)

    def get_benchmark_summary(self) -> BenchmarkSummaryResponse:
        """Return validated benchmark_1m receipts paired with available sanitized EXPLAIN IDs."""
        receipts = tuple(self.load_benchmark_receipts())
        plan_ids = tuple(self._discover_plan_files().keys())
        return BenchmarkSummaryResponse(
            data_profile="benchmark_1m",
            receipt_count=len(receipts),
            receipts=receipts,
            available_plan_ids=plan_ids,
        )


def export_parity_ci_mini_receipts(
    output_path: Path | None = None,
    *,
    seed: int = 202701,
) -> list[ParityVerificationReport]:
    """Run untouched M1 DuckDB vs PySpark/Delta parity on temp ci_mini and export JSON receipts."""
    from src.migrations.omop_rollup import create_migration_spark_session
    from src.migrations.parity_harness import run_all_parity_checks
    from src.migrations.transforms import CANONICAL_WORKLOAD_IDS

    target_path = output_path if output_path is not None else DEFAULT_PARITY_RECEIPTS_PATH

    with tempfile.TemporaryDirectory(prefix="lakehouse_parity_export_") as tmp_dir_str:
        tmp_root = Path(tmp_dir_str)
        spec = build_scale_spec("ci_mini", Path("ci_mini"), seed=seed)
        summary = generate_dataset(spec, base_dir=tmp_root)

        spark = create_migration_spark_session(app_name="lakehouse-m3-parity-export")
        try:
            reports_by_workload = run_all_parity_checks(
                input_dir=summary.output_dir,
                work_dir=tmp_root / "parity_work",
                spark=spark,
            )
        finally:
            spark.stop()

    ordered_reports: list[ParityVerificationReport] = []
    for workload_id in CANONICAL_WORKLOAD_IDS:
        report = reports_by_workload.get(workload_id)
        if report is None:
            raise RuntimeError(f"Missing parity report for canonical workload {workload_id!r}")
        if (
            not report.passed
            or report.row_count_delta != 0
            or report.max_monetary_abs_delta != _ZERO_MONEY
            or report.total_billed_delta != _ZERO_MONEY
            or report.total_paid_delta != _ZERO_MONEY
            or report.total_co45_delta != _ZERO_MONEY
            or not report.deterministic_content_sha256_match
            or not report.schema_precision_verified
        ):
            raise RuntimeError(f"Parity verification failed for {workload_id!r}: {report}")
        ordered_reports.append(report)

    target_path.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(
        [report.model_dump(mode="json") for report in ordered_reports],
        indent=2,
    )
    _ = target_path.write_text(serialized + "\n", encoding="utf-8")
    return ordered_reports


def _main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Lakehouse analytics service utilities and parity receipt exporter."
    )
    _ = parser.add_argument(
        "--export-parity-receipts",
        action="store_true",
        help="Run M1 DuckDB vs PySpark/Delta parity checks on ci_mini and export JSON receipts.",
    )
    _ = parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_PARITY_RECEIPTS_PATH,
        help="Destination path for exported parity receipts JSON.",
    )
    args = parser.parse_args(argv)

    if args.export_parity_receipts:
        reports = export_parity_ci_mini_receipts(output_path=cast(Path, args.output))
        print(
            f"Exported {len(reports)} verified parity receipts to {args.output}: "
            + ", ".join(
                f"{r.workload_id}(rows={r.reference_row_count}, passed={r.passed})" for r in reports
            )
        )
        return 0

    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())


__all__ = [
    "DEFAULT_BENCHMARK_RECEIPTS_PATH",
    "DEFAULT_CI_MINI_DATA_DIR",
    "DEFAULT_EXPLAIN_PLANS_DIR",
    "DEFAULT_PARITY_RECEIPTS_PATH",
    "MIN_PRIVACY_CELL_SIZE",
    "BenchmarkSummaryResponse",
    "Co45UnderpaymentQueryResponse",
    "Co45UnderpaymentRow",
    "LakehouseAnalyticsService",
    "OmopCohortQueryResponse",
    "ParityOverviewResponse",
    "RcmCloseQueryResponse",
    "RcmCloseRow",
    "SanitizedExplainPlan",
    "export_parity_ci_mini_receipts",
]
