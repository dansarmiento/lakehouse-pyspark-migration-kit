"""Pure Pydantic v2 domain contracts (C1-C8) for lakehouse-pyspark-migration-kit.

AST Purity Law: this module imports exclusively from the Python 3.12 standard
library and Pydantic v2.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator, model_validator

_TWO_DECIMAL_PLACES = Decimal("0.01")
_HOME_ROOT_SEGMENT = "/" + "users"
_HOME_PATH_MARKER = _HOME_ROOT_SEGMENT + "/"
_FILE_URI_PREFIX = "file:"

DataProfile = Literal["ci_mini", "benchmark_1m"]
CareSetting = Literal["INPATIENT", "OUTPATIENT", "ED"]
CarcCode = Literal["CO-45", "PR-1", "OA-23", "NONE"]
BenchmarkScenarioId = Literal[
    "S1_JOIN_SKEW",
    "S2_DIMENSION_BROADCAST",
    "S3_DELTA_LIQUID_MERGE",
    "S4_WINDOW_ANALYTICS",
]
BenchmarkVariant = Literal[
    "baseline",
    "salted",
    "aqe_skew",
    "broadcast",
    "static_partition",
    "liquid_merge",
    "optimized_window",
]
AuditRecordType = Literal["PARITY_RUN", "BENCHMARK_SNAPSHOT", "USER_FILTER_PRESET"]


def _empty_str_dict() -> dict[str, str]:
    return {}


def _validate_money_decimal(value: object) -> Decimal:
    """Validate and quantize monetary values to exact 2-decimal-place Decimals."""
    if isinstance(value, bool):
        raise ValueError("Monetary amount must be Decimal, int, or str; bool is forbidden")
    if isinstance(value, float):
        raise ValueError("Float inputs are forbidden for monetary amounts; use Decimal or str")
    if isinstance(value, Decimal):
        dec = value
    elif isinstance(value, int | str):
        try:
            dec = Decimal(value)
        except InvalidOperation as exc:
            raise ValueError(f"Invalid monetary decimal value: {value!r}") from exc
    else:
        raise ValueError(
            f"Monetary amount must be Decimal, int, or str; got {type(value).__name__}"
        )

    if not dec.is_finite():
        raise ValueError("Monetary amount must be finite")

    try:
        quantized = dec.quantize(_TWO_DECIMAL_PLACES)
    except InvalidOperation as exc:
        raise ValueError(f"Cannot quantize monetary amount to 2 decimal places: {dec}") from exc

    if quantized != dec:
        raise ValueError(
            f"Monetary amount must have at most 2 fractional decimal places; got {dec}"
        )
    return quantized


MoneyDecimal = Annotated[Decimal, BeforeValidator(_validate_money_decimal)]


def _contains_user_home_marker(path: Path) -> bool:
    """Detect local user home directory markers without embedding concrete paths."""
    posix_lower = path.as_posix().lower()
    if (
        _HOME_PATH_MARKER in posix_lower
        or posix_lower == _HOME_ROOT_SEGMENT
        or posix_lower.endswith(_HOME_ROOT_SEGMENT)
    ):
        return True
    if posix_lower.startswith(_FILE_URI_PREFIX) and "users" in posix_lower:
        return True
    if path.parts and path.parts[0].startswith("~"):
        return True
    return False


def _validate_prefix(value: str, prefix: str, field_name: str) -> str:
    if not value.startswith(prefix):
        raise ValueError(f"{field_name} must start with {prefix!r}")
    return value


def _validate_non_empty_text(value: str, field_name: str) -> str:
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty")
    return value


def _validate_datetime_order(
    earlier: datetime,
    later: datetime,
    earlier_name: str,
    later_name: str,
) -> None:
    if (earlier.tzinfo is None) != (later.tzinfo is None):
        raise ValueError(
            f"{earlier_name} and {later_name} must both be timezone-aware or both be naive"
        )
    if later < earlier:
        raise ValueError(f"{later_name} must be greater than or equal to {earlier_name}")


class ScaleGeneratorSpec(BaseModel):
    """C1: Deterministic synthetic healthcare data generator specification."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    profile: DataProfile
    seed: int = 202701
    claim_line_count: int = Field(ge=1000)
    encounter_count: int = Field(ge=1000)
    patient_count: int = Field(ge=500)
    close_month_count: Literal[3, 9]
    zipf_alpha: float = Field(default=1.35, gt=1.0, le=2.5)
    hot_key_min_share: Decimal = Field(default=Decimal("0.35"), gt=Decimal("0"), lt=Decimal("1"))
    output_dir: Path

    @field_validator("output_dir")
    @classmethod
    def _validate_output_dir(cls, value: Path) -> Path:
        if value.is_absolute():
            raise ValueError("output_dir must be a relative path")
        if ".." in value.parts:
            raise ValueError("output_dir must not contain parent directory traversal ('..')")
        if _contains_user_home_marker(value):
            raise ValueError("output_dir must not reference a local user home directory")
        return value


class ClaimLedgerRecord(BaseModel):
    """C2: Synthetic healthcare Revenue Cycle Management (RCM) claim ledger row."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    claim_line_id: str
    synthetic_patient_id: str
    clinic_id: str
    payer_id: str
    provider_id: str
    payer_provider_key: str = Field(min_length=1)
    service_date: date
    posting_date: date
    close_month: str = Field(pattern=r"^\d{4}-(0[1-9]|1[0-2])$")
    valid_from: datetime
    valid_to: datetime | None = None
    billed_amount: MoneyDecimal
    allowed_amount: MoneyDecimal
    paid_amount: MoneyDecimal
    contractual_adj_amount: MoneyDecimal
    carc_code: CarcCode
    underpayment_flag: bool

    @field_validator("claim_line_id")
    @classmethod
    def _validate_claim_line_id(cls, value: str) -> str:
        return _validate_prefix(value, "SYN-CLM-", "claim_line_id")

    @field_validator("synthetic_patient_id")
    @classmethod
    def _validate_synthetic_patient_id(cls, value: str) -> str:
        return _validate_prefix(value, "SYN-PAT-", "synthetic_patient_id")

    @field_validator("clinic_id")
    @classmethod
    def _validate_clinic_id(cls, value: str) -> str:
        return _validate_prefix(value, "SYN-CLN-", "clinic_id")

    @field_validator("payer_id")
    @classmethod
    def _validate_payer_id(cls, value: str) -> str:
        return _validate_prefix(value, "SYN-PAY-", "payer_id")

    @field_validator("provider_id")
    @classmethod
    def _validate_provider_id(cls, value: str) -> str:
        return _validate_prefix(value, "SYN-PRV-", "provider_id")

    @field_validator("payer_provider_key")
    @classmethod
    def _validate_payer_provider_key(cls, value: str) -> str:
        return _validate_non_empty_text(value, "payer_provider_key")

    @model_validator(mode="after")
    def _validate_temporal_invariants(self) -> Self:
        if self.posting_date < self.service_date:
            raise ValueError("posting_date must be greater than or equal to service_date")
        if self.valid_to is not None:
            _validate_datetime_order(self.valid_from, self.valid_to, "valid_from", "valid_to")
        return self


class EncounterRecord(BaseModel):
    """C2: Synthetic clinical encounter record linked to OMOP standard concepts."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    encounter_id: str
    synthetic_patient_id: str
    clinic_id: str
    payer_id: str
    care_setting: CareSetting
    admit_ts: datetime
    discharge_ts: datetime
    primary_concept_id: int = Field(gt=0)
    readmission_30d_eligible: bool

    @field_validator("encounter_id")
    @classmethod
    def _validate_encounter_id(cls, value: str) -> str:
        return _validate_prefix(value, "SYN-ENC-", "encounter_id")

    @field_validator("synthetic_patient_id")
    @classmethod
    def _validate_synthetic_patient_id(cls, value: str) -> str:
        return _validate_prefix(value, "SYN-PAT-", "synthetic_patient_id")

    @field_validator("clinic_id")
    @classmethod
    def _validate_clinic_id(cls, value: str) -> str:
        return _validate_prefix(value, "SYN-CLN-", "clinic_id")

    @field_validator("payer_id")
    @classmethod
    def _validate_payer_id(cls, value: str) -> str:
        return _validate_prefix(value, "SYN-PAY-", "payer_id")

    @model_validator(mode="after")
    def _validate_encounter_window(self) -> Self:
        _validate_datetime_order(self.admit_ts, self.discharge_ts, "admit_ts", "discharge_ts")
        return self


class OmopCohortRollupSpec(BaseModel):
    """C3: OMOP CDM concept-ancestor cohort rollup request specification."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    ancestor_concept_ids: tuple[int, ...]
    min_cell_size: int = Field(default=10, ge=1)
    vocabulary_version: str = Field(min_length=1)
    care_setting_filter: CareSetting | None = None

    @field_validator("ancestor_concept_ids")
    @classmethod
    def _validate_ancestor_concept_ids(cls, value: tuple[int, ...]) -> tuple[int, ...]:
        if not value:
            raise ValueError("ancestor_concept_ids must be non-empty")
        if any(concept_id <= 0 for concept_id in value):
            raise ValueError("Every ancestor concept ID must be > 0")
        return value

    @field_validator("vocabulary_version")
    @classmethod
    def _validate_vocabulary_version(cls, value: str) -> str:
        return _validate_non_empty_text(value, "vocabulary_version")


class OmopRollupRow(BaseModel):
    """C3: Privacy-preserving OMOP cohort rollup result row with small-cell suppression."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    ancestor_concept_id: int
    ancestor_concept_name: str
    matched_descendant_concepts: int = Field(ge=0)
    distinct_patient_count: int | None
    suppressed: bool
    encounter_count: int = Field(ge=0)
    total_paid_amount: MoneyDecimal

    @field_validator("distinct_patient_count")
    @classmethod
    def _validate_distinct_patient_count(cls, value: int | None) -> int | None:
        if value is not None and value < 0:
            raise ValueError("distinct_patient_count must be >= 0 when present")
        return value

    @model_validator(mode="after")
    def _validate_small_cell_suppression(self) -> Self:
        if self.suppressed and self.distinct_patient_count is not None:
            raise ValueError("distinct_patient_count must be None when suppressed is True")
        if not self.suppressed and self.distinct_patient_count is None:
            raise ValueError("distinct_patient_count must not be None when suppressed is False")
        return self


class ParityVerificationReport(BaseModel):
    """C4: Numerical and schema parity report between DuckDB and PySpark/Delta."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    workload_id: str
    reference_engine: Literal["duckdb"] = "duckdb"
    candidate_engine: Literal["pyspark_delta"] = "pyspark_delta"
    reference_row_count: int = Field(ge=0)
    candidate_row_count: int = Field(ge=0)
    row_count_delta: int
    max_monetary_abs_delta: MoneyDecimal = Field(ge=Decimal("0.00"))
    total_billed_delta: MoneyDecimal
    total_paid_delta: MoneyDecimal
    total_co45_delta: MoneyDecimal
    deterministic_content_sha256_match: bool
    schema_precision_verified: bool
    passed: bool

    @model_validator(mode="after")
    def _validate_passed_invariant(self) -> Self:
        if self.passed:
            zero = Decimal("0.00")
            all_passed = (
                self.row_count_delta == 0
                and self.max_monetary_abs_delta == zero
                and self.total_billed_delta == zero
                and self.total_paid_delta == zero
                and self.total_co45_delta == zero
                and self.deterministic_content_sha256_match is True
                and self.schema_precision_verified is True
            )
            if not all_passed:
                raise ValueError(
                    "passed can be True only when row_count_delta == 0, all monetary deltas "
                    "equal 0.00, deterministic_content_sha256_match is True, and "
                    "schema_precision_verified is True"
                )
        return self


class BenchmarkScenarioSpec(BaseModel):
    """C5: PySpark/Delta performance benchmark scenario configuration."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    scenario_id: BenchmarkScenarioId
    variant: BenchmarkVariant
    data_profile: DataProfile
    spark_conf_overrides: dict[str, str] = Field(default_factory=_empty_str_dict)


class BenchmarkRunReceipt(BaseModel):
    """C5: Verified execution metrics and physical plan receipt for a benchmark run."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    scenario_id: BenchmarkScenarioId
    variant: BenchmarkVariant
    data_profile: DataProfile
    wall_clock_seconds: float = Field(ge=0.0)
    shuffle_read_bytes: int = Field(ge=0)
    shuffle_write_bytes: int = Field(ge=0)
    disk_spill_bytes: int = Field(ge=0)
    output_row_count: int = Field(ge=0)
    output_checksum_sha256: str = Field(pattern=r"^[0-9a-fA-F]{64}$")
    physical_plan_operators: tuple[str, ...]
    delta_files_scanned: int | None = None
    delta_files_skipped: int | None = None
    delta_commit_version: int | None = None
    speedup_vs_baseline: float | None = None


class OboPrincipalContext(BaseModel):
    """C6: On-Behalf-Of (OBO) authenticated principal context without raw tokens."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    user_email: str
    user_id: str
    auth_mode: Literal["DATABRICKS_OBO", "LOCAL_DEV_MOCK"]
    allowed_clinic_ids: tuple[str, ...]
    allowed_payer_ids: tuple[str, ...]
    has_forwarded_access_token: bool
    fail_closed_enforced: bool
    correlation_id: str

    @model_validator(mode="after")
    def _validate_fail_closed_obo(self) -> Self:
        if self.auth_mode == "DATABRICKS_OBO" and not self.fail_closed_enforced:
            raise ValueError("fail_closed_enforced must be True when auth_mode is DATABRICKS_OBO")
        return self


class LakebaseAuditRecord(BaseModel):
    """C7: Auditable Lakebase persistence record for parity, benchmarks, and presets."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    record_id: UUID
    record_type: AuditRecordType
    owner_email: str
    created_at_utc: datetime
    payload_json: dict[str, object]
    schema_version: str = "1.0.0"

    @field_validator("created_at_utc")
    @classmethod
    def _validate_created_at_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError("created_at_utc must be a timezone-aware UTC datetime")
        return value


class RuntimeEnvironmentConfig(BaseModel):
    """C8: Resolved local or Databricks runtime environment configuration."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    env: Literal["local", "databricks"] = "local"
    app_host: str = "127.0.0.1"
    app_port: int = 8120
    lakebase_host: str = "127.0.0.1"
    lakebase_port: int = 5434
    lakebase_db: str = "lakehouse_apps"
    lakebase_auth_mode: Literal["password_local", "oauth_token_pool"] = "password_local"
    delta_warehouse_root: Path = Path("data/delta_warehouse")
    spark_driver_memory: str = "8g"
    spark_shuffle_partitions: int = 32
    mlflow_tracking_uri: str = "http://127.0.0.1:5050"

    @field_validator("delta_warehouse_root")
    @classmethod
    def _validate_delta_warehouse_root(cls, value: Path) -> Path:
        if _contains_user_home_marker(value):
            raise ValueError("delta_warehouse_root must not reference a local user home directory")
        return value


__all__ = [
    "BenchmarkRunReceipt",
    "BenchmarkScenarioSpec",
    "ClaimLedgerRecord",
    "EncounterRecord",
    "LakebaseAuditRecord",
    "MoneyDecimal",
    "OboPrincipalContext",
    "OmopCohortRollupSpec",
    "OmopRollupRow",
    "ParityVerificationReport",
    "RuntimeEnvironmentConfig",
    "ScaleGeneratorSpec",
]
