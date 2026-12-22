"""Comprehensive positive and negative tests for contracts C1-C8, protocols, and config."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, ValidationError

from src.config import (
    AppSettings,
    LakebaseCredentials,
    load_lakebase_credentials,
    load_runtime_config,
)
from src.contracts import (
    BenchmarkRunnerProtocol,
    BenchmarkRunReceipt,
    BenchmarkScenarioSpec,
    ClaimLedgerRecord,
    EncounterRecord,
    IdentityResolverProtocol,
    LakebaseAuditRecord,
    LakebaseRepositoryProtocol,
    MigrationEngineProtocol,
    OboPrincipalContext,
    OmopCohortRollupSpec,
    OmopRollupRow,
    ParityVerificationReport,
    RuntimeEnvironmentConfig,
    ScaleGeneratorSpec,
)

_VALID_SHA256 = "a" * 64


def _sample_claim_kwargs() -> dict[str, object]:
    return {
        "claim_line_id": "SYN-CLM-00000001",
        "synthetic_patient_id": "SYN-PAT-000001",
        "clinic_id": "SYN-CLN-001",
        "payer_id": "SYN-PAY-0001",
        "provider_id": "SYN-PRV-0001",
        "payer_provider_key": "SYN-PAY-0001|SYN-PRV-0001",
        "service_date": date(2026, 1, 10),
        "posting_date": date(2026, 1, 15),
        "close_month": "2026-01",
        "valid_from": datetime(2026, 1, 15, 8, 0, tzinfo=UTC),
        "valid_to": None,
        "billed_amount": Decimal("1000.00"),
        "allowed_amount": Decimal("750.00"),
        "paid_amount": Decimal("700.00"),
        "contractual_adj_amount": Decimal("250.00"),
        "carc_code": "CO-45",
        "underpayment_flag": True,
    }


def _sample_encounter_kwargs() -> dict[str, object]:
    return {
        "encounter_id": "SYN-ENC-00000001",
        "synthetic_patient_id": "SYN-PAT-000001",
        "clinic_id": "SYN-CLN-001",
        "payer_id": "SYN-PAY-0001",
        "care_setting": "INPATIENT",
        "admit_ts": datetime(2026, 1, 10, 8, 0, tzinfo=UTC),
        "discharge_ts": datetime(2026, 1, 14, 12, 0, tzinfo=UTC),
        "primary_concept_id": 201820,
        "readmission_30d_eligible": True,
    }


def _sample_parity_kwargs() -> dict[str, object]:
    return {
        "workload_id": "rcm_monthly_close_2026_01",
        "reference_row_count": 50_000,
        "candidate_row_count": 50_000,
        "row_count_delta": 0,
        "max_monetary_abs_delta": Decimal("0.00"),
        "total_billed_delta": Decimal("0.00"),
        "total_paid_delta": Decimal("0.00"),
        "total_co45_delta": Decimal("0.00"),
        "deterministic_content_sha256_match": True,
        "schema_precision_verified": True,
        "passed": True,
    }


def _sample_receipt_kwargs() -> dict[str, object]:
    return {
        "scenario_id": "S1_JOIN_SKEW",
        "variant": "salted",
        "data_profile": "ci_mini",
        "wall_clock_seconds": 1.42,
        "shuffle_read_bytes": 1024,
        "shuffle_write_bytes": 2048,
        "disk_spill_bytes": 0,
        "output_row_count": 50_000,
        "output_checksum_sha256": _VALID_SHA256,
        "physical_plan_operators": ("BroadcastHashJoin", "HashAggregate"),
    }


def test_all_contract_models_forbid_extra_and_are_frozen() -> None:
    """Every C1-C8 Pydantic model must enforce extra='forbid' and frozen=True."""
    valid_instances: list[tuple[type[BaseModel], dict[str, object], str]] = [
        (
            ScaleGeneratorSpec,
            {
                "profile": "ci_mini",
                "claim_line_count": 50_000,
                "encounter_count": 10_000,
                "patient_count": 5_000,
                "close_month_count": 3,
                "output_dir": Path("data/generated/ci_mini"),
            },
            "seed",
        ),
        (ClaimLedgerRecord, _sample_claim_kwargs(), "close_month"),
        (EncounterRecord, _sample_encounter_kwargs(), "care_setting"),
        (
            OmopCohortRollupSpec,
            {
                "ancestor_concept_ids": (201820, 316139),
                "vocabulary_version": "v2027.01-SYN",
            },
            "min_cell_size",
        ),
        (
            OmopRollupRow,
            {
                "ancestor_concept_id": 201820,
                "ancestor_concept_name": "Diabetes mellitus",
                "matched_descendant_concepts": 1200,
                "distinct_patient_count": 42,
                "suppressed": False,
                "encounter_count": 88,
                "total_paid_amount": Decimal("12345.67"),
            },
            "suppressed",
        ),
        (ParityVerificationReport, _sample_parity_kwargs(), "passed"),
        (
            BenchmarkScenarioSpec,
            {
                "scenario_id": "S1_JOIN_SKEW",
                "variant": "baseline",
                "data_profile": "ci_mini",
            },
            "variant",
        ),
        (BenchmarkRunReceipt, _sample_receipt_kwargs(), "output_row_count"),
        (
            OboPrincipalContext,
            {
                "user_email": "analyst@example.org",
                "user_id": "usr-001",
                "auth_mode": "DATABRICKS_OBO",
                "allowed_clinic_ids": ("SYN-CLN-001",),
                "allowed_payer_ids": ("SYN-PAY-0001",),
                "has_forwarded_access_token": True,
                "fail_closed_enforced": True,
                "correlation_id": "corr-1234",
            },
            "user_email",
        ),
        (
            LakebaseAuditRecord,
            {
                "record_id": uuid4(),
                "record_type": "PARITY_RUN",
                "owner_email": "analyst@example.org",
                "created_at_utc": datetime(2026, 12, 22, 12, 0, tzinfo=UTC),
                "payload_json": {"passed": True},
            },
            "owner_email",
        ),
        (RuntimeEnvironmentConfig, {}, "app_port"),
    ]

    for model_cls, kwargs, field_to_mutate in valid_instances:
        instance = model_cls.model_validate(kwargs)
        with pytest.raises(ValidationError):
            _ = model_cls.model_validate({**kwargs, "unexpected_extra_field": "forbidden"})
        with pytest.raises(ValidationError):
            setattr(instance, field_to_mutate, "mutated")


def test_c1_scale_generator_spec_output_dir_validation() -> None:
    """C1 rejects absolute paths, parent traversal, and user home directory paths."""
    base: dict[str, object] = {
        "profile": "ci_mini",
        "claim_line_count": 50_000,
        "encounter_count": 10_000,
        "patient_count": 5_000,
        "close_month_count": 3,
    }
    valid = ScaleGeneratorSpec.model_validate(
        {**base, "output_dir": Path("data/generated/ci_mini")}
    )
    assert valid.seed == 202701
    assert valid.hot_key_min_share == Decimal("0.35")

    home_path = Path("/" + "Users/example/data")
    file_home_path = Path("file://" + "/" + "Users/example/data")
    for bad_path in (Path("/tmp/out"), Path("../escape"), home_path, file_home_path):
        with pytest.raises(ValidationError):
            _ = ScaleGeneratorSpec.model_validate({**base, "output_dir": bad_path})


def test_c2_claim_ledger_record_invariants() -> None:
    """C2 enforces temporal ordering, zero-PHI prefixes, and exact 2dp Decimal money."""
    valid = ClaimLedgerRecord.model_validate(_sample_claim_kwargs())
    assert valid.billed_amount == Decimal("1000.00")

    # posting_date < service_date
    with pytest.raises(ValidationError):
        _ = ClaimLedgerRecord.model_validate(
            {
                **_sample_claim_kwargs(),
                "service_date": date(2026, 2, 10),
                "posting_date": date(2026, 2, 9),
            }
        )

    # valid_to < valid_from
    with pytest.raises(ValidationError):
        _ = ClaimLedgerRecord.model_validate(
            {
                **_sample_claim_kwargs(),
                "valid_from": datetime(2026, 1, 15, 8, 0, tzinfo=UTC),
                "valid_to": datetime(2026, 1, 14, 8, 0, tzinfo=UTC),
            }
        )

    # Invalid zero-PHI prefixes
    for field_name, bad_val in (
        ("claim_line_id", "CLM-0001"),
        ("synthetic_patient_id", "PAT-0001"),
        ("clinic_id", "CLN-001"),
        ("payer_id", "PAY-0001"),
        ("provider_id", "PRV-0001"),
    ):
        with pytest.raises(ValidationError):
            _ = ClaimLedgerRecord.model_validate({**_sample_claim_kwargs(), field_name: bad_val})

    # Float monetary input rejected
    for money_field in (
        "billed_amount",
        "allowed_amount",
        "paid_amount",
        "contractual_adj_amount",
    ):
        with pytest.raises(ValidationError):
            _ = ClaimLedgerRecord.model_validate({**_sample_claim_kwargs(), money_field: 100.25})

    # >2 decimal places rejected
    with pytest.raises(ValidationError):
        _ = ClaimLedgerRecord.model_validate(
            {**_sample_claim_kwargs(), "paid_amount": Decimal("10.005")}
        )


def test_c2_encounter_record_invariants() -> None:
    """C2 EncounterRecord rejects discharge < admit and invalid synthetic prefixes."""
    valid = EncounterRecord.model_validate(_sample_encounter_kwargs())
    assert valid.primary_concept_id == 201820

    with pytest.raises(ValidationError):
        _ = EncounterRecord.model_validate(
            {
                **_sample_encounter_kwargs(),
                "admit_ts": datetime(2026, 1, 14, 12, 0, tzinfo=UTC),
                "discharge_ts": datetime(2026, 1, 14, 11, 59, tzinfo=UTC),
            }
        )

    with pytest.raises(ValidationError):
        _ = EncounterRecord.model_validate(
            {**_sample_encounter_kwargs(), "encounter_id": "ENC-001"}
        )

    with pytest.raises(ValidationError):
        _ = EncounterRecord.model_validate({**_sample_encounter_kwargs(), "primary_concept_id": 0})


def test_c3_omop_rollup_small_cell_suppression() -> None:
    """C3 enforces non-empty positive ancestor IDs and strict small-cell suppression."""
    spec = OmopCohortRollupSpec(
        ancestor_concept_ids=(201820, 316139),
        vocabulary_version="v2027.01-SYN",
    )
    assert spec.min_cell_size == 10

    with pytest.raises(ValidationError):
        _ = OmopCohortRollupSpec(ancestor_concept_ids=(), vocabulary_version="v2027.01-SYN")

    with pytest.raises(ValidationError):
        _ = OmopCohortRollupSpec(
            ancestor_concept_ids=(201820, -1),
            vocabulary_version="v2027.01-SYN",
        )

    # Valid suppressed row
    suppressed_row = OmopRollupRow(
        ancestor_concept_id=132797,
        ancestor_concept_name="Sepsis",
        matched_descendant_concepts=350,
        distinct_patient_count=None,
        suppressed=True,
        encounter_count=7,
        total_paid_amount=Decimal("4200.00"),
    )
    assert suppressed_row.suppressed is True
    assert suppressed_row.distinct_patient_count is None

    # Valid unsuppressed row
    visible_row = OmopRollupRow(
        ancestor_concept_id=201820,
        ancestor_concept_name="Diabetes mellitus",
        matched_descendant_concepts=1250,
        distinct_patient_count=25,
        suppressed=False,
        encounter_count=41,
        total_paid_amount=Decimal("31500.50"),
    )
    assert visible_row.distinct_patient_count == 25

    # Invalid: suppressed=True with non-None count
    with pytest.raises(ValidationError):
        _ = OmopRollupRow(
            ancestor_concept_id=132797,
            ancestor_concept_name="Sepsis",
            matched_descendant_concepts=350,
            distinct_patient_count=5,
            suppressed=True,
            encounter_count=7,
            total_paid_amount=Decimal("4200.00"),
        )

    # Invalid: suppressed=False with None count
    with pytest.raises(ValidationError):
        _ = OmopRollupRow(
            ancestor_concept_id=132797,
            ancestor_concept_name="Sepsis",
            matched_descendant_concepts=350,
            distinct_patient_count=None,
            suppressed=False,
            encounter_count=7,
            total_paid_amount=Decimal("4200.00"),
        )


def test_c4_parity_verification_report_zero_tolerance_invariant() -> None:
    """C4 forbids passed=True unless all row, monetary, sha256, and schema checks pass."""
    ok = ParityVerificationReport.model_validate(_sample_parity_kwargs())
    assert ok.passed is True

    failed_report = ParityVerificationReport.model_validate(
        {**_sample_parity_kwargs(), "row_count_delta": 1, "passed": False}
    )
    assert failed_report.passed is False

    bad_overrides: list[dict[str, object]] = [
        {"row_count_delta": 1},
        {"max_monetary_abs_delta": Decimal("0.01")},
        {"total_billed_delta": Decimal("0.01")},
        {"total_paid_delta": Decimal("-0.01")},
        {"total_co45_delta": Decimal("0.01")},
        {"deterministic_content_sha256_match": False},
        {"schema_precision_verified": False},
    ]
    for override in bad_overrides:
        with pytest.raises(ValidationError):
            _ = ParityVerificationReport.model_validate(
                {**_sample_parity_kwargs(), **override, "passed": True}
            )


def test_c5_benchmark_spec_and_receipt_validation() -> None:
    """C5 validates scenario IDs, sha256 checksum format, and non-negative metrics."""
    spec = BenchmarkScenarioSpec(
        scenario_id="S3_DELTA_LIQUID_MERGE",
        variant="liquid_merge",
        data_profile="benchmark_1m",
        spark_conf_overrides={"spark.sql.adaptive.enabled": "true"},
    )
    assert spec.spark_conf_overrides["spark.sql.adaptive.enabled"] == "true"

    receipt = BenchmarkRunReceipt.model_validate(_sample_receipt_kwargs())
    assert receipt.output_checksum_sha256 == _VALID_SHA256

    with pytest.raises(ValidationError):
        _ = BenchmarkRunReceipt.model_validate(
            {**_sample_receipt_kwargs(), "output_checksum_sha256": "not-a-sha"}
        )

    for neg_field in (
        "wall_clock_seconds",
        "shuffle_read_bytes",
        "shuffle_write_bytes",
        "disk_spill_bytes",
    ):
        with pytest.raises(ValidationError):
            _ = BenchmarkRunReceipt.model_validate({**_sample_receipt_kwargs(), neg_field: -1})


def test_c6_obo_principal_context_fail_closed() -> None:
    """C6 mandates fail_closed_enforced=True whenever auth_mode is DATABRICKS_OBO."""
    obo_ok = OboPrincipalContext(
        user_email="clinician@example.org",
        user_id="usr-42",
        auth_mode="DATABRICKS_OBO",
        allowed_clinic_ids=("SYN-CLN-001",),
        allowed_payer_ids=("SYN-PAY-0001",),
        has_forwarded_access_token=True,
        fail_closed_enforced=True,
        correlation_id="req-999",
    )
    assert obo_ok.fail_closed_enforced is True

    with pytest.raises(ValidationError):
        _ = OboPrincipalContext(
            user_email="clinician@example.org",
            user_id="usr-42",
            auth_mode="DATABRICKS_OBO",
            allowed_clinic_ids=(),
            allowed_payer_ids=(),
            has_forwarded_access_token=False,
            fail_closed_enforced=False,
            correlation_id="req-999",
        )


def test_c7_lakebase_audit_record_utc_validation() -> None:
    """C7 accepts UTC-aware datetimes and rejects naive or non-UTC offsets."""
    record = LakebaseAuditRecord(
        record_id=uuid4(),
        record_type="BENCHMARK_SNAPSHOT",
        owner_email="analyst@example.org",
        created_at_utc=datetime(2026, 12, 22, 14, 0, tzinfo=UTC),
        payload_json={"speedup": 2.4},
    )
    assert record.schema_version == "1.0.0"

    with pytest.raises(ValidationError):
        _ = LakebaseAuditRecord(
            record_id=uuid4(),
            record_type="BENCHMARK_SNAPSHOT",
            owner_email="analyst@example.org",
            created_at_utc=datetime(2026, 12, 22, 14, 0),
            payload_json={},
        )

    non_utc = timezone(timedelta(hours=-5))
    with pytest.raises(ValidationError):
        _ = LakebaseAuditRecord(
            record_id=uuid4(),
            record_type="BENCHMARK_SNAPSHOT",
            owner_email="analyst@example.org",
            created_at_utc=datetime(2026, 12, 22, 14, 0, tzinfo=non_utc),
            payload_json={},
        )


def test_c8_runtime_environment_config_defaults_and_home_path_guard() -> None:
    """C8 defaults match 00A port allocations and reject user home paths."""
    cfg = RuntimeEnvironmentConfig()
    assert cfg.env == "local"
    assert cfg.app_host == "127.0.0.1"
    assert cfg.app_port == 8120
    assert cfg.lakebase_host == "127.0.0.1"
    assert cfg.lakebase_port == 5434
    assert cfg.lakebase_db == "lakehouse_apps"
    assert cfg.mlflow_tracking_uri == "http://127.0.0.1:5050"

    bad_home_delta = Path("/" + "Users/example/delta")
    with pytest.raises(ValidationError):
        _ = RuntimeEnvironmentConfig(delta_warehouse_root=bad_home_delta)


def test_config_runtime_and_credentials_loading(monkeypatch: pytest.MonkeyPatch) -> None:
    """src.config resolves local 00A defaults, Databricks port 8000, and masked credentials."""
    for env_key in (
        "LAKEHOUSE_ENV",
        "APP_ENV",
        "ENV",
        "APP_HOST",
        "APP_PORT",
        "DATABRICKS_APP_PORT",
        "LAKEBASE_HOST",
        "LAKEBASE_PORT",
        "LAKEBASE_DB",
        "LAKEBASE_AUTH_MODE",
        "LAKEBASE_POSTGRES_USER",
        "LAKEBASE_POSTGRES_PASSWORD",
        "MLFLOW_TRACKING_URI",
    ):
        monkeypatch.delenv(env_key, raising=False)

    local_cfg = load_runtime_config()
    assert local_cfg.env == "local"
    assert local_cfg.app_port == 8120
    assert local_cfg.lakebase_port == 5434
    assert local_cfg.lakebase_db == "lakehouse_apps"
    assert local_cfg.mlflow_tracking_uri == "http://127.0.0.1:5050"

    monkeypatch.setenv("LAKEHOUSE_ENV", "databricks")
    dbx_default_cfg = load_runtime_config()
    assert dbx_default_cfg.env == "databricks"
    assert dbx_default_cfg.app_port == 8000
    assert dbx_default_cfg.lakebase_auth_mode == "oauth_token_pool"

    monkeypatch.setenv("DATABRICKS_APP_PORT", "8088")
    dbx_override_cfg = AppSettings().to_runtime_config()
    assert dbx_override_cfg.app_port == 8088

    # Credentials: default user & masked secret representation.
    default_creds = load_lakebase_credentials()
    assert isinstance(default_creds, LakebaseCredentials)
    assert default_creds.user == "lakebase_admin"
    assert default_creds.password is None

    synthetic_secret = "ephemeral-test-secret-do-not-leak"
    monkeypatch.setenv("LAKEBASE_POSTGRES_PASSWORD", synthetic_secret)
    loaded_creds = load_lakebase_credentials()
    assert loaded_creds.password is not None
    assert loaded_creds.password.get_secret_value() == synthetic_secret
    assert synthetic_secret not in repr(loaded_creds)
    assert synthetic_secret not in str(loaded_creds)


def test_runtime_checkable_protocols() -> None:
    """All 4 protocols in src/contracts/protocols.py support runtime isinstance checks."""

    class _StubMigrationEngine:
        @property
        def engine_name(self) -> str:
            return "duckdb"

        def run_rcm_monthly_close(self, input_dir: Path, output_dir: Path) -> Path:
            return output_dir / input_dir.name

        def run_omop_cohort_rollup(
            self,
            input_dir: Path,
            spec: OmopCohortRollupSpec,
        ) -> list[OmopRollupRow]:
            _ = (input_dir, spec)
            return []

        def verify_parity(
            self,
            workload_id: str,
            reference_dir: Path,
            candidate_dir: Path,
        ) -> ParityVerificationReport:
            _ = (reference_dir, candidate_dir)
            return ParityVerificationReport.model_validate(
                {**_sample_parity_kwargs(), "workload_id": workload_id}
            )

    class _StubBenchmarkRunner:
        def run_scenario(
            self,
            spec: BenchmarkScenarioSpec,
            data_dir: Path,
        ) -> BenchmarkRunReceipt:
            _ = (spec, data_dir)
            return BenchmarkRunReceipt.model_validate(_sample_receipt_kwargs())

    class _StubIdentityResolver:
        def resolve_principal(
            self,
            headers: Mapping[str, str],
            correlation_id: str,
        ) -> OboPrincipalContext:
            _ = headers
            return OboPrincipalContext(
                user_email="local@example.org",
                user_id="usr-local",
                auth_mode="LOCAL_DEV_MOCK",
                allowed_clinic_ids=("SYN-CLN-001",),
                allowed_payer_ids=("SYN-PAY-0001",),
                has_forwarded_access_token=False,
                fail_closed_enforced=True,
                correlation_id=correlation_id,
            )

    class _StubLakebaseRepo:
        def save_audit_record(
            self,
            principal: OboPrincipalContext,
            record: LakebaseAuditRecord,
        ) -> UUID:
            _ = principal
            return record.record_id

        def list_audit_records(
            self,
            principal: OboPrincipalContext,
            record_type: Literal["PARITY_RUN", "BENCHMARK_SNAPSHOT", "USER_FILTER_PRESET"]
            | None = None,
            limit: int = 50,
        ) -> list[LakebaseAuditRecord]:
            _ = (principal, record_type, limit)
            return []

    assert isinstance(_StubMigrationEngine(), MigrationEngineProtocol)
    assert isinstance(_StubBenchmarkRunner(), BenchmarkRunnerProtocol)
    assert isinstance(_StubIdentityResolver(), IdentityResolverProtocol)
    assert isinstance(_StubLakebaseRepo(), LakebaseRepositoryProtocol)

    empty = object()
    assert not isinstance(empty, MigrationEngineProtocol)
    assert not isinstance(empty, BenchmarkRunnerProtocol)
    assert not isinstance(empty, IdentityResolverProtocol)
    assert not isinstance(empty, LakebaseRepositoryProtocol)
