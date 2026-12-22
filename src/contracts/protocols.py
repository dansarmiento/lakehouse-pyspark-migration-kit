"""Runtime-checkable structural protocols for lakehouse-pyspark-migration-kit.

AST Purity Law: this module imports exclusively from the Python 3.12 standard
library and relative modules inside src/contracts/.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Protocol, runtime_checkable
from uuid import UUID

from .schemas import (
    AuditRecordType,
    BenchmarkRunReceipt,
    BenchmarkScenarioSpec,
    LakebaseAuditRecord,
    OboPrincipalContext,
    OmopCohortRollupSpec,
    OmopRollupRow,
    ParityVerificationReport,
)


@runtime_checkable
class MigrationEngineProtocol(Protocol):
    """Protocol implemented by reference (DuckDB) and candidate (PySpark/Delta) engines."""

    @property
    def engine_name(self) -> str:
        """Return the engine identifier."""
        ...

    def run_rcm_monthly_close(self, input_dir: Path, output_dir: Path) -> Path:
        """Execute RCM monthly close aggregation and return the output path."""
        ...

    def run_omop_cohort_rollup(
        self,
        input_dir: Path,
        spec: OmopCohortRollupSpec,
    ) -> list[OmopRollupRow]:
        """Execute OMOP cohort concept-ancestor rollup with small-cell suppression."""
        ...

    def verify_parity(
        self,
        workload_id: str,
        reference_dir: Path,
        candidate_dir: Path,
    ) -> ParityVerificationReport:
        """Compare candidate output against reference output and produce a parity report."""
        ...


@runtime_checkable
class BenchmarkRunnerProtocol(Protocol):
    """Protocol for executing PySpark/Delta performance benchmark scenarios."""

    def run_scenario(
        self,
        spec: BenchmarkScenarioSpec,
        data_dir: Path,
    ) -> BenchmarkRunReceipt:
        """Run a benchmark scenario and return its verified execution receipt."""
        ...


@runtime_checkable
class IdentityResolverProtocol(Protocol):
    """Protocol for resolving OBO or local development principal context from HTTP headers."""

    def resolve_principal(
        self,
        headers: Mapping[str, str],
        correlation_id: str,
    ) -> OboPrincipalContext:
        """Resolve an authenticated principal without retaining raw bearer tokens."""
        ...


@runtime_checkable
class LakebaseRepositoryProtocol(Protocol):
    """Protocol for persisting and querying Lakebase audit records."""

    def save_audit_record(
        self,
        principal: OboPrincipalContext,
        record: LakebaseAuditRecord,
    ) -> UUID:
        """Persist an audit record on behalf of the principal and return its UUID."""
        ...

    def list_audit_records(
        self,
        principal: OboPrincipalContext,
        record_type: AuditRecordType | None = None,
        limit: int = 50,
    ) -> list[LakebaseAuditRecord]:
        """List audit records visible to the principal, optionally filtered by record_type."""
        ...


__all__ = [
    "BenchmarkRunnerProtocol",
    "IdentityResolverProtocol",
    "LakebaseRepositoryProtocol",
    "MigrationEngineProtocol",
]
