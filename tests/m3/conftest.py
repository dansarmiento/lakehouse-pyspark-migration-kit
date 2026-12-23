"""Shared offline fixtures for Milestone M3 FastAPI route tests."""

from __future__ import annotations

from collections.abc import Generator
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from src.app.analytics_service import DEFAULT_CI_MINI_DATA_DIR, LakehouseAnalyticsService
from src.app.api import create_app
from src.app.identity import (
    ALL_CI_MINI_CLINIC_IDS,
    ALL_CI_MINI_PAYER_IDS,
    DatabricksOboIdentityResolver,
    PrincipalScope,
    ScopeRegistry,
)
from src.app.lakebase import InMemoryLakebaseRepository
from src.contracts.schemas import RuntimeEnvironmentConfig
from src.data_gen.generator import build_scale_spec, generate_dataset

OBO_ANALYST_EMAIL = "analyst.one@synthetic.enterprise.example"
OBO_DIRECTOR_EMAIL = "director.two@synthetic.enterprise.example"
OBO_UNMAPPED_EMAIL = "unmapped.auditor@synthetic.enterprise.example"


def _has_ci_mini_files(directory: Path) -> bool:
    required = (
        directory / "encounters.parquet",
        directory / "fee_schedule.parquet",
        directory / "concept.parquet",
        directory / "concept_ancestor.parquet",
    )
    if not all(path.is_file() for path in required):
        return False
    claims_root = directory / "claims_monthly"
    return claims_root.is_dir() and any(claims_root.rglob("*.parquet"))


@pytest.fixture(scope="session")
def m3_ci_mini_data_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Return cached ci_mini dataset directory, generating once in temp storage if absent."""
    if _has_ci_mini_files(DEFAULT_CI_MINI_DATA_DIR):
        return DEFAULT_CI_MINI_DATA_DIR
    tmp_root = tmp_path_factory.mktemp("m3_ci_mini_data")
    spec = build_scale_spec("ci_mini", Path("ci_mini"), seed=202701)
    summary = generate_dataset(spec, base_dir=tmp_root)
    return summary.output_dir


@pytest.fixture(scope="session")
def m3_analytics_service(m3_ci_mini_data_dir: Path) -> LakehouseAnalyticsService:
    """Session-scoped UTC DuckDB analytics service backed by deterministic ci_mini Parquet."""
    return LakehouseAnalyticsService(data_dir=m3_ci_mini_data_dir)


@pytest.fixture
def m3_local_repo() -> InMemoryLakebaseRepository:
    """Fresh in-memory Lakebase repository for local-mode API tests."""
    return InMemoryLakebaseRepository()


@pytest.fixture
def m3_local_client(
    m3_analytics_service: LakehouseAnalyticsService,
    m3_local_repo: InMemoryLakebaseRepository,
) -> Generator[httpx.Client, None, None]:
    """Offline FastAPI TestClient running in ENV=local with persona switching enabled."""
    cfg = RuntimeEnvironmentConfig(
        env="local",
        app_host="127.0.0.1",
        app_port=8120,
        lakebase_auth_mode="password_local",
    )
    fastapi_app = create_app(
        config=cfg,
        lakebase_repository=m3_local_repo,
        analytics_service=m3_analytics_service,
    )
    with TestClient(fastapi_app) as client:
        yield client


@pytest.fixture
def m3_databricks_scope_registry() -> ScopeRegistry:
    """Deterministic ScopeRegistry for fail-closed Databricks OBO route tests."""
    return ScopeRegistry(
        scopes={
            OBO_ANALYST_EMAIL: PrincipalScope(
                allowed_clinic_ids=("SYN-CLN-001", "SYN-CLN-002"),
                allowed_payer_ids=("SYN-PAY-0001", "SYN-PAY-0002"),
            ),
            OBO_DIRECTOR_EMAIL: PrincipalScope(
                allowed_clinic_ids=ALL_CI_MINI_CLINIC_IDS,
                allowed_payer_ids=ALL_CI_MINI_PAYER_IDS,
            ),
        }
    )


@pytest.fixture
def m3_databricks_repo() -> InMemoryLakebaseRepository:
    """Fresh in-memory Lakebase repository for Databricks OBO API tests."""
    return InMemoryLakebaseRepository()


@pytest.fixture
def m3_databricks_client(
    m3_analytics_service: LakehouseAnalyticsService,
    m3_databricks_repo: InMemoryLakebaseRepository,
    m3_databricks_scope_registry: ScopeRegistry,
) -> Generator[httpx.Client, None, None]:
    """Offline FastAPI TestClient running in strict fail-closed ENV=databricks OBO mode."""
    cfg = RuntimeEnvironmentConfig(
        env="databricks",
        app_host="0.0.0.0",
        app_port=8000,
        lakebase_auth_mode="oauth_token_pool",
    )
    resolver = DatabricksOboIdentityResolver(scope_registry=m3_databricks_scope_registry)
    fastapi_app = create_app(
        config=cfg,
        identity_resolver=resolver,
        lakebase_repository=m3_databricks_repo,
        analytics_service=m3_analytics_service,
    )
    with TestClient(fastapi_app) as client:
        yield client
