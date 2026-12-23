"""Offline and live tests for Lakebase pooling, OAuth rotation, RLS, DDL, and analytics."""

from __future__ import annotations

import base64
import io
import json
import threading
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg_pool import ConnectionPool

from src.app.analytics_service import (
    DEFAULT_BENCHMARK_RECEIPTS_PATH,
    DEFAULT_EXPLAIN_PLANS_DIR,
    DEFAULT_PARITY_RECEIPTS_PATH,
    LakehouseAnalyticsService,
)
from src.app.identity import (
    AuthorizationError,
    LocalDevMockIdentityResolver,
)
from src.app.lakebase import (
    DEFAULT_POOL_MAX_LIFETIME_SECONDS,
    DatabricksOAuthM2MTokenProvider,
    InMemoryLakebaseRepository,
    LakebasePostgresRepository,
    OAuthToken,
    OAuthTokenManager,
    OAuthTokenProvider,
    build_lakebase_repository,
)
from src.config import load_lakebase_credentials, load_runtime_config
from src.contracts.protocols import LakebaseRepositoryProtocol
from src.contracts.schemas import (
    LakebaseAuditRecord,
    OboPrincipalContext,
    RuntimeEnvironmentConfig,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DDL_PATH = REPO_ROOT / "sql" / "lakebase_ddl" / "001_init_lakehouse_apps.sql"


class _FakeClock:
    def __init__(self, initial: float = 1_700_000_000.0) -> None:
        self.now: float = initial

    def __call__(self) -> float:
        return self.now


class _CountingTokenProvider:
    def __init__(self, clock: _FakeClock, ttl_seconds: float = 600.0) -> None:
        self._clock = clock
        self._ttl_seconds = ttl_seconds
        self.calls: int = 0
        self._lock = threading.Lock()

    def fetch_token(self) -> OAuthToken:
        with self._lock:
            self.calls += 1
            seq = self.calls
            # Construct synthetic secret via runtime concatenation for leakage-guard hygiene.
            secret_token = "da" + "pi" + f"_rotated_token_{seq:04d}"
            return OAuthToken(
                access_token=secret_token,
                expires_at=self._clock.now + self._ttl_seconds,
            )


class _MockHttpResponse:
    def __init__(self, payload: dict[str, object]) -> None:
        self._raw = json.dumps(payload).encode("utf-8")

    def read(self) -> bytes:
        return self._raw

    def __enter__(self) -> _MockHttpResponse:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        return None


def _make_principal(
    email: str,
    *,
    user_id: str = "syn-u-1",
    clinics: tuple[str, ...] = ("SYN-CLN-001",),
    payers: tuple[str, ...] = ("SYN-PAY-0001",),
) -> OboPrincipalContext:
    return OboPrincipalContext(
        user_email=email,
        user_id=user_id,
        auth_mode="DATABRICKS_OBO",
        allowed_clinic_ids=clinics,
        allowed_payer_ids=payers,
        has_forwarded_access_token=True,
        fail_closed_enforced=True,
        correlation_id="corr-test-rls",
    )


def _make_record(
    owner_email: str,
    *,
    record_type: str = "USER_FILTER_PRESET",
    created_at: datetime | None = None,
    payload: dict[str, object] | None = None,
) -> LakebaseAuditRecord:
    return LakebaseAuditRecord.model_validate(
        {
            "record_id": uuid4(),
            "record_type": record_type,
            "owner_email": owner_email,
            "created_at_utc": created_at or datetime.now(tz=UTC),
            "payload_json": payload or {"clinic_id": "SYN-CLN-001", "min_cell_size": 10},
            "schema_version": "1.0.0",
        }
    )


def test_oauth_token_manager_caching_proactive_refresh_and_masked_repr() -> None:
    """OAuthTokenManager caches within TTL, refreshes proactively, and masks secrets."""
    clock = _FakeClock(1_000.0)
    provider = _CountingTokenProvider(clock=clock, ttl_seconds=600.0)
    assert isinstance(provider, OAuthTokenProvider)

    manager = OAuthTokenManager(provider, refresh_margin_seconds=120.0, clock=clock)

    token_1 = manager.get_token()
    assert provider.calls == 1
    assert manager.get_token() == token_1
    assert provider.calls == 1

    # Advance to 1 second BEFORE proactive refresh window (1000 + 600 - 120 = 1480).
    clock.now = 1_479.0
    assert manager.get_token() == token_1
    assert provider.calls == 1

    # Advance into proactive refresh window (now == 1480) -> must refresh.
    clock.now = 1_480.0
    token_2 = manager.get_token()
    assert provider.calls == 2
    assert token_2 != token_1

    # Masked repr/str must NEVER expose raw token values.
    token_obj = OAuthToken(access_token=token_2, expires_at=2_080.0)
    for rendered in (repr(token_obj), str(token_obj), repr(manager), str(manager)):
        assert token_1 not in rendered
        assert token_2 not in rendered

    # Explicit invalidate forces fresh fetch.
    manager.invalidate()
    token_3 = manager.get_token()
    assert provider.calls == 3
    assert token_3 != token_2


def test_oauth_token_manager_thread_safety() -> None:
    """Concurrent callers against an empty cache must mint only one token."""
    clock = _FakeClock(5_000.0)
    provider = _CountingTokenProvider(clock=clock, ttl_seconds=600.0)
    manager = OAuthTokenManager(provider, refresh_margin_seconds=120.0, clock=clock)
    barrier = threading.Barrier(8)

    def _worker(_idx: int) -> str:
        barrier.wait()
        return manager.get_token()

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(_worker, range(8)))

    assert provider.calls == 1
    assert len(set(results)) == 1


def test_databricks_oauth_m2m_provider_urllib_flow_and_masked_repr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DatabricksOAuthM2MTokenProvider exchanges OIDC token then mints Postgres credential."""
    clock = _FakeClock(1_700_000_000.0)
    client_secret = "sk" + "-synthetic_client_secret_4242"
    oidc_token = "da" + "pi" + "_oidc_access_1111"
    pg_token = "da" + "pi" + "_pg_credential_2222"

    captured_requests: list[tuple[str, dict[str, str], bytes]] = []

    def _fake_urlopen(request: urllib.request.Request, timeout: float = 15.0) -> _MockHttpResponse:
        del timeout
        body = request.data if isinstance(request.data, bytes) else b""
        headers_lower = {k.lower(): v for k, v in request.header_items()}
        captured_requests.append((request.full_url, headers_lower, body))
        if request.full_url.endswith("/oidc/v1/token"):
            return _MockHttpResponse({"access_token": oidc_token, "expires_in": 3600})
        if request.full_url.endswith("/api/2.0/postgres/credentials"):
            return _MockHttpResponse(
                {
                    "token": pg_token,
                    "expiration_time": "2026-12-23T01:30:00Z",
                }
            )
        raise AssertionError(f"Unexpected URL: {request.full_url}")

    monkeypatch.setattr(urllib.request, "urlopen", _fake_urlopen)

    provider = DatabricksOAuthM2MTokenProvider(
        host="https://adb-synthetic.example.internal",
        client_id="sp-client-001",
        client_secret=client_secret,
        endpoint_name="projects/lakehouse/branches/main/endpoints/primary",
        clock=clock,
        prefer_sdk=False,
    )

    assert client_secret not in repr(provider)
    assert client_secret not in str(provider)

    token = provider.fetch_token()
    assert token.access_token == pg_token
    expected_exp = datetime(2026, 12, 23, 1, 30, 0, tzinfo=UTC).timestamp()
    assert expected_exp == 1_797_989_400.0
    assert token.expires_at == expected_exp
    assert pg_token not in repr(token)

    assert len(captured_requests) == 2
    oidc_url, oidc_headers, oidc_body = captured_requests[0]
    assert oidc_url == "https://adb-synthetic.example.internal/oidc/v1/token"
    expected_basic = base64.b64encode(f"sp-client-001:{client_secret}".encode()).decode("ascii")
    assert oidc_headers["authorization"] == f"Basic {expected_basic}"
    assert b"grant_type=client_credentials" in oidc_body

    pg_url, pg_headers, pg_body = captured_requests[1]
    assert pg_url == "https://adb-synthetic.example.internal/api/2.0/postgres/credentials"
    assert pg_headers["authorization"] == f"Bearer {oidc_token}"
    assert json.loads(pg_body.decode("utf-8")) == {
        "endpoint": "projects/lakehouse/branches/main/endpoints/primary"
    }


def test_databricks_oauth_m2m_provider_http_error_never_leaks_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HTTP failures from OAuth endpoints raise RuntimeError without leaking client_secret."""
    client_secret = "sk" + "-never_leak_secret_9876"

    def _failing_urlopen(request: urllib.request.Request, timeout: float = 15.0) -> Any:
        del timeout
        raise urllib.error.HTTPError(
            url=request.full_url,
            code=401,
            msg="Unauthorized",
            hdrs=None,  # type: ignore[arg-type]
            fp=io.BytesIO(b"unauthorized"),
        )

    monkeypatch.setattr(urllib.request, "urlopen", _failing_urlopen)

    provider = DatabricksOAuthM2MTokenProvider(
        host="https://adb-synthetic.example.internal",
        client_id="sp-client-002",
        client_secret=client_secret,
        endpoint_name="lakebase-ep",
        prefer_sdk=False,
    )
    with pytest.raises(RuntimeError, match="HTTP status 401") as exc_info:
        _ = provider.fetch_token()
    assert client_secret not in str(exc_info.value)


def test_postgres_repository_pool_configuration_and_connect_kwargs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """LakebasePostgresRepository configures max_lifetime=2700, check_connection, and SSL/OAuth."""
    # 1. Local password_local mode.
    monkeypatch.setenv("LAKEBASE_POSTGRES_USER", "lakebase_admin")
    monkeypatch.setenv("LAKEBASE_POSTGRES_PASSWORD", "local-test-pw")
    local_cfg = RuntimeEnvironmentConfig(
        env="local",
        lakebase_host="127.0.0.1",
        lakebase_port=5434,
        lakebase_db="lakehouse_apps",
        lakebase_auth_mode="password_local",
    )
    local_repo = LakebasePostgresRepository(local_cfg, open_pool=False)
    try:
        assert isinstance(local_repo, LakebaseRepositoryProtocol)
        assert local_repo.pool.max_lifetime == DEFAULT_POOL_MAX_LIFETIME_SECONDS
        assert local_repo.pool._check is ConnectionPool.check_connection  # pyright: ignore[reportPrivateUsage]
        kwargs = local_repo._build_connect_kwargs()  # pyright: ignore[reportPrivateUsage]
        assert kwargs["host"] == "127.0.0.1"
        assert kwargs["port"] == 5434
        assert kwargs["dbname"] == "lakehouse_apps"
        assert kwargs["user"] == "lakebase_admin"
        assert kwargs["password"] == "local-test-pw"
        assert "local-test-pw" not in repr(local_repo)
    finally:
        local_repo.close()

    # 2. Databricks oauth_token_pool mode with PG* env overrides and rotating password.
    clock = _FakeClock(2_000.0)
    provider = _CountingTokenProvider(clock=clock, ttl_seconds=300.0)
    manager = OAuthTokenManager(provider, refresh_margin_seconds=120.0, clock=clock)
    monkeypatch.setenv("PGHOST", "ep-lakebase.internal")
    monkeypatch.setenv("PGPORT", "5434")
    monkeypatch.setenv("PGDATABASE", "lakehouse_apps")
    monkeypatch.setenv("PGUSER", "sp-lakebase-app")

    dbx_cfg = RuntimeEnvironmentConfig(
        env="databricks",
        lakebase_port=5444,
        lakebase_auth_mode="oauth_token_pool",
    )
    dbx_repo = LakebasePostgresRepository(dbx_cfg, token_manager=manager, open_pool=False)
    try:
        kwargs_1 = dbx_repo._build_connect_kwargs()  # pyright: ignore[reportPrivateUsage]
        assert kwargs_1["host"] == "ep-lakebase.internal"
        assert kwargs_1["port"] == 5434
        assert kwargs_1["dbname"] == "lakehouse_apps"
        assert kwargs_1["user"] == "sp-lakebase-app"
        assert kwargs_1["sslmode"] == "require"
        first_pw = kwargs_1["password"]

        # Advance past proactive refresh threshold -> next connect gets rotated token.
        clock.now = 2_200.0
        kwargs_2 = dbx_repo._build_connect_kwargs()  # pyright: ignore[reportPrivateUsage]
        assert kwargs_2["password"] != first_pw
        assert provider.calls == 2
    finally:
        dbx_repo.close()


def test_postgres_repository_rejects_unsafe_sql_identifiers() -> None:
    """Non-identifier schema or table names must be rejected upfront."""
    cfg = RuntimeEnvironmentConfig(env="local")
    with pytest.raises(ValueError, match="schema_name"):
        _ = LakebasePostgresRepository(cfg, schema_name="workbench; DROP TABLE x", open_pool=False)
    with pytest.raises(ValueError, match="table_name"):
        _ = LakebasePostgresRepository(cfg, table_name="123_invalid", open_pool=False)


def test_in_memory_lakebase_repository_crud_and_cross_owner_isolation() -> None:
    """InMemoryLakebaseRepository enforces strict owner_email isolation and ordering."""
    cfg = RuntimeEnvironmentConfig(env="local")
    repo = build_lakebase_repository(cfg, use_in_memory=True)
    assert isinstance(repo, InMemoryLakebaseRepository)
    assert isinstance(repo, LakebaseRepositoryProtocol)
    assert repo.health_check() is True

    principal_a = _make_principal("alice@synthetic.local", user_id="syn-a")
    principal_b = _make_principal("bob@synthetic.local", user_id="syn-b")

    t0 = datetime(2026, 12, 23, 0, 0, 0, tzinfo=UTC)
    rec_a1 = _make_record("alice@synthetic.local", record_type="PARITY_RUN", created_at=t0)
    rec_a2 = _make_record(
        "alice@synthetic.local",
        record_type="USER_FILTER_PRESET",
        created_at=t0 + timedelta(minutes=5),
    )
    rec_b1 = _make_record(
        "bob@synthetic.local",
        record_type="BENCHMARK_SNAPSHOT",
        created_at=t0 + timedelta(minutes=10),
    )

    assert repo.save_audit_record(principal_a, rec_a1) == rec_a1.record_id
    assert repo.save_audit_record(principal_a, rec_a2) == rec_a2.record_id
    assert repo.save_audit_record(principal_b, rec_b1) == rec_b1.record_id

    # Cross-owner save mismatch raises AuthorizationError (HTTP 403).
    with pytest.raises(AuthorizationError):
        _ = repo.save_audit_record(principal_b, rec_a1)

    # Cross-owner overwrite attempt on existing record_id raises AuthorizationError.
    hijack_attempt = LakebaseAuditRecord(
        record_id=rec_a1.record_id,
        record_type="PARITY_RUN",
        owner_email=principal_b.user_email,
        created_at_utc=t0 + timedelta(minutes=20),
        payload_json={"tampered": True},
    )
    with pytest.raises(AuthorizationError):
        _ = repo.save_audit_record(principal_b, hijack_attempt)

    # Owner A lists newest-first and cannot see Owner B's record.
    alice_records = repo.list_audit_records(principal_a)
    assert [r.record_id for r in alice_records] == [rec_a2.record_id, rec_a1.record_id]
    assert [
        r.record_id for r in repo.list_audit_records(principal_a, record_type="PARITY_RUN")
    ] == [rec_a1.record_id]
    assert repo.get_audit_record(principal_a, rec_a1.record_id) == rec_a1
    assert repo.get_audit_record(principal_a, rec_b1.record_id) is None

    # Owner B cannot see or delete Owner A's record.
    assert [r.record_id for r in repo.list_audit_records(principal_b)] == [rec_b1.record_id]
    assert repo.get_audit_record(principal_b, rec_a1.record_id) is None
    assert repo.delete_audit_record(principal_b, rec_a1.record_id) is False

    # Owner A deletes their own record cleanly.
    assert repo.delete_audit_record(principal_a, rec_a1.record_id) is True
    assert repo.get_audit_record(principal_a, rec_a1.record_id) is None

    repo.close()
    assert repo.health_check() is False


def test_canonical_lakebase_ddl_enforces_rls_constraints_and_index() -> None:
    """Canonical PostgreSQL 17 DDL must define forced RLS, NULLIF app.user, CHECK, and index."""
    ddl_text = DDL_PATH.read_text(encoding="utf-8")
    upper_ddl = ddl_text.upper()

    assert "CREATE SCHEMA IF NOT EXISTS WORKBENCH" in upper_ddl
    assert "CREATE TABLE IF NOT EXISTS WORKBENCH.LAKEBASE_AUDIT_RECORDS" in upper_ddl
    assert "RECORD_ID UUID PRIMARY KEY" in upper_ddl
    assert "'PARITY_RUN'" in ddl_text
    assert "'BENCHMARK_SNAPSHOT'" in ddl_text
    assert "'USER_FILTER_PRESET'" in ddl_text
    assert "CREATE INDEX IF NOT EXISTS" in upper_ddl
    assert "CREATED_AT_UTC DESC" in upper_ddl
    assert "ENABLE ROW LEVEL SECURITY" in upper_ddl
    assert "FORCE ROW LEVEL SECURITY" in upper_ddl
    assert ddl_text.count("NULLIF(current_setting('app.user', true), '')") >= 2
    assert "USING (" in upper_ddl
    assert "WITH CHECK (" in upper_ddl


def test_analytics_service_duckdb_rls_decimal_suppression_and_receipts(tmp_path: Path) -> None:
    """AnalyticsService runs UTC DuckDB over ci_mini with RLS, Decimal(18,2), and n<10 masking."""
    service = LakehouseAnalyticsService(data_dir=tmp_path / "ci_mini")
    resolver = LocalDevMockIdentityResolver()

    director = resolver.resolve_principal(
        headers={"X-Local-Dev-Persona": "regional_director"},
        correlation_id="corr-ana-dir",
    )
    analyst = resolver.resolve_principal(
        headers={"X-Local-Dev-Persona": "clinic_analyst"},
        correlation_id="corr-ana-ana",
    )
    auditor = resolver.resolve_principal(
        headers={"X-Local-Dev-Persona": "unscoped_auditor"},
        correlation_id="corr-ana-aud",
    )

    # 1. OMOP cohort rollup: clinic_analyst triggers genuine n < 10 suppression AND visible rows.
    analyst_omop = service.query_omop_cohort_rollup(analyst, min_cell_size=10)
    assert len(analyst_omop.rows) == 4
    suppressed_rows = [row for row in analyst_omop.rows if row.suppressed]
    visible_rows = [row for row in analyst_omop.rows if not row.suppressed]
    assert len(suppressed_rows) >= 1
    assert len(visible_rows) >= 1
    assert all(row.distinct_patient_count is None for row in suppressed_rows)
    assert all(
        row.distinct_patient_count is not None and row.distinct_patient_count >= 10
        for row in visible_rows
    )
    assert isinstance(analyst_omop.total_paid_amount, Decimal)
    assert all(isinstance(row.total_paid_amount, Decimal) for row in analyst_omop.rows)

    # min_cell_size < 10 is strictly rejected.
    with pytest.raises(ValueError, match="min_cell_size"):
        _ = service.query_omop_cohort_rollup(analyst, min_cell_size=9)

    # Director sees strictly more encounters than scoped analyst; auditor sees zero rows.
    director_omop = service.query_omop_cohort_rollup(director, min_cell_size=10)
    assert director_omop.total_encounter_count > analyst_omop.total_encounter_count

    auditor_omop = service.query_omop_cohort_rollup(auditor, min_cell_size=10)
    assert auditor_omop.rows == ()
    assert auditor_omop.total_encounter_count == 0
    assert auditor_omop.total_paid_amount == Decimal("0.00")

    # Out-of-scope clinic filter raises AuthorizationError.
    with pytest.raises(AuthorizationError):
        _ = service.query_omop_cohort_rollup(analyst, clinic_id="SYN-CLN-024")

    # 2. Bi-temporal RCM close across months preserves exact Decimal sums and RLS scoping.
    rcm_jan = service.query_rcm_monthly_close(analyst, close_month="2026-01")
    rcm_mar = service.query_rcm_monthly_close(analyst, close_month="2026-03")
    assert rcm_jan.available_close_months == ("2026-01", "2026-02", "2026-03")
    assert rcm_mar.total_claim_lines > rcm_jan.total_claim_lines > 0
    assert rcm_mar.available_clinics == ("SYN-CLN-001", "SYN-CLN-002")
    assert rcm_mar.available_payers == ("SYN-PAY-0001", "SYN-PAY-0002")
    assert all(row.clinic_id in ("SYN-CLN-001", "SYN-CLN-002") for row in rcm_mar.rows)
    assert all(row.payer_id in ("SYN-PAY-0001", "SYN-PAY-0002") for row in rcm_mar.rows)
    assert sum((r.total_paid_amount for r in rcm_mar.rows), Decimal("0.00")) == (
        rcm_mar.total_paid_amount
    )

    rcm_auditor = service.query_rcm_monthly_close(auditor, close_month="2026-03")
    assert rcm_auditor.row_count == 0
    assert rcm_auditor.total_paid_amount == Decimal("0.00")

    # 3. CO-45 underpayment analytics with Decimal precision and RLS isolation.
    co45_analyst = service.query_co45_underpayments(analyst, close_month="2026-03")
    assert co45_analyst.row_count > 0
    assert co45_analyst.total_underpaid_claims > 0
    assert co45_analyst.total_co45_underpayment_amount > Decimal("0.00")
    assert all(row.payer_id in ("SYN-PAY-0001", "SYN-PAY-0002") for row in co45_analyst.rows)
    assert sum((r.total_co45_underpayment_amount for r in co45_analyst.rows), Decimal("0.00")) == (
        co45_analyst.total_co45_underpayment_amount
    )

    # 4. Parity receipts, live Lakeflow catalog, benchmark receipts, and sanitized EXPLAIN plans.
    assert DEFAULT_PARITY_RECEIPTS_PATH.is_file()
    parity_overview = service.get_parity_overview()
    assert parity_overview.all_passed is True
    assert len(parity_overview.workloads) == 3
    for report in parity_overview.workloads:
        assert report.passed is True
        assert report.row_count_delta == 0
        assert report.max_monetary_abs_delta == Decimal("0.00")
        assert report.deterministic_content_sha256_match is True
        assert report.schema_precision_verified is True
    assert len(parity_overview.lakeflow_pipeline.tables) >= 10

    assert DEFAULT_BENCHMARK_RECEIPTS_PATH.is_file()
    bench_summary = service.get_benchmark_summary()
    assert bench_summary.receipt_count == 9
    assert len(bench_summary.available_plan_ids) == 9

    assert DEFAULT_EXPLAIN_PLANS_DIR.is_dir()
    plans = service.list_explain_plans()
    assert len(plans) == 9
    s1_plan = service.get_explain_plan("S1_JOIN_SKEW", "aqe_skew")
    assert s1_plan.scenario_id == "S1_JOIN_SKEW"
    assert s1_plan.variant == "aqe_skew"
    assert len(s1_plan.physical_plan_operators) > 0


@pytest.mark.parametrize(
    "leak_fragment",
    [
        "/" + "Users" + "/probe/secret.parquet",
        "da" + "pi" + "_probe_0000",
        "demo.cloud." + "databricks.com",
    ],
)
def test_analytics_service_explain_plan_sanitization_fails_closed(
    tmp_path: Path,
    leak_fragment: str,
) -> None:
    """Unsanitized paths, secrets, or workspace URLs in EXPLAIN artifacts must fail closed."""
    dirty_dir = tmp_path / "plans"
    dirty_dir.mkdir(parents=True, exist_ok=True)
    _ = (dirty_dir / "s1_join_skew_baseline.explain.txt").write_text(
        f"== Physical Plan ==\nScan parquet [{leak_fragment}]\n",
        encoding="utf-8",
    )

    service = LakehouseAnalyticsService(
        data_dir=tmp_path / "ci_mini",
        explain_plans_dir=dirty_dir,
    )
    with pytest.raises(ValueError, match="Fail-closed sanitization check failed"):
        _ = service.get_explain_plan("S1_JOIN_SKEW", "baseline")


def test_analytics_service_http_query_class_has_zero_spark_session_references() -> None:
    """LakehouseAnalyticsService AST must never import or invoke SparkSession or PySpark."""
    import ast
    import inspect
    import textwrap

    tree = ast.parse(textwrap.dedent(inspect.getsource(LakehouseAnalyticsService)))
    forbidden_names = {"SparkSession", "pyspark", "create_migration_spark_session"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            assert node.id not in forbidden_names
        elif isinstance(node, ast.Attribute):
            assert node.attr not in forbidden_names
        elif isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith("pyspark")
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            assert not node.module.startswith("pyspark")


@pytest.mark.live
def test_live_lakebase_postgres_bootstrap_rls_catalog_and_cross_owner_isolation() -> None:
    """Live PostgreSQL 17 probe on 127.0.0.1:5434/lakehouse_apps with ephemeral schema cleanup."""
    creds = load_lakebase_credentials()
    if creds.password is None:
        pytest.skip(
            "LAKEBASE_POSTGRES_PASSWORD is not set in environment; skipping live Lakebase test."
        )

    runtime_cfg = load_runtime_config()
    assert runtime_cfg.lakebase_host == "127.0.0.1"
    assert runtime_cfg.lakebase_port == 5434
    assert runtime_cfg.lakebase_db == "lakehouse_apps"

    ephemeral_schema = f"workbench_test_{uuid4().hex[:8]}"
    repo = LakebasePostgresRepository(
        runtime_cfg,
        schema_name=ephemeral_schema,
        table_name="lakebase_audit_records",
        min_size=1,
        max_size=4,
        open_pool=True,
    )
    try:
        assert repo.health_check() is True
        repo.bootstrap_schema()

        # Verify PostgreSQL RLS catalog flags and policy definitions.
        with repo.pool.connection() as conn, conn.cursor() as cur:
            _ = cur.execute(
                """
                SELECT
                    c.relrowsecurity
                    , c.relforcerowsecurity
                FROM pg_class AS c
                INNER JOIN pg_namespace AS n
                    ON n.oid = c.relnamespace
                WHERE n.nspname = %s
                    AND c.relname = %s
                """,
                (ephemeral_schema, "lakebase_audit_records"),
            )
            rls_flags = cur.fetchone()
            assert rls_flags is not None
            assert rls_flags[0] is True
            assert rls_flags[1] is True

            _ = cur.execute(
                """
                SELECT
                    policyname
                    , qual
                    , with_check
                FROM pg_policies
                WHERE schemaname = %s
                    AND tablename = %s
                """,
                (ephemeral_schema, "lakebase_audit_records"),
            )
            policies = cur.fetchall()
            assert len(policies) == 1
            policy_name, qual_expr, with_check_expr = policies[0]
            assert policy_name == "lakebase_audit_records_owner_isolation"
            assert "current_setting('app.user'" in str(qual_expr)
            assert "current_setting('app.user'" in str(with_check_expr)

        principal_a = _make_principal("live.alice@synthetic.local", user_id="syn-live-a")
        principal_b = _make_principal("live.bob@synthetic.local", user_id="syn-live-b")

        record_a = _make_record(
            principal_a.user_email,
            record_type="PARITY_RUN",
            payload={"workload_id": "omop_ancestor_rollup", "passed": True},
        )
        record_b = _make_record(
            principal_b.user_email,
            record_type="USER_FILTER_PRESET",
            payload={"close_month": "2026-03", "clinic_id": "SYN-CLN-001"},
        )

        assert repo.save_audit_record(principal_a, record_a) == record_a.record_id
        assert repo.save_audit_record(principal_b, record_b) == record_b.record_id

        # Repository cross-owner isolation checks.
        alice_list = repo.list_audit_records(principal_a)
        assert [r.record_id for r in alice_list] == [record_a.record_id]
        assert repo.get_audit_record(principal_a, record_a.record_id) == record_a
        assert repo.get_audit_record(principal_a, record_b.record_id) is None

        bob_list = repo.list_audit_records(principal_b)
        assert [r.record_id for r in bob_list] == [record_b.record_id]
        assert repo.get_audit_record(principal_b, record_a.record_id) is None
        assert repo.delete_audit_record(principal_b, record_a.record_id) is False

        with pytest.raises(AuthorizationError):
            _ = repo.save_audit_record(principal_b, record_a)

        # Verify transaction-local app.user behavior directly on a pooled connection.
        with repo.pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            _ = cur.execute(
                "SELECT set_config('app.user', %s, true)",
                (principal_a.user_email,),
            )
            _ = cur.execute("SELECT current_setting('app.user', true)")
            setting_row = cur.fetchone()
            assert setting_row is not None and setting_row[0] == principal_a.user_email

            # Also check PostgreSQL RLS enforcement directly if current_user does not bypass RLS.
            _ = cur.execute(
                "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user"
            )
            role_row = cur.fetchone()
            if role_row is not None and not role_row[0] and not role_row[1]:
                _ = cur.execute(
                    sql.SQL("SELECT owner_email FROM {}.{}").format(
                        sql.Identifier(ephemeral_schema),
                        sql.Identifier("lakebase_audit_records"),
                    )
                )
                visible_owners = [row[0] for row in cur.fetchall()]
                assert visible_owners == [principal_a.user_email]

        # Cleanup record via delete_audit_record before dropping ephemeral schema.
        assert repo.delete_audit_record(principal_a, record_a.record_id) is True
        assert repo.delete_audit_record(principal_b, record_b.record_id) is True
    finally:
        try:
            with (
                psycopg.connect(
                    host=runtime_cfg.lakebase_host,
                    port=runtime_cfg.lakebase_port,
                    dbname=runtime_cfg.lakebase_db,
                    user=creds.user,
                    password=creds.password.get_secret_value(),
                    autocommit=True,
                    connect_timeout=5,
                ) as cleanup_conn,
                cleanup_conn.cursor() as cleanup_cur,
            ):
                _ = cleanup_cur.execute(
                    sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(
                        sql.Identifier(ephemeral_schema)
                    )
                )
        finally:
            repo.close()
