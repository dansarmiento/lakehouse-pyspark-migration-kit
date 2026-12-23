"""FastAPI application factory, 11 locked /api/* routes, OBO RLS enforcement, and SPA serving.

Zero-Spark HTTP Law: every HTTP handler delegates exclusively to the UTC DuckDB analytics
service and Lakebase repository; no SparkSession is ever constructed or imported here.
"""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Literal, Protocol, cast, runtime_checkable
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Query, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.base import RequestResponseEndpoint

from src.app.analytics_service import (
    MIN_PRIVACY_CELL_SIZE,
    BenchmarkSummaryResponse,
    Co45UnderpaymentQueryResponse,
    LakehouseAnalyticsService,
    OmopCohortQueryResponse,
    ParityOverviewResponse,
    RcmCloseQueryResponse,
    SanitizedExplainPlan,
)
from src.app.identity import (
    LOCAL_DEV_PERSONAS,
    AuthenticationError,
    AuthorizationError,
    build_identity_resolver,
)
from src.app.lakebase import InMemoryLakebaseRepository, LakebasePostgresRepository
from src.config import load_lakebase_credentials, load_runtime_config
from src.contracts.protocols import IdentityResolverProtocol, LakebaseRepositoryProtocol
from src.contracts.schemas import (
    AuditRecordType,
    BenchmarkScenarioId,
    CareSetting,
    LakebaseAuditRecord,
    OboPrincipalContext,
    RuntimeEnvironmentConfig,
)

HEADER_CORRELATION_ID = "X-Correlation-ID"
DEFAULT_STATIC_DIR: Path = Path(__file__).resolve().parent / "static"

_CORRELATION_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_CLOSE_MONTH_QUERY_PATTERN = r"^\d{4}-(0[1-9]|1[0-2])$"
_VALID_SCENARIO_IDS: dict[str, BenchmarkScenarioId] = {
    "S1_JOIN_SKEW": "S1_JOIN_SKEW",
    "S2_DIMENSION_BROADCAST": "S2_DIMENSION_BROADCAST",
    "S3_DELTA_LIQUID_MERGE": "S3_DELTA_LIQUID_MERGE",
    "S4_WINDOW_ANALYTICS": "S4_WINDOW_ANALYTICS",
}
_VARIANT_SORT_ORDER: dict[str, int] = {
    "baseline": 0,
    "static_partition": 0,
    "salted": 1,
    "aqe_skew": 2,
    "broadcast": 1,
    "liquid_merge": 1,
    "optimized_window": 1,
}
_PERSONA_DISPLAY_ORDER: tuple[str, ...] = (
    "regional_director",
    "clinic_analyst",
    "unscoped_auditor",
)


@runtime_checkable
class _DeletableRepository(Protocol):
    def delete_audit_record(
        self,
        principal: OboPrincipalContext,
        record_id: UUID,
    ) -> bool: ...


@runtime_checkable
class _HealthCheckableRepository(Protocol):
    def health_check(self) -> bool: ...


@runtime_checkable
class _ClosableRepository(Protocol):
    def close(self) -> None: ...


class ErrorResponse(BaseModel):
    """Structured JSON error payload echoed on domain, validation, and routing failures."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    detail: object
    error_code: str
    correlation_id: str


class HealthResponse(BaseModel):
    """Unauthenticated service health and readiness response."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    status: Literal["ok", "degraded"]
    env: Literal["local", "databricks"]
    lakebase_auth_mode: Literal["password_local", "oauth_token_pool"]
    lakebase_healthy: bool
    static_ui_built: bool
    parity_workloads_verified: int = Field(ge=0)
    correlation_id: str


class LocalPersonaSummary(BaseModel):
    """Summary of an available local development persona preset (env == 'local' only)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    persona_key: str
    display_name: str
    role_label: str
    description: str
    user_email: str
    allowed_clinic_count: int = Field(ge=0)
    allowed_payer_count: int = Field(ge=0)


class PrincipalResponse(BaseModel):
    """Authenticated principal identity, RLS scope, and persona-switcher eligibility."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    principal: OboPrincipalContext
    persona_switching_enabled: bool
    active_persona_key: str | None
    available_personas: tuple[LocalPersonaSummary, ...]


class ScenarioExplainPlansResponse(BaseModel):
    """Sanitized EXPLAIN FORMATTED plans for a single benchmark scenario."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    scenario_id: BenchmarkScenarioId
    plan_count: int = Field(ge=0)
    plans: tuple[SanitizedExplainPlan, ...]


class LakebaseRecordListResponse(BaseModel):
    """Principal-scoped list of Lakebase audit records and saved filter presets."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    owner_email: str
    record_type_filter: AuditRecordType | None
    record_count: int = Field(ge=0)
    records: tuple[LakebaseAuditRecord, ...]


class CreateLakebaseRecordRequest(BaseModel):
    """Strict request payload for creating an owner-scoped Lakebase audit record."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    record_type: AuditRecordType
    payload_json: dict[str, object]
    owner_email: str | None = None
    schema_version: str = Field(default="1.0.0", min_length=1, max_length=32)


class DeleteLakebaseRecordResponse(BaseModel):
    """Confirmation payload returned when an owner-scoped Lakebase record is deleted."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    deleted: Literal[True] = True
    record_id: UUID


def _sanitize_correlation_id(raw_value: str | None) -> str:
    if raw_value is not None:
        cleaned = raw_value.strip()
        if _CORRELATION_ID_RE.fullmatch(cleaned):
            return cleaned
    return str(uuid4())


def _get_correlation_id(request: Request) -> str:
    existing: object = getattr(request.state, "correlation_id", None)
    if isinstance(existing, str) and existing:
        return existing
    generated = _sanitize_correlation_id(request.headers.get(HEADER_CORRELATION_ID))
    request.state.correlation_id = generated
    return generated


def _resolve_request_principal(request: Request) -> OboPrincipalContext:
    correlation_id = _get_correlation_id(request)
    resolver = cast(IdentityResolverProtocol, request.app.state.identity_resolver)
    headers: Mapping[str, str] = request.headers
    return resolver.resolve_principal(headers, correlation_id)


PrincipalDep = Annotated[OboPrincipalContext, Depends(_resolve_request_principal)]


def _error_json_response(
    *,
    status_code: int,
    detail: object,
    error_code: str,
    correlation_id: str,
) -> JSONResponse:
    payload = ErrorResponse(
        detail=detail,
        error_code=error_code,
        correlation_id=correlation_id,
    )
    return JSONResponse(
        status_code=status_code,
        content=payload.model_dump(mode="json"),
        headers={HEADER_CORRELATION_ID: correlation_id},
    )


def _check_repository_health(repo: LakebaseRepositoryProtocol) -> bool:
    if isinstance(repo, LakebasePostgresRepository) and repo.pool.closed:
        return False
    if isinstance(repo, _HealthCheckableRepository):
        return repo.health_check()
    return True


def _build_local_persona_summaries() -> tuple[LocalPersonaSummary, ...]:
    ordered_keys = [key for key in _PERSONA_DISPLAY_ORDER if key in LOCAL_DEV_PERSONAS]
    extra_keys = sorted(key for key in LOCAL_DEV_PERSONAS if key not in ordered_keys)
    summaries: list[LocalPersonaSummary] = []
    for key in [*ordered_keys, *extra_keys]:
        preset = LOCAL_DEV_PERSONAS[key]
        summaries.append(
            LocalPersonaSummary(
                persona_key=preset.persona_key,
                display_name=preset.display_name,
                role_label=preset.role_label,
                description=preset.description,
                user_email=preset.user_email,
                allowed_clinic_count=len(preset.allowed_clinic_ids),
                allowed_payer_count=len(preset.allowed_payer_ids),
            )
        )
    return tuple(summaries)


def _match_active_persona_key(user_email: str) -> str | None:
    normalized = user_email.strip().lower()
    for key, preset in LOCAL_DEV_PERSONAS.items():
        if preset.user_email.lower() == normalized:
            return key
    return None


def _build_default_repository(
    config: RuntimeEnvironmentConfig,
) -> LakebasePostgresRepository | InMemoryLakebaseRepository:
    if (
        config.env == "local"
        and config.lakebase_auth_mode == "password_local"
        and load_lakebase_credentials().password is None
    ):
        return InMemoryLakebaseRepository()
    return LakebasePostgresRepository(config, open_pool=False)


def _normalize_optional_filter(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned if cleaned else None


def create_app(
    *,
    config: RuntimeEnvironmentConfig | None = None,
    identity_resolver: IdentityResolverProtocol | None = None,
    lakebase_repository: LakebaseRepositoryProtocol | None = None,
    analytics_service: LakehouseAnalyticsService | None = None,
    static_dir: Path | None = None,
    bootstrap_schema_on_startup: bool = False,
) -> FastAPI:
    """Create a configured FastAPI workbench application without eager network I/O."""
    resolved_config = config if config is not None else load_runtime_config()
    resolved_identity = (
        identity_resolver
        if identity_resolver is not None
        else build_identity_resolver(resolved_config)
    )
    owns_repository = lakebase_repository is None
    resolved_repo: LakebaseRepositoryProtocol = (
        lakebase_repository
        if lakebase_repository is not None
        else _build_default_repository(resolved_config)
    )
    resolved_analytics = (
        analytics_service if analytics_service is not None else LakehouseAnalyticsService()
    )
    resolved_static_dir = (static_dir if static_dir is not None else DEFAULT_STATIC_DIR).resolve()

    @asynccontextmanager
    async def lifespan(fastapi_app: FastAPI) -> AsyncGenerator[None, None]:
        del fastapi_app
        opened_by_lifespan = False
        if isinstance(resolved_repo, LakebasePostgresRepository):
            if resolved_repo.pool.closed:
                if bootstrap_schema_on_startup:
                    resolved_repo.pool.open(wait=True, timeout=5.0)
                else:
                    resolved_repo.pool.open(wait=False)
                opened_by_lifespan = True
            if bootstrap_schema_on_startup:
                resolved_repo.bootstrap_schema()
        try:
            yield
        finally:
            if (owns_repository or opened_by_lifespan) and isinstance(
                resolved_repo, _ClosableRepository
            ):
                resolved_repo.close()

    fastapi_app = FastAPI(
        title="Lakehouse PySpark Migration Workbench",
        version="0.1.0",
        docs_url="/api/docs" if resolved_config.env == "local" else None,
        redoc_url=None,
        openapi_url="/api/openapi.json" if resolved_config.env == "local" else None,
        lifespan=lifespan,
    )
    fastapi_app.state.identity_resolver = resolved_identity

    @fastapi_app.middleware("http")
    async def correlation_id_middleware(
        request: Request,
        call_next: RequestResponseEndpoint,
    ) -> Response:
        correlation_id = _sanitize_correlation_id(request.headers.get(HEADER_CORRELATION_ID))
        request.state.correlation_id = correlation_id
        response = await call_next(request)
        response.headers[HEADER_CORRELATION_ID] = correlation_id
        return response

    @fastapi_app.exception_handler(AuthenticationError)
    async def authentication_error_handler(
        request: Request,
        exc: AuthenticationError,
    ) -> JSONResponse:
        return _error_json_response(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=str(exc),
            error_code="AUTHENTICATION_REQUIRED",
            correlation_id=_get_correlation_id(request),
        )

    @fastapi_app.exception_handler(AuthorizationError)
    async def authorization_error_handler(
        request: Request,
        exc: AuthorizationError,
    ) -> JSONResponse:
        return _error_json_response(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=str(exc),
            error_code="FORBIDDEN",
            correlation_id=_get_correlation_id(request),
        )

    @fastapi_app.exception_handler(ValueError)
    async def value_error_handler(
        request: Request,
        exc: ValueError,
    ) -> JSONResponse:
        return _error_json_response(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
            error_code="VALIDATION_ERROR",
            correlation_id=_get_correlation_id(request),
        )

    @fastapi_app.exception_handler(RequestValidationError)
    async def request_validation_error_handler(
        request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        sanitized_errors = [
            {
                "loc": list(err.get("loc", ())),
                "msg": str(err.get("msg", "Invalid value")),
                "type": str(err.get("type", "value_error")),
            }
            for err in exc.errors()
        ]
        return _error_json_response(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=sanitized_errors,
            error_code="VALIDATION_ERROR",
            correlation_id=_get_correlation_id(request),
        )

    @fastapi_app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(
        request: Request,
        exc: StarletteHTTPException,
    ) -> JSONResponse:
        error_code = (
            "NOT_FOUND"
            if exc.status_code == status.HTTP_404_NOT_FOUND
            else f"HTTP_{exc.status_code}"
        )
        return _error_json_response(
            status_code=exc.status_code,
            detail=exc.detail,
            error_code=error_code,
            correlation_id=_get_correlation_id(request),
        )

    @fastapi_app.get("/api/health", response_model=HealthResponse)
    def get_health(request: Request) -> HealthResponse:
        correlation_id = _get_correlation_id(request)
        lakebase_healthy = _check_repository_health(resolved_repo)
        static_ui_built = (resolved_static_dir / "index.html").is_file()
        try:
            parity_reports = resolved_analytics.load_parity_receipts()
            parity_verified_count = sum(1 for report in parity_reports if report.passed)
        except (FileNotFoundError, ValueError):
            parity_verified_count = 0

        service_status: Literal["ok", "degraded"] = "ok" if lakebase_healthy else "degraded"
        return HealthResponse(
            status=service_status,
            env=resolved_config.env,
            lakebase_auth_mode=resolved_config.lakebase_auth_mode,
            lakebase_healthy=lakebase_healthy,
            static_ui_built=static_ui_built,
            parity_workloads_verified=parity_verified_count,
            correlation_id=correlation_id,
        )

    @fastapi_app.get("/api/principal", response_model=PrincipalResponse)
    def get_principal(principal: PrincipalDep) -> PrincipalResponse:
        persona_switching_enabled = (
            resolved_config.env == "local" and principal.auth_mode == "LOCAL_DEV_MOCK"
        )
        available_personas = _build_local_persona_summaries() if persona_switching_enabled else ()
        active_persona_key = (
            _match_active_persona_key(principal.user_email) if persona_switching_enabled else None
        )
        return PrincipalResponse(
            principal=principal,
            persona_switching_enabled=persona_switching_enabled,
            active_persona_key=active_persona_key,
            available_personas=available_personas,
        )

    @fastapi_app.get("/api/parity", response_model=ParityOverviewResponse)
    def get_parity(principal: PrincipalDep) -> ParityOverviewResponse:
        del principal
        return resolved_analytics.get_parity_overview()

    @fastapi_app.get("/api/analytics/omop", response_model=OmopCohortQueryResponse)
    def get_omop_analytics(
        principal: PrincipalDep,
        care_setting: Annotated[CareSetting | None, Query()] = None,
        clinic_id: Annotated[str | None, Query()] = None,
        payer_id: Annotated[str | None, Query()] = None,
        min_cell_size: Annotated[int, Query(ge=MIN_PRIVACY_CELL_SIZE)] = MIN_PRIVACY_CELL_SIZE,
    ) -> OmopCohortQueryResponse:
        return resolved_analytics.query_omop_cohort_rollup(
            principal,
            care_setting=care_setting,
            clinic_id=_normalize_optional_filter(clinic_id),
            payer_id=_normalize_optional_filter(payer_id),
            min_cell_size=min_cell_size,
        )

    @fastapi_app.get("/api/analytics/rcm-close", response_model=RcmCloseQueryResponse)
    def get_rcm_close_analytics(
        principal: PrincipalDep,
        close_month: Annotated[str | None, Query(pattern=_CLOSE_MONTH_QUERY_PATTERN)] = None,
        clinic_id: Annotated[str | None, Query()] = None,
        payer_id: Annotated[str | None, Query()] = None,
    ) -> RcmCloseQueryResponse:
        return resolved_analytics.query_rcm_monthly_close(
            principal,
            close_month=close_month,
            clinic_id=_normalize_optional_filter(clinic_id),
            payer_id=_normalize_optional_filter(payer_id),
        )

    @fastapi_app.get("/api/analytics/co45", response_model=Co45UnderpaymentQueryResponse)
    def get_co45_analytics(
        principal: PrincipalDep,
        close_month: Annotated[str | None, Query(pattern=_CLOSE_MONTH_QUERY_PATTERN)] = None,
        clinic_id: Annotated[str | None, Query()] = None,
        payer_id: Annotated[str | None, Query()] = None,
        limit: Annotated[int | None, Query(ge=1, le=500)] = None,
    ) -> Co45UnderpaymentQueryResponse:
        return resolved_analytics.query_co45_underpayments(
            principal,
            close_month=close_month,
            clinic_id=_normalize_optional_filter(clinic_id),
            payer_id=_normalize_optional_filter(payer_id),
            limit=limit,
        )

    @fastapi_app.get("/api/benchmarks", response_model=BenchmarkSummaryResponse)
    def get_benchmarks(principal: PrincipalDep) -> BenchmarkSummaryResponse:
        del principal
        return resolved_analytics.get_benchmark_summary()

    @fastapi_app.get(
        "/api/benchmarks/{scenario_id}/plans",
        response_model=ScenarioExplainPlansResponse,
    )
    def get_benchmark_scenario_plans(
        scenario_id: str,
        request: Request,
        principal: PrincipalDep,
    ) -> ScenarioExplainPlansResponse | JSONResponse:
        del principal
        normalized_scenario = scenario_id.strip().upper()
        matched_scenario = _VALID_SCENARIO_IDS.get(normalized_scenario)
        if matched_scenario is None:
            return _error_json_response(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Unknown benchmark scenario_id: {scenario_id!r}",
                error_code="NOT_FOUND",
                correlation_id=_get_correlation_id(request),
            )

        summary = resolved_analytics.get_benchmark_summary()
        prefix = f"{matched_scenario.lower()}_"
        matching_ids = [
            plan_id for plan_id in summary.available_plan_ids if plan_id.startswith(prefix)
        ]
        plans: list[SanitizedExplainPlan] = [
            resolved_analytics.get_explain_plan_by_id(plan_id) for plan_id in matching_ids
        ]
        plans.sort(key=lambda plan: (_VARIANT_SORT_ORDER.get(plan.variant, 99), plan.variant))
        return ScenarioExplainPlansResponse(
            scenario_id=matched_scenario,
            plan_count=len(plans),
            plans=tuple(plans),
        )

    @fastapi_app.get("/api/lakebase/records", response_model=LakebaseRecordListResponse)
    def list_lakebase_records(
        principal: PrincipalDep,
        record_type: Annotated[AuditRecordType | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
    ) -> LakebaseRecordListResponse:
        records = resolved_repo.list_audit_records(
            principal,
            record_type=record_type,
            limit=limit,
        )
        return LakebaseRecordListResponse(
            owner_email=principal.user_email,
            record_type_filter=record_type,
            record_count=len(records),
            records=tuple(records),
        )

    @fastapi_app.post(
        "/api/lakebase/records",
        response_model=LakebaseAuditRecord,
        status_code=status.HTTP_201_CREATED,
    )
    def create_lakebase_record(
        payload: CreateLakebaseRecordRequest,
        principal: PrincipalDep,
    ) -> LakebaseAuditRecord:
        if payload.owner_email is not None:
            effective_owner = payload.owner_email.strip()
            if not effective_owner or effective_owner != principal.user_email:
                raise AuthorizationError(
                    f"Cannot create audit record for owner_email {effective_owner!r} "
                    f"as principal {principal.user_email!r}"
                )
        else:
            effective_owner = principal.user_email

        record = LakebaseAuditRecord(
            record_id=uuid4(),
            record_type=payload.record_type,
            owner_email=effective_owner,
            created_at_utc=datetime.now(UTC),
            payload_json=payload.payload_json,
            schema_version=payload.schema_version,
        )
        _ = resolved_repo.save_audit_record(principal, record)
        return record

    @fastapi_app.delete(
        "/api/lakebase/records/{record_id}",
        response_model=DeleteLakebaseRecordResponse,
    )
    def delete_lakebase_record(
        record_id: UUID,
        request: Request,
        principal: PrincipalDep,
    ) -> DeleteLakebaseRecordResponse | JSONResponse:
        if not isinstance(resolved_repo, _DeletableRepository):
            return _error_json_response(
                status_code=status.HTTP_501_NOT_IMPLEMENTED,
                detail="Configured Lakebase repository does not support record deletion",
                error_code="NOT_IMPLEMENTED",
                correlation_id=_get_correlation_id(request),
            )
        deleted = resolved_repo.delete_audit_record(principal, record_id)
        if not deleted:
            return _error_json_response(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Audit record {record_id} was not found for authenticated principal",
                error_code="NOT_FOUND",
                correlation_id=_get_correlation_id(request),
            )
        return DeleteLakebaseRecordResponse(deleted=True, record_id=record_id)

    @fastapi_app.api_route(
        "/api",
        methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"],
        include_in_schema=False,
    )
    def api_root_not_found(request: Request) -> JSONResponse:
        return _error_json_response(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Unknown API route: /api",
            error_code="NOT_FOUND",
            correlation_id=_get_correlation_id(request),
        )

    @fastapi_app.api_route(
        "/api/{unknown_path:path}",
        methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"],
        include_in_schema=False,
    )
    def api_catch_all_not_found(unknown_path: str, request: Request) -> JSONResponse:
        return _error_json_response(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Unknown API route: /api/{unknown_path}",
            error_code="NOT_FOUND",
            correlation_id=_get_correlation_id(request),
        )

    @fastapi_app.get("/{full_path:path}", include_in_schema=False)
    def serve_spa_or_static(full_path: str, request: Request) -> Response:
        index_html = resolved_static_dir / "index.html"
        if not index_html.is_file():
            return _error_json_response(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=(
                    "Frontend static bundle is not built. Run `npm --prefix frontend run build` "
                    "to generate src/app/static/index.html."
                ),
                error_code="FRONTEND_NOT_BUILT",
                correlation_id=_get_correlation_id(request),
            )

        cleaned_path = full_path.lstrip("/")
        if cleaned_path:
            candidate = (resolved_static_dir / cleaned_path).resolve()
            if candidate.is_relative_to(resolved_static_dir) and candidate.is_file():
                return FileResponse(candidate)
            if cleaned_path.startswith("assets/"):
                return _error_json_response(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Static asset not found: /{cleaned_path}",
                    error_code="NOT_FOUND",
                    correlation_id=_get_correlation_id(request),
                )

        return FileResponse(index_html)

    return fastapi_app


app: FastAPI = create_app()


__all__ = [
    "DEFAULT_STATIC_DIR",
    "HEADER_CORRELATION_ID",
    "CreateLakebaseRecordRequest",
    "DeleteLakebaseRecordResponse",
    "ErrorResponse",
    "HealthResponse",
    "LakebaseRecordListResponse",
    "LocalPersonaSummary",
    "PrincipalResponse",
    "ScenarioExplainPlansResponse",
    "app",
    "create_app",
]
