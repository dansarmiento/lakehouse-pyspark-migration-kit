"""Lakebase PostgreSQL 17 connection pool, OAuth M2M token rotation, and RLS repository."""

from __future__ import annotations

import base64
import importlib
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol, Self, cast, runtime_checkable
from uuid import UUID

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool, PoolTimeout
from pydantic import SecretStr

from src.app.identity import AuthorizationError
from src.config import load_lakebase_credentials
from src.contracts.schemas import (
    AuditRecordType,
    LakebaseAuditRecord,
    OboPrincipalContext,
    RuntimeEnvironmentConfig,
)

DEFAULT_SCHEMA_NAME = "workbench"
DEFAULT_TABLE_NAME = "lakebase_audit_records"
DEFAULT_POOL_MAX_LIFETIME_SECONDS = 2700.0
DEFAULT_REFRESH_MARGIN_SECONDS = 120.0
DEFAULT_TOKEN_TTL_SECONDS = 3600.0


@dataclass(frozen=True, slots=True)
class OAuthToken:
    """Short-lived database OAuth token with strictly masked string representation."""

    access_token: str
    expires_at: float

    def is_expired(self, now: float, refresh_margin_seconds: float = 0.0) -> bool:
        """Return True when the token is expired or within the proactive refresh window."""
        return now >= (self.expires_at - refresh_margin_seconds)

    def __repr__(self) -> str:
        return f"OAuthToken(access_token='***REDACTED***', expires_at={self.expires_at:.1f})"

    def __str__(self) -> str:
        return self.__repr__()


@runtime_checkable
class OAuthTokenProvider(Protocol):
    """Protocol for minting fresh short-lived Lakebase OAuth tokens."""

    def fetch_token(self) -> OAuthToken:
        """Fetch and return a new short-lived OAuthToken."""
        ...


class OAuthTokenManager:
    """Thread-safe TTL cache with proactive refresh margin for rotating Lakebase tokens."""

    def __init__(
        self,
        provider: OAuthTokenProvider,
        *,
        refresh_margin_seconds: float = DEFAULT_REFRESH_MARGIN_SECONDS,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if refresh_margin_seconds < 0.0:
            raise ValueError("refresh_margin_seconds must be >= 0.0")
        self._provider: OAuthTokenProvider = provider
        self._refresh_margin_seconds: float = refresh_margin_seconds
        self._clock: Callable[[], float] = clock
        self._lock: threading.Lock = threading.Lock()
        self._cached_token: OAuthToken | None = None

    @property
    def refresh_margin_seconds(self) -> float:
        """Return the proactive refresh window in seconds prior to token expiration."""
        return self._refresh_margin_seconds

    def get_token(self, *, force_refresh: bool = False) -> str:
        """Return a valid cached access token, refreshing proactively when near expiry."""
        with self._lock:
            now = self._clock()
            if (
                force_refresh
                or self._cached_token is None
                or self._cached_token.is_expired(now, self._refresh_margin_seconds)
            ):
                fresh = self._provider.fetch_token()
                if not fresh.access_token.strip():
                    raise RuntimeError("OAuthTokenProvider returned an empty access token")
                self._cached_token = fresh
            return self._cached_token.access_token

    def invalidate(self) -> None:
        """Clear any cached token so the next get_token call fetches a fresh credential."""
        with self._lock:
            self._cached_token = None

    def __repr__(self) -> str:
        return (
            f"OAuthTokenManager(provider={self._provider!r}, "
            f"refresh_margin_seconds={self._refresh_margin_seconds}, "
            f"cached={self._cached_token is not None})"
        )

    def __str__(self) -> str:
        return self.__repr__()


def _parse_expiration_epoch(
    raw_expiration: object,
    raw_expires_in: object,
    *,
    now: float,
    default_ttl_seconds: float,
) -> float:
    if isinstance(raw_expiration, str) and raw_expiration.strip():
        iso_text = raw_expiration.strip()
        if iso_text.endswith("Z"):
            iso_text = iso_text[:-1] + "+00:00"
        try:
            parsed_dt = datetime.fromisoformat(iso_text)
        except ValueError as exc:
            raise RuntimeError("Invalid ISO-8601 expiration_time in credential response") from exc
        if parsed_dt.tzinfo is None:
            parsed_dt = parsed_dt.replace(tzinfo=UTC)
        return parsed_dt.astimezone(UTC).timestamp()

    if isinstance(raw_expires_in, int | float) and not isinstance(raw_expires_in, bool):
        if raw_expires_in > 0:
            return now + float(raw_expires_in)

    return now + default_ttl_seconds


def _normalize_workspace_base_url(raw_host: str) -> str:
    cleaned = raw_host.strip().rstrip("/")
    if not cleaned:
        raise RuntimeError("DATABRICKS_HOST is required for OAuth M2M token generation")
    if cleaned.startswith("https://") or cleaned.startswith("http://"):
        return cleaned
    return f"https://{cleaned}"


class DatabricksOAuthM2MTokenProvider:
    """Databricks OAuth M2M Lakebase credential provider using optional SDK or stdlib urllib."""

    def __init__(
        self,
        *,
        host: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        endpoint_name: str | None = None,
        timeout_seconds: float = 15.0,
        default_ttl_seconds: float = DEFAULT_TOKEN_TTL_SECONDS,
        clock: Callable[[], float] = time.time,
        prefer_sdk: bool = True,
    ) -> None:
        resolved_host = (
            host if host is not None else os.environ.get("DATABRICKS_HOST", "")
        ).strip()
        resolved_client_id = (
            client_id if client_id is not None else os.environ.get("DATABRICKS_CLIENT_ID", "")
        ).strip()
        raw_secret = (
            client_secret
            if client_secret is not None
            else os.environ.get("DATABRICKS_CLIENT_SECRET", "")
        ).strip()
        resolved_endpoint = (
            endpoint_name
            if endpoint_name is not None
            else (
                os.environ.get("LAKEBASE_ENDPOINT", "")
                or os.environ.get("LAKEBASE_INSTANCE_NAME", "")
            )
        ).strip()

        self._host: str = resolved_host
        self._client_id: str = resolved_client_id
        self._client_secret: SecretStr | None = SecretStr(raw_secret) if raw_secret else None
        self._endpoint_name: str = resolved_endpoint
        self._timeout_seconds: float = timeout_seconds
        self._default_ttl_seconds: float = default_ttl_seconds
        self._clock: Callable[[], float] = clock
        self._prefer_sdk: bool = prefer_sdk

    def _try_sdk_token(self) -> OAuthToken | None:
        if not self._prefer_sdk:
            return None
        try:
            sdk_module = importlib.import_module("databricks.sdk")
        except ImportError:
            return None

        workspace_client_cls: Any = getattr(sdk_module, "WorkspaceClient", None)
        if workspace_client_cls is None:
            return None

        client_kwargs: dict[str, str] = {}
        if self._host:
            client_kwargs["host"] = _normalize_workspace_base_url(self._host)
        if self._client_id:
            client_kwargs["client_id"] = self._client_id
        if self._client_secret is not None:
            client_kwargs["client_secret"] = self._client_secret.get_secret_value()

        workspace_client: Any = workspace_client_cls(**client_kwargs)
        now = self._clock()

        postgres_api: Any = getattr(workspace_client, "postgres", None)
        if postgres_api is not None and hasattr(postgres_api, "generate_database_credential"):
            if not self._endpoint_name:
                raise RuntimeError("LAKEBASE_ENDPOINT is required for Databricks SDK credentials")
            credential: Any = postgres_api.generate_database_credential(
                endpoint=self._endpoint_name
            )
            token_value = str(getattr(credential, "token", "") or "")
            if not token_value:
                raise RuntimeError("Databricks SDK returned an empty Lakebase credential token")
            expires_at = _parse_expiration_epoch(
                getattr(credential, "expiration_time", None),
                getattr(credential, "expires_in", None),
                now=now,
                default_ttl_seconds=self._default_ttl_seconds,
            )
            return OAuthToken(access_token=token_value, expires_at=expires_at)

        database_api: Any = getattr(workspace_client, "database", None)
        if database_api is not None and hasattr(database_api, "generate_database_credential"):
            if not self._endpoint_name:
                raise RuntimeError("LAKEBASE_ENDPOINT is required for Databricks SDK credentials")
            credential = database_api.generate_database_credential(
                instance_names=[self._endpoint_name]
            )
            token_value = str(getattr(credential, "token", "") or "")
            if not token_value:
                raise RuntimeError("Databricks SDK returned an empty Lakebase credential token")
            expires_at = _parse_expiration_epoch(
                getattr(credential, "expiration_time", None),
                getattr(credential, "expires_in", None),
                now=now,
                default_ttl_seconds=self._default_ttl_seconds,
            )
            return OAuthToken(access_token=token_value, expires_at=expires_at)

        return None

    def _post_json_response(
        self,
        url: str,
        *,
        data: bytes,
        headers: dict[str, str],
        operation_name: str,
    ) -> dict[str, object]:
        request = urllib.request.Request(url=url, data=data, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=self._timeout_seconds) as response:
                raw_body = response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"{operation_name} failed with HTTP status {exc.code}") from exc
        except urllib.error.URLError as exc:
            raise RuntimeError(f"{operation_name} failed due to network error") from exc

        try:
            parsed: object = json.loads(raw_body)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"{operation_name} returned non-JSON payload") from exc

        if not isinstance(parsed, dict):
            raise RuntimeError(f"{operation_name} returned unexpected JSON structure")
        return cast(dict[str, object], parsed)

    def _fetch_via_urllib(self) -> OAuthToken:
        base_url = _normalize_workspace_base_url(self._host)
        if not self._client_id or self._client_secret is None:
            raise RuntimeError(
                "DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET are required for OAuth M2M flow"
            )
        if not self._endpoint_name:
            raise RuntimeError(
                "LAKEBASE_ENDPOINT is required to mint Lakebase Postgres credentials"
            )

        # Step 1: Exchange OAuth M2M client credentials at <host>/oidc/v1/token.
        basic_raw = f"{self._client_id}:{self._client_secret.get_secret_value()}".encode()
        basic_b64 = base64.b64encode(basic_raw).decode("ascii")
        oidc_form = urllib.parse.urlencode(
            {"grant_type": "client_credentials", "scope": "all-apis"}
        ).encode("utf-8")
        oidc_payload = self._post_json_response(
            f"{base_url}/oidc/v1/token",
            data=oidc_form,
            headers={
                "Authorization": f"Basic {basic_b64}",
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
            },
            operation_name="Databricks OAuth M2M OIDC token exchange",
        )
        oidc_token = oidc_payload.get("access_token")
        if not isinstance(oidc_token, str) or not oidc_token.strip():
            raise RuntimeError("Databricks OIDC token response is missing access_token")

        # Step 2: Mint short-lived Lakebase Postgres credential at /api/2.0/postgres/credentials.
        now = self._clock()
        pg_body = json.dumps({"endpoint": self._endpoint_name}).encode("utf-8")
        pg_payload = self._post_json_response(
            f"{base_url}/api/2.0/postgres/credentials",
            data=pg_body,
            headers={
                "Authorization": f"Bearer {oidc_token.strip()}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            operation_name="Lakebase Postgres credential generation",
        )
        raw_db_token = pg_payload.get("token") or pg_payload.get("access_token")
        if not isinstance(raw_db_token, str) or not raw_db_token.strip():
            raise RuntimeError("Lakebase Postgres credential response is missing token")

        expires_at = _parse_expiration_epoch(
            pg_payload.get("expiration_time"),
            pg_payload.get("expires_in"),
            now=now,
            default_ttl_seconds=self._default_ttl_seconds,
        )
        return OAuthToken(access_token=raw_db_token.strip(), expires_at=expires_at)

    def fetch_token(self) -> OAuthToken:
        """Mint a fresh short-lived Lakebase credential via Databricks SDK or stdlib urllib."""
        sdk_token = self._try_sdk_token()
        if sdk_token is not None:
            return sdk_token
        return self._fetch_via_urllib()

    def __repr__(self) -> str:
        return (
            f"DatabricksOAuthM2MTokenProvider("
            f"host_configured={bool(self._host)}, "
            f"client_id_configured={bool(self._client_id)}, "
            f"client_secret='***REDACTED***', "
            f"endpoint_configured={bool(self._endpoint_name)})"
        )

    def __str__(self) -> str:
        return self.__repr__()


def _validate_pg_identifier(name: str, field_name: str) -> str:
    cleaned = name.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must be non-empty")
    if not all(ch.isalnum() or ch == "_" for ch in cleaned) or cleaned[0].isdigit():
        raise ValueError(f"{field_name} must be a valid unquoted SQL identifier; got {name!r}")
    return cleaned


def _enforce_record_ownership(
    principal: OboPrincipalContext,
    record: LakebaseAuditRecord,
) -> None:
    if not principal.user_email.strip():
        raise AuthorizationError("Authenticated principal must carry a non-empty user_email")
    if record.owner_email != principal.user_email:
        raise AuthorizationError(
            f"Cannot persist audit record owned by {record.owner_email!r} as principal "
            f"{principal.user_email!r}"
        )


def _row_to_audit_record(row: tuple[Any, ...]) -> LakebaseAuditRecord:
    record_id_raw, record_type_raw, owner_email_raw, created_at_raw, payload_raw, version_raw = row
    record_id = record_id_raw if isinstance(record_id_raw, UUID) else UUID(str(record_id_raw))
    if not isinstance(created_at_raw, datetime):
        raise TypeError(
            f"Expected datetime for created_at_utc, got {type(created_at_raw).__name__}"
        )
    created_utc = (
        created_at_raw.replace(tzinfo=UTC)
        if created_at_raw.tzinfo is None
        else created_at_raw.astimezone(UTC)
    )
    if isinstance(payload_raw, str):
        parsed_payload: object = json.loads(payload_raw)
        if not isinstance(parsed_payload, dict):
            raise TypeError("payload_json must deserialize to a JSON object")
        payload_dict = cast(dict[str, object], parsed_payload)
    elif isinstance(payload_raw, dict):
        payload_dict = cast(dict[str, object], payload_raw)
    else:
        raise TypeError(f"Expected dict for payload_json, got {type(payload_raw).__name__}")

    return LakebaseAuditRecord(
        record_id=record_id,
        record_type=cast(AuditRecordType, str(record_type_raw)),
        owner_email=str(owner_email_raw),
        created_at_utc=created_utc,
        payload_json=payload_dict,
        schema_version=str(version_raw),
    )


class LakebasePostgresRepository:
    """PostgreSQL 17 / Databricks Lakebase repository with rotating pool and RLS isolation."""

    def __init__(
        self,
        config: RuntimeEnvironmentConfig,
        *,
        token_manager: OAuthTokenManager | None = None,
        schema_name: str = DEFAULT_SCHEMA_NAME,
        table_name: str = DEFAULT_TABLE_NAME,
        min_size: int = 1,
        max_size: int = 10,
        max_lifetime: float = DEFAULT_POOL_MAX_LIFETIME_SECONDS,
        connect_timeout: float = 5.0,
        open_pool: bool = True,
    ) -> None:
        self._config: RuntimeEnvironmentConfig = config
        self._schema_name: str = _validate_pg_identifier(schema_name, "schema_name")
        self._table_name: str = _validate_pg_identifier(table_name, "table_name")
        self._connect_timeout: float = connect_timeout
        self._token_manager: OAuthTokenManager | None = (
            token_manager
            if token_manager is not None
            else (
                OAuthTokenManager(DatabricksOAuthM2MTokenProvider())
                if config.lakebase_auth_mode == "oauth_token_pool"
                else None
            )
        )
        self._pool: ConnectionPool[psycopg.Connection[Any]] = ConnectionPool(
            conninfo="",
            kwargs=self._build_connect_kwargs,
            min_size=min_size,
            max_size=max_size,
            max_lifetime=max_lifetime,
            check=ConnectionPool.check_connection,
            open=open_pool,
        )

    @property
    def pool(self) -> ConnectionPool[psycopg.Connection[Any]]:
        """Expose the underlying psycopg_pool.ConnectionPool for lifecycle diagnostics."""
        return self._pool

    @property
    def schema_name(self) -> str:
        """Return the configured PostgreSQL schema name."""
        return self._schema_name

    @property
    def table_name(self) -> str:
        """Return the configured PostgreSQL audit table name."""
        return self._table_name

    def _build_connect_kwargs(self) -> dict[str, Any]:
        """Build fresh connection keyword arguments for psycopg_pool on each connection open."""
        timeout_int = max(1, int(self._connect_timeout))
        if self._config.lakebase_auth_mode == "password_local":
            creds = load_lakebase_credentials()
            if creds.password is None:
                raise RuntimeError(
                    "LAKEBASE_POSTGRES_PASSWORD environment variable must be set for "
                    "password_local Lakebase mode"
                )
            return {
                "host": self._config.lakebase_host,
                "port": self._config.lakebase_port,
                "dbname": self._config.lakebase_db,
                "user": creds.user,
                "password": creds.password.get_secret_value(),
                "connect_timeout": timeout_int,
            }

        if self._token_manager is None:
            raise RuntimeError("OAuthTokenManager is required for oauth_token_pool Lakebase mode")

        host = os.environ.get("PGHOST", "").strip() or self._config.lakebase_host
        raw_port = os.environ.get("PGPORT", "").strip()
        port = int(raw_port) if raw_port else self._config.lakebase_port
        dbname = os.environ.get("PGDATABASE", "").strip() or self._config.lakebase_db
        user = (
            os.environ.get("PGUSER", "").strip()
            or os.environ.get("LAKEBASE_POSTGRES_USER", "").strip()
            or os.environ.get("DATABRICKS_CLIENT_ID", "").strip()
            or "lakebase_admin"
        )
        return {
            "host": host,
            "port": port,
            "dbname": dbname,
            "user": user,
            "password": self._token_manager.get_token(),
            "sslmode": "require",
            "connect_timeout": timeout_int,
        }

    def bootstrap_schema(self) -> None:
        """Idempotently create schema, table, composite index, and forced owner RLS policy."""
        schema_id = sql.Identifier(self._schema_name)
        table_id = sql.Identifier(self._table_name)
        qualified_table = sql.SQL("{}.{}").format(schema_id, table_id)
        index_id = sql.Identifier(f"idx_{self._table_name}_owner_type_created")
        policy_id = sql.Identifier(f"{self._table_name}_owner_isolation")

        statements: tuple[sql.Composable, ...] = (
            sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(schema_id),
            sql.SQL(
                """
                CREATE TABLE IF NOT EXISTS {} (
                    record_id UUID PRIMARY KEY
                    , record_type TEXT NOT NULL CHECK (
                        record_type IN ('PARITY_RUN', 'BENCHMARK_SNAPSHOT', 'USER_FILTER_PRESET')
                    )
                    , owner_email TEXT NOT NULL
                    , created_at_utc TIMESTAMPTZ NOT NULL
                    , payload_json JSONB NOT NULL
                    , schema_version TEXT NOT NULL DEFAULT '1.0.0'
                )
                """
            ).format(qualified_table),
            sql.SQL(
                """
                CREATE INDEX IF NOT EXISTS {}
                    ON {} (owner_email, record_type, created_at_utc DESC)
                """
            ).format(index_id, qualified_table),
            sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(qualified_table),
            sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(qualified_table),
            sql.SQL("DROP POLICY IF EXISTS {} ON {}").format(policy_id, qualified_table),
            sql.SQL(
                """
                CREATE POLICY {}
                    ON {}
                    FOR ALL
                    USING (owner_email = NULLIF(current_setting('app.user', true), ''))
                    WITH CHECK (owner_email = NULLIF(current_setting('app.user', true), ''))
                """
            ).format(policy_id, qualified_table),
        )

        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            for stmt in statements:
                _ = cur.execute(stmt)

    def _qualified_table(self) -> sql.Composed:
        return sql.SQL("{}.{}").format(
            sql.Identifier(self._schema_name),
            sql.Identifier(self._table_name),
        )

    def save_audit_record(
        self,
        principal: OboPrincipalContext,
        record: LakebaseAuditRecord,
    ) -> UUID:
        """Persist an audit record under transaction-local RLS for the authenticated principal."""
        _enforce_record_ownership(principal, record)
        qualified_table = self._qualified_table()
        table_id = sql.Identifier(self._table_name)

        upsert_query = sql.SQL(
            """
            INSERT INTO {} (
                record_id
                , record_type
                , owner_email
                , created_at_utc
                , payload_json
                , schema_version
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (record_id) DO UPDATE SET
                record_type = EXCLUDED.record_type
                , created_at_utc = EXCLUDED.created_at_utc
                , payload_json = EXCLUDED.payload_json
                , schema_version = EXCLUDED.schema_version
            WHERE {}.owner_email = %s
            RETURNING record_id
            """
        ).format(qualified_table, table_id)

        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            _ = cur.execute("SELECT set_config('app.user', %s, true)", (principal.user_email,))
            _ = cur.execute(
                upsert_query,
                (
                    record.record_id,
                    record.record_type,
                    record.owner_email,
                    record.created_at_utc,
                    Jsonb(record.payload_json),
                    record.schema_version,
                    principal.user_email,
                ),
            )
            inserted = cur.fetchone()
            if inserted is None:
                raise AuthorizationError(
                    f"Record {record.record_id} cannot be overwritten by {principal.user_email!r}"
                )
        return record.record_id

    def list_audit_records(
        self,
        principal: OboPrincipalContext,
        record_type: AuditRecordType | None = None,
        limit: int = 50,
    ) -> list[LakebaseAuditRecord]:
        """List audit records visible to the principal, ordered newest-first."""
        if limit < 1:
            raise ValueError("limit must be >= 1")
        if not principal.user_email.strip():
            raise AuthorizationError("Authenticated principal must carry a non-empty user_email")

        qualified_table = self._qualified_table()
        if record_type is not None:
            query = sql.SQL(
                """
                SELECT
                    record_id
                    , record_type
                    , owner_email
                    , created_at_utc
                    , payload_json
                    , schema_version
                FROM {}
                WHERE owner_email = %s
                    AND record_type = %s
                ORDER BY
                    created_at_utc DESC
                    , record_id ASC
                LIMIT %s
                """
            ).format(qualified_table)
            params: tuple[object, ...] = (principal.user_email, record_type, limit)
        else:
            query = sql.SQL(
                """
                SELECT
                    record_id
                    , record_type
                    , owner_email
                    , created_at_utc
                    , payload_json
                    , schema_version
                FROM {}
                WHERE owner_email = %s
                ORDER BY
                    created_at_utc DESC
                    , record_id ASC
                LIMIT %s
                """
            ).format(qualified_table)
            params = (principal.user_email, limit)

        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            _ = cur.execute("SELECT set_config('app.user', %s, true)", (principal.user_email,))
            _ = cur.execute(query, params)
            rows = cur.fetchall()
        return [_row_to_audit_record(row) for row in rows]

    def get_audit_record(
        self,
        principal: OboPrincipalContext,
        record_id: UUID,
    ) -> LakebaseAuditRecord | None:
        """Fetch a single audit record owned by the principal, or None if not visible."""
        if not principal.user_email.strip():
            raise AuthorizationError("Authenticated principal must carry a non-empty user_email")

        qualified_table = self._qualified_table()
        query = sql.SQL(
            """
            SELECT
                record_id
                , record_type
                , owner_email
                , created_at_utc
                , payload_json
                , schema_version
            FROM {}
            WHERE record_id = %s
                AND owner_email = %s
            """
        ).format(qualified_table)

        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            _ = cur.execute("SELECT set_config('app.user', %s, true)", (principal.user_email,))
            _ = cur.execute(query, (record_id, principal.user_email))
            row = cur.fetchone()
        return None if row is None else _row_to_audit_record(row)

    def delete_audit_record(
        self,
        principal: OboPrincipalContext,
        record_id: UUID,
    ) -> bool:
        """Delete an audit record owned by the principal; returns True if deleted."""
        if not principal.user_email.strip():
            raise AuthorizationError("Authenticated principal must carry a non-empty user_email")

        qualified_table = self._qualified_table()
        query = sql.SQL(
            """
            DELETE FROM {}
            WHERE record_id = %s
                AND owner_email = %s
            RETURNING record_id
            """
        ).format(qualified_table)

        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            _ = cur.execute("SELECT set_config('app.user', %s, true)", (principal.user_email,))
            _ = cur.execute(query, (record_id, principal.user_email))
            deleted = cur.fetchone()
        return deleted is not None

    def health_check(self) -> bool:
        """Execute a lightweight connectivity probe against Lakebase PostgreSQL."""
        try:
            with self._pool.connection(timeout=self._connect_timeout) as conn, conn.cursor() as cur:
                _ = cur.execute("SELECT 1")
                row = cur.fetchone()
            return row is not None and row[0] == 1
        except (psycopg.Error, PoolTimeout, RuntimeError, OSError):
            return False

    def close(self) -> None:
        """Close the underlying psycopg connection pool cleanly."""
        self._pool.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return (
            f"LakebasePostgresRepository("
            f"host={self._config.lakebase_host!r}, "
            f"port={self._config.lakebase_port}, "
            f"db={self._config.lakebase_db!r}, "
            f"auth_mode={self._config.lakebase_auth_mode!r}, "
            f"schema={self._schema_name!r}, "
            f"table={self._table_name!r})"
        )

    def __str__(self) -> str:
        return self.__repr__()


class InMemoryLakebaseRepository:
    """Thread-safe in-memory Lakebase audit repository enforcing identical owner isolation."""

    def __init__(self) -> None:
        self._lock: threading.Lock = threading.Lock()
        self._records: dict[UUID, LakebaseAuditRecord] = {}
        self._closed: bool = False

    def save_audit_record(
        self,
        principal: OboPrincipalContext,
        record: LakebaseAuditRecord,
    ) -> UUID:
        """Persist an audit record only when owner_email matches principal.user_email."""
        _enforce_record_ownership(principal, record)
        with self._lock:
            existing = self._records.get(record.record_id)
            if existing is not None and existing.owner_email != principal.user_email:
                raise AuthorizationError(f"Record {record.record_id} is owned by another principal")
            self._records[record.record_id] = record
        return record.record_id

    def list_audit_records(
        self,
        principal: OboPrincipalContext,
        record_type: AuditRecordType | None = None,
        limit: int = 50,
    ) -> list[LakebaseAuditRecord]:
        """List audit records owned by principal ordered newest-first."""
        if limit < 1:
            raise ValueError("limit must be >= 1")
        if not principal.user_email.strip():
            raise AuthorizationError("Authenticated principal must carry a non-empty user_email")

        with self._lock:
            matched = [
                record
                for record in self._records.values()
                if record.owner_email == principal.user_email
                and (record_type is None or record.record_type == record_type)
            ]

        matched.sort(key=lambda rec: (-rec.created_at_utc.timestamp(), str(rec.record_id)))
        return matched[:limit]

    def get_audit_record(
        self,
        principal: OboPrincipalContext,
        record_id: UUID,
    ) -> LakebaseAuditRecord | None:
        """Return a single audit record if and only if owned by principal."""
        if not principal.user_email.strip():
            raise AuthorizationError("Authenticated principal must carry a non-empty user_email")
        with self._lock:
            record = self._records.get(record_id)
            if record is None or record.owner_email != principal.user_email:
                return None
            return record

    def delete_audit_record(
        self,
        principal: OboPrincipalContext,
        record_id: UUID,
    ) -> bool:
        """Delete an audit record owned by principal; returns True if removed."""
        if not principal.user_email.strip():
            raise AuthorizationError("Authenticated principal must carry a non-empty user_email")
        with self._lock:
            record = self._records.get(record_id)
            if record is None or record.owner_email != principal.user_email:
                return False
            del self._records[record_id]
            return True

    def health_check(self) -> bool:
        """Return True while the in-memory repository is open."""
        with self._lock:
            return not self._closed

    def close(self) -> None:
        """Mark the in-memory repository closed."""
        with self._lock:
            self._closed = True

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()


def build_lakebase_repository(
    config: RuntimeEnvironmentConfig,
    *,
    use_in_memory: bool = False,
    token_manager: OAuthTokenManager | None = None,
    schema_name: str = DEFAULT_SCHEMA_NAME,
    table_name: str = DEFAULT_TABLE_NAME,
    open_pool: bool = True,
) -> LakebasePostgresRepository | InMemoryLakebaseRepository:
    """Factory returning either an InMemoryLakebaseRepository or LakebasePostgresRepository."""
    if use_in_memory:
        return InMemoryLakebaseRepository()
    return LakebasePostgresRepository(
        config=config,
        token_manager=token_manager,
        schema_name=schema_name,
        table_name=table_name,
        open_pool=open_pool,
    )


__all__ = [
    "DEFAULT_POOL_MAX_LIFETIME_SECONDS",
    "DEFAULT_REFRESH_MARGIN_SECONDS",
    "DEFAULT_SCHEMA_NAME",
    "DEFAULT_TABLE_NAME",
    "DEFAULT_TOKEN_TTL_SECONDS",
    "DatabricksOAuthM2MTokenProvider",
    "InMemoryLakebaseRepository",
    "LakebasePostgresRepository",
    "OAuthToken",
    "OAuthTokenManager",
    "OAuthTokenProvider",
    "build_lakebase_repository",
]
