"""Offline tests for fail-closed Databricks OBO identity resolution and RLS scoping."""

from __future__ import annotations

import inspect
import json
import logging

import pytest
from pydantic import ValidationError

from src.app.identity import (
    ALL_CI_MINI_CLINIC_IDS,
    ALL_CI_MINI_PAYER_IDS,
    DEFAULT_LOCAL_DEV_PERSONA,
    LOCAL_DEV_PERSONAS,
    AuthenticationError,
    AuthorizationError,
    DatabricksOboIdentityResolver,
    LocalDevMockIdentityResolver,
    LocalPersonaPreset,
    PrincipalScope,
    ScopeRegistry,
    build_identity_resolver,
    enforce_clinic_payer_scope,
)
from src.contracts.protocols import IdentityResolverProtocol
from src.contracts.schemas import RuntimeEnvironmentConfig

_OBO_TOKEN_SENTINEL = "obo-forwarded-token-test-sentinel"


def test_resolvers_satisfy_frozen_identity_protocol() -> None:
    """Both resolvers must structurally satisfy frozen IdentityResolverProtocol."""
    obo_resolver = DatabricksOboIdentityResolver(scope_registry=ScopeRegistry())
    local_resolver = LocalDevMockIdentityResolver()

    assert isinstance(obo_resolver, IdentityResolverProtocol)
    assert isinstance(local_resolver, IdentityResolverProtocol)


def test_databricks_obo_resolver_source_has_zero_local_mock_references() -> None:
    """DatabricksOboIdentityResolver must never reference local mock auth modes or headers."""
    source = inspect.getsource(DatabricksOboIdentityResolver)
    assert "LOCAL_DEV_MOCK" not in source
    assert "X-Local-Dev-Persona" not in source
    assert "x-local-dev-persona" not in source


def test_local_persona_presets_cover_all_three_expected_roles() -> None:
    """LOCAL_DEV_PERSONAS must expose regional_director, clinic_analyst, and unscoped_auditor."""
    assert set(LOCAL_DEV_PERSONAS.keys()) == {
        "regional_director",
        "clinic_analyst",
        "unscoped_auditor",
    }

    director = LOCAL_DEV_PERSONAS["regional_director"]
    assert len(ALL_CI_MINI_CLINIC_IDS) == 24
    assert len(ALL_CI_MINI_PAYER_IDS) == 50
    assert director.allowed_clinic_ids == ALL_CI_MINI_CLINIC_IDS
    assert director.allowed_payer_ids == ALL_CI_MINI_PAYER_IDS
    assert all(cid.startswith("SYN-CLN-") for cid in director.allowed_clinic_ids)
    assert all(pid.startswith("SYN-PAY-") for pid in director.allowed_payer_ids)

    analyst = LOCAL_DEV_PERSONAS["clinic_analyst"]
    assert 0 < len(analyst.allowed_clinic_ids) < len(ALL_CI_MINI_CLINIC_IDS)
    assert 0 < len(analyst.allowed_payer_ids) < len(ALL_CI_MINI_PAYER_IDS)
    assert set(analyst.allowed_clinic_ids).issubset(set(ALL_CI_MINI_CLINIC_IDS))
    assert set(analyst.allowed_payer_ids).issubset(set(ALL_CI_MINI_PAYER_IDS))

    auditor = LOCAL_DEV_PERSONAS["unscoped_auditor"]
    assert auditor.allowed_clinic_ids == ()
    assert auditor.allowed_payer_ids == ()


def test_local_persona_preset_is_frozen_and_forbids_extra_fields() -> None:
    """LocalPersonaPreset must enforce Pydantic v2 extra='forbid' and frozen=True."""
    preset = LOCAL_DEV_PERSONAS[DEFAULT_LOCAL_DEV_PERSONA]
    with pytest.raises(ValidationError):
        preset.display_name = "mutated"  # type: ignore[misc]

    with pytest.raises(ValidationError):
        LocalPersonaPreset.model_validate(
            {
                **preset.model_dump(),
                "unexpected_extra": "forbidden",
            }
        )


def test_databricks_obo_case_insensitive_headers_and_token_discard(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """OBO resolver reads headers case-insensitively and discards raw bearer tokens."""
    registry = ScopeRegistry(
        scopes={
            "Alice.Clinical@Example.Org": PrincipalScope(
                allowed_clinic_ids=("SYN-CLN-001", "SYN-CLN-002"),
                allowed_payer_ids=("SYN-PAY-0001",),
            )
        }
    )
    resolver = DatabricksOboIdentityResolver(scope_registry=registry)
    probe_token = _OBO_TOKEN_SENTINEL

    with caplog.at_level(logging.DEBUG):
        principal = resolver.resolve_principal(
            headers={
                "x-FoRwArDeD-eMaIl": "  Alice.Clinical@Example.Org ",
                "X-FORWARDED-USER": "syn-user-42",
                "x-FoRwArDeD-aCcEsS-tOkEn": probe_token,
            },
            correlation_id="corr-obo-001",
        )

    assert principal.user_email == "alice.clinical@example.org"
    assert principal.user_id == "syn-user-42"
    assert principal.auth_mode == "DATABRICKS_OBO"
    assert principal.fail_closed_enforced is True
    assert principal.has_forwarded_access_token is True
    assert principal.allowed_clinic_ids == ("SYN-CLN-001", "SYN-CLN-002")
    assert principal.allowed_payer_ids == ("SYN-PAY-0001",)
    assert principal.correlation_id == "corr-obo-001"

    # Raw token must NEVER be persisted, serialized, logged, or echoed.
    assert probe_token not in principal.model_dump_json()
    assert probe_token not in repr(principal)
    assert probe_token not in str(principal)
    assert probe_token not in repr(resolver)
    assert probe_token not in str(resolver)
    assert probe_token not in caplog.text


def test_databricks_obo_unmapped_email_with_valid_headers_fails_closed_empty_scope(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Valid 3-header OBO request for an unmapped email fails closed with empty RLS scope."""
    resolver = DatabricksOboIdentityResolver(scope_registry=ScopeRegistry())
    with caplog.at_level(logging.DEBUG):
        principal = resolver.resolve_principal(
            headers={
                "X-Forwarded-Email": "auditor@example.org",
                "X-Forwarded-User": "syn-user-99",
                "X-Forwarded-Access-Token": _OBO_TOKEN_SENTINEL,
            },
            correlation_id="corr-obo-002",
        )
    assert principal.has_forwarded_access_token is True
    assert principal.allowed_clinic_ids == ()
    assert principal.allowed_payer_ids == ()
    assert principal.fail_closed_enforced is True
    assert _OBO_TOKEN_SENTINEL not in principal.model_dump_json()
    assert _OBO_TOKEN_SENTINEL not in repr(principal)
    assert _OBO_TOKEN_SENTINEL not in str(principal)
    assert _OBO_TOKEN_SENTINEL not in caplog.text


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"X-Forwarded-User": "syn-u-1", "X-Forwarded-Access-Token": _OBO_TOKEN_SENTINEL},
        {
            "X-Forwarded-Email": "   ",
            "X-Forwarded-User": "syn-u-1",
            "X-Forwarded-Access-Token": _OBO_TOKEN_SENTINEL,
        },
        {"X-Forwarded-Email": "user@example.org", "X-Forwarded-Access-Token": _OBO_TOKEN_SENTINEL},
        {
            "X-Forwarded-Email": "user@example.org",
            "X-Forwarded-User": "   ",
            "X-Forwarded-Access-Token": _OBO_TOKEN_SENTINEL,
        },
        {"X-Forwarded-Email": "user@example.org", "X-Forwarded-User": "syn-u-1"},
        {
            "X-Forwarded-Email": "user@example.org",
            "X-Forwarded-User": "syn-u-1",
            "X-Forwarded-Access-Token": "",
        },
        {
            "X-Forwarded-Email": "user@example.org",
            "X-Forwarded-User": "syn-u-1",
            "X-Forwarded-Access-Token": "   \t\n  ",
        },
    ],
)
def test_databricks_obo_missing_or_blank_headers_fail_closed(
    headers: dict[str, str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Missing or blank OBO email, user, or access token headers must raise AuthenticationError."""
    resolver = DatabricksOboIdentityResolver(scope_registry=ScopeRegistry())
    with caplog.at_level(logging.DEBUG), pytest.raises(AuthenticationError) as exc_info:
        _ = resolver.resolve_principal(headers=headers, correlation_id="corr-fail-closed")
    assert _OBO_TOKEN_SENTINEL not in str(exc_info.value)
    assert _OBO_TOKEN_SENTINEL not in caplog.text


def test_databricks_obo_ignores_local_dev_persona_header() -> None:
    """Sending X-Local-Dev-Persona in Databricks OBO mode must still fail closed."""
    resolver = DatabricksOboIdentityResolver(scope_registry=ScopeRegistry())
    with pytest.raises(AuthenticationError):
        _ = resolver.resolve_principal(
            headers={"X-Local-Dev-Persona": "regional_director"},
            correlation_id="corr-bypass-attempt",
        )


def test_local_dev_mock_resolver_defaults_and_case_insensitive_persona() -> None:
    """LocalDevMockIdentityResolver defaults to regional_director and rejects unknown personas."""
    resolver = LocalDevMockIdentityResolver()

    default_principal = resolver.resolve_principal(headers={}, correlation_id="corr-local-default")
    assert default_principal.auth_mode == "LOCAL_DEV_MOCK"
    assert default_principal.user_email == LOCAL_DEV_PERSONAS["regional_director"].user_email
    assert default_principal.allowed_clinic_ids == ALL_CI_MINI_CLINIC_IDS
    assert default_principal.fail_closed_enforced is False

    analyst_principal = resolver.resolve_principal(
        headers={"x-LoCaL-dEv-PeRsOnA": "  CLINIC_ANALYST "},
        correlation_id="corr-local-analyst",
    )
    assert analyst_principal.user_email == LOCAL_DEV_PERSONAS["clinic_analyst"].user_email
    assert analyst_principal.allowed_clinic_ids == ("SYN-CLN-001", "SYN-CLN-002")
    assert analyst_principal.allowed_payer_ids == ("SYN-PAY-0001", "SYN-PAY-0002")

    auditor_principal = resolver.resolve_principal(
        headers={"X-Local-Dev-Persona": "unscoped_auditor"},
        correlation_id="corr-local-auditor",
    )
    assert auditor_principal.allowed_clinic_ids == ()
    assert auditor_principal.allowed_payer_ids == ()

    with pytest.raises(AuthenticationError):
        _ = resolver.resolve_principal(
            headers={"X-Local-Dev-Persona": "super_admin_invalid"},
            correlation_id="corr-local-invalid",
        )


@pytest.mark.parametrize("force_val", ["1", "true", "TRUE", "yes", "Yes", "on", "ON"])
def test_build_identity_resolver_blocks_force_local_mock_in_databricks(
    monkeypatch: pytest.MonkeyPatch,
    force_val: str,
) -> None:
    """FORCE_LOCAL_DEV_MOCK truthy values must raise RuntimeError when env == 'databricks'."""
    monkeypatch.setenv("FORCE_LOCAL_DEV_MOCK", force_val)
    dbx_config = RuntimeEnvironmentConfig(env="databricks", lakebase_auth_mode="oauth_token_pool")
    with pytest.raises(RuntimeError, match="FORCE_LOCAL_DEV_MOCK"):
        _ = build_identity_resolver(dbx_config)


def test_build_identity_resolver_selects_expected_resolver_by_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """build_identity_resolver returns OBO for databricks and LocalDevMock for local."""
    monkeypatch.delenv("FORCE_LOCAL_DEV_MOCK", raising=False)

    dbx_config = RuntimeEnvironmentConfig(env="databricks", lakebase_auth_mode="oauth_token_pool")
    local_config = RuntimeEnvironmentConfig(env="local", lakebase_auth_mode="password_local")

    assert isinstance(build_identity_resolver(dbx_config), DatabricksOboIdentityResolver)
    assert isinstance(build_identity_resolver(local_config), LocalDevMockIdentityResolver)

    # Non-truthy FORCE_LOCAL_DEV_MOCK still resolves strictly to DatabricksOboIdentityResolver.
    monkeypatch.setenv("FORCE_LOCAL_DEV_MOCK", "false")
    assert isinstance(build_identity_resolver(dbx_config), DatabricksOboIdentityResolver)


def test_scope_registry_from_env_and_fail_closed_unmapped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ScopeRegistry.from_env parses OBO_SCOPE_MAP_JSON and fails closed for unmapped emails."""
    monkeypatch.delenv("OBO_SCOPE_MAP_JSON", raising=False)
    empty_registry = ScopeRegistry.from_env()
    assert empty_registry.resolve_scope("anyone@example.org") == ((), ())

    scope_payload = {
        "Director@Example.Org": {
            "allowed_clinic_ids": ["SYN-CLN-001", "SYN-CLN-001", "SYN-CLN-002"],
            "allowed_payer_ids": ["SYN-PAY-0001"],
        },
        "analyst@example.org": {
            "clinics": ["SYN-CLN-003"],
            "payers": ["SYN-PAY-0002", "SYN-PAY-0003"],
        },
    }
    monkeypatch.setenv("OBO_SCOPE_MAP_JSON", json.dumps(scope_payload))
    registry = ScopeRegistry.from_env()

    assert registry.resolve_scope("director@example.org") == (
        ("SYN-CLN-001", "SYN-CLN-002"),
        ("SYN-PAY-0001",),
    )
    assert registry.resolve_scope("ANALYST@EXAMPLE.ORG") == (
        ("SYN-CLN-003",),
        ("SYN-PAY-0002", "SYN-PAY-0003"),
    )
    assert registry.resolve_scope("unknown@example.org") == ((), ())


@pytest.mark.parametrize(
    "bad_json",
    [
        "{not-json",
        "[]",
        '{"user@example.org": "not-an-object"}',
        '{"user@example.org": {"unknown_key": []}}',
        '{"user@example.org": {"allowed_clinic_ids": "SYN-CLN-001"}}',
    ],
)
def test_scope_registry_from_env_rejects_malformed_configs(
    monkeypatch: pytest.MonkeyPatch,
    bad_json: str,
) -> None:
    """Malformed OBO_SCOPE_MAP_JSON must raise ValueError rather than silently succeeding."""
    monkeypatch.setenv("OBO_SCOPE_MAP_JSON", bad_json)
    with pytest.raises(ValueError):
        _ = ScopeRegistry.from_env()


def test_enforce_clinic_payer_scope_positive_and_negative() -> None:
    """enforce_clinic_payer_scope narrows allowed filters and raises AuthorizationError outside."""
    resolver = LocalDevMockIdentityResolver()
    analyst = resolver.resolve_principal(
        headers={"X-Local-Dev-Persona": "clinic_analyst"},
        correlation_id="corr-scope-1",
    )
    auditor = resolver.resolve_principal(
        headers={"X-Local-Dev-Persona": "unscoped_auditor"},
        correlation_id="corr-scope-2",
    )

    assert enforce_clinic_payer_scope(analyst) == (
        ("SYN-CLN-001", "SYN-CLN-002"),
        ("SYN-PAY-0001", "SYN-PAY-0002"),
    )
    assert enforce_clinic_payer_scope(analyst, clinic_id="SYN-CLN-001") == (
        ("SYN-CLN-001",),
        ("SYN-PAY-0001", "SYN-PAY-0002"),
    )
    assert enforce_clinic_payer_scope(
        analyst,
        clinic_id="SYN-CLN-002",
        payer_id="SYN-PAY-0002",
    ) == (("SYN-CLN-002",), ("SYN-PAY-0002",))

    with pytest.raises(AuthorizationError):
        _ = enforce_clinic_payer_scope(analyst, clinic_id="SYN-CLN-024")

    with pytest.raises(AuthorizationError):
        _ = enforce_clinic_payer_scope(analyst, payer_id="SYN-PAY-0050")

    # Unscoped auditor gets empty scope when unfiltered, and HTTP 403 on any explicit ID.
    assert enforce_clinic_payer_scope(auditor) == ((), ())
    with pytest.raises(AuthorizationError):
        _ = enforce_clinic_payer_scope(auditor, clinic_id="SYN-CLN-001")
    with pytest.raises(AuthorizationError):
        _ = enforce_clinic_payer_scope(auditor, payer_id="SYN-PAY-0001")
