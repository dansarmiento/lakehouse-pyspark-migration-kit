"""Fail-closed Databricks OBO and local development identity resolution with RLS scope checks."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from typing import cast
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from src.contracts.protocols import IdentityResolverProtocol
from src.contracts.schemas import OboPrincipalContext, RuntimeEnvironmentConfig
from src.data_gen.generator import NUM_CLINICS
from src.data_gen.skew_profile import build_payer_provider_catalog

_TRUTHY_ENV_VALUES: frozenset[str] = frozenset({"1", "true", "yes", "on"})

HEADER_FORWARDED_EMAIL = "X-Forwarded-Email"
HEADER_FORWARDED_USER = "X-Forwarded-User"
HEADER_FORWARDED_ACCESS_TOKEN = "X-Forwarded-Access-Token"
HEADER_LOCAL_DEV_PERSONA = "X-Local-Dev-Persona"

DEFAULT_LOCAL_DEV_PERSONA = "regional_director"


class AuthenticationError(Exception):
    """Domain error mapped to HTTP 401 when request identity cannot be established."""


class AuthorizationError(Exception):
    """Domain error mapped to HTTP 403 when an authenticated principal exceeds data scope."""


def _normalize_unique_ids(values: tuple[str, ...], field_name: str) -> tuple[str, ...]:
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in values:
        stripped = item.strip()
        if not stripped:
            raise ValueError(f"{field_name} entries must be non-empty strings")
        if stripped not in seen:
            seen.add(stripped)
            cleaned.append(stripped)
    return tuple(cleaned)


class PrincipalScope(BaseModel):
    """Authorized synthetic clinic and payer scope assigned to a principal."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    allowed_clinic_ids: tuple[str, ...] = ()
    allowed_payer_ids: tuple[str, ...] = ()

    @field_validator("allowed_clinic_ids")
    @classmethod
    def _validate_clinic_ids(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return _normalize_unique_ids(value, "allowed_clinic_ids")

    @field_validator("allowed_payer_ids")
    @classmethod
    def _validate_payer_ids(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return _normalize_unique_ids(value, "allowed_payer_ids")


class LocalPersonaPreset(BaseModel):
    """Deterministic local development persona preset for synthetic RLS verification."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    persona_key: str = Field(min_length=1)
    display_name: str = Field(min_length=1)
    role_label: str = Field(min_length=1)
    description: str = Field(min_length=1)
    user_email: str = Field(min_length=1)
    user_id: str = Field(min_length=1)
    allowed_clinic_ids: tuple[str, ...]
    allowed_payer_ids: tuple[str, ...]

    @field_validator("allowed_clinic_ids")
    @classmethod
    def _validate_clinic_ids(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return _normalize_unique_ids(value, "allowed_clinic_ids")

    @field_validator("allowed_payer_ids")
    @classmethod
    def _validate_payer_ids(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return _normalize_unique_ids(value, "allowed_payer_ids")


ALL_CI_MINI_CLINIC_IDS: tuple[str, ...] = tuple(
    f"SYN-CLN-{idx:03d}" for idx in range(1, NUM_CLINICS + 1)
)
ALL_CI_MINI_PAYER_IDS: tuple[str, ...] = tuple(
    sorted(set(build_payer_provider_catalog().payer_ids))
)

# Empirically verified on deterministic ci_mini (seed=202701):
# - 3,483 RCM claim lines and 292 active CO-45 underpaid claim lines across 2026-01..2026-03.
# - OMOP rollup at min_cell_size=10 returns 2 genuinely suppressed cohorts (Sepsis n=8,
#   Diabetes mellitus n=9 -> distinct_patient_count=None, suppressed=True) alongside 2 visible
#   cohorts (COPD n=11, Heart failure n=12).
_CLINIC_ANALYST_CLINIC_IDS: tuple[str, ...] = ("SYN-CLN-001", "SYN-CLN-002")
_CLINIC_ANALYST_PAYER_IDS: tuple[str, ...] = ("SYN-PAY-0001", "SYN-PAY-0002")

LOCAL_DEV_PERSONAS: dict[str, LocalPersonaPreset] = {
    "regional_director": LocalPersonaPreset(
        persona_key="regional_director",
        display_name="Regional Director",
        role_label="Full Network Access",
        description=(
            "Full synthetic access across all 24 ci_mini clinics (SYN-CLN-001..SYN-CLN-024) "
            "and all 50 synthetic payers (SYN-PAY-0001..SYN-PAY-0050)."
        ),
        user_email="regional.director@synthetic.lakehouse.local",
        user_id="syn-local-regional-director",
        allowed_clinic_ids=ALL_CI_MINI_CLINIC_IDS,
        allowed_payer_ids=ALL_CI_MINI_PAYER_IDS,
    ),
    "clinic_analyst": LocalPersonaPreset(
        persona_key="clinic_analyst",
        display_name="Clinic Analyst",
        role_label="Scoped Clinic & Payer Subset",
        description=(
            "Scoped to SYN-CLN-001, SYN-CLN-002 and flagship payers SYN-PAY-0001, SYN-PAY-0002; "
            "returns valid RCM/CO-45 rows and triggers genuine n < 10 OMOP small-cell suppression "
            "on Sepsis (n=8) and Diabetes mellitus (n=9) at default min_cell_size=10."
        ),
        user_email="clinic.analyst@synthetic.lakehouse.local",
        user_id="syn-local-clinic-analyst",
        allowed_clinic_ids=_CLINIC_ANALYST_CLINIC_IDS,
        allowed_payer_ids=_CLINIC_ANALYST_PAYER_IDS,
    ),
    "unscoped_auditor": LocalPersonaPreset(
        persona_key="unscoped_auditor",
        display_name="Unscoped Auditor",
        role_label="Fail-Closed Zero Scope",
        description=(
            "Authenticated user with empty clinic and payer grants; verifies fail-closed zero "
            "data visibility and HTTP 403 rejection on explicit clinic or payer filter probes."
        ),
        user_email="unscoped.auditor@synthetic.lakehouse.local",
        user_id="syn-local-unscoped-auditor",
        allowed_clinic_ids=(),
        allowed_payer_ids=(),
    ),
}


def _extract_string_list(entry: Mapping[str, object], candidate_keys: tuple[str, ...]) -> list[str]:
    matched_keys = [key for key in candidate_keys if key in entry]
    if len(matched_keys) > 1:
        raise ValueError(f"Ambiguous scope keys in OBO_SCOPE_MAP_JSON entry: {matched_keys}")
    if not matched_keys:
        return []
    raw_value = entry[matched_keys[0]]
    if not isinstance(raw_value, list):
        raise ValueError(f"OBO_SCOPE_MAP_JSON field {matched_keys[0]!r} must be a list of strings")
    result: list[str] = []
    for item in cast(list[object], raw_value):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(
                f"OBO_SCOPE_MAP_JSON field {matched_keys[0]!r} entries must be non-empty strings"
            )
        result.append(item.strip())
    return result


_ALLOWED_SCOPE_ENTRY_KEYS: frozenset[str] = frozenset(
    {
        "allowed_clinic_ids",
        "allowed_payer_ids",
        "clinic_ids",
        "payer_ids",
        "clinics",
        "payers",
    }
)


class ScopeRegistry:
    """Fail-closed email-to-scope registry loaded from OBO_SCOPE_MAP_JSON."""

    def __init__(self, scopes: Mapping[str, PrincipalScope] | None = None) -> None:
        normalized: dict[str, PrincipalScope] = {}
        if scopes is not None:
            for email, scope in scopes.items():
                cleaned_email = email.strip().lower()
                if not cleaned_email:
                    raise ValueError("ScopeRegistry email keys must be non-empty")
                normalized[cleaned_email] = scope
        self._scopes: dict[str, PrincipalScope] = normalized

    @classmethod
    def from_env(cls, env_var: str = "OBO_SCOPE_MAP_JSON") -> ScopeRegistry:
        """Parse OBO_SCOPE_MAP_JSON into a fail-closed ScopeRegistry."""
        raw_json = os.environ.get(env_var, "").strip()
        if not raw_json:
            return cls()

        try:
            parsed_obj: object = json.loads(raw_json)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{env_var} must contain valid JSON") from exc

        if not isinstance(parsed_obj, dict):
            raise ValueError(f"{env_var} must be a JSON object mapping email to scope definitions")

        parsed_map = cast(dict[object, object], parsed_obj)
        scopes: dict[str, PrincipalScope] = {}
        for raw_email, raw_entry in parsed_map.items():
            if not isinstance(raw_email, str) or not raw_email.strip():
                raise ValueError(f"{env_var} keys must be non-empty email strings")
            if not isinstance(raw_entry, dict):
                raise ValueError(f"{env_var} entry for {raw_email!r} must be a JSON object")
            entry_map = cast(dict[str, object], raw_entry)
            unknown_keys = set(entry_map.keys()) - _ALLOWED_SCOPE_ENTRY_KEYS
            if unknown_keys:
                raise ValueError(
                    f"{env_var} entry for {raw_email!r} has unknown keys: {sorted(unknown_keys)}"
                )
            clinics = _extract_string_list(
                entry_map,
                ("allowed_clinic_ids", "clinic_ids", "clinics"),
            )
            payers = _extract_string_list(
                entry_map,
                ("allowed_payer_ids", "payer_ids", "payers"),
            )
            scopes[raw_email.strip().lower()] = PrincipalScope(
                allowed_clinic_ids=tuple(clinics),
                allowed_payer_ids=tuple(payers),
            )
        return cls(scopes=scopes)

    def get_scope(self, user_email: str) -> PrincipalScope:
        """Return PrincipalScope for an email, failing closed with empty scope when unmapped."""
        return self._scopes.get(user_email.strip().lower(), PrincipalScope())

    def resolve_scope(self, user_email: str) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """Return (allowed_clinic_ids, allowed_payer_ids), failing closed with ((), ())."""
        scope = self.get_scope(user_email)
        return scope.allowed_clinic_ids, scope.allowed_payer_ids

    @property
    def registered_emails(self) -> tuple[str, ...]:
        """Return sorted lowercase emails present in the scope registry."""
        return tuple(sorted(self._scopes.keys()))


def _normalize_headers(headers: Mapping[str, str]) -> dict[str, str]:
    return {key.lower(): value for key, value in headers.items()}


def _resolve_correlation_id(correlation_id: str) -> str:
    cleaned = correlation_id.strip()
    return cleaned if cleaned else str(uuid4())


class DatabricksOboIdentityResolver:
    """Strict fail-closed Databricks Apps On-Behalf-Of identity resolver."""

    def __init__(self, scope_registry: ScopeRegistry | None = None) -> None:
        self._scope_registry: ScopeRegistry = (
            scope_registry if scope_registry is not None else ScopeRegistry.from_env()
        )

    def resolve_principal(
        self,
        headers: Mapping[str, str],
        correlation_id: str,
    ) -> OboPrincipalContext:
        """Resolve an OBO principal strictly from forwarded Databricks identity headers."""
        normalized = _normalize_headers(headers)

        user_email = normalized.get("x-forwarded-email", "").strip().lower()
        if not user_email:
            raise AuthenticationError("Missing or blank X-Forwarded-Email header")

        user_id = normalized.get("x-forwarded-user", "").strip()
        if not user_id:
            raise AuthenticationError("Missing or blank X-Forwarded-User header")

        # Require non-blank X-Forwarded-Access-Token and discard the raw value immediately;
        # never persist, log, or include raw bearer tokens in exception messages.
        has_forwarded_access_token = bool(normalized.get("x-forwarded-access-token", "").strip())
        if not has_forwarded_access_token:
            raise AuthenticationError("Missing or blank X-Forwarded-Access-Token header")

        allowed_clinics, allowed_payers = self._scope_registry.resolve_scope(user_email)

        return OboPrincipalContext(
            user_email=user_email,
            user_id=user_id,
            auth_mode="DATABRICKS_OBO",
            allowed_clinic_ids=allowed_clinics,
            allowed_payer_ids=allowed_payers,
            has_forwarded_access_token=True,
            fail_closed_enforced=True,
            correlation_id=_resolve_correlation_id(correlation_id),
        )


class LocalDevMockIdentityResolver:
    """Local development persona resolver strictly for env == 'local'."""

    def __init__(
        self,
        personas: Mapping[str, LocalPersonaPreset] | None = None,
        default_persona: str = DEFAULT_LOCAL_DEV_PERSONA,
    ) -> None:
        source = LOCAL_DEV_PERSONAS if personas is None else personas
        self._personas: dict[str, LocalPersonaPreset] = {
            key.strip().lower(): preset for key, preset in source.items()
        }
        normalized_default = default_persona.strip().lower()
        if normalized_default not in self._personas:
            raise ValueError(
                f"Default local persona {default_persona!r} is not in registered personas"
            )
        self._default_persona: str = normalized_default

    def resolve_principal(
        self,
        headers: Mapping[str, str],
        correlation_id: str,
    ) -> OboPrincipalContext:
        """Resolve a deterministic local development persona from X-Local-Dev-Persona."""
        normalized = _normalize_headers(headers)
        raw_persona = normalized.get("x-local-dev-persona", "").strip().lower()
        persona_key = raw_persona if raw_persona else self._default_persona

        preset = self._personas.get(persona_key)
        if preset is None:
            raise AuthenticationError(
                f"Unknown X-Local-Dev-Persona value: {persona_key!r}; "
                f"expected one of {sorted(self._personas.keys())}"
            )

        # Boolean presence ONLY; raw bearer token is never stored or logged.
        has_forwarded_access_token = bool(normalized.get("x-forwarded-access-token", "").strip())

        return OboPrincipalContext(
            user_email=preset.user_email,
            user_id=preset.user_id,
            auth_mode="LOCAL_DEV_MOCK",
            allowed_clinic_ids=preset.allowed_clinic_ids,
            allowed_payer_ids=preset.allowed_payer_ids,
            has_forwarded_access_token=has_forwarded_access_token,
            fail_closed_enforced=False,
            correlation_id=_resolve_correlation_id(correlation_id),
        )


def build_identity_resolver(
    config: RuntimeEnvironmentConfig,
    scope_registry: ScopeRegistry | None = None,
) -> IdentityResolverProtocol:
    """Construct the environment-appropriate identity resolver while enforcing fail-closed OBO."""
    force_local_raw = os.environ.get("FORCE_LOCAL_DEV_MOCK", "").strip().lower()
    if config.env == "databricks" and force_local_raw in _TRUTHY_ENV_VALUES:
        raise RuntimeError(
            "FORCE_LOCAL_DEV_MOCK is strictly forbidden when config.env == 'databricks'; "
            "fail-closed OBO authentication cannot be bypassed."
        )

    if config.env == "databricks":
        return DatabricksOboIdentityResolver(scope_registry=scope_registry)
    return LocalDevMockIdentityResolver()


def enforce_clinic_payer_scope(
    principal: OboPrincipalContext,
    clinic_id: str | None = None,
    payer_id: str | None = None,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Validate optional clinic/payer filters against principal RLS scope.

    Raises ``AuthorizationError`` when a requested clinic_id or payer_id falls outside
    ``principal.allowed_clinic_ids`` or ``principal.allowed_payer_ids`` (including when the
    principal has empty scope and requests any specific identifier).
    """
    allowed_clinics = principal.allowed_clinic_ids
    allowed_payers = principal.allowed_payer_ids

    effective_clinics: tuple[str, ...]
    if clinic_id is not None and clinic_id.strip():
        requested_clinic = clinic_id.strip()
        if requested_clinic not in allowed_clinics:
            raise AuthorizationError(
                f"Principal {principal.user_email!r} is not authorized for clinic_id "
                f"{requested_clinic!r}"
            )
        effective_clinics = (requested_clinic,)
    else:
        effective_clinics = allowed_clinics

    effective_payers: tuple[str, ...]
    if payer_id is not None and payer_id.strip():
        requested_payer = payer_id.strip()
        if requested_payer not in allowed_payers:
            raise AuthorizationError(
                f"Principal {principal.user_email!r} is not authorized for payer_id "
                f"{requested_payer!r}"
            )
        effective_payers = (requested_payer,)
    else:
        effective_payers = allowed_payers

    return effective_clinics, effective_payers


__all__ = [
    "ALL_CI_MINI_CLINIC_IDS",
    "ALL_CI_MINI_PAYER_IDS",
    "DEFAULT_LOCAL_DEV_PERSONA",
    "HEADER_FORWARDED_ACCESS_TOKEN",
    "HEADER_FORWARDED_EMAIL",
    "HEADER_FORWARDED_USER",
    "HEADER_LOCAL_DEV_PERSONA",
    "LOCAL_DEV_PERSONAS",
    "AuthenticationError",
    "AuthorizationError",
    "DatabricksOboIdentityResolver",
    "LocalDevMockIdentityResolver",
    "LocalPersonaPreset",
    "PrincipalScope",
    "ScopeRegistry",
    "build_identity_resolver",
    "enforce_clinic_payer_scope",
]
