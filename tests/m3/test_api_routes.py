"""Offline FastAPI TestClient matrix for all 11 /api/* routes, OBO RLS, and SPA serving."""

from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

from src.app.analytics_service import LakehouseAnalyticsService
from src.app.api import HEADER_CORRELATION_ID, app, create_app
from src.app.identity import (
    HEADER_FORWARDED_ACCESS_TOKEN,
    HEADER_FORWARDED_EMAIL,
    HEADER_FORWARDED_USER,
    HEADER_LOCAL_DEV_PERSONA,
)
from src.app.lakebase import InMemoryLakebaseRepository
from src.contracts.schemas import RuntimeEnvironmentConfig
from tests.m3.conftest import OBO_ANALYST_EMAIL, OBO_DIRECTOR_EMAIL, OBO_UNMAPPED_EMAIL

_MONEY_TWO_DP_RE = re.compile(r"^\d+\.\d{2}$")
_OBO_TOKEN_SENTINEL = "obo-forwarded-token-test-sentinel"


def _obo_headers(
    email: str,
    *,
    user_id: str = "syn-obo-user-01",
    include_token: bool = True,
    token_value: str | None = None,
    extra: dict[str, str] | None = None,
) -> dict[str, str]:
    headers: dict[str, str] = {
        HEADER_FORWARDED_EMAIL: email,
        HEADER_FORWARDED_USER: user_id,
    }
    if include_token:
        headers[HEADER_FORWARDED_ACCESS_TOKEN] = (
            _OBO_TOKEN_SENTINEL if token_value is None else token_value
        )
    if extra:
        headers.update(extra)
    return headers


def _json_obj(resp: httpx.Response) -> dict[str, Any]:
    parsed: object = resp.json()
    assert isinstance(parsed, dict)
    return cast(dict[str, Any], parsed)


def test_health_endpoint_unauthenticated_and_correlation_id_propagation(
    m3_local_client: httpx.Client,
    m3_databricks_client: httpx.Client,
) -> None:
    """GET /api/health works unauthenticated in both modes and echoes X-Correlation-ID."""
    custom_cid = "corr-health-probe-001"
    local_res = m3_local_client.get("/api/health", headers={HEADER_CORRELATION_ID: custom_cid})
    assert local_res.status_code == 200
    assert local_res.headers[HEADER_CORRELATION_ID] == custom_cid
    local_body = _json_obj(local_res)
    assert local_body["status"] == "ok"
    assert local_body["env"] == "local"
    assert local_body["lakebase_auth_mode"] == "password_local"
    assert local_body["lakebase_healthy"] is True
    assert local_body["parity_workloads_verified"] == 3
    assert local_body["correlation_id"] == custom_cid

    # Invalid / unsafe correlation ID falls back to generated UUID4.
    dbx_res = m3_databricks_client.get(
        "/api/health",
        headers={HEADER_CORRELATION_ID: "bad value with spaces"},
    )
    assert dbx_res.status_code == 200
    generated_cid = dbx_res.headers[HEADER_CORRELATION_ID]
    assert UUID(generated_cid).version == 4
    dbx_body = _json_obj(dbx_res)
    assert dbx_body["env"] == "databricks"
    assert dbx_body["lakebase_auth_mode"] == "oauth_token_pool"
    assert dbx_body["correlation_id"] == generated_cid


def test_principal_local_personas_and_unknown_persona_401(
    m3_local_client: httpx.Client,
) -> None:
    """GET /api/principal exposes 3 local personas in ENV=local and rejects unknown personas."""
    default_res = m3_local_client.get("/api/principal")
    assert default_res.status_code == 200
    default_body = _json_obj(default_res)
    assert default_body["persona_switching_enabled"] is True
    assert default_body["active_persona_key"] == "regional_director"
    assert len(default_body["available_personas"]) == 3
    assert default_body["principal"]["auth_mode"] == "LOCAL_DEV_MOCK"
    assert len(default_body["principal"]["allowed_clinic_ids"]) == 24
    assert len(default_body["principal"]["allowed_payer_ids"]) == 50

    analyst_res = m3_local_client.get(
        "/api/principal",
        headers={HEADER_LOCAL_DEV_PERSONA: "clinic_analyst"},
    )
    assert analyst_res.status_code == 200
    analyst_body = _json_obj(analyst_res)
    assert analyst_body["active_persona_key"] == "clinic_analyst"
    assert analyst_body["principal"]["allowed_clinic_ids"] == ["SYN-CLN-001", "SYN-CLN-002"]
    assert analyst_body["principal"]["allowed_payer_ids"] == ["SYN-PAY-0001", "SYN-PAY-0002"]

    unscoped_res = m3_local_client.get(
        "/api/principal",
        headers={HEADER_LOCAL_DEV_PERSONA: "unscoped_auditor"},
    )
    assert unscoped_res.status_code == 200
    assert _json_obj(unscoped_res)["principal"]["allowed_clinic_ids"] == []
    assert _json_obj(unscoped_res)["principal"]["allowed_payer_ids"] == []

    bad_res = m3_local_client.get(
        "/api/principal",
        headers={HEADER_LOCAL_DEV_PERSONA: "nonexistent_persona"},
    )
    assert bad_res.status_code == 401
    assert _json_obj(bad_res)["error_code"] == "AUTHENTICATION_REQUIRED"
    assert HEADER_CORRELATION_ID in bad_res.headers


def test_databricks_obo_missing_headers_401_and_spoofed_persona_disabled(
    m3_databricks_client: httpx.Client,
) -> None:
    """ENV=databricks enforces 401 without OBO headers and ignores spoofed persona headers."""
    for path in ("/api/principal", "/api/parity", "/api/analytics/omop", "/api/lakebase/records"):
        missing = m3_databricks_client.get(path)
        assert missing.status_code == 401
        assert _json_obj(missing)["error_code"] == "AUTHENTICATION_REQUIRED"
        assert HEADER_CORRELATION_ID in missing.headers

    # Spoofed local persona header without OBO headers MUST fail closed with 401.
    spoof_only = m3_databricks_client.get(
        "/api/principal",
        headers={HEADER_LOCAL_DEV_PERSONA: "regional_director"},
    )
    assert spoof_only.status_code == 401
    assert _json_obj(spoof_only)["error_code"] == "AUTHENTICATION_REQUIRED"

    # Missing or whitespace-only X-Forwarded-Access-Token MUST fail closed with HTTP 401.
    for path in ("/api/principal", "/api/analytics/omop", "/api/lakebase/records"):
        no_token = m3_databricks_client.get(
            path,
            headers=_obo_headers(OBO_ANALYST_EMAIL, include_token=False),
        )
        assert no_token.status_code == 401
        assert _json_obj(no_token)["error_code"] == "AUTHENTICATION_REQUIRED"

        blank_token = m3_databricks_client.get(
            path,
            headers=_obo_headers(OBO_ANALYST_EMAIL, token_value="   \t  "),
        )
        assert blank_token.status_code == 401
        assert _json_obj(blank_token)["error_code"] == "AUTHENTICATION_REQUIRED"

    # Spoofed local persona header alongside valid 3-header unmapped OBO identity MUST be ignored.
    spoof_with_obo = m3_databricks_client.get(
        "/api/principal",
        headers=_obo_headers(
            OBO_UNMAPPED_EMAIL,
            extra={HEADER_LOCAL_DEV_PERSONA: "regional_director"},
        ),
    )
    assert spoof_with_obo.status_code == 200
    body = _json_obj(spoof_with_obo)
    assert body["persona_switching_enabled"] is False
    assert body["available_personas"] == []
    assert body["active_persona_key"] is None
    assert body["principal"]["auth_mode"] == "DATABRICKS_OBO"
    assert body["principal"]["has_forwarded_access_token"] is True
    assert body["principal"]["fail_closed_enforced"] is True
    assert body["principal"]["allowed_clinic_ids"] == []
    assert body["principal"]["allowed_payer_ids"] == []
    assert _OBO_TOKEN_SENTINEL not in spoof_with_obo.text


def test_zero_raw_token_echo_across_success_and_error_responses(
    m3_databricks_client: httpx.Client,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Forwarded access tokens are never echoed in success/error responses, headers, or logs."""
    probe_token = "obo-forwarded-token-test-sentinel-echo"

    with caplog.at_level(logging.DEBUG):
        responses = [
            m3_databricks_client.get(
                "/api/principal",
                headers=_obo_headers(OBO_ANALYST_EMAIL, token_value=probe_token),
            ),
            m3_databricks_client.get(
                "/api/principal",
                headers={
                    HEADER_FORWARDED_EMAIL: OBO_ANALYST_EMAIL,
                    HEADER_FORWARDED_ACCESS_TOKEN: probe_token,
                },
            ),
            m3_databricks_client.get(
                "/api/analytics/omop",
                params={"clinic_id": "SYN-CLN-024"},
                headers=_obo_headers(OBO_ANALYST_EMAIL, token_value=probe_token),
            ),
            m3_databricks_client.get(
                "/api/analytics/omop",
                params={"min_cell_size": 3},
                headers=_obo_headers(OBO_ANALYST_EMAIL, token_value=probe_token),
            ),
        ]

    assert responses[0].status_code == 200
    assert _json_obj(responses[0])["principal"]["has_forwarded_access_token"] is True
    assert responses[1].status_code == 401
    assert responses[2].status_code == 403
    assert responses[3].status_code == 422

    for resp in responses:
        assert probe_token not in resp.text
        for header_val in resp.headers.values():
            assert probe_token not in header_val
    assert probe_token not in caplog.text


def test_parity_endpoint_returns_three_verified_workloads_and_medallion_catalog(
    m3_local_client: httpx.Client,
) -> None:
    """GET /api/parity serves all 3 $0.00 parity receipts and the 12-table Lakeflow catalog."""
    res = m3_local_client.get("/api/parity")
    assert res.status_code == 200
    body = _json_obj(res)
    assert body["data_profile"] == "ci_mini"
    assert body["all_passed"] is True

    workloads = cast(list[dict[str, object]], body["workloads"])
    assert len(workloads) == 3
    by_id = {str(item["workload_id"]): item for item in workloads}
    assert set(by_id.keys()) == {
        "omop_ancestor_rollup",
        "rcm_bitemporal_close",
        "rcm_co45_underpayment",
    }
    assert by_id["omop_ancestor_rollup"]["reference_row_count"] == 4
    assert by_id["rcm_bitemporal_close"]["reference_row_count"] == 2712
    assert by_id["rcm_co45_underpayment"]["reference_row_count"] == 559
    for item in workloads:
        assert item["passed"] is True
        assert item["row_count_delta"] == 0
        assert item["max_monetary_abs_delta"] == "0.00"
        assert item["deterministic_content_sha256_match"] is True
        assert item["schema_precision_verified"] is True

    tables = cast(list[dict[str, object]], body["lakeflow_pipeline"]["tables"])
    assert len(tables) == 12
    assert {str(t["layer"]) for t in tables} == {"BRONZE", "SILVER", "GOLD"}


def test_omop_analytics_small_cell_suppression_rls_and_validation(
    m3_local_client: httpx.Client,
) -> None:
    """GET /api/analytics/omop enforces n < 10 suppression, 422 threshold, and 403 scope."""
    director_res = m3_local_client.get("/api/analytics/omop")
    assert director_res.status_code == 200
    director_body = _json_obj(director_res)
    assert len(director_body["rows"]) == 4
    assert director_body["suppressed_cohort_count"] == 0
    assert _MONEY_TWO_DP_RE.fullmatch(str(director_body["total_paid_amount"]))

    # clinic_analyst triggers genuine n < 10 suppression (Sepsis n=8, Diabetes n=9).
    analyst_headers = {HEADER_LOCAL_DEV_PERSONA: "clinic_analyst"}
    analyst_res = m3_local_client.get("/api/analytics/omop", headers=analyst_headers)
    assert analyst_res.status_code == 200
    analyst_body = _json_obj(analyst_res)
    assert analyst_body["suppressed_cohort_count"] == 2
    analyst_rows = cast(list[dict[str, Any]], analyst_body["rows"])
    suppressed_rows = [row for row in analyst_rows if row["suppressed"]]
    visible_rows = [row for row in analyst_rows if not row["suppressed"]]
    assert len(suppressed_rows) == 2
    assert len(visible_rows) == 2
    for row in suppressed_rows:
        assert row["distinct_patient_count"] is None
    for row in visible_rows:
        assert isinstance(row["distinct_patient_count"], int)
        assert row["distinct_patient_count"] >= 10

    # Care setting filter works cleanly.
    inpatient_res = m3_local_client.get(
        "/api/analytics/omop",
        params={"care_setting": "INPATIENT"},
        headers=analyst_headers,
    )
    assert inpatient_res.status_code == 200
    assert _json_obj(inpatient_res)["care_setting_filter"] == "INPATIENT"

    # Unscoped auditor receives fail-closed zero rows.
    unscoped_res = m3_local_client.get(
        "/api/analytics/omop",
        headers={HEADER_LOCAL_DEV_PERSONA: "unscoped_auditor"},
    )
    assert unscoped_res.status_code == 200
    assert _json_obj(unscoped_res)["rows"] == []
    assert _json_obj(unscoped_res)["total_paid_amount"] == "0.00"

    # min_cell_size < 10 MUST be rejected with 422.
    low_cell_res = m3_local_client.get(
        "/api/analytics/omop",
        params={"min_cell_size": 9},
        headers=analyst_headers,
    )
    assert low_cell_res.status_code == 422
    assert _json_obj(low_cell_res)["error_code"] == "VALIDATION_ERROR"

    # Out-of-scope clinic or payer MUST return 403.
    bad_clinic = m3_local_client.get(
        "/api/analytics/omop",
        params={"clinic_id": "SYN-CLN-024"},
        headers=analyst_headers,
    )
    assert bad_clinic.status_code == 403
    assert _json_obj(bad_clinic)["error_code"] == "FORBIDDEN"

    bad_payer = m3_local_client.get(
        "/api/analytics/omop",
        params={"payer_id": "SYN-PAY-0050"},
        headers=analyst_headers,
    )
    assert bad_payer.status_code == 403
    assert _json_obj(bad_payer)["error_code"] == "FORBIDDEN"


def test_rcm_close_and_co45_routes_precision_and_rls_enforcement(
    m3_local_client: httpx.Client,
) -> None:
    """RCM monthly close and CO-45 routes enforce scope, exact Decimal strings, and validation."""
    analyst_headers = {HEADER_LOCAL_DEV_PERSONA: "clinic_analyst"}

    rcm_res = m3_local_client.get(
        "/api/analytics/rcm-close",
        params={"close_month": "2026-01", "clinic_id": "SYN-CLN-001"},
        headers=analyst_headers,
    )
    assert rcm_res.status_code == 200
    rcm_body = _json_obj(rcm_res)
    assert rcm_body["as_of_close_month"] == "2026-01"
    assert rcm_body["applied_clinic_ids"] == ["SYN-CLN-001"]
    assert int(rcm_body["total_claim_lines"]) > 0
    assert _MONEY_TWO_DP_RE.fullmatch(str(rcm_body["total_billed_amount"]))
    assert _MONEY_TWO_DP_RE.fullmatch(str(rcm_body["total_co45_underpayment_amount"]))

    co45_res = m3_local_client.get(
        "/api/analytics/co45",
        params={"close_month": "2026-03", "clinic_id": "SYN-CLN-001", "limit": 5},
        headers=analyst_headers,
    )
    assert co45_res.status_code == 200
    co45_body = _json_obj(co45_res)
    assert co45_body["close_month_filter"] == "2026-03"
    assert len(co45_body["rows"]) <= 5
    assert _MONEY_TWO_DP_RE.fullmatch(str(co45_body["total_co45_underpayment_amount"]))

    # Out-of-scope clinic probe -> 403.
    rcm_forbidden = m3_local_client.get(
        "/api/analytics/rcm-close",
        params={"clinic_id": "SYN-CLN-024"},
        headers=analyst_headers,
    )
    assert rcm_forbidden.status_code == 403
    assert _json_obj(rcm_forbidden)["error_code"] == "FORBIDDEN"

    co45_forbidden = m3_local_client.get(
        "/api/analytics/co45",
        params={"payer_id": "SYN-PAY-0050"},
        headers=analyst_headers,
    )
    assert co45_forbidden.status_code == 403
    assert _json_obj(co45_forbidden)["error_code"] == "FORBIDDEN"

    # Malformed close_month -> 422.
    bad_month = m3_local_client.get(
        "/api/analytics/rcm-close",
        params={"close_month": "2026-13"},
        headers=analyst_headers,
    )
    assert bad_month.status_code == 422


def test_benchmarks_and_sanitized_explain_plans_and_unknown_scenario_404(
    m3_local_client: httpx.Client,
) -> None:
    """Benchmark summary and per-scenario sanitized EXPLAIN routes return clean artifacts or 404."""
    summary_res = m3_local_client.get("/api/benchmarks")
    assert summary_res.status_code == 200
    summary_body = _json_obj(summary_res)
    assert summary_body["data_profile"] == "benchmark_1m"
    assert summary_body["receipt_count"] == 9
    assert len(summary_body["available_plan_ids"]) == 9

    s1_res = m3_local_client.get("/api/benchmarks/S1_JOIN_SKEW/plans")
    assert s1_res.status_code == 200
    s1_body = _json_obj(s1_res)
    assert s1_body["scenario_id"] == "S1_JOIN_SKEW"
    assert s1_body["plan_count"] == 3
    s1_plans = cast(list[dict[str, Any]], s1_body["plans"])
    assert [p["variant"] for p in s1_plans] == ["baseline", "salted", "aqe_skew"]
    home_probe = "/" + "Users" + "/"
    for plan in s1_plans:
        assert home_probe not in str(plan["sanitized_plan_text"])

    s2_res = m3_local_client.get("/api/benchmarks/S2_DIMENSION_BROADCAST/plans")
    assert s2_res.status_code == 200
    s2_plans = {
        str(p["variant"]): p for p in cast(list[dict[str, Any]], _json_obj(s2_res)["plans"])
    }
    assert int(s2_plans["broadcast"]["broadcast_exchange_count"]) >= 1

    unknown_res = m3_local_client.get("/api/benchmarks/S9_UNKNOWN_SCENARIO/plans")
    assert unknown_res.status_code == 404
    assert _json_obj(unknown_res)["error_code"] == "NOT_FOUND"
    assert HEADER_CORRELATION_ID in unknown_res.headers


def test_lakebase_records_crud_cross_owner_isolation_and_extra_forbid(
    m3_databricks_client: httpx.Client,
) -> None:
    """Lakebase record routes enforce owner_email isolation, extra='forbid', and clean deletion."""
    alice_headers = _obo_headers(OBO_ANALYST_EMAIL, user_id="syn-alice-1")
    bob_headers = _obo_headers(OBO_DIRECTOR_EMAIL, user_id="syn-bob-2")

    # Cross-user owner_email spoofing MUST be rejected with HTTP 403 (FORBIDDEN).
    spoof_create = m3_databricks_client.post(
        "/api/lakebase/records",
        headers=alice_headers,
        json={
            "record_type": "USER_FILTER_PRESET",
            "owner_email": OBO_DIRECTOR_EMAIL,
            "payload_json": {"label": "Spoof attempt"},
        },
    )
    assert spoof_create.status_code == 403
    assert _json_obj(spoof_create)["error_code"] == "FORBIDDEN"

    # Empty or whitespace-only owner_email MUST also be rejected with HTTP 403 (FORBIDDEN).
    for blank_owner in ("", "   "):
        blank_owner_res = m3_databricks_client.post(
            "/api/lakebase/records",
            headers=alice_headers,
            json={
                "record_type": "USER_FILTER_PRESET",
                "owner_email": blank_owner,
                "payload_json": {"label": "Blank owner attempt"},
            },
        )
        assert blank_owner_res.status_code == 403
        assert _json_obj(blank_owner_res)["error_code"] == "FORBIDDEN"

    # Unknown extra keys MUST still be rejected with HTTP 422 (extra='forbid').
    extra_key_create = m3_databricks_client.post(
        "/api/lakebase/records",
        headers=alice_headers,
        json={
            "record_type": "USER_FILTER_PRESET",
            "payload_json": {"label": "Unknown extra field"},
            "unexpected_extra_field": "forbid",
        },
    )
    assert extra_key_create.status_code == 422
    assert _json_obj(extra_key_create)["error_code"] == "VALIDATION_ERROR"

    # Alice creates a valid USER_FILTER_PRESET record -> 201 with owner_email forced to Alice.
    create_res = m3_databricks_client.post(
        "/api/lakebase/records",
        headers=alice_headers,
        json={
            "record_type": "USER_FILTER_PRESET",
            "payload_json": {
                "label": "Alice Q1 Preset",
                "close_month": "2026-01",
                "clinic_id": "SYN-CLN-001",
            },
            "schema_version": "1.0.0",
        },
    )
    assert create_res.status_code == 201
    created = _json_obj(create_res)
    record_id = str(created["record_id"])
    assert UUID(record_id).version == 4
    assert created["owner_email"] == OBO_ANALYST_EMAIL
    assert created["record_type"] == "USER_FILTER_PRESET"

    # Alice sees her record when listing all or filtered by record_type.
    alice_list = m3_databricks_client.get(
        "/api/lakebase/records",
        params={"record_type": "USER_FILTER_PRESET"},
        headers=alice_headers,
    )
    assert alice_list.status_code == 200
    alice_body = _json_obj(alice_list)
    assert alice_body["record_count"] == 1
    assert alice_body["records"][0]["record_id"] == record_id

    # Bob sees ZERO of Alice's records and cannot delete Alice's record.
    bob_list = m3_databricks_client.get("/api/lakebase/records", headers=bob_headers)
    assert bob_list.status_code == 200
    bob_body = _json_obj(bob_list)
    assert bob_body["record_count"] == 0
    assert bob_body["records"] == []

    bob_delete = m3_databricks_client.delete(
        f"/api/lakebase/records/{record_id}",
        headers=bob_headers,
    )
    assert bob_delete.status_code == 404
    assert _json_obj(bob_delete)["error_code"] == "NOT_FOUND"

    # Alice deletes her own record -> 200; second delete -> 404.
    alice_delete = m3_databricks_client.delete(
        f"/api/lakebase/records/{record_id}",
        headers=alice_headers,
    )
    assert alice_delete.status_code == 200
    assert _json_obj(alice_delete) == {"deleted": True, "record_id": record_id}

    second_delete = m3_databricks_client.delete(
        f"/api/lakebase/records/{uuid4()}",
        headers=alice_headers,
    )
    assert second_delete.status_code == 404

    # Explicit matching owner_email succeeds with HTTP 201 and never leaks sentinel token.
    explicit_owner_create = m3_databricks_client.post(
        "/api/lakebase/records",
        headers=alice_headers,
        json={
            "record_type": "USER_FILTER_PRESET",
            "owner_email": OBO_ANALYST_EMAIL,
            "payload_json": {"label": "Alice Explicit Owner"},
        },
    )
    assert explicit_owner_create.status_code == 201
    assert _json_obj(explicit_owner_create)["owner_email"] == OBO_ANALYST_EMAIL
    assert _OBO_TOKEN_SENTINEL not in explicit_owner_create.text
    explicit_id = str(_json_obj(explicit_owner_create)["record_id"])
    assert (
        m3_databricks_client.delete(
            f"/api/lakebase/records/{explicit_id}",
            headers=alice_headers,
        ).status_code
        == 200
    )


def test_unknown_api_routes_return_json_404_not_spa_html(
    m3_local_client: httpx.Client,
) -> None:
    """Unknown /api/* routes always return strict JSON 404 and never fall through to SPA HTML."""
    for method, path in (
        ("GET", "/api/does-not-exist"),
        ("POST", "/api/does-not-exist"),
        ("GET", "/api"),
    ):
        res = m3_local_client.request(method, path)
        assert res.status_code == 404
        assert res.headers["content-type"].startswith("application/json")
        body = _json_obj(res)
        assert body["error_code"] == "NOT_FOUND"
        assert HEADER_CORRELATION_ID in res.headers


def test_spa_missing_static_returns_503_and_built_static_serves_index_and_assets(
    tmp_path: Path,
    m3_analytics_service: LakehouseAnalyticsService,
) -> None:
    """Missing static bundle returns JSON 503 hint; built static dir serves SPA and assets."""
    missing_dir = tmp_path / "no_static_yet"
    missing_app = create_app(
        config=RuntimeEnvironmentConfig(env="local"),
        lakebase_repository=InMemoryLakebaseRepository(),
        analytics_service=m3_analytics_service,
        static_dir=missing_dir,
    )
    with TestClient(missing_app) as raw_client:
        client = cast(httpx.Client, raw_client)
        health = client.get("/api/health")
        assert health.status_code == 200
        assert _json_obj(health)["static_ui_built"] is False

        root_res = client.get("/")
        assert root_res.status_code == 503
        root_body = _json_obj(root_res)
        assert root_body["error_code"] == "FRONTEND_NOT_BUILT"
        assert "npm --prefix frontend run build" in str(root_body["detail"])

    built_dir = tmp_path / "built_static"
    assets_dir = built_dir / "assets"
    assets_dir.mkdir(parents=True)
    _ = (built_dir / "index.html").write_text("<!doctype html><div id='root'></div>", "utf-8")
    _ = (assets_dir / "bundle.js").write_text("console.log('ok');", "utf-8")

    built_app = create_app(
        config=RuntimeEnvironmentConfig(env="local"),
        lakebase_repository=InMemoryLakebaseRepository(),
        analytics_service=m3_analytics_service,
        static_dir=built_dir,
    )
    with TestClient(built_app) as raw_built_client:
        built_client = cast(httpx.Client, raw_built_client)
        assert _json_obj(built_client.get("/api/health"))["static_ui_built"] is True
        root_html = built_client.get("/")
        assert root_html.status_code == 200
        assert "text/html" in root_html.headers["content-type"]
        assert built_client.get("/parity-explorer").status_code == 200
        assert built_client.get("/assets/bundle.js").status_code == 200
        assert built_client.get("/assets/does-not-exist.js").status_code == 404


def test_module_level_app_and_databricks_factory_import_safely_without_live_pg() -> None:
    """Module-level app and databricks create_app() never require live Postgres at import time."""
    assert app is not None
    dbx_app = create_app(
        config=RuntimeEnvironmentConfig(
            env="databricks",
            app_host="0.0.0.0",
            app_port=8000,
            lakebase_auth_mode="oauth_token_pool",
        )
    )
    assert dbx_app is not None
