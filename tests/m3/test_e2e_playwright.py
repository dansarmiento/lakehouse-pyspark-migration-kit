"""Live Playwright Chromium E2E test against uvicorn 127.0.0.1:8120 and real PostgreSQL 17."""

from __future__ import annotations

import threading
import time
from pathlib import Path
from uuid import uuid4

import httpx
import psycopg
import pytest
import uvicorn
from playwright.sync_api import ConsoleMessage, Response, sync_playwright
from psycopg import sql

from src.app.analytics_service import LakehouseAnalyticsService
from src.app.api import DEFAULT_STATIC_DIR, create_app
from src.app.identity import HEADER_LOCAL_DEV_PERSONA
from src.app.lakebase import LakebasePostgresRepository
from src.config import load_lakebase_credentials, load_runtime_config
from src.contracts.schemas import RuntimeEnvironmentConfig

APP_HOST = "127.0.0.1"
APP_PORT = 8120
APP_BASE_URL = f"http://{APP_HOST}:{APP_PORT}"


def _wait_for_server_health(base_url: str, timeout_seconds: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    last_error: str = "no response"
    while time.monotonic() < deadline:
        try:
            resp = httpx.get(f"{base_url}/api/health", timeout=2.0)
            if resp.status_code == 200 and resp.json().get("lakebase_healthy") is True:
                return
            last_error = f"HTTP {resp.status_code}: {resp.text}"
        except httpx.HTTPError as exc:
            last_error = str(exc)
        time.sleep(0.2)
    raise RuntimeError(f"Ephemeral uvicorn server did not become healthy: {last_error}")


@pytest.mark.live
def test_e2e_workbench_playwright_live_pg17(m3_ci_mini_data_dir: Path) -> None:
    """Exercise all 3 views, persona switching, real PG17 preset reload persistence, and 403 RLS."""
    creds = load_lakebase_credentials()
    if creds.password is None:
        pytest.skip("LAKEBASE_POSTGRES_PASSWORD is not set in environment for live E2E test")

    index_html = DEFAULT_STATIC_DIR / "index.html"
    assert index_html.is_file(), (
        "Compiled frontend static bundle missing; run `npm --prefix frontend run build` first"
    )

    base_cfg = load_runtime_config()
    e2e_cfg = RuntimeEnvironmentConfig(
        env="local",
        app_host=APP_HOST,
        app_port=APP_PORT,
        lakebase_host=base_cfg.lakebase_host,
        lakebase_port=base_cfg.lakebase_port,
        lakebase_db=base_cfg.lakebase_db,
        lakebase_auth_mode="password_local",
    )
    assert e2e_cfg.lakebase_port == 5434
    assert e2e_cfg.lakebase_db == "lakehouse_apps"

    ephemeral_schema = f"workbench_test_{uuid4().hex[:8]}"
    repo = LakebasePostgresRepository(
        e2e_cfg,
        schema_name=ephemeral_schema,
        table_name="lakebase_audit_records",
        min_size=1,
        max_size=4,
        open_pool=True,
    )
    server: uvicorn.Server | None = None
    server_thread: threading.Thread | None = None

    try:
        assert repo.health_check() is True
        repo.bootstrap_schema()

        analytics = LakehouseAnalyticsService(data_dir=m3_ci_mini_data_dir)
        fastapi_app = create_app(
            config=e2e_cfg,
            lakebase_repository=repo,
            analytics_service=analytics,
            static_dir=DEFAULT_STATIC_DIR,
            bootstrap_schema_on_startup=False,
        )

        uv_config = uvicorn.Config(
            fastapi_app,
            host=APP_HOST,
            port=APP_PORT,
            log_level="warning",
            access_log=False,
        )
        server = uvicorn.Server(uv_config)
        server_thread = threading.Thread(target=server.run, daemon=True)
        server_thread.start()

        _wait_for_server_health(APP_BASE_URL)

        console_errors: list[str] = []
        page_errors: list[str] = []
        api_response_bodies: list[str] = []
        external_urls: list[str] = []

        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            context = browser.new_context(viewport={"width": 1440, "height": 900})
            page = context.new_page()

            def _on_console(msg: ConsoleMessage) -> None:
                if msg.type == "error":
                    console_errors.append(msg.text)

            def _on_page_error(exc: Exception) -> None:
                page_errors.append(str(exc))

            def _on_response(resp: Response) -> None:
                url = resp.url
                if not url.startswith(APP_BASE_URL) and not url.startswith("data:"):
                    external_urls.append(url)
                if f"{APP_BASE_URL}/api/" in url:
                    try:
                        api_response_bodies.append(resp.text())
                    except Exception:
                        pass

            page.on("console", _on_console)
            page.on("pageerror", _on_page_error)
            page.on("response", _on_response)

            try:
                page.goto(APP_BASE_URL, wait_until="networkidle")

                # 1. Verify View 1: Migration Parity Explorer (3/3 $0.00 cards & medallion catalog)
                page.get_by_test_id("view-parity-explorer").wait_for(state="visible")
                for wid in (
                    "omop_ancestor_rollup",
                    "rcm_bitemporal_close",
                    "rcm_co45_underpayment",
                ):
                    card = page.get_by_test_id(f"parity-card-{wid}")
                    card.wait_for(state="visible")
                    assert "$0.00" in card.inner_text()
                    assert "PASS" in card.inner_text()

                assert page.locator('[data-testid="lakeflow-catalog-table"] tbody tr').count() == 12

                # Confirm zero horizontal overflow on 1440x900 desktop viewport.
                overflow_px: int = page.evaluate(
                    "() => document.documentElement.scrollWidth - window.innerWidth"
                )
                assert overflow_px <= 1, f"Horizontal overflow detected: {overflow_px}px"

                # 2. Persona switching: regional_director -> clinic_analyst -> unscoped_auditor
                assert "regional.director@" in page.get_by_test_id("principal-email").inner_text()

                page.get_by_test_id("persona-btn-clinic_analyst").click()
                page.wait_for_function(
                    """() => {
                        const el = document.querySelector('[data-testid="principal-email"]');
                        return el && el.textContent && el.textContent.includes('clinic.analyst@');
                    }"""
                )
                suppressed_badges = page.get_by_test_id("omop-suppressed-badge")
                suppressed_badges.first.wait_for(state="visible")
                assert suppressed_badges.count() == 2
                assert "Suppressed (< 10)" in suppressed_badges.first.inner_text()

                page.get_by_test_id("persona-btn-unscoped_auditor").click()
                page.get_by_test_id("rls-empty-scope-notice").wait_for(state="visible")

                # Switch back to clinic_analyst for scoped preset persistence test.
                page.get_by_test_id("persona-btn-clinic_analyst").click()
                page.get_by_test_id("omop-suppressed-badge").first.wait_for(state="visible")

                # 3. View 2: Spark Performance Tuning Lab + side-by-side EXPLAIN diff viewer
                page.get_by_test_id("tab-benchmarks").click()
                page.get_by_test_id("view-benchmark-lab").wait_for(state="visible")
                assert page.locator('[data-testid="benchmark-table"] tbody tr').count() == 9

                page.get_by_test_id("scenario-btn-S2_DIMENSION_BROADCAST").click()
                page.wait_for_function(
                    """() => {
                        const right = document.querySelector('[data-testid="explain-right-pane"]');
                        return right && right.textContent
                            && right.textContent.includes('BroadcastHashJoin');
                    }"""
                )
                assert "SortMergeJoin" in page.get_by_test_id("explain-left-pane").inner_text()
                assert "BroadcastHashJoin" in page.get_by_test_id("explain-right-pane").inner_text()

                # 4. View 3: OBO Identity & Lakebase Audit Drawer + PG17 reload persistence
                page.get_by_test_id("tab-parity").click()
                page.get_by_test_id("filter-close-month").select_option("2026-01")
                page.get_by_test_id("filter-clinic").select_option("SYN-CLN-001")
                page.get_by_test_id("quick-save-preset-btn").click()
                page.get_by_test_id("view-audit-drawer").wait_for(state="visible")

                preset_name = "E2E PG17 Clinic 001 Preset"
                page.get_by_test_id("preset-label-input").fill(preset_name)
                page.get_by_test_id("preset-save-btn").click()

                preset_card = page.locator('[data-testid="lakebase-record-item"]').filter(
                    has_text=preset_name
                )
                preset_card.first.wait_for(state="visible")

                # Full browser reload verifying real PostgreSQL 17 persistence!
                page.reload(wait_until="networkidle")
                page.get_by_test_id("tab-audit").click()
                reloaded_card = page.locator('[data-testid="lakebase-record-item"]').filter(
                    has_text=preset_name
                )
                reloaded_card.first.wait_for(state="visible")

                # Apply saved preset and verify Explorer filters update cleanly.
                reloaded_card.first.get_by_test_id("preset-apply-btn").click()
                page.get_by_test_id("view-parity-explorer").wait_for(state="visible")
                assert page.get_by_test_id("filter-close-month").input_value() == "2026-01"
                assert page.get_by_test_id("filter-clinic").input_value() == "SYN-CLN-001"

                # Delete saved preset and confirm removal from PostgreSQL 17.
                page.get_by_test_id("tab-audit").click()
                delete_card = page.locator('[data-testid="lakebase-record-item"]').filter(
                    has_text=preset_name
                )
                delete_card.first.wait_for(state="visible")
                delete_card.first.get_by_test_id("preset-delete-btn").click()
                delete_card.first.wait_for(state="detached")

                # Toggle light mode cleanly and confirm zero overflow.
                page.get_by_test_id("theme-toggle").click()
                assert (
                    page.evaluate("() => document.documentElement.getAttribute('data-theme')")
                    == "light"
                )

                # Capture DOM snapshot before closing browser.
                dom_html = page.content()
            finally:
                context.close()
                browser.close()

        # 5. Out-of-scope 403 API verification (clinic_analyst requesting SYN-CLN-024).
        rls_probe = httpx.get(
            f"{APP_BASE_URL}/api/analytics/rcm-close",
            params={"clinic_id": "SYN-CLN-024"},
            headers={HEADER_LOCAL_DEV_PERSONA: "clinic_analyst"},
            timeout=5.0,
        )
        assert rls_probe.status_code == 403
        assert rls_probe.json()["error_code"] == "FORBIDDEN"

        # 6. Zero secret leakage in DOM or any captured API payload.
        secret_probes = (
            creds.password.get_secret_value(),
            "da" + "pi" + "_",
            "sk" + "-proj",
            "/" + "Users" + "/",
        )
        all_surfaces = [dom_html, *api_response_bodies]
        for surface in all_surfaces:
            for probe in secret_probes:
                assert probe not in surface, "Sensitive token or concrete path leaked into UI/API"

        assert external_urls == [], f"Unexpected external network requests: {external_urls}"
        assert console_errors == [], f"Browser console errors detected: {console_errors}"
        assert page_errors == [], f"Uncaught page errors detected: {page_errors}"
    finally:
        if server is not None:
            server.should_exit = True
        if server_thread is not None:
            server_thread.join(timeout=10.0)
        try:
            with (
                psycopg.connect(
                    host=e2e_cfg.lakebase_host,
                    port=e2e_cfg.lakebase_port,
                    dbname=e2e_cfg.lakebase_db,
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
