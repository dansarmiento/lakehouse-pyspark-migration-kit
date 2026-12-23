import { useCallback, useEffect, useState } from "react";

import {
  ApiClientError,
  createLakebaseRecord,
  deleteLakebaseRecord,
  fetchBenchmarks,
  fetchCo45Analytics,
  fetchHealth,
  fetchLakebaseRecords,
  fetchOmopAnalytics,
  fetchParityOverview,
  fetchPrincipal,
  fetchRcmCloseAnalytics,
  fetchScenarioPlans,
} from "./api/client";
import { MigrationParityExplorer } from "./components/MigrationParityExplorer";
import { OboAuditDrawer } from "./components/OboAuditDrawer";
import { SparkPerformanceLab } from "./components/SparkPerformanceLab";
import type {
  AuditRecordType,
  BenchmarkScenarioId,
  BenchmarkSummaryResponse,
  Co45UnderpaymentQueryResponse,
  ExplorerFilters,
  HealthResponse,
  LakebaseAuditRecord,
  OmopCohortQueryResponse,
  ParityOverviewResponse,
  PrincipalResponse,
  RcmCloseQueryResponse,
  ScenarioExplainPlansResponse,
} from "./types/api";

type ActiveTab = "parity" | "benchmarks" | "audit";

const PERSONA_STORAGE_KEY = "lakehouse_local_persona";

function readStoredPersona(): string | null {
  try {
    const val = window.sessionStorage.getItem(PERSONA_STORAGE_KEY);
    return val && val.trim() ? val.trim() : null;
  } catch {
    return null;
  }
}

function writeStoredPersona(personaKey: string | null): void {
  try {
    if (personaKey) {
      window.sessionStorage.setItem(PERSONA_STORAGE_KEY, personaKey);
    } else {
      window.sessionStorage.removeItem(PERSONA_STORAGE_KEY);
    }
  } catch {
    // Ignore storage quota / privacy mode errors.
  }
}

export function App() {
  const [activeTab, setActiveTab] = useState<ActiveTab>("parity");
  const [theme, setTheme] = useState<"dark" | "light">("dark");
  const [personaHeader, setPersonaHeader] = useState<string | null>(() => readStoredPersona());

  const [health, setHealth] = useState<HealthResponse | null>(null);
  const [principalData, setPrincipalData] = useState<PrincipalResponse | null>(null);
  const [parity, setParity] = useState<ParityOverviewResponse | null>(null);
  const [omop, setOmop] = useState<OmopCohortQueryResponse | null>(null);
  const [rcmClose, setRcmClose] = useState<RcmCloseQueryResponse | null>(null);
  const [co45, setCo45] = useState<Co45UnderpaymentQueryResponse | null>(null);
  const [benchmarks, setBenchmarks] = useState<BenchmarkSummaryResponse | null>(null);

  const [selectedScenario, setSelectedScenario] = useState<BenchmarkScenarioId>("S1_JOIN_SKEW");
  const [scenarioPlans, setScenarioPlans] = useState<ScenarioExplainPlansResponse | null>(null);
  const [loadingPlans, setLoadingPlans] = useState<boolean>(false);

  const [records, setRecords] = useState<LakebaseAuditRecord[]>([]);
  const [recordTypeFilter, setRecordTypeFilter] = useState<AuditRecordType | "">("");
  const [loadingRecords, setLoadingRecords] = useState<boolean>(false);
  const [savingPreset, setSavingPreset] = useState<boolean>(false);

  const [filters, setFilters] = useState<ExplorerFilters>({
    closeMonth: "",
    clinicId: "",
    payerId: "",
    careSetting: "",
    minCellSize: 10,
  });

  const [loadingAnalytics, setLoadingAnalytics] = useState<boolean>(false);
  const [statusNotice, setStatusNotice] = useState<string | null>(null);
  const [errorBanner, setErrorBanner] = useState<string | null>(null);

  useEffect(() => {
    document.documentElement.setAttribute("data-theme", theme);
  }, [theme]);

  // 1. Load unauthenticated health + principal + parity + benchmarks on persona change.
  useEffect(() => {
    let cancelled = false;
    setErrorBanner(null);

    const bootstrap = async () => {
      try {
        const [healthRes, principalRes] = await Promise.all([
          fetchHealth(),
          fetchPrincipal(personaHeader),
        ]);
        if (cancelled) return;

        setHealth(healthRes);
        setPrincipalData(principalRes);

        // Keep filters within the newly active principal's RLS scope.
        const allowedClinics = new Set(principalRes.principal.allowed_clinic_ids);
        const allowedPayers = new Set(principalRes.principal.allowed_payer_ids);
        setFilters((prev) => ({
          ...prev,
          clinicId: prev.clinicId && allowedClinics.has(prev.clinicId) ? prev.clinicId : "",
          payerId: prev.payerId && allowedPayers.has(prev.payerId) ? prev.payerId : "",
        }));

        const effectivePersona = principalRes.persona_switching_enabled ? personaHeader : null;
        const [parityRes, benchRes] = await Promise.all([
          fetchParityOverview(effectivePersona),
          fetchBenchmarks(effectivePersona),
        ]);
        if (cancelled) return;
        setParity(parityRes);
        setBenchmarks(benchRes);
      } catch (err) {
        if (cancelled) return;
        const msg =
          err instanceof ApiClientError
            ? `${err.errorCode} (${err.status}): ${err.message}`
            : err instanceof Error
              ? err.message
              : "Failed to initialize workbench";
        setErrorBanner(msg);
      }
    };

    void bootstrap();
    return () => {
      cancelled = true;
    };
  }, [personaHeader]);

  // 2. Load OBO-scoped DuckDB analytics whenever principal or Explorer filters change.
  useEffect(() => {
    if (!principalData) return;
    let cancelled = false;
    setLoadingAnalytics(true);
    setErrorBanner(null);

    const effectivePersona = principalData.persona_switching_enabled
      ? principalData.active_persona_key
      : null;

    const loadAnalytics = async () => {
      try {
        const [omopRes, rcmRes, co45Res] = await Promise.all([
          fetchOmopAnalytics(effectivePersona, {
            careSetting: filters.careSetting,
            clinicId: filters.clinicId,
            payerId: filters.payerId,
            minCellSize: filters.minCellSize,
          }),
          fetchRcmCloseAnalytics(effectivePersona, {
            closeMonth: filters.closeMonth,
            clinicId: filters.clinicId,
            payerId: filters.payerId,
          }),
          fetchCo45Analytics(effectivePersona, {
            closeMonth: filters.closeMonth,
            clinicId: filters.clinicId,
            payerId: filters.payerId,
            limit: 25,
          }),
        ]);
        if (cancelled) return;
        setOmop(omopRes);
        setRcmClose(rcmRes);
        setCo45(co45Res);
      } catch (err) {
        if (cancelled) return;
        const msg =
          err instanceof ApiClientError
            ? `${err.errorCode} (${err.status}): ${err.message}`
            : err instanceof Error
              ? err.message
              : "Failed to load scoped analytics";
        setErrorBanner(msg);
      } finally {
        if (!cancelled) {
          setLoadingAnalytics(false);
        }
      }
    };

    void loadAnalytics();
    return () => {
      cancelled = true;
    };
  }, [principalData, filters]);

  // 3. Load sanitized EXPLAIN plans for selected benchmark scenario.
  useEffect(() => {
    if (!principalData) return;
    let cancelled = false;
    setLoadingPlans(true);

    const effectivePersona = principalData.persona_switching_enabled
      ? principalData.active_persona_key
      : null;

    const loadPlans = async () => {
      try {
        const res = await fetchScenarioPlans(effectivePersona, selectedScenario);
        if (!cancelled) {
          setScenarioPlans(res);
        }
      } catch (err) {
        if (!cancelled) {
          const msg =
            err instanceof ApiClientError
              ? `${err.errorCode} (${err.status}): ${err.message}`
              : "Failed to load EXPLAIN FORMATTED plans";
          setErrorBanner(msg);
        }
      } finally {
        if (!cancelled) {
          setLoadingPlans(false);
        }
      }
    };

    void loadPlans();
    return () => {
      cancelled = true;
    };
  }, [principalData, selectedScenario]);

  // 4. Load owner-scoped Lakebase records.
  const refreshLakebaseRecords = useCallback(async () => {
    if (!principalData) return;
    setLoadingRecords(true);
    const effectivePersona = principalData.persona_switching_enabled
      ? principalData.active_persona_key
      : null;
    try {
      const res = await fetchLakebaseRecords(effectivePersona, recordTypeFilter, 50);
      setRecords(res.records);
    } catch (err) {
      const msg =
        err instanceof ApiClientError
          ? `${err.errorCode} (${err.status}): ${err.message}`
          : "Failed to load Lakebase audit records";
      setErrorBanner(msg);
    } finally {
      setLoadingRecords(false);
    }
  }, [principalData, recordTypeFilter]);

  useEffect(() => {
    void refreshLakebaseRecords();
  }, [refreshLakebaseRecords]);

  const handleSelectPersona = (nextPersonaKey: string) => {
    writeStoredPersona(nextPersonaKey);
    setFilters((prev) => ({ ...prev, clinicId: "", payerId: "" }));
    setPersonaHeader(nextPersonaKey);
    setStatusNotice(null);
  };

  const handleCreatePreset = async (label: string, presetFilters: ExplorerFilters) => {
    if (!principalData) return;
    setSavingPreset(true);
    setErrorBanner(null);
    const effectivePersona = principalData.persona_switching_enabled
      ? principalData.active_persona_key
      : null;
    try {
      const effectiveMonth = presetFilters.closeMonth || rcmClose?.as_of_close_month || "2026-03";
      await createLakebaseRecord(effectivePersona, {
        record_type: "USER_FILTER_PRESET",
        payload_json: {
          label,
          close_month: effectiveMonth,
          clinic_id: presetFilters.clinicId || null,
          payer_id: presetFilters.payerId || null,
          care_setting: presetFilters.careSetting || null,
          min_cell_size: presetFilters.minCellSize,
        },
        schema_version: "1.0.0",
      });
      await refreshLakebaseRecords();
    } catch (err) {
      const msg =
        err instanceof ApiClientError
          ? `${err.errorCode} (${err.status}): ${err.message}`
          : "Failed to save filter preset";
      setErrorBanner(msg);
    } finally {
      setSavingPreset(false);
    }
  };

  const handleApplyPreset = (presetFilters: ExplorerFilters, label: string) => {
    if (!principalData) return;
    const allowedClinics = new Set(principalData.principal.allowed_clinic_ids);
    const allowedPayers = new Set(principalData.principal.allowed_payer_ids);
    setFilters({
      closeMonth: presetFilters.closeMonth,
      clinicId:
        presetFilters.clinicId && allowedClinics.has(presetFilters.clinicId)
          ? presetFilters.clinicId
          : "",
      payerId:
        presetFilters.payerId && allowedPayers.has(presetFilters.payerId)
          ? presetFilters.payerId
          : "",
      careSetting: presetFilters.careSetting,
      minCellSize: Math.max(10, presetFilters.minCellSize),
    });
    setStatusNotice(`Applied Lakebase filter preset "${label}".`);
    setActiveTab("parity");
  };

  const handleDeleteRecord = async (recordId: string) => {
    if (!principalData) return;
    setErrorBanner(null);
    const effectivePersona = principalData.persona_switching_enabled
      ? principalData.active_persona_key
      : null;
    try {
      await deleteLakebaseRecord(effectivePersona, recordId);
      await refreshLakebaseRecords();
    } catch (err) {
      const msg =
        err instanceof ApiClientError
          ? `${err.errorCode} (${err.status}): ${err.message}`
          : "Failed to delete Lakebase record";
      setErrorBanner(msg);
    }
  };

  const principal = principalData?.principal;

  return (
    <div className="cockpit-shell">
      {/* Sticky M3 Expressive Top Navigation */}
      <nav className="top-nav" data-testid="top-nav" aria-label="Workbench navigation">
        <div className="top-nav__brand">
          <span className="top-nav__dot" aria-hidden="true" />
          <span>Lakehouse Migration Workbench</span>
        </div>

        <div className="top-nav__tabs" role="tablist" aria-label="Workbench views">
          <button
            type="button"
            role="tab"
            aria-selected={activeTab === "parity"}
            className={`top-nav__link ${activeTab === "parity" ? "top-nav__link--active" : ""}`}
            data-testid="tab-parity"
            onClick={() => setActiveTab("parity")}
          >
            Migration Parity Explorer
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={activeTab === "benchmarks"}
            className={`top-nav__link ${activeTab === "benchmarks" ? "top-nav__link--active" : ""}`}
            data-testid="tab-benchmarks"
            onClick={() => setActiveTab("benchmarks")}
          >
            Spark Performance Lab
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={activeTab === "audit"}
            className={`top-nav__link ${activeTab === "audit" ? "top-nav__link--active" : ""}`}
            data-testid="tab-audit"
            onClick={() => setActiveTab("audit")}
          >
            OBO Identity &amp; Lakebase Audit
          </button>
        </div>

        <div className="top-nav__actions">
          <button
            type="button"
            className="theme-toggle"
            data-testid="theme-toggle"
            aria-pressed={theme === "light"}
            onClick={() => setTheme((prev) => (prev === "dark" ? "light" : "dark"))}
          >
            {theme === "dark" ? "Light mode" : "Dark mode"}
          </button>
        </div>
      </nav>

      {/* Hero Cockpit Header */}
      <header className="cockpit-header">
        <p className="cockpit-eyebrow">Healthcare RCM &amp; OMOP Lakehouse Kit</p>
        <h1 className="cockpit-title">PySpark / Delta Migration &amp; OBO Governance Workbench</h1>
        <p className="cockpit-subtitle">
          Verifying $0.00 DuckDB-to-PySpark/Delta monetary parity, 1.2M-row Spark physical plan
          optimizations, OMOP small-cell suppression (n &lt; 10), and fail-closed Lakebase RLS
          persistence.
        </p>

        <div className="meta-rail">
          <span className="meta-chip">
            <span className="meta-chip__label">Runtime</span>
            <span className="meta-chip__value mono">{health?.env ?? "..."}</span>
          </span>
          <span className="meta-chip">
            <span className="meta-chip__label">Lakebase</span>
            <span className="meta-chip__value mono">
              {health ? (health.lakebase_healthy ? "Connected" : "Degraded") : "..."} (
              {health?.lakebase_auth_mode ?? "..."})
            </span>
          </span>
          <span className="meta-chip">
            <span className="meta-chip__label">Parity Verified</span>
            <span className="meta-chip__value mono">
              {health?.parity_workloads_verified ?? 0} / 3 workloads
            </span>
          </span>
          <span className="meta-chip">
            <span className="meta-chip__label">Synthetic Prefixes</span>
            <span className="meta-chip__value mono">Zero-PHI (SYN-*)</span>
          </span>
        </div>
      </header>

      {/* Persistent Principal & Fail-Closed RLS Scope Banner */}
      {principalData && principal ? (
        <section
          className="principal-banner"
          data-testid="principal-banner"
          aria-label="Authenticated principal context"
        >
          <div className="principal-banner__identity">
            <span
              className={`status-badge ${
                principal.fail_closed_enforced ? "status-badge--positive" : "status-badge--warning"
              }`}
              data-testid="principal-fail-closed"
            >
              {principal.fail_closed_enforced ? "Fail-Closed OBO Enforced" : "Local Dev Mock"}
            </span>
            <span className="principal-banner__email" data-testid="principal-email">
              {principal.user_email}
            </span>
            <span className="status-badge status-badge--neutral" data-testid="principal-auth-mode">
              {principal.auth_mode}
            </span>
            <span className="meta-chip" data-testid="principal-scope-summary">
              <span className="meta-chip__label">RLS Scope</span>
              <span className="meta-chip__value">
                {principal.allowed_clinic_ids.length} clinics · {principal.allowed_payer_ids.length}{" "}
                payers
              </span>
            </span>
          </div>

          {principalData.persona_switching_enabled ? (
            <div
              className="persona-switcher"
              data-testid="persona-switcher"
              role="group"
              aria-label="Local development persona switcher"
            >
              <span className="persona-switcher__label">Persona:</span>
              {principalData.available_personas.map((persona) => {
                const isActive =
                  principalData.active_persona_key === persona.persona_key ||
                  personaHeader === persona.persona_key;
                return (
                  <button
                    key={persona.persona_key}
                    type="button"
                    aria-pressed={isActive}
                    className={`pill-btn ${isActive ? "pill-btn--active" : ""}`}
                    data-testid={`persona-btn-${persona.persona_key}`}
                    onClick={() => handleSelectPersona(persona.persona_key)}
                  >
                    {persona.display_name}
                  </button>
                );
              })}
            </div>
          ) : null}
        </section>
      ) : null}

      {errorBanner ? (
        <div className="notice-banner notice-banner--error" data-testid="error-banner" role="alert">
          <span>{errorBanner}</span>
          <button type="button" className="pill-btn" onClick={() => setErrorBanner(null)}>
            Dismiss
          </button>
        </div>
      ) : null}

      {statusNotice ? (
        <div className="notice-banner notice-banner--positive" data-testid="status-notice">
          <span>{statusNotice}</span>
          <button type="button" className="pill-btn" onClick={() => setStatusNotice(null)}>
            Dismiss
          </button>
        </div>
      ) : null}

      {/* Active View Body */}
      <main>
        {!principalData || !principal ? (
          <div className="cockpit-panel">Resolving principal context and loading receipts...</div>
        ) : activeTab === "parity" ? (
          <MigrationParityExplorer
            principal={principal}
            parity={parity}
            omop={omop}
            rcmClose={rcmClose}
            co45={co45}
            filters={filters}
            loadingAnalytics={loadingAnalytics}
            onFiltersChange={setFilters}
            onQuickSavePreset={() => setActiveTab("audit")}
          />
        ) : activeTab === "benchmarks" ? (
          <SparkPerformanceLab
            benchmarks={benchmarks}
            selectedScenario={selectedScenario}
            scenarioPlans={scenarioPlans}
            loadingPlans={loadingPlans}
            onSelectScenario={setSelectedScenario}
          />
        ) : (
          <OboAuditDrawer
            principalData={principalData}
            activePersona={personaHeader}
            currentFilters={filters}
            records={records}
            recordTypeFilter={recordTypeFilter}
            loadingRecords={loadingRecords}
            savingPreset={savingPreset}
            onSelectPersona={handleSelectPersona}
            onRecordTypeFilterChange={setRecordTypeFilter}
            onCreatePreset={handleCreatePreset}
            onApplyPreset={handleApplyPreset}
            onDeleteRecord={handleDeleteRecord}
          />
        )}
      </main>
    </div>
  );
}
