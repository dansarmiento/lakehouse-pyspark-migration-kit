import { useState } from "react";
import type { FormEvent } from "react";

import type {
  AuditRecordType,
  CareSetting,
  ExplorerFilters,
  LakebaseAuditRecord,
  PrincipalResponse,
} from "../types/api";
import { formatUtcTimestamp } from "../utils/format";

interface OboAuditDrawerProps {
  principalData: PrincipalResponse;
  activePersona: string | null;
  currentFilters: ExplorerFilters;
  records: LakebaseAuditRecord[];
  recordTypeFilter: AuditRecordType | "";
  loadingRecords: boolean;
  savingPreset: boolean;
  onSelectPersona: (personaKey: string) => void;
  onRecordTypeFilterChange: (nextType: AuditRecordType | "") => void;
  onCreatePreset: (label: string, filters: ExplorerFilters) => Promise<void>;
  onApplyPreset: (filters: ExplorerFilters, label: string) => void;
  onDeleteRecord: (recordId: string) => Promise<void>;
}

const RECORD_TYPES: readonly { value: AuditRecordType | ""; label: string }[] = [
  { value: "", label: "All Records" },
  { value: "USER_FILTER_PRESET", label: "Filter Presets" },
  { value: "PARITY_RUN", label: "Parity Runs" },
  { value: "BENCHMARK_SNAPSHOT", label: "Benchmark Snapshots" },
];

function extractPresetFilters(payload: Record<string, unknown>): ExplorerFilters | null {
  const closeMonth = typeof payload.close_month === "string" ? payload.close_month : "";
  const clinicId = typeof payload.clinic_id === "string" ? payload.clinic_id : "";
  const payerId = typeof payload.payer_id === "string" ? payload.payer_id : "";
  const rawCare = payload.care_setting;
  const careSetting: CareSetting | "" =
    rawCare === "INPATIENT" || rawCare === "OUTPATIENT" || rawCare === "ED" ? rawCare : "";
  const rawMinCell = payload.min_cell_size;
  const minCellSize =
    typeof rawMinCell === "number" && Number.isInteger(rawMinCell) && rawMinCell >= 10
      ? rawMinCell
      : 10;

  return { closeMonth, clinicId, payerId, careSetting, minCellSize };
}

export function OboAuditDrawer({
  principalData,
  activePersona,
  currentFilters,
  records,
  recordTypeFilter,
  loadingRecords,
  savingPreset,
  onSelectPersona,
  onRecordTypeFilterChange,
  onCreatePreset,
  onApplyPreset,
  onDeleteRecord,
}: OboAuditDrawerProps) {
  const [presetLabel, setPresetLabel] = useState<string>("");
  const [formFeedback, setFormFeedback] = useState<string | null>(null);
  const { principal, persona_switching_enabled, available_personas } = principalData;

  const handleSubmit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const cleanedLabel = presetLabel.trim();
    if (!cleanedLabel) {
      setFormFeedback("Enter a descriptive label for this filter preset.");
      return;
    }
    setFormFeedback(null);
    await onCreatePreset(cleanedLabel, currentFilters);
    setPresetLabel("");
    setFormFeedback(`Saved preset "${cleanedLabel}" under ${principal.user_email}.`);
  };

  return (
    <div className="cockpit-section" data-testid="view-audit-drawer">
      <div className="audit-grid">
        {/* Left Column: OBO Identity & Fail-Closed RLS Scope Inspector */}
        <section
          className="table-card"
          data-testid="audit-scope-details"
          aria-labelledby="obo-identity-heading"
        >
          <div className="table-card__header">
            <div>
              <h2 id="obo-identity-heading" className="table-card__title">
                OBO Principal &amp; Fail-Closed RLS Context
              </h2>
              <p className="table-card__subtitle">
                Every Lakebase query runs under transaction-local{" "}
                <span className="mono">set_config(&apos;app.user&apos;, owner_email, true)</span>
              </p>
            </div>
            <span
              className={`status-badge ${
                principal.fail_closed_enforced ? "status-badge--positive" : "status-badge--warning"
              }`}
            >
              {principal.fail_closed_enforced ? "DATABRICKS_OBO" : "LOCAL_DEV_MOCK"}
            </span>
          </div>

          <div className="meta-rail">
            <span className="meta-chip">
              <span className="meta-chip__label">Email</span>
              <span className="meta-chip__value mono">{principal.user_email}</span>
            </span>
            <span className="meta-chip">
              <span className="meta-chip__label">User ID</span>
              <span className="meta-chip__value mono">{principal.user_id}</span>
            </span>
            <span className="meta-chip">
              <span className="meta-chip__label">Forwarded Token</span>
              <span className="meta-chip__value">
                {principal.has_forwarded_access_token ? "Present (Discarded)" : "Absent"}
              </span>
            </span>
            <span className="meta-chip">
              <span className="meta-chip__label">Correlation ID</span>
              <span className="meta-chip__value mono">{principal.correlation_id}</span>
            </span>
          </div>

          <div>
            <p className="filter-field__label">
              Authorized Clinics ({principal.allowed_clinic_ids.length})
            </p>
            <div className="scope-pills-box">
              {principal.allowed_clinic_ids.length === 0 ? (
                <span className="status-badge status-badge--error">
                  Fail-Closed · 0 Clinics Granted
                </span>
              ) : (
                principal.allowed_clinic_ids.map((cid) => (
                  <span key={cid} className="code-chip">
                    {cid}
                  </span>
                ))
              )}
            </div>
          </div>

          <div>
            <p className="filter-field__label">
              Authorized Payers ({principal.allowed_payer_ids.length})
            </p>
            <div className="scope-pills-box">
              {principal.allowed_payer_ids.length === 0 ? (
                <span className="status-badge status-badge--error">
                  Fail-Closed · 0 Payers Granted
                </span>
              ) : (
                principal.allowed_payer_ids.map((pid) => (
                  <span key={pid} className="code-chip">
                    {pid}
                  </span>
                ))
              )}
            </div>
          </div>

          {persona_switching_enabled ? (
            <div className="cockpit-section" data-testid="drawer-persona-cards">
              <p className="filter-field__label">Local Dev Persona Switcher (ENV=local only)</p>
              <div className="record-list">
                {available_personas.map((persona) => {
                  const isCurrent =
                    activePersona === persona.persona_key ||
                    principalData.active_persona_key === persona.persona_key;
                  return (
                    <div key={persona.persona_key} className="record-card">
                      <div className="record-card__top">
                        <span className="record-card__title">{persona.display_name}</span>
                        <span className="status-badge status-badge--neutral">
                          {persona.allowed_clinic_count} clinics · {persona.allowed_payer_count}{" "}
                          payers
                        </span>
                      </div>
                      <p className="kpi-meta">{persona.description}</p>
                      <div className="record-card__actions">
                        <button
                          type="button"
                          className={`pill-btn ${isCurrent ? "pill-btn--active" : ""}`}
                          onClick={() => onSelectPersona(persona.persona_key)}
                        >
                          {isCurrent ? "Active Persona" : `Switch to ${persona.display_name}`}
                        </button>
                      </div>
                    </div>
                  );
                })}
              </div>
            </div>
          ) : (
            <div className="notice-banner notice-banner--positive">
              Persona switching is strictly disabled under fail-closed Databricks OBO mode.
            </div>
          )}
        </section>

        {/* Right Column: Owner-Scoped Lakebase Audit & Filter Preset Manager */}
        <section className="table-card" aria-labelledby="lakebase-records-heading">
          <div className="table-card__header">
            <div>
              <h2 id="lakebase-records-heading" className="table-card__title">
                Lakebase Audit &amp; Filter Presets
              </h2>
              <p className="table-card__subtitle">
                Scoped strictly to <span className="mono">{principal.user_email}</span> · Persisted
                in PostgreSQL 17 Lakebase with forced RLS
              </p>
            </div>
            <span className="status-badge status-badge--neutral">
              {records.length} records
            </span>
          </div>

          {/* Save Current Explorer Filters as USER_FILTER_PRESET */}
          <form
            className="preset-form"
            data-testid="preset-create-form"
            onSubmit={(e) => {
              void handleSubmit(e);
            }}
          >
            <div className="filter-field">
              <label className="filter-field__label" htmlFor="preset-label-input">
                Save Current Explorer Filters as Preset
              </label>
              <input
                id="preset-label-input"
                type="text"
                className="filter-input"
                data-testid="preset-label-input"
                placeholder="e.g., Q1 2026 Clinic 001 CO-45 Focus"
                value={presetLabel}
                onChange={(e) => setPresetLabel(e.target.value)}
                maxLength={120}
              />
            </div>

            <div className="meta-rail">
              <span className="meta-chip">
                <span className="meta-chip__label">Close Month</span>
                <span className="meta-chip__value mono">
                  {currentFilters.closeMonth || "Latest"}
                </span>
              </span>
              <span className="meta-chip">
                <span className="meta-chip__label">Clinic</span>
                <span className="meta-chip__value mono">
                  {currentFilters.clinicId || "All Scoped"}
                </span>
              </span>
              <span className="meta-chip">
                <span className="meta-chip__label">Payer</span>
                <span className="meta-chip__value mono">
                  {currentFilters.payerId || "All Scoped"}
                </span>
              </span>
              <span className="meta-chip">
                <span className="meta-chip__label">Care Setting</span>
                <span className="meta-chip__value mono">
                  {currentFilters.careSetting || "All"}
                </span>
              </span>
            </div>

            <div className="record-card__actions">
              <button
                type="submit"
                className="pill-btn pill-btn--primary"
                data-testid="preset-save-btn"
                disabled={savingPreset}
              >
                {savingPreset ? "Saving to Lakebase..." : "Save Filter Preset"}
              </button>
            </div>

            {formFeedback ? (
              <p className="kpi-meta" data-testid="preset-form-feedback">
                {formFeedback}
              </p>
            ) : null}
          </form>

          {/* Record Type Filter */}
          <div className="explain-scenarios" data-testid="lakebase-record-type-filter">
            {RECORD_TYPES.map((item) => (
              <button
                key={item.value || "ALL"}
                type="button"
                className={`pill-btn ${recordTypeFilter === item.value ? "pill-btn--active" : ""}`}
                onClick={() => onRecordTypeFilterChange(item.value)}
              >
                {item.label}
              </button>
            ))}
          </div>

          {/* Persisted Lakebase Records List */}
          <div className="record-list" data-testid="lakebase-records-list">
            {loadingRecords ? (
              <div className="notice-banner">Loading owner-scoped Lakebase records...</div>
            ) : records.length === 0 ? (
              <div className="notice-banner" data-testid="lakebase-records-empty">
                No Lakebase records stored for <span className="mono">{principal.user_email}</span>{" "}
                yet. Save a filter preset above to verify PostgreSQL 17 persistence.
              </div>
            ) : (
              records.map((record) => {
                const label =
                  typeof record.payload_json.label === "string" && record.payload_json.label.trim()
                    ? record.payload_json.label
                    : record.record_id.slice(0, 8);
                const presetFilters =
                  record.record_type === "USER_FILTER_PRESET"
                    ? extractPresetFilters(record.payload_json)
                    : null;

                return (
                  <article
                    key={record.record_id}
                    className="record-card"
                    data-testid="lakebase-record-item"
                    data-record-id={record.record_id}
                  >
                    <div className="record-card__top">
                      <span className="record-card__title">{label}</span>
                      <span className="status-badge status-badge--neutral">
                        {record.record_type}
                      </span>
                    </div>

                    <div className="record-card__meta mono">
                      <span>Owner: {record.owner_email}</span>
                      <span>Saved: {formatUtcTimestamp(record.created_at_utc)}</span>
                      <span>v{record.schema_version}</span>
                    </div>

                    <div className="chip-list">
                      {Object.entries(record.payload_json)
                        .filter(([k]) => k !== "label")
                        .map(([k, v]) => (
                          <span key={k} className="code-chip">
                            {k}={v === null || v === "" ? "all" : String(v)}
                          </span>
                        ))}
                    </div>

                    <div className="record-card__actions">
                      {presetFilters ? (
                        <button
                          type="button"
                          className="pill-btn pill-btn--tertiary"
                          data-testid="preset-apply-btn"
                          onClick={() => onApplyPreset(presetFilters, label)}
                        >
                          Apply Preset
                        </button>
                      ) : null}
                      <button
                        type="button"
                        className="pill-btn pill-btn--danger"
                        data-testid="preset-delete-btn"
                        onClick={() => {
                          void onDeleteRecord(record.record_id);
                        }}
                      >
                        Delete
                      </button>
                    </div>
                  </article>
                );
              })
            )}
          </div>
        </section>
      </div>
    </div>
  );
}
