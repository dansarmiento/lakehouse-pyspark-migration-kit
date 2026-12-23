import type {
  CareSetting,
  Co45UnderpaymentQueryResponse,
  ExplorerFilters,
  OboPrincipalContext,
  OmopCohortQueryResponse,
  ParityOverviewResponse,
  RcmCloseQueryResponse,
} from "../types/api";
import { formatExactCurrency, formatInteger } from "../utils/format";

interface MigrationParityExplorerProps {
  principal: OboPrincipalContext;
  parity: ParityOverviewResponse | null;
  omop: OmopCohortQueryResponse | null;
  rcmClose: RcmCloseQueryResponse | null;
  co45: Co45UnderpaymentQueryResponse | null;
  filters: ExplorerFilters;
  loadingAnalytics: boolean;
  onFiltersChange: (next: ExplorerFilters) => void;
  onQuickSavePreset: () => void;
}

const WORKLOAD_LABELS: Record<string, string> = {
  omop_ancestor_rollup: "OMOP Concept-Ancestor Rollup",
  rcm_bitemporal_close: "RCM Bi-Temporal Monthly Close",
  rcm_co45_underpayment: "RCM CO-45 Underpayment Isolation",
};

const CARE_SETTINGS: readonly CareSetting[] = ["INPATIENT", "OUTPATIENT", "ED"];

export function MigrationParityExplorer({
  principal,
  parity,
  omop,
  rcmClose,
  co45,
  filters,
  loadingAnalytics,
  onFiltersChange,
  onQuickSavePreset,
}: MigrationParityExplorerProps) {
  const hasZeroScope =
    principal.allowed_clinic_ids.length === 0 || principal.allowed_payer_ids.length === 0;

  const availableCloseMonths = rcmClose?.available_close_months ?? ["2026-01", "2026-02", "2026-03"];
  const effectiveCloseMonth = filters.closeMonth || rcmClose?.as_of_close_month || "";

  return (
    <div className="cockpit-section" data-testid="view-parity-explorer">
      {/* 1. 3/3 $0.00 Parity Verification Cards */}
      <section className="cockpit-section" aria-labelledby="parity-heading">
        <div className="section-heading">
          <h2 id="parity-heading" className="section-heading__title">
            DuckDB vs PySpark/Delta Numerical Parity Receipts
          </h2>
          <p className="section-heading__meta">
            {parity
              ? `${parity.workloads.filter((w) => w.passed).length}/${parity.workloads.length} workloads verified · ${parity.data_profile}`
              : "Loading verified receipts..."}
          </p>
        </div>

        <div className="bento-kpi-grid" data-testid="parity-cards">
          {(parity?.workloads ?? []).map((report) => (
            <article
              key={report.workload_id}
              className={`kpi-card ${report.passed ? "" : "kpi-card--anomaly"}`}
              data-testid={`parity-card-${report.workload_id}`}
            >
              <div className="kpi-card__header">
                <h3 className="kpi-label">
                  {WORKLOAD_LABELS[report.workload_id] ?? report.workload_id}
                </h3>
                <span
                  className={`status-badge ${
                    report.passed ? "status-badge--positive" : "status-badge--error"
                  }`}
                >
                  {report.passed ? "PASS · SHA-256 Match" : "MISMATCH"}
                </span>
              </div>

              <div className="kpi-metric">
                <span className="kpi-value mono">
                  {formatExactCurrency(report.max_monetary_abs_delta)}
                </span>
                <span className="kpi-unit">max delta</span>
              </div>

              <p className="kpi-meta mono">
                Rows: {formatInteger(report.reference_row_count)} vs{" "}
                {formatInteger(report.candidate_row_count)} (delta {report.row_count_delta}) ·{" "}
                {report.schema_precision_verified ? "DECIMAL(18,2) OK" : "Schema Check Failed"}
              </p>
            </article>
          ))}
        </div>
      </section>

      {/* 2. Bi-Temporal & Principal-Scoped Filter Bar */}
      <section className="filter-bar" data-testid="explorer-filter-bar" aria-label="Analytics filters">
        <div className="filter-field">
          <label className="filter-field__label" htmlFor="filter-close-month">
            As-Of Close Month
          </label>
          <select
            id="filter-close-month"
            className="filter-select mono"
            data-testid="filter-close-month"
            value={effectiveCloseMonth}
            onChange={(e) => onFiltersChange({ ...filters, closeMonth: e.target.value })}
          >
            {availableCloseMonths.map((month) => (
              <option key={month} value={month}>
                {month}
              </option>
            ))}
          </select>
        </div>

        <div className="filter-field">
          <label className="filter-field__label" htmlFor="filter-clinic">
            Clinic Scope ({principal.allowed_clinic_ids.length})
          </label>
          <select
            id="filter-clinic"
            className="filter-select mono"
            data-testid="filter-clinic"
            value={filters.clinicId}
            disabled={principal.allowed_clinic_ids.length === 0}
            onChange={(e) => onFiltersChange({ ...filters, clinicId: e.target.value })}
          >
            <option value="">All Scoped Clinics</option>
            {principal.allowed_clinic_ids.map((cid) => (
              <option key={cid} value={cid}>
                {cid}
              </option>
            ))}
          </select>
        </div>

        <div className="filter-field">
          <label className="filter-field__label" htmlFor="filter-payer">
            Payer Scope ({principal.allowed_payer_ids.length})
          </label>
          <select
            id="filter-payer"
            className="filter-select mono"
            data-testid="filter-payer"
            value={filters.payerId}
            disabled={principal.allowed_payer_ids.length === 0}
            onChange={(e) => onFiltersChange({ ...filters, payerId: e.target.value })}
          >
            <option value="">All Scoped Payers</option>
            {principal.allowed_payer_ids.map((pid) => (
              <option key={pid} value={pid}>
                {pid}
              </option>
            ))}
          </select>
        </div>

        <div className="filter-field">
          <label className="filter-field__label" htmlFor="filter-care-setting">
            OMOP Care Setting
          </label>
          <select
            id="filter-care-setting"
            className="filter-select"
            data-testid="filter-care-setting"
            value={filters.careSetting}
            onChange={(e) =>
              onFiltersChange({
                ...filters,
                careSetting: e.target.value as CareSetting | "",
              })
            }
          >
            <option value="">All Care Settings</option>
            {CARE_SETTINGS.map((setting) => (
              <option key={setting} value={setting}>
                {setting}
              </option>
            ))}
          </select>
        </div>

        <div className="filter-bar__actions">
          <button
            type="button"
            className="pill-btn"
            data-testid="reset-filters-btn"
            onClick={() =>
              onFiltersChange({
                closeMonth: availableCloseMonths[availableCloseMonths.length - 1] ?? "",
                clinicId: "",
                payerId: "",
                careSetting: "",
                minCellSize: 10,
              })
            }
          >
            Reset
          </button>
          <button
            type="button"
            className="pill-btn pill-btn--primary"
            data-testid="quick-save-preset-btn"
            onClick={onQuickSavePreset}
          >
            Save Preset to Lakebase
          </button>
        </div>
      </section>

      {hasZeroScope ? (
        <div className="notice-banner notice-banner--warning" data-testid="rls-empty-scope-notice">
          <div>
            <strong>Fail-Closed RLS Active:</strong> Principal{" "}
            <span className="mono">{principal.user_email}</span> has zero authorized clinics or
            payers. All RCM, CO-45, and OMOP cohorts return 0 rows by design.
          </div>
          <span className="status-badge status-badge--neutral">0 Clinics · 0 Payers</span>
        </div>
      ) : null}

      {/* 3. OBO-Scoped Financial & Privacy KPI Strip (6 cards = balanced 3x2 bento) */}
      <section className="cockpit-section" aria-labelledby="scoped-kpi-heading">
        <div className="section-heading">
          <h2 id="scoped-kpi-heading" className="section-heading__title">
            OBO-Scoped Financial &amp; Cohort Summary
          </h2>
          <p className="section-heading__meta">
            {loadingAnalytics
              ? "Refreshing UTC DuckDB slice..."
              : `As-of ${rcmClose?.as_of_close_month ?? "—"} · Exact DECIMAL(18, 2)`}
          </p>
        </div>

        <div className="bento-kpi-grid" data-testid="scoped-kpi-grid">
          <article className="kpi-card">
            <div className="kpi-card__header">
              <h3 className="kpi-label">Scoped Claim Lines</h3>
              <span className="status-badge status-badge--neutral">
                {rcmClose?.as_of_close_month ?? "—"}
              </span>
            </div>
            <div className="kpi-metric">
              <span className="kpi-value mono">
                {formatInteger(rcmClose?.total_claim_lines ?? 0)}
              </span>
              <span className="kpi-unit">lines</span>
            </div>
            <p className="kpi-meta">{formatInteger(rcmClose?.row_count ?? 0)} close cohort rows</p>
          </article>

          <article className="kpi-card">
            <div className="kpi-card__header">
              <h3 className="kpi-label">Total Billed</h3>
              <span className="status-badge status-badge--neutral">DECIMAL(18,2)</span>
            </div>
            <div className="kpi-metric">
              <span className="kpi-value mono">
                {formatExactCurrency(rcmClose?.total_billed_amount ?? "0.00")}
              </span>
            </div>
            <p className="kpi-meta">Non-retroactive bi-temporal close snapshot</p>
          </article>

          <article className="kpi-card">
            <div className="kpi-card__header">
              <h3 className="kpi-label">Total Allowed</h3>
              <span className="status-badge status-badge--neutral">Contracted</span>
            </div>
            <div className="kpi-metric">
              <span className="kpi-value mono">
                {formatExactCurrency(rcmClose?.total_allowed_amount ?? "0.00")}
              </span>
            </div>
            <p className="kpi-meta">
              Adj: {formatExactCurrency(rcmClose?.total_contractual_adj_amount ?? "0.00")}
            </p>
          </article>

          <article className="kpi-card">
            <div className="kpi-card__header">
              <h3 className="kpi-label">Total Paid</h3>
              <span className="status-badge status-badge--positive">Settled</span>
            </div>
            <div className="kpi-metric">
              <span className="kpi-value mono">
                {formatExactCurrency(rcmClose?.total_paid_amount ?? "0.00")}
              </span>
            </div>
            <p className="kpi-meta">
              OMOP Cohort Paid: {formatExactCurrency(omop?.total_paid_amount ?? "0.00")}
            </p>
          </article>

          <article className="kpi-card">
            <div className="kpi-card__header">
              <h3 className="kpi-label">CO-45 Underpayment</h3>
              <span className="status-badge status-badge--warning">
                {formatInteger(co45?.total_exceeds_tolerance_claims ?? 0)} over tol.
              </span>
            </div>
            <div className="kpi-metric">
              <span className="kpi-value mono">
                {formatExactCurrency(co45?.total_co45_underpayment_amount ?? "0.00")}
              </span>
            </div>
            <p className="kpi-meta">
              {formatInteger(co45?.total_underpaid_claims ?? 0)} active underpaid lines
            </p>
          </article>

          <article className="kpi-card">
            <div className="kpi-card__header">
              <h3 className="kpi-label">OMOP Small-Cell Privacy</h3>
              <span
                className={`status-badge ${
                  (omop?.suppressed_cohort_count ?? 0) > 0
                    ? "status-badge--warning"
                    : "status-badge--positive"
                }`}
              >
                min_cell_size={omop?.min_cell_size ?? 10}
              </span>
            </div>
            <div className="kpi-metric">
              <span className="kpi-value mono">
                {formatInteger(omop?.suppressed_cohort_count ?? 0)}
              </span>
              <span className="kpi-unit">suppressed</span>
            </div>
            <p className="kpi-meta">
              {formatInteger(omop?.total_encounter_count ?? 0)} scoped encounters
            </p>
          </article>
        </div>
      </section>

      {/* 4. OMOP Small-Cell-Safe Cohort Rollup Table */}
      <section className="table-card" aria-labelledby="omop-table-heading">
        <div className="table-card__header">
          <div>
            <h2 id="omop-table-heading" className="table-card__title">
              OMOP Concept-Ancestor Cohort Rollup (Small-Cell Suppression)
            </h2>
            <p className="table-card__subtitle">
              Vocabulary {omop?.vocabulary_version ?? "v5.0"} · Cohorts with 0 &lt; patients &lt;{" "}
              {omop?.min_cell_size ?? 10} redact distinct patient counts to NULL
            </p>
          </div>
          <span className="status-badge status-badge--neutral">
            {omop?.rows.length ?? 0} anchor cohorts
          </span>
        </div>

        <div className="table-scroll">
          <table className="data-table" data-testid="omop-rollup-table">
            <thead>
              <tr>
                <th>Concept ID</th>
                <th>Ancestor Cohort</th>
                <th className="numeric">Matched Concepts</th>
                <th className="numeric">Distinct Patients</th>
                <th className="numeric">Encounters</th>
                <th className="numeric">Active Paid Spend</th>
                <th>Privacy Gate</th>
              </tr>
            </thead>
            <tbody>
              {(omop?.rows ?? []).length === 0 ? (
                <tr>
                  <td colSpan={7} className="empty-cell">
                    No OMOP cohorts visible for the active principal scope and filter selection.
                  </td>
                </tr>
              ) : (
                (omop?.rows ?? []).map((row) => (
                  <tr key={row.ancestor_concept_id} data-testid={`omop-row-${row.ancestor_concept_id}`}>
                    <td className="mono">{row.ancestor_concept_id}</td>
                    <td>{row.ancestor_concept_name}</td>
                    <td className="numeric mono">{formatInteger(row.matched_descendant_concepts)}</td>
                    <td className="numeric">
                      {row.suppressed || row.distinct_patient_count === null ? (
                        <span
                          className="status-badge status-badge--warning"
                          data-testid="omop-suppressed-badge"
                        >
                          Suppressed (&lt; {omop?.min_cell_size ?? 10})
                        </span>
                      ) : (
                        <span className="mono">{formatInteger(row.distinct_patient_count)}</span>
                      )}
                    </td>
                    <td className="numeric mono">{formatInteger(row.encounter_count)}</td>
                    <td className="numeric mono">{formatExactCurrency(row.total_paid_amount)}</td>
                    <td>
                      <span
                        className={`status-badge ${
                          row.suppressed ? "status-badge--warning" : "status-badge--positive"
                        }`}
                      >
                        {row.suppressed ? "Redacted" : "Visible"}
                      </span>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>

      {/* 5. OBO-Scoped RCM Monthly Close Table */}
      <section className="table-card" aria-labelledby="rcm-table-heading">
        <div className="table-card__header">
          <div>
            <h2 id="rcm-table-heading" className="table-card__title">
              Bi-Temporal RCM Monthly Close Balances
            </h2>
            <p className="table-card__subtitle">
              Showing top 20 of {formatInteger(rcmClose?.row_count ?? 0)} scoped close groups as of{" "}
              {rcmClose?.as_of_close_month ?? "—"}
            </p>
          </div>
          <span className="status-badge status-badge--neutral">
            {formatInteger(rcmClose?.total_claim_lines ?? 0)} lines
          </span>
        </div>

        <div className="table-scroll">
          <table className="data-table" data-testid="rcm-close-table">
            <thead>
              <tr>
                <th>Close Month</th>
                <th>Service Month</th>
                <th>Clinic</th>
                <th>Payer</th>
                <th className="numeric">Lines</th>
                <th className="numeric">Billed</th>
                <th className="numeric">Allowed</th>
                <th className="numeric">Paid</th>
                <th className="numeric">CO-45 Underpay</th>
              </tr>
            </thead>
            <tbody>
              {(rcmClose?.rows ?? []).length === 0 ? (
                <tr>
                  <td colSpan={9} className="empty-cell">
                    No bi-temporal RCM close rows match the active principal scope.
                  </td>
                </tr>
              ) : (
                (rcmClose?.rows ?? []).slice(0, 20).map((row) => (
                  <tr
                    key={`${row.as_of_close_month}-${row.service_month}-${row.clinic_id}-${row.payer_id}`}
                  >
                    <td className="mono">{row.as_of_close_month}</td>
                    <td className="mono">{row.service_month}</td>
                    <td className="mono">{row.clinic_id}</td>
                    <td className="mono">{row.payer_id}</td>
                    <td className="numeric mono">{formatInteger(row.claim_line_count)}</td>
                    <td className="numeric mono">{formatExactCurrency(row.total_billed_amount)}</td>
                    <td className="numeric mono">{formatExactCurrency(row.total_allowed_amount)}</td>
                    <td className="numeric mono">{formatExactCurrency(row.total_paid_amount)}</td>
                    <td className="numeric mono">
                      {formatExactCurrency(row.total_co45_underpayment_amount)}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>

      {/* 6. Active CO-45 Underpayment Isolation Table */}
      <section className="table-card" aria-labelledby="co45-table-heading">
        <div className="table-card__header">
          <div>
            <h2 id="co45-table-heading" className="table-card__title">
              Active CO-45 Underpayments vs Fee-Schedule Tolerance
            </h2>
            <p className="table-card__subtitle">
              Ranked by CO-45 shortfall · {formatInteger(co45?.row_count ?? 0)} total payer-provider
              groups
            </p>
          </div>
          <span className="status-badge status-badge--warning">
            {formatExactCurrency(co45?.total_co45_underpayment_amount ?? "0.00")} exposure
          </span>
        </div>

        <div className="table-scroll">
          <table className="data-table" data-testid="co45-table">
            <thead>
              <tr>
                <th>Close Month</th>
                <th>Payer</th>
                <th>Provider</th>
                <th className="numeric">Underpaid Claims</th>
                <th className="numeric">Exceeds Tolerance</th>
                <th className="numeric">Allowed</th>
                <th className="numeric">Paid</th>
                <th className="numeric">CO-45 Shortfall</th>
              </tr>
            </thead>
            <tbody>
              {(co45?.rows ?? []).length === 0 ? (
                <tr>
                  <td colSpan={8} className="empty-cell">
                    No active CO-45 underpayment groups match the active principal scope.
                  </td>
                </tr>
              ) : (
                (co45?.rows ?? []).slice(0, 15).map((row) => (
                  <tr key={`${row.close_month}-${row.payer_provider_key}`}>
                    <td className="mono">{row.close_month}</td>
                    <td className="mono">{row.payer_id}</td>
                    <td className="mono">{row.provider_id}</td>
                    <td className="numeric mono">{formatInteger(row.underpaid_claim_count)}</td>
                    <td className="numeric mono">
                      {formatInteger(row.exceeds_tolerance_claim_count)}
                    </td>
                    <td className="numeric mono">{formatExactCurrency(row.total_allowed_amount)}</td>
                    <td className="numeric mono">{formatExactCurrency(row.total_paid_amount)}</td>
                    <td className="numeric mono">
                      {formatExactCurrency(row.total_co45_underpayment_amount)}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>

      {/* 7. Lakeflow Unity Catalog Medallion Catalog */}
      <section className="table-card" aria-labelledby="lakeflow-table-heading">
        <div className="table-card__header">
          <div>
            <h2 id="lakeflow-table-heading" className="table-card__title">
              Lakeflow Declarative Medallion Catalog (Unity Catalog Parity)
            </h2>
            <p className="table-card__subtitle">
              {parity
                ? `${parity.lakeflow_pipeline.target_catalog}.${parity.lakeflow_pipeline.target_schema} · ${parity.lakeflow_pipeline.unity_catalog_clustering_policy}`
                : "Loading pipeline specification..."}
            </p>
          </div>
          <div className="chip-list">
            {Object.entries(parity?.lakeflow_pipeline.spark_conf ?? {}).map(([k, v]) => (
              <span key={k} className="code-chip">
                {k}={v}
              </span>
            ))}
          </div>
        </div>

        <div className="table-scroll">
          <table className="data-table" data-testid="lakeflow-catalog-table">
            <thead>
              <tr>
                <th>Layer</th>
                <th>Table Name</th>
                <th>Kind</th>
                <th>Liquid Clustering Keys</th>
                <th>DQ Expectations</th>
                <th>Gold Transform / Sources</th>
              </tr>
            </thead>
            <tbody>
              {(parity?.lakeflow_pipeline.tables ?? []).map((table) => (
                <tr key={table.table_name}>
                  <td>
                    <span
                      className={`status-badge ${
                        table.layer === "GOLD"
                          ? "status-badge--warning"
                          : table.layer === "SILVER"
                            ? "status-badge--positive"
                            : "status-badge--neutral"
                      }`}
                    >
                      {table.layer}
                    </span>
                  </td>
                  <td className="mono">{table.table_name}</td>
                  <td className="mono">{table.kind}</td>
                  <td>
                    <div className="chip-list">
                      {table.cluster_by.length > 0 ? (
                        table.cluster_by.map((col) => (
                          <span key={col} className="code-chip">
                            {col}
                          </span>
                        ))
                      ) : (
                        <span className="code-chip">CLUSTER BY AUTO</span>
                      )}
                    </div>
                  </td>
                  <td>
                    {table.expectations.length === 0 ? (
                      <span className="kpi-meta">Schema-only</span>
                    ) : (
                      <div className="chip-list">
                        {table.expectations.map((exp) => (
                          <span
                            key={exp.name}
                            className="code-chip"
                            title={`${exp.on_violation}: ${exp.sql_predicate}`}
                          >
                            {exp.name} ({exp.on_violation})
                          </span>
                        ))}
                      </div>
                    )}
                  </td>
                  <td className="mono">
                    {table.transform_callable_name ??
                      (table.source_tables.length > 0 ? table.source_tables.join(", ") : "Source Drop")}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}
