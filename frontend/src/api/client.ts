import type {
  AuditRecordType,
  BenchmarkScenarioId,
  BenchmarkSummaryResponse,
  CareSetting,
  Co45UnderpaymentQueryResponse,
  DeleteLakebaseRecordResponse,
  HealthResponse,
  LakebaseAuditRecord,
  LakebaseRecordListResponse,
  OmopCohortQueryResponse,
  ParityOverviewResponse,
  PrincipalResponse,
  RcmCloseQueryResponse,
  ScenarioExplainPlansResponse,
} from "../types/api";

export class ApiClientError extends Error {
  public readonly status: number;
  public readonly errorCode: string;
  public readonly correlationId: string | null;

  constructor(
    message: string,
    status: number,
    errorCode: string,
    correlationId: string | null,
  ) {
    super(message);
    this.name = "ApiClientError";
    this.status = status;
    this.errorCode = errorCode;
    this.correlationId = correlationId;
  }
}

interface RequestOptions {
  method?: "GET" | "POST" | "DELETE";
  persona?: string | null;
  body?: unknown;
}

async function apiFetch<T>(path: string, options: RequestOptions = {}): Promise<T> {
  const headers: Record<string, string> = {
    Accept: "application/json",
  };
  if (options.persona) {
    headers["X-Local-Dev-Persona"] = options.persona;
  }
  if (options.body !== undefined) {
    headers["Content-Type"] = "application/json";
  }

  const response = await fetch(path, {
    method: options.method ?? "GET",
    headers,
    body: options.body !== undefined ? JSON.stringify(options.body) : undefined,
  });

  const correlationId = response.headers.get("X-Correlation-ID");
  if (!response.ok) {
    let detail = `Request failed with HTTP ${response.status}`;
    let errorCode = `HTTP_${response.status}`;
    try {
      const payload = (await response.json()) as {
        detail?: unknown;
        error_code?: unknown;
      };
      if (typeof payload.detail === "string" && payload.detail.trim()) {
        detail = payload.detail;
      }
      if (typeof payload.error_code === "string" && payload.error_code.trim()) {
        errorCode = payload.error_code;
      }
    } catch {
      // Keep fallback status detail when response body is non-JSON.
    }
    throw new ApiClientError(detail, response.status, errorCode, correlationId);
  }

  return (await response.json()) as T;
}

function buildQuery(params: Record<string, string | number | undefined>): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== "") {
      search.set(key, String(value));
    }
  }
  const encoded = search.toString();
  return encoded ? `?${encoded}` : "";
}

export function fetchHealth(): Promise<HealthResponse> {
  return apiFetch<HealthResponse>("/api/health");
}

export function fetchPrincipal(persona: string | null): Promise<PrincipalResponse> {
  return apiFetch<PrincipalResponse>("/api/principal", { persona });
}

export function fetchParityOverview(persona: string | null): Promise<ParityOverviewResponse> {
  return apiFetch<ParityOverviewResponse>("/api/parity", { persona });
}

export function fetchOmopAnalytics(
  persona: string | null,
  params: {
    careSetting?: CareSetting | "";
    clinicId?: string;
    payerId?: string;
    minCellSize?: number;
  },
): Promise<OmopCohortQueryResponse> {
  const qs = buildQuery({
    care_setting: params.careSetting || undefined,
    clinic_id: params.clinicId || undefined,
    payer_id: params.payerId || undefined,
    min_cell_size: params.minCellSize ?? 10,
  });
  return apiFetch<OmopCohortQueryResponse>(`/api/analytics/omop${qs}`, { persona });
}

export function fetchRcmCloseAnalytics(
  persona: string | null,
  params: {
    closeMonth?: string;
    clinicId?: string;
    payerId?: string;
  },
): Promise<RcmCloseQueryResponse> {
  const qs = buildQuery({
    close_month: params.closeMonth || undefined,
    clinic_id: params.clinicId || undefined,
    payer_id: params.payerId || undefined,
  });
  return apiFetch<RcmCloseQueryResponse>(`/api/analytics/rcm-close${qs}`, { persona });
}

export function fetchCo45Analytics(
  persona: string | null,
  params: {
    closeMonth?: string;
    clinicId?: string;
    payerId?: string;
    limit?: number;
  },
): Promise<Co45UnderpaymentQueryResponse> {
  const qs = buildQuery({
    close_month: params.closeMonth || undefined,
    clinic_id: params.clinicId || undefined,
    payer_id: params.payerId || undefined,
    limit: params.limit ?? 25,
  });
  return apiFetch<Co45UnderpaymentQueryResponse>(`/api/analytics/co45${qs}`, { persona });
}

export function fetchBenchmarks(persona: string | null): Promise<BenchmarkSummaryResponse> {
  return apiFetch<BenchmarkSummaryResponse>("/api/benchmarks", { persona });
}

export function fetchScenarioPlans(
  persona: string | null,
  scenarioId: BenchmarkScenarioId,
): Promise<ScenarioExplainPlansResponse> {
  return apiFetch<ScenarioExplainPlansResponse>(
    `/api/benchmarks/${encodeURIComponent(scenarioId)}/plans`,
    { persona },
  );
}

export function fetchLakebaseRecords(
  persona: string | null,
  recordType?: AuditRecordType | "",
  limit = 50,
): Promise<LakebaseRecordListResponse> {
  const qs = buildQuery({
    record_type: recordType || undefined,
    limit,
  });
  return apiFetch<LakebaseRecordListResponse>(`/api/lakebase/records${qs}`, { persona });
}

export function createLakebaseRecord(
  persona: string | null,
  payload: {
    record_type: AuditRecordType;
    payload_json: Record<string, unknown>;
    schema_version?: string;
  },
): Promise<LakebaseAuditRecord> {
  return apiFetch<LakebaseAuditRecord>("/api/lakebase/records", {
    method: "POST",
    persona,
    body: payload,
  });
}

export function deleteLakebaseRecord(
  persona: string | null,
  recordId: string,
): Promise<DeleteLakebaseRecordResponse> {
  return apiFetch<DeleteLakebaseRecordResponse>(
    `/api/lakebase/records/${encodeURIComponent(recordId)}`,
    {
      method: "DELETE",
      persona,
    },
  );
}
