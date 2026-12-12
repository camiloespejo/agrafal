import type {
  AsyncRunAccepted,
  CreateSchedulePayload,
  HealthResponse,
  RunRecord,
  ScheduleRecord,
  SseEnvelope,
  SyncRunResult,
  WatermarkRecord,
  WorkflowGraphInfo,
} from './types';

const API_KEY_STORAGE_KEY = 'agrafal-api-key';
let fallbackApiKey = '';

export class ApiError extends Error {
  status: number;
  code?: string;

  constructor(message: string, status: number, code?: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
  }
}

export function getApiKey(): string {
  try {
    return sessionStorage.getItem(API_KEY_STORAGE_KEY) ?? '';
  } catch {
    return fallbackApiKey;
  }
}

export function setApiKey(key: string): void {
  const trimmed = key.trim();
  fallbackApiKey = trimmed;
  try {
    if (trimmed.length > 0) {
      sessionStorage.setItem(API_KEY_STORAGE_KEY, trimmed);
    } else {
      sessionStorage.removeItem(API_KEY_STORAGE_KEY);
    }
  } catch {
    // Ignore storage failures in restricted browser contexts
  }
}

export function hasApiKey(): boolean {
  return getApiKey().length > 0;
}

function buildHeaders(initHeaders?: HeadersInit): Headers {
  const headers = new Headers(initHeaders);
  const key = getApiKey();
  if (key.length > 0) {
    headers.set('X-API-Key', key);
  }
  return headers;
}

function parseErrorPayload(
  parsed: unknown,
  status: number,
  text: string,
  statusText: string,
): { message: string; code?: string } {
  if (typeof parsed === 'object' && parsed !== null) {
    const obj = parsed as { error?: unknown; code?: unknown };
    const message =
      'error' in obj && obj.error !== undefined && obj.error !== null
        ? String(obj.error)
        : `HTTP ${status}: ${text || statusText}`;
    const code = 'code' in obj && typeof obj.code === 'string' ? obj.code : undefined;
    return { message, code };
  }
  return { message: `HTTP ${status}: ${text || statusText}` };
}

async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    ...init,
    headers: buildHeaders(init?.headers),
  });
  const text = await res.text();
  let parsed: unknown = null;
  if (text.length > 0) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = text;
    }
  }
  if (!res.ok) {
    const { message, code } = parseErrorPayload(parsed, res.status, text, res.statusText);
    throw new ApiError(message, res.status, code);
  }
  return parsed as T;
}

export function getHealth(): Promise<HealthResponse> {
  return requestJson<HealthResponse>('/healthz');
}

export function listWorkflows(): Promise<string[]> {
  return requestJson<string[]>('/api/workflows');
}

export function getWorkflowGraph(workflow: string): Promise<WorkflowGraphInfo> {
  return requestJson<WorkflowGraphInfo>(
    `/api/workflows/${encodeURIComponent(workflow)}/graph`,
  );
}

export async function getWorkflowMermaid(workflow: string): Promise<string> {
  const res = await fetch(
    `/api/workflows/${encodeURIComponent(workflow)}/mermaid`,
    {
      headers: buildHeaders(),
    },
  );
  const text = await res.text();
  if (!res.ok) {
    let parsed: unknown = text;
    if (text.length > 0) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = text;
      }
    }
    const { message, code } = parseErrorPayload(parsed, res.status, text, res.statusText);
    throw new ApiError(message, res.status, code);
  }
  return text;
}

export function listWatermarks(workflow: string): Promise<WatermarkRecord[]> {
  return requestJson<WatermarkRecord[]>(
    `/api/workflows/${encodeURIComponent(workflow)}/watermarks`,
  );
}

export function setWatermark(
  workflow: string,
  cursorKey: string,
  cursorValue: string,
): Promise<WatermarkRecord> {
  return requestJson<WatermarkRecord>(
    `/api/workflows/${encodeURIComponent(workflow)}/watermarks/${encodeURIComponent(cursorKey)}`,
    {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ cursor_value: cursorValue }),
    },
  );
}

export function listSchedules(): Promise<ScheduleRecord[]> {
  return requestJson<ScheduleRecord[]>('/api/schedules');
}

export function createSchedule(payload: CreateSchedulePayload): Promise<ScheduleRecord> {
  return requestJson<ScheduleRecord>('/api/schedules', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
}

export function pauseSchedule(id: string): Promise<ScheduleRecord> {
  return requestJson<ScheduleRecord>(
    `/api/schedules/${encodeURIComponent(id)}/pause`,
    {
      method: 'POST',
    },
  );
}

export function resumeSchedule(id: string): Promise<ScheduleRecord> {
  return requestJson<ScheduleRecord>(
    `/api/schedules/${encodeURIComponent(id)}/resume`,
    {
      method: 'POST',
    },
  );
}

export async function deleteSchedule(id: string): Promise<void> {
  await requestJson<unknown>(`/api/schedules/${encodeURIComponent(id)}`, {
    method: 'DELETE',
  });
}

export function listRuns(params?: {
  workflow?: string;
  status?: string;
  limit?: number;
}): Promise<RunRecord[]> {
  const qs = new URLSearchParams();
  if (params?.workflow) qs.set('workflow', params.workflow);
  if (params?.status) qs.set('status', params.status);
  if (params?.limit) qs.set('limit', String(params.limit));
  const suffix = qs.toString() ? `?${qs.toString()}` : '';
  return requestJson<RunRecord[]>(`/api/runs${suffix}`);
}

export function getRun(runId: string): Promise<RunRecord> {
  return requestJson<RunRecord>(`/api/runs/${encodeURIComponent(runId)}`);
}

export function submitRun(
  workflow: string,
  payload: Record<string, unknown>,
  idempotencyKey?: string,
): Promise<AsyncRunAccepted> {
  const headers: Record<string, string> = { 'Content-Type': 'application/json' };
  if (idempotencyKey && idempotencyKey.trim().length > 0) {
    headers['Idempotency-Key'] = idempotencyKey.trim();
  }
  return requestJson<AsyncRunAccepted>(
    `/api/workflows/${encodeURIComponent(workflow)}/runs`,
    {
      method: 'POST',
      headers,
      body: JSON.stringify(payload),
    },
  );
}

export function cancelRun(runId: string): Promise<RunRecord> {
  return requestJson<RunRecord>(`/api/runs/${encodeURIComponent(runId)}/cancel`, {
    method: 'POST',
  });
}

export function resumeRun(
  runId: string,
  overrides: Record<string, unknown>,
): Promise<AsyncRunAccepted> {
  return requestJson<AsyncRunAccepted>(
    `/api/runs/${encodeURIComponent(runId)}/resume`,
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(overrides),
    },
  );
}

export function runFromNode(
  workflow: string,
  nodeId: string,
  payload: Record<string, unknown>,
): Promise<SyncRunResult> {
  return requestJson<SyncRunResult>(
    `/api/workflows/${encodeURIComponent(workflow)}/nodes/${encodeURIComponent(nodeId)}/run`,
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    },
  );
}

export function subscribeRunEvents(
  runId: string,
  onEvent: (envelope: SseEnvelope) => void,
  onDone?: () => void,
): () => void {
  const key = getApiKey();
  const baseUrl = `/api/runs/${encodeURIComponent(runId)}/stream`;
  const url =
    key.length > 0 ? `${baseUrl}?api_key=${encodeURIComponent(key)}` : baseUrl;
  const es = new EventSource(url);

  const handler = (msg: MessageEvent) => {
    try {
      const envelope = JSON.parse(msg.data) as SseEnvelope;
      onEvent(envelope);
      if (envelope.event.type === 'workflow_completed') {
        es.close();
        onDone?.();
      }
    } catch {
      // Ignore malformed comment frames
    }
  };

  es.addEventListener('execution', handler);
  es.onerror = () => {
    es.close();
    onDone?.();
  };

  return () => {
    es.removeEventListener('execution', handler);
    es.close();
  };
}

export function defaultPayloadForWorkflow(_workflow: string): Record<string, unknown> {
  return {};
}
