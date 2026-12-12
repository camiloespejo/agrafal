import type {
  AsyncRunAccepted,
  HealthResponse,
  RunRecord,
  SseEnvelope,
  SyncRunResult,
  WorkflowGraphInfo,
} from './types';

async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, init);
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
    const msg =
      typeof parsed === 'object' && parsed !== null && 'error' in parsed
        ? String((parsed as { error: unknown }).error)
        : `HTTP ${res.status}: ${text || res.statusText}`;
    throw new Error(msg);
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
  const es = new EventSource(`/api/runs/${encodeURIComponent(runId)}/stream`);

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
