export type ThemeMode = 'light' | 'dark';
export type LayoutDirection = 'LR' | 'TD';

export interface HealthResponse {
  status: string;
  workflows_loaded: number;
  active_runs: number;
}

export type FailureStrategy = 'FailFast' | 'ContinueOnError';
export type JoinPolicy = 'NoneFailed' | 'AllParents' | 'AnyParent';

export interface NodeInfo {
  index: number;
  id: string;
  name: string;
  description: string;
  in_degree: number;
  failure_strategy: FailureStrategy;
  join_policy: JoinPolicy;
  max_retries?: number;
  timeout_ms?: number;
}

export interface EdgeInfo {
  from: string;
  to: string;
  conditional: boolean;
}

export interface WorkflowGraphInfo {
  name: string;
  workflow_id: string;
  default_input?: Record<string, unknown>;
  default_schedule?: string;
  nodes: NodeInfo[];
  edges: EdgeInfo[];
}

export type NodeStatus =
  | { Succeeded: { attempts: number; duration_ms: number } }
  | { Failed: { error: string; attempts: number; duration_ms: number } }
  | { Skipped: { reason: string } }
  | { Cancelled: { attempts: number; duration_ms: number } };

export type RunStatus =
  | 'Pending'
  | 'Running'
  | 'Succeeded'
  | 'Failed'
  | 'Cancelled'
  | 'TimedOut';

export interface RunRecord {
  run_id: string;
  workflow_name: string;
  workflow_id: string;
  status: RunStatus;
  idempotency_key: string | null;
  input_context: Record<string, unknown>;
  context_snapshot: Record<string, unknown>;
  node_results: Record<string, NodeStatus>;
  total_duration_ms: number;
  error_message: string | null;
  created_at_ms: number;
  updated_at_ms: number;
  finished_at_ms: number | null;
}

export interface AsyncRunAccepted {
  run_id: string;
  workflow_name: string;
  workflow_id: string;
  status: RunStatus;
  idempotent_replay: boolean;
  poll_url: string;
  stream_url: string;
  cancel_url: string;
  resume_url: string;
}

export interface SyncRunResult {
  workflow_id: string;
  success: boolean;
  total_duration_ms: number;
  executed: number[];
  report: {
    total_duration_ms: number;
    node_results: Record<string, NodeStatus>;
  };
  output: Record<string, unknown>;
}

export type LogLevel = 'info' | 'warn' | 'error';

export type ExecutionEvent =
  | { type: 'workflow_started'; workflow_id: string; total_nodes: number }
  | { type: 'node_started'; workflow_id: string; node_id: string; attempt: number }
  | {
      type: 'node_log';
      workflow_id: string;
      node_id: string;
      level: LogLevel;
      message: string;
    }
  | {
      type: 'node_retry_scheduled';
      workflow_id: string;
      node_id: string;
      attempt: number;
      backoff_ms: number;
      error: string;
    }
  | { type: 'node_completed'; workflow_id: string; node_id: string; status: NodeStatus }
  | {
      type: 'workflow_completed';
      workflow_id: string;
      outcome: 'Succeeded' | 'Failed' | 'Cancelled' | 'TimedOut';
      total_nodes: number;
      duration_ms: number;
      succeeded_nodes: number;
      failed_nodes: number;
      skipped_nodes: number;
      cancelled_nodes: number;
    };

export interface SseEnvelope {
  run_id: string;
  event: ExecutionEvent;
}

export interface TimestampedEvent {
  id: number;
  receivedAtMs: number;
  event: ExecutionEvent;
}

export type VisualNodeStateKind =
  | 'idle'
  | 'running'
  | 'retrying'
  | 'succeeded'
  | 'failed'
  | 'skipped'
  | 'cancelled';

export interface VisualNodeState {
  kind: VisualNodeStateKind;
  attempts?: number;
  duration_ms?: number;
  error?: string;
  skip_reason?: string;
  backoff_ms?: number;
}

export function nodeStatusToVisual(status: NodeStatus | undefined): VisualNodeState {
  if (!status) {
    return { kind: 'idle' };
  }
  if ('Succeeded' in status) {
    return {
      kind: 'succeeded',
      attempts: status.Succeeded.attempts,
      duration_ms: status.Succeeded.duration_ms,
    };
  }
  if ('Failed' in status) {
    return {
      kind: 'failed',
      attempts: status.Failed.attempts,
      duration_ms: status.Failed.duration_ms,
      error: status.Failed.error,
    };
  }
  if ('Skipped' in status) {
    return {
      kind: 'skipped',
      skip_reason: status.Skipped.reason,
    };
  }
  return {
    kind: 'cancelled',
    attempts: status.Cancelled.attempts,
    duration_ms: status.Cancelled.duration_ms,
  };
}

export interface WatermarkRecord {
  workflow_name: string;
  cursor_key: string;
  cursor_value: string;
  updated_at_ms: number;
}

export interface ScheduleRecord {
  id: string;
  workflow_name: string;
  cron: string;
  input: Record<string, unknown>;
  paused: boolean;
  last_triggered_at_ms: number | null;
  last_run_id: string | null;
  trigger_count: number;
}

export interface CreateSchedulePayload {
  workflow_name: string;
  cron: string;
  input?: Record<string, unknown>;
  paused?: boolean;
}

export interface ArtifactRef {
  uri: string;
  key: string;
  content_type: string;
  size_bytes: number;
  checksum_fnv64: string;
}

export type InspectorTab = 'node' | 'context' | 'events' | 'timeline';
export type OpsDrawerTab = 'schedules' | 'watermarks';
