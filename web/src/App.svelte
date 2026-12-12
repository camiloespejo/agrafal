<script lang="ts">
  import { onMount } from 'svelte';
  import {
    cancelRun,
    defaultPayloadForWorkflow,
    getHealth,
    getRun,
    getWorkflowGraph,
    listRuns,
    listWorkflows,
    resumeRun,
    runFromNode,
    submitRun,
    subscribeRunEvents,
  } from './lib/api';
  import DagCanvas from './lib/components/DagCanvas.svelte';
  import InspectorPanel from './lib/components/InspectorPanel.svelte';
  import RunModal from './lib/components/RunModal.svelte';
  import {
    nodeStatusToVisual,
    type ExecutionEvent,
    type HealthResponse,
    type LayoutDirection,
    type RunRecord,
    type ThemeMode,
    type TimestampedEvent,
    type VisualNodeState,
    type WorkflowGraphInfo,
  } from './lib/types';

  let theme = $state<ThemeMode>('light');
  let direction = $state<LayoutDirection>('LR');

  let health = $state<HealthResponse | null>(null);
  let healthOnline = $state(false);

  let workflows = $state<string[]>([]);
  let selectedWorkflow = $state<string | null>(null);
  let graph = $state<WorkflowGraphInfo | null>(null);
  let selectedNodeId = $state<string | null>(null);

  let runs = $state<RunRecord[]>([]);
  let activeRun = $state<RunRecord | null>(null);
  let liveNodeStates = $state<Record<string, VisualNodeState>>({});
  let liveContext = $state<Record<string, unknown>>({});
  let events = $state<TimestampedEvent[]>([]);
  let eventSeq = 0;

  let modalMode = $state<'trigger' | 'resume' | null>(null);
  let modalBusy = $state(false);
  let isRunningSubgraph = $state(false);
  let bannerMessage = $state<string | null>(null);

  let unsubscribeSse: (() => void) | null = null;

  const selectedNode = $derived(
    graph?.nodes.find((n) => n.id === selectedNodeId) ?? null,
  );

  const selectedNodeState = $derived<VisualNodeState>(
    selectedNodeId ? (liveNodeStates[selectedNodeId] ?? { kind: 'idle' }) : { kind: 'idle' },
  );

  const isActiveRunTerminal = $derived(
    activeRun
      ? ['Succeeded', 'Failed', 'Cancelled', 'TimedOut'].includes(activeRun.status)
      : true,
  );

  const canResumeActiveRun = $derived(
    activeRun !== null &&
      ['Failed', 'Cancelled', 'TimedOut'].includes(activeRun.status),
  );

  function applyTheme(next: ThemeMode) {
    theme = next;
    document.documentElement.setAttribute('data-theme', next);
    try {
      localStorage.setItem('agrafal-theme', next);
    } catch {
      // ignore storage failure
    }
  }

  function toggleTheme() {
    applyTheme(theme === 'light' ? 'dark' : 'light');
  }

  function notify(msg: string) {
    bannerMessage = msg;
    setTimeout(() => {
      if (bannerMessage === msg) bannerMessage = null;
    }, 3600);
  }

  function stopSse() {
    if (unsubscribeSse) {
      unsubscribeSse();
      unsubscribeSse = null;
    }
  }

  function hydrateStatesFromRun(record: RunRecord) {
    const next: Record<string, VisualNodeState> = {};
    for (const [nodeId, st] of Object.entries(record.node_results)) {
      next[nodeId] = nodeStatusToVisual(st);
    }
    liveNodeStates = next;
    liveContext = record.context_snapshot ?? {};
  }

  function applyExecutionEvent(event: ExecutionEvent) {
    eventSeq += 1;
    events = [{ id: eventSeq, receivedAtMs: Date.now(), event }, ...events].slice(0, 120);

    switch (event.type) {
      case 'node_started':
        liveNodeStates = {
          ...liveNodeStates,
          [event.node_id]: { kind: 'running', attempts: event.attempt },
        };
        break;
      case 'node_retry_scheduled':
        liveNodeStates = {
          ...liveNodeStates,
          [event.node_id]: {
            kind: 'retrying',
            attempts: event.attempt,
            backoff_ms: event.backoff_ms,
            error: event.error,
          },
        };
        break;
      case 'node_completed':
        liveNodeStates = {
          ...liveNodeStates,
          [event.node_id]: nodeStatusToVisual(event.status),
        };
        break;
      case 'workflow_completed':
        if (activeRun) {
          void refreshSingleRun(activeRun.run_id);
        }
        void refreshRuns();
        void refreshHealth();
        break;
      case 'workflow_started':
      case 'node_log':
        break;
    }
  }

  async function refreshHealth() {
    try {
      health = await getHealth();
      healthOnline = true;
    } catch {
      healthOnline = false;
    }
  }

  async function refreshRuns() {
    if (!selectedWorkflow) return;
    try {
      runs = await listRuns({ workflow: selectedWorkflow, limit: 25 });
    } catch {
      // server may be offline
    }
  }

  async function refreshSingleRun(runId: string) {
    try {
      const updated = await getRun(runId);
      if (activeRun?.run_id === runId) {
        activeRun = updated;
        hydrateStatesFromRun(updated);
      }
      runs = runs.map((r) => (r.run_id === runId ? updated : r));
    } catch {
      // ignore transient poll error
    }
  }

  async function selectWorkflow(name: string) {
    stopSse();
    selectedWorkflow = name;
    activeRun = null;
    liveNodeStates = {};
    liveContext = {};
    events = [];

    try {
      const loaded = await getWorkflowGraph(name);
      graph = loaded;
      selectedNodeId = loaded.nodes[0]?.id ?? null;
      await refreshRuns();
    } catch (err) {
      notify(err instanceof Error ? err.message : 'Failed to load workflow graph');
    }
  }

  async function selectRun(record: RunRecord) {
    stopSse();
    activeRun = record;
    events = [];
    hydrateStatesFromRun(record);

    const terminal = ['Succeeded', 'Failed', 'Cancelled', 'TimedOut'].includes(record.status);
    if (!terminal) {
      unsubscribeSse = subscribeRunEvents(
        record.run_id,
        (env) => applyExecutionEvent(env.event),
        () => {
          void refreshSingleRun(record.run_id);
          void refreshRuns();
        },
      );
    }
    await refreshSingleRun(record.run_id);
  }

  async function handleModalSubmit(
    payload: Record<string, unknown>,
    idempotencyKey?: string,
  ) {
    if (!selectedWorkflow) return;
    modalBusy = true;

    try {
      if (modalMode === 'trigger') {
        const accepted = await submitRun(selectedWorkflow, payload, idempotencyKey);
        modalMode = null;
        stopSse();
        events = [];
        liveNodeStates = {};
        liveContext = payload;

        const record = await getRun(accepted.run_id);
        activeRun = record;
        hydrateStatesFromRun(record);
        await refreshRuns();
        await refreshHealth();

        unsubscribeSse = subscribeRunEvents(
          accepted.run_id,
          (env) => applyExecutionEvent(env.event),
          () => {
            void refreshSingleRun(accepted.run_id);
            void refreshRuns();
            void refreshHealth();
          },
        );
        notify(
          accepted.idempotent_replay
            ? `Replayed idempotent run ${accepted.run_id}`
            : `Started run ${accepted.run_id}`,
        );
      } else if (modalMode === 'resume' && activeRun) {
        const targetId = activeRun.run_id;
        await resumeRun(targetId, payload);
        modalMode = null;
        stopSse();
        events = [];

        unsubscribeSse = subscribeRunEvents(
          targetId,
          (env) => applyExecutionEvent(env.event),
          () => {
            void refreshSingleRun(targetId);
            void refreshRuns();
            void refreshHealth();
          },
        );
        await refreshSingleRun(targetId);
        await refreshRuns();
        notify(`Resumed run ${targetId}`);
      }
    } catch (err) {
      notify(err instanceof Error ? err.message : 'Operation failed');
    } finally {
      modalBusy = false;
    }
  }

  async function handleCancelRun() {
    if (!activeRun) return;
    try {
      await cancelRun(activeRun.run_id);
      await refreshSingleRun(activeRun.run_id);
      await refreshRuns();
      notify(`Cancellation requested for ${activeRun.run_id}`);
    } catch (err) {
      notify(err instanceof Error ? err.message : 'Failed to cancel run');
    }
  }

  async function handleRunFromNode(nodeId: string) {
    if (!selectedWorkflow) return;
    isRunningSubgraph = true;
    try {
      const baseContext =
        Object.keys(liveContext).length > 0
          ? liveContext
          : (graph?.default_input ?? defaultPayloadForWorkflow(selectedWorkflow));
      const res = await runFromNode(selectedWorkflow, nodeId, baseContext);
      const next: Record<string, VisualNodeState> = {};
      for (const [id, st] of Object.entries(res.report.node_results)) {
        next[id] = nodeStatusToVisual(st);
      }
      liveNodeStates = next;
      liveContext = res.output;
      notify(`Subgraph from '${nodeId}' completed in ${res.total_duration_ms}ms`);
    } catch (err) {
      notify(err instanceof Error ? err.message : 'Subgraph execution failed');
    } finally {
      isRunningSubgraph = false;
    }
  }

  function formatRelativeTime(ms: number): string {
    const diffSec = Math.max(0, Math.floor((Date.now() - ms) / 1000));
    if (diffSec < 60) return `${diffSec}s ago`;
    if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
    return `${Math.floor(diffSec / 3600)}h ago`;
  }

  function modalInitialJson(): string {
    if (modalMode === 'resume') {
      return JSON.stringify({}, null, 2);
    }
    const preset =
      graph?.default_input && Object.keys(graph.default_input).length > 0
        ? graph.default_input
        : defaultPayloadForWorkflow(selectedWorkflow ?? '');
    return JSON.stringify(preset, null, 2);
  }

  onMount(() => {
    const saved = localStorage.getItem('agrafal-theme') as ThemeMode | null;
    if (saved === 'light' || saved === 'dark') {
      applyTheme(saved);
    } else if (window.matchMedia('(prefers-color-scheme: dark)').matches) {
      applyTheme('dark');
    } else {
      applyTheme('light');
    }

    void (async () => {
      await refreshHealth();
      try {
        workflows = await listWorkflows();
        if (workflows.length > 0) {
          await selectWorkflow(workflows[0]);
        }
      } catch {
        notify('Unable to reach agrafal-server on 127.0.0.1:8081');
      }
    })();

    const interval = window.setInterval(() => {
      void refreshHealth();
      void refreshRuns();
    }, 5000);

    return () => {
      window.clearInterval(interval);
      stopSse();
    };
  });
</script>

<div class="app-shell">
  <header class="topbar">
    <div class="brand">
      <svg class="brand-mark" viewBox="0 0 20 20" width="18" height="18" aria-hidden="true">
        <circle cx="4" cy="10" r="2.2" fill="currentColor" />
        <circle cx="15.5" cy="4.5" r="2.2" fill="currentColor" />
        <circle cx="15.5" cy="15.5" r="2.2" fill="currentColor" />
        <path
          d="M6.2 9.1 13.3 5.4M6.2 10.9 13.3 14.6"
          stroke="currentColor"
          stroke-width="1.5"
          stroke-linecap="round"
        />
      </svg>
      <span class="brand-name">agrafal</span>
      <span class="brand-tag mono">control plane</span>
    </div>

    <div class="topbar-right">
      {#if bannerMessage}
        <div class="toast mono">{bannerMessage}</div>
      {/if}

      <div class="health-pill" title="Server /healthz status">
        <span class="health-dot" class:online={healthOnline}></span>
        <span class="mono">
          {#if healthOnline && health}
            healthy · {health.workflows_loaded} wf · {health.active_runs} active
          {:else}
            server offline
          {/if}
        </span>
      </div>

      <button
        type="button"
        class="theme-btn mono"
        onclick={toggleTheme}
        title="Switch color theme"
      >
        {theme === 'light' ? 'Dark' : 'Light'}
      </button>
    </div>
  </header>

  <div class="workspace">
    <aside class="sidebar">
      <div class="sidebar-section">
        <div class="sidebar-heading">Workflows</div>
        {#if workflows.length === 0}
          <div class="sidebar-empty">No workflows loaded</div>
        {:else}
          <ul class="nav-list">
            {#each workflows as wf (wf)}
              <li>
                <button
                  type="button"
                  class="nav-item"
                  class:active={selectedWorkflow === wf}
                  onclick={() => selectWorkflow(wf)}
                >
                  <span class="nav-dot"></span>
                  <span class="nav-label mono">{wf}</span>
                </button>
              </li>
            {/each}
          </ul>
        {/if}
      </div>

      <div class="sidebar-section runs-section">
        <div class="sidebar-heading-row">
          <span class="sidebar-heading">Recent Runs</span>
          <button
            type="button"
            class="icon-link mono"
            onclick={() => void refreshRuns()}
            title="Refresh runs"
          >
            ↻
          </button>
        </div>

        {#if runs.length === 0}
          <div class="sidebar-empty">No runs recorded yet</div>
        {:else}
          <ul class="run-list">
            {#each runs as run (run.run_id)}
              <li>
                <button
                  type="button"
                  class="run-item"
                  class:active={activeRun?.run_id === run.run_id}
                  onclick={() => selectRun(run)}
                >
                  <div class="run-row-top">
                    <span class="run-status-pill mono status-{run.status.toLowerCase()}">
                      {run.status}
                    </span>
                    <span class="run-time mono">{formatRelativeTime(run.created_at_ms)}</span>
                  </div>
                  <div class="run-id mono">{run.run_id}</div>
                  <div class="run-row-bottom mono">
                    <span>{Object.keys(run.node_results).length} nodes</span>
                    <span>{run.total_duration_ms}ms</span>
                  </div>
                </button>
              </li>
            {/each}
          </ul>
        {/if}
      </div>
    </aside>

    <main class="main-stage">
      <div class="stage-toolbar">
        <div class="toolbar-left">
          <h1 class="workflow-title">{selectedWorkflow ?? '—'}</h1>
          {#if graph}
            <span class="id-chip mono">{graph.workflow_id}</span>
            <span class="stat-chip mono">
              {graph.nodes.length} tasks · {graph.edges.length} edges
            </span>
            {#if graph.default_schedule}
              <span class="stat-chip mono" title="Default UTC cron schedule">
                cron: {graph.default_schedule}
              </span>
            {/if}
          {/if}
          {#if activeRun}
            <span class="run-chip mono">
              run: {activeRun.run_id.slice(0, 16)}… · {activeRun.status}
            </span>
          {/if}
        </div>

        <div class="toolbar-actions">
          {#if activeRun && !isActiveRunTerminal}
            <button type="button" class="action-secondary" onclick={handleCancelRun}>
              Cancel Run
            </button>
          {/if}
          {#if canResumeActiveRun}
            <button
              type="button"
              class="action-secondary"
              onclick={() => (modalMode = 'resume')}
            >
              Resume Checkpoint
            </button>
          {/if}
          <button
            type="button"
            class="action-primary"
            disabled={!selectedWorkflow}
            onclick={() => (modalMode = 'trigger')}
          >
            Trigger Run
          </button>
        </div>
      </div>

      <DagCanvas
        {graph}
        nodeStates={liveNodeStates}
        {selectedNodeId}
        {direction}
        onSelectNode={(id) => (selectedNodeId = id)}
        onDirectionChange={(dir) => (direction = dir)}
      />
    </main>

    <InspectorPanel
      {selectedNode}
      {selectedNodeState}
      {activeRun}
      contextData={liveContext}
      {events}
      {isRunningSubgraph}
      onRunFromNode={handleRunFromNode}
    />
  </div>
</div>

{#if modalMode && selectedWorkflow}
  <RunModal
    mode={modalMode}
    workflowName={selectedWorkflow}
    initialJson={modalInitialJson()}
    busy={modalBusy}
    onClose={() => (modalMode = null)}
    onSubmit={handleModalSubmit}
  />
{/if}

<style>
  .app-shell {
    height: 100%;
    display: flex;
    flex-direction: column;
    background: var(--bg);
  }

  .topbar {
    height: 50px;
    flex-shrink: 0;
    padding: 0 16px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    background: var(--surface);
    border-bottom: 1px solid var(--border);
  }

  .brand {
    display: flex;
    align-items: center;
    gap: 8px;
    color: var(--text-primary);
  }

  .brand-mark {
    color: var(--accent);
  }

  .brand-name {
    font-weight: 600;
    font-size: 14px;
    letter-spacing: -0.02em;
  }

  .brand-tag {
    font-size: 10.5px;
    color: var(--text-muted);
    padding: 1px 6px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--bg);
  }

  .topbar-right {
    display: flex;
    align-items: center;
    gap: 10px;
  }

  .toast {
    font-size: 11px;
    padding: 4px 10px;
    border-radius: 5px;
    border: 1px solid var(--accent);
    background: var(--surface-subtle);
    color: var(--text-primary);
    max-width: 340px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .health-pill {
    display: flex;
    align-items: center;
    gap: 7px;
    padding: 4px 10px;
    border-radius: 999px;
    border: 1px solid var(--border);
    background: var(--bg);
    font-size: 11px;
    color: var(--text-muted);
  }

  .health-dot {
    width: 7px;
    height: 7px;
    border-radius: 999px;
    border: 1.5px solid var(--text-muted);
    background: transparent;
  }

  .health-dot.online {
    border-color: var(--accent);
    background: var(--accent);
  }

  .theme-btn {
    padding: 5px 10px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-primary);
    font-size: 11px;
  }

  .theme-btn:hover {
    border-color: var(--accent);
  }

  .workspace {
    flex: 1;
    min-height: 0;
    display: flex;
  }

  .sidebar {
    width: 256px;
    flex-shrink: 0;
    height: 100%;
    display: flex;
    flex-direction: column;
    background: var(--surface);
    border-right: 1px solid var(--border);
  }

  .sidebar-section {
    padding: 14px 12px;
    border-bottom: 1px solid var(--border);
  }

  .runs-section {
    flex: 1;
    min-height: 0;
    display: flex;
    flex-direction: column;
    border-bottom: none;
  }

  .sidebar-heading-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 8px;
  }

  .sidebar-heading {
    font-size: 10.5px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: var(--text-muted);
    margin-bottom: 8px;
  }

  .sidebar-heading-row .sidebar-heading {
    margin-bottom: 0;
  }

  .icon-link {
    border: none;
    background: transparent;
    color: var(--text-muted);
    font-size: 13px;
    padding: 2px 5px;
    border-radius: 4px;
  }

  .icon-link:hover {
    color: var(--text-primary);
    background: var(--surface-subtle);
  }

  .sidebar-empty {
    font-size: 12px;
    color: var(--text-muted);
    padding: 6px 4px;
  }

  .nav-list,
  .run-list {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 4px;
  }

  .run-list {
    flex: 1;
    overflow-y: auto;
    padding-right: 2px;
  }

  .nav-item {
    width: 100%;
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 7px 9px;
    border-radius: 5px;
    border: 1px solid transparent;
    background: transparent;
    text-align: left;
    color: var(--text-muted);
    font-size: 12px;
    transition: background-color 120ms ease, color 120ms ease;
  }

  .nav-item:hover {
    background: var(--surface-subtle);
    color: var(--text-primary);
  }

  .nav-item.active {
    background: var(--surface-subtle);
    border-color: var(--border);
    color: var(--text-primary);
    font-weight: 500;
  }

  .nav-dot {
    width: 6px;
    height: 6px;
    border-radius: 999px;
    background: var(--border);
  }

  .nav-item.active .nav-dot {
    background: var(--accent);
  }

  .nav-label {
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .run-item {
    width: 100%;
    padding: 8px 9px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    text-align: left;
    display: flex;
    flex-direction: column;
    gap: 4px;
    transition: border-color 120ms ease;
  }

  .run-item:hover,
  .run-item.active {
    border-color: var(--accent);
  }

  .run-row-top,
  .run-row-bottom {
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 10px;
    color: var(--text-muted);
  }

  .run-status-pill {
    font-size: 10px;
    padding: 1px 6px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--surface);
    color: var(--text-primary);
  }

  .run-status-pill.status-failed {
    background: var(--accent);
    border-color: var(--accent);
    color: var(--accent-fg);
  }

  .run-id {
    font-size: 10.5px;
    color: var(--text-primary);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .main-stage {
    flex: 1;
    min-width: 0;
    display: flex;
    flex-direction: column;
  }

  .stage-toolbar {
    height: 50px;
    flex-shrink: 0;
    padding: 0 16px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    background: var(--surface);
    border-bottom: 1px solid var(--border);
  }

  .toolbar-left {
    display: flex;
    align-items: center;
    gap: 8px;
    min-width: 0;
  }

  .workflow-title {
    margin: 0;
    font-size: 14px;
    font-weight: 600;
    white-space: nowrap;
  }

  .id-chip,
  .stat-chip,
  .run-chip {
    font-size: 11px;
    padding: 2px 7px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-muted);
    white-space: nowrap;
  }

  .run-chip {
    border-color: var(--accent);
    color: var(--text-primary);
  }

  .toolbar-actions {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-shrink: 0;
  }

  .action-primary,
  .action-secondary {
    padding: 6px 13px;
    border-radius: 5px;
    font-size: 12px;
    font-weight: 500;
    transition: opacity 120ms ease, border-color 120ms ease;
  }

  .action-primary {
    border: 1px solid var(--accent);
    background: var(--accent);
    color: var(--accent-fg);
  }

  .action-primary:hover:not(:disabled) {
    opacity: 0.9;
  }

  .action-secondary {
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-primary);
  }

  .action-secondary:hover {
    border-color: var(--accent);
  }

  .action-primary:disabled {
    opacity: 0.5;
    cursor: not-allowed;
  }
</style>
