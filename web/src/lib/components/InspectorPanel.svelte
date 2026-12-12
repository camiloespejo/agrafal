<script lang="ts">
  import type {
    NodeInfo,
    RunRecord,
    TimestampedEvent,
    VisualNodeState,
  } from '../types';

  interface Props {
    selectedNode: NodeInfo | null;
    selectedNodeState: VisualNodeState;
    activeRun: RunRecord | null;
    contextData: Record<string, unknown>;
    events: TimestampedEvent[];
    isRunningSubgraph: boolean;
    onRunFromNode: (nodeId: string) => void;
  }

  let {
    selectedNode,
    selectedNodeState,
    activeRun,
    contextData,
    events,
    isRunningSubgraph,
    onRunFromNode,
  }: Props = $props();

  let activeTab = $state<'node' | 'context' | 'events'>('node');
  let copied = $state(false);

  const formattedContext = $derived(JSON.stringify(contextData, null, 2));

  async function copyContext() {
    try {
      await navigator.clipboard.writeText(formattedContext);
      copied = true;
      setTimeout(() => {
        copied = false;
      }, 1400);
    } catch {
      // Clipboard unavailable in insecure contexts
    }
  }

  function formatTime(ms: number): string {
    return new Date(ms).toLocaleTimeString([], {
      hour12: false,
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
    });
  }

  function describeEvent(item: TimestampedEvent): { label: string; detail: string } {
    const e = item.event;
    switch (e.type) {
      case 'workflow_started':
        return { label: 'workflow_started', detail: `${e.total_nodes} nodes` };
      case 'node_started':
        return { label: 'node_started', detail: `${e.node_id} (attempt ${e.attempt})` };
      case 'node_log':
        return { label: `log:${e.level}`, detail: `[${e.node_id}] ${e.message}` };
      case 'node_retry_scheduled':
        return {
          label: 'retry_scheduled',
          detail: `${e.node_id} in ${e.backoff_ms}ms — ${e.error}`,
        };
      case 'node_completed': {
        const st = e.status;
        if ('Succeeded' in st) {
          return {
            label: 'node_succeeded',
            detail: `${e.node_id} (${st.Succeeded.duration_ms}ms)`,
          };
        }
        if ('Failed' in st) {
          return { label: 'node_failed', detail: `${e.node_id} — ${st.Failed.error}` };
        }
        if ('Skipped' in st) {
          return { label: 'node_skipped', detail: `${e.node_id} — ${st.Skipped.reason}` };
        }
        return { label: 'node_cancelled', detail: e.node_id };
      }
      case 'workflow_completed':
        return {
          label: `workflow_${e.outcome.toLowerCase()}`,
          detail: `${e.succeeded_nodes}/${e.total_nodes} ok · ${e.duration_ms}ms`,
        };
    }
  }
</script>

<aside class="inspector">
  <div class="tabs" role="tablist">
    <button
      type="button"
      role="tab"
      aria-selected={activeTab === 'node'}
      class="tab"
      class:active={activeTab === 'node'}
      onclick={() => (activeTab = 'node')}
    >
      Task
    </button>
    <button
      type="button"
      role="tab"
      aria-selected={activeTab === 'context'}
      class="tab"
      class:active={activeTab === 'context'}
      onclick={() => (activeTab = 'context')}
    >
      Context
    </button>
    <button
      type="button"
      role="tab"
      aria-selected={activeTab === 'events'}
      class="tab"
      class:active={activeTab === 'events'}
      onclick={() => (activeTab = 'events')}
    >
      Events
      {#if events.length > 0}
        <span class="tab-count mono">{events.length}</span>
      {/if}
    </button>
  </div>

  <div class="panel-body">
    {#if activeTab === 'node'}
      {#if !selectedNode}
        <div class="empty-note">Click any task node on the canvas to inspect its configuration and status.</div>
      {:else}
        <div class="section">
          <div class="node-header">
            <h3>{selectedNode.name}</h3>
            <span class="pill mono">{selectedNodeState.kind}</span>
          </div>
          <div class="node-id-line mono">{selectedNode.id}</div>
          <p class="desc">{selectedNode.description || 'No description provided.'}</p>
        </div>

        <div class="section">
          <div class="section-title">Execution State</div>
          <dl class="kv-grid">
            <dt>Status</dt>
            <dd class="mono">{selectedNodeState.kind}</dd>
            <dt>Attempts</dt>
            <dd class="mono">{selectedNodeState.attempts ?? '—'}</dd>
            <dt>Duration</dt>
            <dd class="mono">
              {selectedNodeState.duration_ms !== undefined
                ? `${selectedNodeState.duration_ms} ms`
                : '—'}
            </dd>
          </dl>

          {#if selectedNodeState.error}
            <div class="callout">
              <div class="callout-label mono">ERROR</div>
              <div class="callout-body mono">{selectedNodeState.error}</div>
            </div>
          {/if}

          {#if selectedNodeState.skip_reason}
            <div class="callout">
              <div class="callout-label mono">SKIP REASON</div>
              <div class="callout-body mono">{selectedNodeState.skip_reason}</div>
            </div>
          {/if}
        </div>

        <div class="section">
          <div class="section-title">Node Policy</div>
          <dl class="kv-grid">
            <dt>Index</dt>
            <dd class="mono">#{selectedNode.index}</dd>
            <dt>In-degree</dt>
            <dd class="mono">{selectedNode.in_degree}</dd>
            <dt>Failure strategy</dt>
            <dd class="mono">{selectedNode.failure_strategy}</dd>
            <dt>Join policy</dt>
            <dd class="mono">{selectedNode.join_policy}</dd>
            <dt>Max retries</dt>
            <dd class="mono">{selectedNode.max_retries ?? 0}</dd>
            <dt>Node timeout</dt>
            <dd class="mono">
              {selectedNode.timeout_ms !== undefined ? `${selectedNode.timeout_ms} ms` : 'default'}
            </dd>
          </dl>
        </div>

        <div class="section">
          <button
            type="button"
            class="secondary-btn"
            disabled={isRunningSubgraph}
            onclick={() => onRunFromNode(selectedNode.id)}
          >
            {isRunningSubgraph ? 'Running subgraph…' : 'Run subgraph from this node'}
          </button>
        </div>
      {/if}
    {:else if activeTab === 'context'}
      <div class="context-header">
        <span class="section-title">
          {activeRun ? `Run ${activeRun.run_id.slice(0, 14)}…` : 'Latest Snapshot'}
        </span>
        <button type="button" class="mini-btn mono" onclick={copyContext}>
          {copied ? 'Copied' : 'Copy JSON'}
        </button>
      </div>
      <pre class="json-viewer mono">{formattedContext}</pre>
    {:else}
      {#if events.length === 0}
        <div class="empty-note">
          No live events yet. Trigger a run to stream execution transitions over SSE.
        </div>
      {:else}
        <ul class="event-list">
          {#each events as item (item.id)}
            {@const info = describeEvent(item)}
            <li class="event-row">
              <div class="event-head">
                <span class="event-type mono">{info.label}</span>
                <span class="event-time mono">{formatTime(item.receivedAtMs)}</span>
              </div>
              <div class="event-detail mono">{info.detail}</div>
            </li>
          {/each}
        </ul>
      {/if}
    {/if}
  </div>
</aside>

<style>
  .inspector {
    width: 320px;
    flex-shrink: 0;
    height: 100%;
    display: flex;
    flex-direction: column;
    background: var(--surface);
    border-left: 1px solid var(--border);
  }

  .tabs {
    display: flex;
    border-bottom: 1px solid var(--border);
    padding: 0 12px;
    gap: 16px;
  }

  .tab {
    position: relative;
    border: none;
    background: transparent;
    padding: 11px 2px;
    font-size: 12px;
    font-weight: 500;
    color: var(--text-muted);
    display: flex;
    align-items: center;
    gap: 6px;
  }

  .tab:hover {
    color: var(--text-primary);
  }

  .tab.active {
    color: var(--text-primary);
  }

  .tab.active::after {
    content: '';
    position: absolute;
    left: 0;
    right: 0;
    bottom: -1px;
    height: 2px;
    background: var(--accent);
  }

  .tab-count {
    font-size: 10px;
    padding: 0 5px;
    border-radius: 999px;
    background: var(--surface-subtle);
    border: 1px solid var(--border);
    color: var(--text-muted);
  }

  .panel-body {
    flex: 1;
    overflow-y: auto;
    padding: 16px;
    display: flex;
    flex-direction: column;
    gap: 16px;
  }

  .empty-note {
    color: var(--text-muted);
    font-size: 12px;
    padding: 12px 0;
  }

  .section {
    display: flex;
    flex-direction: column;
    gap: 8px;
    padding-bottom: 14px;
    border-bottom: 1px solid var(--border);
  }

  .section:last-child {
    border-bottom: none;
    padding-bottom: 0;
  }

  .section-title {
    font-size: 11px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    color: var(--text-muted);
  }

  .node-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .node-header h3 {
    margin: 0;
    font-size: 14px;
    font-weight: 600;
  }

  .pill {
    font-size: 10.5px;
    padding: 2px 7px;
    border-radius: 999px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-primary);
  }

  .node-id-line {
    font-size: 11px;
    color: var(--text-muted);
  }

  .desc {
    margin: 2px 0 0;
    color: var(--text-muted);
    font-size: 12px;
  }

  .kv-grid {
    margin: 0;
    display: grid;
    grid-template-columns: 1fr auto;
    row-gap: 6px;
    column-gap: 12px;
    font-size: 12px;
  }

  .kv-grid dt {
    color: var(--text-muted);
  }

  .kv-grid dd {
    margin: 0;
    color: var(--text-primary);
    text-align: right;
  }

  .callout {
    margin-top: 6px;
    padding: 9px 10px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
  }

  .callout-label {
    font-size: 9.5px;
    font-weight: 600;
    letter-spacing: 0.08em;
    color: var(--text-muted);
    margin-bottom: 4px;
  }

  .callout-body {
    font-size: 11px;
    color: var(--text-primary);
    word-break: break-word;
  }

  .secondary-btn {
    width: 100%;
    padding: 8px 12px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-primary);
    font-size: 12px;
    font-weight: 500;
    transition: border-color 120ms ease;
  }

  .secondary-btn:hover:not(:disabled) {
    border-color: var(--accent);
  }

  .secondary-btn:disabled {
    opacity: 0.5;
    cursor: not-allowed;
  }

  .context-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
  }

  .mini-btn {
    padding: 3px 8px;
    font-size: 10.5px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-primary);
  }

  .mini-btn:hover {
    border-color: var(--accent);
  }

  .json-viewer {
    margin: 0;
    padding: 12px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    font-size: 11px;
    line-height: 1.5;
    overflow: auto;
    white-space: pre-wrap;
    word-break: break-word;
  }

  .event-list {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .event-row {
    padding: 8px 10px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    display: flex;
    flex-direction: column;
    gap: 3px;
  }

  .event-head {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 8px;
  }

  .event-type {
    font-size: 11px;
    font-weight: 600;
    color: var(--text-primary);
  }

  .event-time {
    font-size: 10px;
    color: var(--text-muted);
  }

  .event-detail {
    font-size: 10.5px;
    color: var(--text-muted);
    word-break: break-word;
  }
</style>
