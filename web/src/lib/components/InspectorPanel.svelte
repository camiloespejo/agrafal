<script lang="ts">
  import type {
    ArtifactRef,
    ExecutionEvent,
    InspectorTab,
    LogLevel,
    NodeInfo,
    RunRecord,
    TimestampedEvent,
    VisualNodeState,
    WorkflowGraphInfo,
  } from '../types';

  interface Props {
    graph: WorkflowGraphInfo | null;
    selectedNode: NodeInfo | null;
    selectedNodeState: VisualNodeState;
    nodeStates: Record<string, VisualNodeState>;
    activeRun: RunRecord | null;
    contextData: Record<string, unknown>;
    events: TimestampedEvent[];
    activeTab?: InspectorTab;
    onTabChange?: (tab: InspectorTab) => void;
    onSelectNode: (id: string) => void;
    isRunningSubgraph: boolean;
    onRunFromNode: (nodeId: string) => void;
    width?: number;
  }

  let {
    graph,
    selectedNode,
    selectedNodeState,
    nodeStates,
    activeRun,
    contextData,
    events,
    activeTab: controlledTab,
    onTabChange,
    onSelectNode,
    isRunningSubgraph,
    onRunFromNode,
    width,
  }: Props = $props();

  type ContextView = 'snapshot' | 'input' | 'diff';
  type EventFilter = 'all' | 'logs' | 'errors' | 'lifecycle';
  type TimelineSort = 'dag' | 'slowest';

  interface FoundArtifact {
    path: string;
    artifact: ArtifactRef;
  }

  interface ContextDiffEntry {
    key: string;
    kind: 'added' | 'changed' | 'removed';
    before?: string;
    after?: string;
  }

  interface NodeLogEntry {
    id: number;
    receivedAtMs: number;
    level: LogLevel;
    message: string;
  }

  interface TimelineRow {
    node: NodeInfo;
    state: VisualNodeState;
    durationMs: number | undefined;
    barPct: number;
    sharePct: number | null;
  }

  let internalTab = $state<InspectorTab>('node');
  const currentTab = $derived<InspectorTab>(controlledTab ?? internalTab);

  let contextView = $state<ContextView>('snapshot');
  let copied = $state(false);
  let copiedArtifactUri = $state<string | null>(null);

  let thisTaskOnly = $state(false);
  let eventFilter = $state<EventFilter>('all');
  let eventSearch = $state('');

  let timelineSort = $state<TimelineSort>('dag');

  function setTab(tab: InspectorTab) {
    internalTab = tab;
    onTabChange?.(tab);
  }

  function isArtifactRef(value: unknown): value is ArtifactRef {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) {
      return false;
    }
    const v = value as Record<string, unknown>;
    return (
      typeof v.uri === 'string' &&
      typeof v.key === 'string' &&
      typeof v.size_bytes === 'number' &&
      typeof v.checksum_fnv64 === 'string'
    );
  }

  function extractArtifacts(root: Record<string, unknown>): FoundArtifact[] {
    const found: FoundArtifact[] = [];
    const seen = new WeakSet<object>();

    function walk(value: unknown, path: string) {
      if (typeof value !== 'object' || value === null) return;
      if (seen.has(value)) return;
      seen.add(value);

      if (isArtifactRef(value)) {
        found.push({ path, artifact: value });
        return;
      }

      if (Array.isArray(value)) {
        for (let i = 0; i < value.length; i += 1) {
          walk(value[i], path ? `${path}[${i}]` : `[${i}]`);
        }
        return;
      }

      for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
        walk(v, path ? `${path}.${k}` : k);
      }
    }

    walk(root, '');
    return found;
  }

  function formatBytes(bytes: number): string {
    if (!Number.isFinite(bytes) || bytes < 0) return '0 B';
    if (bytes < 1024) return `${Math.round(bytes)} B`;
    if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
    return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
  }

  function formatDuration(ms: number): string {
    if (ms < 1000) return `${ms} ms`;
    return `${(ms / 1000).toFixed(2)} s`;
  }

  function formatDiffValue(value: unknown): string {
    if (value === undefined) return 'undefined';
    try {
      return JSON.stringify(value, null, 2);
    } catch {
      return String(value);
    }
  }

  const inputContext = $derived<Record<string, unknown>>(activeRun?.input_context ?? {});
  const formattedContext = $derived(JSON.stringify(contextData, null, 2));
  const formattedInput = $derived(JSON.stringify(inputContext, null, 2));
  const artifacts = $derived(extractArtifacts(contextData));

  const contextDiff = $derived.by<ContextDiffEntry[]>(() => {
    const keys = new Set<string>([...Object.keys(inputContext), ...Object.keys(contextData)]);
    const sortedKeys = Array.from(keys).sort((a, b) => a.localeCompare(b));
    const entries: ContextDiffEntry[] = [];

    for (const key of sortedKeys) {
      const hasBefore = Object.prototype.hasOwnProperty.call(inputContext, key);
      const hasAfter = Object.prototype.hasOwnProperty.call(contextData, key);

      if (!hasBefore && hasAfter) {
        entries.push({
          key,
          kind: 'added',
          after: formatDiffValue(contextData[key]),
        });
      } else if (hasBefore && !hasAfter) {
        entries.push({
          key,
          kind: 'removed',
          before: formatDiffValue(inputContext[key]),
        });
      } else if (hasBefore && hasAfter) {
        const beforeStr = JSON.stringify(inputContext[key]);
        const afterStr = JSON.stringify(contextData[key]);
        if (beforeStr !== afterStr) {
          entries.push({
            key,
            kind: 'changed',
            before: formatDiffValue(inputContext[key]),
            after: formatDiffValue(contextData[key]),
          });
        }
      }
    }

    return entries;
  });

  const selectedNodeLogs = $derived.by<NodeLogEntry[]>(() => {
    if (!selectedNode) return [];
    const targetId = selectedNode.id;
    const logs: NodeLogEntry[] = [];
    for (const item of events) {
      if (item.event.type === 'node_log' && item.event.node_id === targetId) {
        logs.push({
          id: item.id,
          receivedAtMs: item.receivedAtMs,
          level: item.event.level,
          message: item.event.message,
        });
      }
    }
    return logs;
  });

  function getEventNodeId(e: ExecutionEvent): string | null {
    if (
      e.type === 'node_started' ||
      e.type === 'node_log' ||
      e.type === 'node_retry_scheduled' ||
      e.type === 'node_completed'
    ) {
      return e.node_id;
    }
    return null;
  }

  function matchesEventType(e: ExecutionEvent, filter: EventFilter): boolean {
    if (filter === 'all') return true;
    if (filter === 'logs') return e.type === 'node_log';
    if (filter === 'errors') {
      if (e.type === 'node_retry_scheduled') return true;
      if (e.type === 'node_completed' && 'Failed' in e.status) return true;
      if (e.type === 'node_log' && e.level === 'error') return true;
      if (e.type === 'workflow_completed' && e.outcome !== 'Succeeded') return true;
      return false;
    }
    // lifecycle
    return (
      e.type === 'workflow_started' ||
      e.type === 'workflow_completed' ||
      e.type === 'node_started' ||
      e.type === 'node_completed'
    );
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

  const filteredEvents = $derived.by(() => {
    const query = eventSearch.trim().toLowerCase();
    const targetNodeId = thisTaskOnly && selectedNode ? selectedNode.id : null;

    return events.filter((item) => {
      if (targetNodeId !== null && getEventNodeId(item.event) !== targetNodeId) {
        return false;
      }
      if (!matchesEventType(item.event, eventFilter)) {
        return false;
      }
      if (query.length > 0) {
        const info = describeEvent(item);
        const haystack = `${info.label} ${info.detail}`.toLowerCase();
        if (!haystack.includes(query)) return false;
      }
      return true;
    });
  });

  const timelineData = $derived.by(() => {
    const nodes = graph?.nodes ?? [];
    let totalNodeDurationMs = 0;
    let maxDurationMs = 0;
    let measuredCount = 0;

    const entries = nodes.map((node) => {
      const state: VisualNodeState = nodeStates[node.id] ?? { kind: 'idle' };
      const dur = state.duration_ms;
      if (dur !== undefined) {
        totalNodeDurationMs += dur;
        if (dur > maxDurationMs) maxDurationMs = dur;
        measuredCount += 1;
      }
      return { node, state, durationMs: dur };
    });

    const ordered =
      timelineSort === 'slowest'
        ? [...entries].sort((a, b) => {
            const da = a.durationMs ?? -1;
            const db = b.durationMs ?? -1;
            if (db !== da) return db - da;
            return a.node.index - b.node.index;
          })
        : entries;

    const rows: TimelineRow[] = ordered.map(({ node, state, durationMs }) => {
      let barPct = 0;
      if (durationMs !== undefined) {
        barPct = maxDurationMs > 0 ? Math.max(4, (durationMs / maxDurationMs) * 100) : 100;
      }
      const sharePct =
        durationMs !== undefined && totalNodeDurationMs > 0
          ? Math.round((durationMs / totalNodeDurationMs) * 100)
          : durationMs !== undefined
            ? 0
            : null;
      return { node, state, durationMs, barPct, sharePct };
    });

    return {
      rows,
      totalNodeDurationMs,
      maxDurationMs,
      measuredCount,
      totalNodes: nodes.length,
    };
  });

  async function copyContextJson() {
    const payload =
      contextView === 'input'
        ? formattedInput
        : contextView === 'diff'
          ? JSON.stringify(contextDiff, null, 2)
          : formattedContext;
    try {
      await navigator.clipboard.writeText(payload);
      copied = true;
      setTimeout(() => {
        copied = false;
      }, 1400);
    } catch {
      // Clipboard unavailable in insecure contexts
    }
  }

  async function copyArtifactUri(uri: string) {
    try {
      await navigator.clipboard.writeText(uri);
      copiedArtifactUri = uri;
      setTimeout(() => {
        if (copiedArtifactUri === uri) {
          copiedArtifactUri = null;
        }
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
</script>

<aside class="inspector" style:width="{width ?? 320}px">
  <div class="tabs" role="tablist">
    <button
      type="button"
      role="tab"
      aria-selected={currentTab === 'node'}
      class="tab"
      class:active={currentTab === 'node'}
      onclick={() => setTab('node')}
    >
      Task
    </button>
    <button
      type="button"
      role="tab"
      aria-selected={currentTab === 'context'}
      class="tab"
      class:active={currentTab === 'context'}
      onclick={() => setTab('context')}
    >
      Context
    </button>
    <button
      type="button"
      role="tab"
      aria-selected={currentTab === 'events'}
      class="tab"
      class:active={currentTab === 'events'}
      onclick={() => setTab('events')}
    >
      Events
      {#if events.length > 0}
        <span class="tab-count mono">{events.length}</span>
      {/if}
    </button>
    <button
      type="button"
      role="tab"
      aria-selected={currentTab === 'timeline'}
      class="tab"
      class:active={currentTab === 'timeline'}
      onclick={() => setTab('timeline')}
    >
      Timeline
    </button>
  </div>

  <div class="panel-body">
    {#if currentTab === 'node'}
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
          <div class="section-head">
            <span class="section-title">Task Logs</span>
            {#if selectedNodeLogs.length > 0}
              <span class="tab-count mono">{selectedNodeLogs.length}</span>
            {/if}
          </div>

          {#if selectedNodeLogs.length === 0}
            <div class="subtle-empty">No logs recorded for this task.</div>
          {:else}
            <ul class="task-log-list">
              {#each selectedNodeLogs as log (log.id)}
                <li class="task-log-row">
                  <div class="task-log-head">
                    <span
                      class="level-badge mono"
                      class:level-warn={log.level === 'warn'}
                      class:level-error={log.level === 'error'}
                    >
                      {log.level}
                    </span>
                    <span class="event-time mono">{formatTime(log.receivedAtMs)}</span>
                  </div>
                  <div class="task-log-msg mono">{log.message}</div>
                </li>
              {/each}
            </ul>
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
    {:else if currentTab === 'context'}
      <div class="context-header">
        <span class="section-title">
          {activeRun ? `Run ${activeRun.run_id.slice(0, 14)}…` : 'Latest Snapshot'}
        </span>
        <button type="button" class="mini-btn mono" onclick={copyContextJson}>
          {copied ? 'Copied' : 'Copy JSON'}
        </button>
      </div>

      <div class="segmented" role="group" aria-label="Context view">
        <button
          type="button"
          class="seg-btn"
          class:active={contextView === 'snapshot'}
          aria-pressed={contextView === 'snapshot'}
          onclick={() => (contextView = 'snapshot')}
        >
          Snapshot
        </button>
        <button
          type="button"
          class="seg-btn"
          class:active={contextView === 'input'}
          aria-pressed={contextView === 'input'}
          onclick={() => (contextView = 'input')}
        >
          Input
        </button>
        <button
          type="button"
          class="seg-btn"
          class:active={contextView === 'diff'}
          aria-pressed={contextView === 'diff'}
          onclick={() => (contextView = 'diff')}
        >
          Diff
          {#if contextDiff.length > 0}
            <span class="seg-count mono">{contextDiff.length}</span>
          {/if}
        </button>
      </div>

      {#if contextView === 'snapshot'}
        {#if artifacts.length > 0}
          <div class="artifacts-block">
            <div class="section-head">
              <span class="section-title">Artifacts</span>
              <span class="tab-count mono">{artifacts.length}</span>
            </div>
            <div class="artifact-list">
              {#each artifacts as item (`${item.path}:${item.artifact.uri}`)}
                <div class="artifact-card">
                  <div class="artifact-top">
                    <span class="artifact-key mono" title={item.path || item.artifact.key}>
                      {item.artifact.key}
                    </span>
                    <span class="artifact-size mono">{formatBytes(item.artifact.size_bytes)}</span>
                  </div>
                  <div class="artifact-meta mono">
                    <span>{item.artifact.content_type || 'application/octet-stream'}</span>
                    {#if item.path && item.path !== item.artifact.key}
                      <span class="artifact-path">· {item.path}</span>
                    {/if}
                  </div>
                  <div class="artifact-uri-row">
                    <span class="artifact-uri mono" title={item.artifact.uri}>
                      {item.artifact.uri}
                    </span>
                    <button
                      type="button"
                      class="mini-btn mono"
                      onclick={() => copyArtifactUri(item.artifact.uri)}
                    >
                      {copiedArtifactUri === item.artifact.uri ? 'Copied' : 'Copy URI'}
                    </button>
                  </div>
                </div>
              {/each}
            </div>
          </div>
        {/if}

        <pre class="json-viewer mono">{formattedContext}</pre>
      {:else if contextView === 'input'}
        {#if !activeRun}
          <div class="subtle-empty">No active run selected — showing empty input context.</div>
        {/if}
        <pre class="json-viewer mono">{formattedInput}</pre>
      {:else if contextDiff.length === 0}
        <div class="empty-note">No top-level context changes compared to run input.</div>
      {:else}
        <div class="diff-list">
          {#each contextDiff as entry (entry.key)}
            <div class="diff-card">
              <div class="diff-head">
                <span class="diff-key mono">{entry.key}</span>
                <span
                  class="diff-tag mono"
                  class:diff-added={entry.kind === 'added'}
                  class:diff-removed={entry.kind === 'removed'}
                >
                  {entry.kind}
                </span>
              </div>
              {#if entry.before !== undefined}
                <pre class="diff-val diff-before mono">- {entry.before}</pre>
              {/if}
              {#if entry.after !== undefined}
                <pre class="diff-val diff-after mono">+ {entry.after}</pre>
              {/if}
            </div>
          {/each}
        </div>
      {/if}
    {:else if currentTab === 'events'}
      <div class="events-controls">
        <div class="filter-row">
          <div class="pill-group" role="group" aria-label="Event type filter">
            <button
              type="button"
              class="filter-pill"
              class:active={eventFilter === 'all'}
              aria-pressed={eventFilter === 'all'}
              onclick={() => (eventFilter = 'all')}
            >
              All
            </button>
            <button
              type="button"
              class="filter-pill"
              class:active={eventFilter === 'logs'}
              aria-pressed={eventFilter === 'logs'}
              onclick={() => (eventFilter = 'logs')}
            >
              Logs
            </button>
            <button
              type="button"
              class="filter-pill"
              class:active={eventFilter === 'errors'}
              aria-pressed={eventFilter === 'errors'}
              onclick={() => (eventFilter = 'errors')}
            >
              Errors
            </button>
            <button
              type="button"
              class="filter-pill"
              class:active={eventFilter === 'lifecycle'}
              aria-pressed={eventFilter === 'lifecycle'}
              onclick={() => (eventFilter = 'lifecycle')}
            >
              Lifecycle
            </button>
          </div>
        </div>

        <div class="filter-row filter-row-split">
          <button
            type="button"
            class="task-toggle"
            class:active={thisTaskOnly && !!selectedNode}
            disabled={!selectedNode}
            aria-pressed={thisTaskOnly && !!selectedNode}
            onclick={() => (thisTaskOnly = !thisTaskOnly)}
            title={selectedNode
              ? `Filter to ${selectedNode.id}`
              : 'Select a node on the canvas to filter by task'}
          >
            <span class="check-box" aria-hidden="true">
              {thisTaskOnly && selectedNode ? '✓' : ''}
            </span>
            <span>This task</span>
          </button>

          <div class="search-wrap">
            <input
              type="text"
              class="search-input mono"
              placeholder="Filter text…"
              aria-label="Filter events"
              bind:value={eventSearch}
            />
            {#if eventSearch}
              <button
                type="button"
                class="search-clear"
                aria-label="Clear search"
                onclick={() => (eventSearch = '')}
              >
                ×
              </button>
            {/if}
          </div>
        </div>
      </div>

      {#if events.length === 0}
        <div class="empty-note">
          No live events yet. Trigger a run to stream execution transitions over SSE.
        </div>
      {:else if filteredEvents.length === 0}
        <div class="empty-note">No events match the active filters.</div>
      {:else}
        <ul class="event-list">
          {#each filteredEvents as item (item.id)}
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
    {:else}
      <div class="timeline-header">
        <div class="timeline-summary">
          <span class="section-title">Duration Breakdown</span>
          <div class="timeline-metrics mono">
            <span>
              Total: {timelineData.measuredCount > 0
                ? formatDuration(timelineData.totalNodeDurationMs)
                : '—'}
            </span>
            {#if activeRun && activeRun.total_duration_ms > 0}
              <span class="metric-sep">·</span>
              <span>Wall: {formatDuration(activeRun.total_duration_ms)}</span>
            {/if}
          </div>
        </div>

        <div class="segmented" role="group" aria-label="Timeline sort order">
          <button
            type="button"
            class="seg-btn"
            class:active={timelineSort === 'dag'}
            aria-pressed={timelineSort === 'dag'}
            onclick={() => (timelineSort = 'dag')}
          >
            DAG order
          </button>
          <button
            type="button"
            class="seg-btn"
            class:active={timelineSort === 'slowest'}
            aria-pressed={timelineSort === 'slowest'}
            onclick={() => (timelineSort = 'slowest')}
          >
            Slowest
          </button>
        </div>
      </div>

      {#if timelineData.rows.length === 0}
        <div class="empty-note">Select a workflow to view task execution timings.</div>
      {:else}
        <div class="timeline-list">
          {#each timelineData.rows as row (row.node.id)}
            {@const isSelected = selectedNode?.id === row.node.id}
            <button
              type="button"
              class="timeline-row"
              class:selected={isSelected}
              onclick={() => onSelectNode(row.node.id)}
            >
              <div class="timeline-row-top">
                <div class="timeline-node-meta">
                  <span class="timeline-name">{row.node.name}</span>
                  <span class="timeline-id mono">{row.node.id}</span>
                </div>
                <span class="pill mono">{row.state.kind}</span>
              </div>

              <div class="timeline-bar-track">
                {#if row.durationMs !== undefined}
                  <div
                    class="timeline-bar-fill"
                    class:bar-failed={row.state.kind === 'failed'}
                    class:bar-muted={row.state.kind === 'cancelled' || row.state.kind === 'skipped'}
                    style:width="{row.barPct}%"
                  ></div>
                {/if}
              </div>

              <div class="timeline-row-foot mono">
                <span>
                  {#if row.durationMs !== undefined}
                    {row.durationMs} ms{#if row.sharePct !== null} · {row.sharePct}%{/if}
                  {:else}
                    —
                  {/if}
                </span>
                {#if (row.state.attempts ?? 0) > 1}
                  <span>{row.state.attempts} attempts</span>
                {/if}
              </div>
            </button>
          {/each}
        </div>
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
    padding: 0 10px;
    gap: 12px;
    overflow-x: auto;
  }

  .tab {
    position: relative;
    border: none;
    background: transparent;
    padding: 11px 2px;
    font-size: 11.5px;
    font-weight: 500;
    color: var(--text-muted);
    display: flex;
    align-items: center;
    gap: 5px;
    white-space: nowrap;
    flex-shrink: 0;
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
    padding: 14px;
    display: flex;
    flex-direction: column;
    gap: 14px;
  }

  .empty-note {
    color: var(--text-muted);
    font-size: 12px;
    padding: 12px 0;
  }

  .subtle-empty {
    color: var(--text-muted);
    font-size: 11.5px;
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

  .section-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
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
    font-size: 10px;
    padding: 2px 7px;
    border-radius: 999px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-primary);
    flex-shrink: 0;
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

  .task-log-list {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 6px;
    max-height: 220px;
    overflow-y: auto;
  }

  .task-log-row {
    padding: 7px 9px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    display: flex;
    flex-direction: column;
    gap: 4px;
  }

  .task-log-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 6px;
  }

  .level-badge {
    font-size: 9.5px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    padding: 1px 5px;
    border-radius: 3px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-muted);
  }

  .level-badge.level-warn {
    border-style: dashed;
    border-color: var(--text-primary);
    color: var(--text-primary);
  }

  .level-badge.level-error {
    border-color: var(--accent);
    background: var(--accent);
    color: var(--accent-fg);
  }

  .task-log-msg {
    font-size: 10.5px;
    color: var(--text-primary);
    word-break: break-word;
    white-space: pre-wrap;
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
    gap: 8px;
  }

  .segmented {
    display: grid;
    grid-auto-flow: column;
    grid-auto-columns: 1fr;
    padding: 2px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    gap: 2px;
  }

  .seg-btn {
    border: none;
    background: transparent;
    color: var(--text-muted);
    font-size: 11px;
    font-weight: 500;
    padding: 5px 6px;
    border-radius: 4px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 4px;
  }

  .seg-btn:hover {
    color: var(--text-primary);
  }

  .seg-btn.active {
    background: var(--surface);
    color: var(--text-primary);
    box-shadow: var(--shadow-sm);
  }

  .seg-count {
    font-size: 9.5px;
    padding: 0 4px;
    border-radius: 999px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-muted);
  }

  .artifacts-block {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .artifact-list {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .artifact-card {
    padding: 9px 10px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    display: flex;
    flex-direction: column;
    gap: 5px;
  }

  .artifact-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .artifact-key {
    font-size: 11px;
    font-weight: 600;
    color: var(--text-primary);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .artifact-size {
    font-size: 10px;
    color: var(--text-muted);
    flex-shrink: 0;
  }

  .artifact-meta {
    font-size: 10px;
    color: var(--text-muted);
    display: flex;
    align-items: center;
    gap: 4px;
    flex-wrap: wrap;
  }

  .artifact-path {
    opacity: 0.85;
  }

  .artifact-uri-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 6px;
    padding-top: 4px;
    border-top: 1px solid var(--border);
  }

  .artifact-uri {
    font-size: 10px;
    color: var(--text-primary);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    min-width: 0;
    flex: 1;
  }

  .mini-btn {
    padding: 3px 8px;
    font-size: 10.5px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-primary);
    flex-shrink: 0;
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

  .diff-list {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .diff-card {
    padding: 9px 10px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    display: flex;
    flex-direction: column;
    gap: 6px;
  }

  .diff-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .diff-key {
    font-size: 11px;
    font-weight: 600;
    color: var(--text-primary);
    word-break: break-all;
  }

  .diff-tag {
    font-size: 9.5px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    padding: 1px 6px;
    border-radius: 999px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-primary);
    flex-shrink: 0;
  }

  .diff-tag.diff-added {
    border-color: var(--accent);
    background: var(--accent);
    color: var(--accent-fg);
  }

  .diff-tag.diff-removed {
    border-style: dashed;
    color: var(--text-muted);
  }

  .diff-val {
    margin: 0;
    padding: 6px 8px;
    border-radius: 4px;
    font-size: 10.5px;
    line-height: 1.45;
    white-space: pre-wrap;
    word-break: break-word;
    max-height: 140px;
    overflow-y: auto;
  }

  .diff-before {
    background: var(--surface-subtle);
    color: var(--text-muted);
    border: 1px dashed var(--border);
  }

  .diff-after {
    background: var(--surface);
    color: var(--text-primary);
    border: 1px solid var(--border);
  }

  .events-controls {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .filter-row {
    display: flex;
    align-items: center;
    gap: 6px;
  }

  .filter-row-split {
    justify-content: space-between;
  }

  .pill-group {
    display: flex;
    flex-wrap: wrap;
    gap: 4px;
    width: 100%;
  }

  .filter-pill {
    padding: 3px 8px;
    font-size: 11px;
    font-weight: 500;
    border-radius: 999px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-muted);
  }

  .filter-pill:hover {
    color: var(--text-primary);
    border-color: var(--text-muted);
  }

  .filter-pill.active {
    border-color: var(--accent);
    background: var(--accent);
    color: var(--accent-fg);
  }

  .task-toggle {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    padding: 4px 8px;
    font-size: 11px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-primary);
    white-space: nowrap;
    flex-shrink: 0;
  }

  .task-toggle.active {
    border-color: var(--accent);
    background: color-mix(in srgb, var(--accent) 12%, var(--surface));
  }

  .task-toggle:disabled {
    opacity: 0.45;
    cursor: not-allowed;
  }

  .check-box {
    width: 12px;
    height: 12px;
    border-radius: 2px;
    border: 1px solid var(--border);
    display: inline-grid;
    place-items: center;
    font-size: 9px;
    line-height: 1;
    background: var(--surface);
  }

  .task-toggle.active .check-box {
    border-color: var(--accent);
    background: var(--accent);
    color: var(--accent-fg);
  }

  .search-wrap {
    position: relative;
    flex: 1;
    min-width: 0;
  }

  .search-input {
    width: 100%;
    padding: 4px 22px 4px 8px;
    font-size: 11px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-primary);
  }

  .search-clear {
    position: absolute;
    right: 4px;
    top: 50%;
    transform: translateY(-50%);
    border: none;
    background: transparent;
    color: var(--text-muted);
    font-size: 13px;
    line-height: 1;
    padding: 0 3px;
  }

  .search-clear:hover {
    color: var(--text-primary);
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

  .timeline-header {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }

  .timeline-summary {
    display: flex;
    flex-direction: column;
    gap: 3px;
  }

  .timeline-metrics {
    font-size: 11px;
    color: var(--text-primary);
    display: flex;
    align-items: center;
    gap: 6px;
    flex-wrap: wrap;
  }

  .metric-sep {
    color: var(--text-muted);
  }

  .timeline-list {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .timeline-row {
    width: 100%;
    text-align: left;
    padding: 9px 10px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    display: flex;
    flex-direction: column;
    gap: 7px;
    transition: border-color 120ms ease, background-color 120ms ease;
  }

  .timeline-row:hover {
    border-color: var(--text-muted);
  }

  .timeline-row.selected {
    border-color: var(--accent);
    background: color-mix(in srgb, var(--accent) 8%, var(--surface));
  }

  .timeline-row-top {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 8px;
  }

  .timeline-node-meta {
    display: flex;
    flex-direction: column;
    gap: 1px;
    min-width: 0;
  }

  .timeline-name {
    font-size: 12px;
    font-weight: 600;
    color: var(--text-primary);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .timeline-id {
    font-size: 10px;
    color: var(--text-muted);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .timeline-bar-track {
    width: 100%;
    height: 6px;
    border-radius: 3px;
    background: var(--surface-subtle);
    border: 1px solid var(--border);
    overflow: hidden;
  }

  .timeline-bar-fill {
    height: 100%;
    background: var(--accent);
    border-radius: 2px;
    transition: width 160ms ease;
  }

  .timeline-bar-fill.bar-failed {
    background: repeating-linear-gradient(
      -45deg,
      var(--text-primary),
      var(--text-primary) 3px,
      var(--surface-subtle) 3px,
      var(--surface-subtle) 6px
    );
  }

  .timeline-bar-fill.bar-muted {
    background: var(--text-muted);
    opacity: 0.6;
  }

  .timeline-row-foot {
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 10px;
    color: var(--text-muted);
  }
</style>
