<script lang="ts">
  import { computeDagLayout, NODE_HEIGHT, NODE_WIDTH } from '../layout';
  import type {
    LayoutDirection,
    VisualNodeState,
    WorkflowGraphInfo,
  } from '../types';

  interface Props {
    graph: WorkflowGraphInfo | null;
    nodeStates: Record<string, VisualNodeState>;
    selectedNodeId: string | null;
    direction: LayoutDirection;
    onSelectNode: (id: string) => void;
    onDirectionChange: (dir: LayoutDirection) => void;
  }

  let {
    graph,
    nodeStates,
    selectedNodeId,
    direction,
    onSelectNode,
    onDirectionChange,
  }: Props = $props();

  let viewportEl: HTMLDivElement | undefined = $state();
  let panX = $state(0);
  let panY = $state(0);
  let zoom = $state(1);
  let isPanning = $state(false);
  let panStartX = 0;
  let panStartY = 0;
  let panOriginX = 0;
  let panOriginY = 0;

  const layout = $derived(
    graph ? computeDagLayout(graph, direction) : { nodes: [], edges: [], width: 400, height: 240 },
  );

  function fitToView() {
    if (!viewportEl || !graph || layout.nodes.length === 0) return;
    const rect = viewportEl.getBoundingClientRect();
    if (rect.width === 0 || rect.height === 0) return;

    const scaleX = (rect.width - 48) / layout.width;
    const scaleY = (rect.height - 48) / layout.height;
    const nextZoom = Math.min(1.15, Math.max(0.45, Math.min(scaleX, scaleY)));
    zoom = Number(nextZoom.toFixed(2));
    panX = (rect.width - layout.width * zoom) / 2;
    panY = (rect.height - layout.height * zoom) / 2;
  }

  $effect(() => {
    // Re-fit whenever workflow or layout direction changes
    const _key = `${graph?.name ?? ''}:${direction}:${layout.nodes.length}`;
    void _key;
    queueMicrotask(fitToView);
  });

  function handlePointerDown(e: PointerEvent) {
    const target = e.target as HTMLElement;
    if (target.closest('[data-node-card]')) return;
    isPanning = true;
    panStartX = e.clientX;
    panStartY = e.clientY;
    panOriginX = panX;
    panOriginY = panY;
    (e.currentTarget as HTMLElement).setPointerCapture(e.pointerId);
  }

  function handlePointerMove(e: PointerEvent) {
    if (!isPanning) return;
    panX = panOriginX + (e.clientX - panStartX);
    panY = panOriginY + (e.clientY - panStartY);
  }

  function handlePointerUp() {
    isPanning = false;
  }

  function handleWheel(e: WheelEvent) {
    e.preventDefault();
    if (!viewportEl) return;
    const rect = viewportEl.getBoundingClientRect();
    const pointerX = e.clientX - rect.left;
    const pointerY = e.clientY - rect.top;

    const factor = e.deltaY < 0 ? 1.08 : 0.92;
    const nextZoom = Math.min(2, Math.max(0.35, zoom * factor));
    const ratio = nextZoom / zoom;

    panX = pointerX - (pointerX - panX) * ratio;
    panY = pointerY - (pointerY - panY) * ratio;
    zoom = Number(nextZoom.toFixed(2));
  }

  function stepZoom(delta: number) {
    zoom = Number(Math.min(2, Math.max(0.35, zoom + delta)).toFixed(2));
  }

  function stateOf(id: string): VisualNodeState {
    return nodeStates[id] ?? { kind: 'idle' };
  }

  function isEdgeActive(from: string, to: string): boolean {
    const src = stateOf(from).kind;
    const dst = stateOf(to).kind;
    return src === 'succeeded' && (dst === 'running' || dst === 'retrying' || dst === 'succeeded');
  }

  function isEdgeFlowing(from: string, to: string): boolean {
    const src = stateOf(from).kind;
    const dst = stateOf(to).kind;
    return src === 'running' || dst === 'running' || dst === 'retrying';
  }

  function statusLabel(st: VisualNodeState): string {
    switch (st.kind) {
      case 'idle':
        return 'idle';
      case 'running':
        return st.attempts && st.attempts > 1 ? `running #${st.attempts}` : 'running';
      case 'retrying':
        return `retry #${st.attempts ?? 1}`;
      case 'succeeded':
        return st.duration_ms !== undefined ? `${st.duration_ms}ms` : 'done';
      case 'failed':
        return 'failed';
      case 'skipped':
        return 'skipped';
      case 'cancelled':
        return 'cancelled';
    }
  }
</script>

<div class="canvas-shell">
  <!-- svelte-ignore a11y_no_static_element_interactions -->
  <div
    class="viewport"
    class:panning={isPanning}
    bind:this={viewportEl}
    onpointerdown={handlePointerDown}
    onpointermove={handlePointerMove}
    onpointerup={handlePointerUp}
    onpointercancel={handlePointerUp}
    onwheel={handleWheel}
  >
    {#if !graph}
      <div class="empty-canvas">
        <p class="mono">Select a workflow from the sidebar to inspect its DAG.</p>
      </div>
    {:else}
      <div
        class="stage"
        style:width="{layout.width}px"
        style:height="{layout.height}px"
        style:transform="translate({panX}px, {panY}px) scale({zoom})"
      >
        <svg class="edges-layer" width={layout.width} height={layout.height}>
          <defs>
            <marker
              id="arrow-default"
              viewBox="0 0 10 10"
              refX="9"
              refY="5"
              markerWidth="6"
              markerHeight="6"
              orient="auto-start-reverse"
            >
              <path d="M 1 2 L 9 5 L 1 8 z" fill="var(--text-muted)" />
            </marker>
            <marker
              id="arrow-active"
              viewBox="0 0 10 10"
              refX="9"
              refY="5"
              markerWidth="6"
              markerHeight="6"
              orient="auto-start-reverse"
            >
              <path d="M 1 2 L 9 5 L 1 8 z" fill="var(--accent)" />
            </marker>
          </defs>

          {#each layout.edges as item (`${item.edge.from}->${item.edge.to}`)}
            {@const active = isEdgeActive(item.edge.from, item.edge.to)}
            {@const flowing = isEdgeFlowing(item.edge.from, item.edge.to)}
            <path
              d={item.path}
              fill="none"
              class="edge-path"
              class:active
              class:conditional={item.edge.conditional}
              class:flowing
              marker-end={active || flowing ? 'url(#arrow-active)' : 'url(#arrow-default)'}
            />
            {#if item.edge.conditional}
              <g transform="translate({item.labelX}, {item.labelY})">
                <rect x="-20" y="-9" width="40" height="16" rx="3" class="cond-pill" />
                <text text-anchor="middle" y="2" class="cond-text mono">cond</text>
              </g>
            {/if}
          {/each}
        </svg>

        {#each layout.nodes as item (item.node.id)}
          {@const st = stateOf(item.node.id)}
          {@const selected = selectedNodeId === item.node.id}
          <button
            type="button"
            data-node-card
            class="node-card state-{st.kind}"
            class:selected
            style:left="{item.x}px"
            style:top="{item.y}px"
            style:width="{NODE_WIDTH}px"
            style:height="{NODE_HEIGHT}px"
            onclick={() => onSelectNode(item.node.id)}
          >
            <div class="node-top">
              <span class="status-glyph state-{st.kind}" aria-hidden="true">
                {#if st.kind === 'succeeded'}
                  <svg viewBox="0 0 12 12" width="10" height="10">
                    <path
                      d="M2.2 6.3 4.8 8.9 9.8 3.3"
                      fill="none"
                      stroke="currentColor"
                      stroke-width="1.8"
                      stroke-linecap="round"
                      stroke-linejoin="round"
                    />
                  </svg>
                {:else if st.kind === 'failed'}
                  <svg viewBox="0 0 12 12" width="10" height="10">
                    <path
                      d="M3 3 9 9M9 3 3 9"
                      fill="none"
                      stroke="currentColor"
                      stroke-width="1.8"
                      stroke-linecap="round"
                    />
                  </svg>
                {:else if st.kind === 'running' || st.kind === 'retrying'}
                  <span class="pulse-dot"></span>
                {:else if st.kind === 'skipped' || st.kind === 'cancelled'}
                  <span class="dash-mark"></span>
                {:else}
                  <span class="idle-ring"></span>
                {/if}
              </span>
              <span class="node-name" title={item.node.name}>{item.node.name}</span>
              <span class="node-badge mono">{statusLabel(st)}</span>
            </div>

            <div class="node-id mono">{item.node.id}</div>

            <div class="node-meta mono">
              <span>in:{item.node.in_degree}</span>
              {#if item.node.max_retries}
                <span>retry:{item.node.max_retries}</span>
              {/if}
              {#if item.node.failure_strategy === 'ContinueOnError'}
                <span>continue</span>
              {/if}
              {#if item.node.join_policy !== 'NoneFailed'}
                <span>{item.node.join_policy}</span>
              {/if}
            </div>
          </button>
        {/each}
      </div>
    {/if}
  </div>

  <div class="canvas-controls">
    <div class="control-group" role="group" aria-label="Layout direction">
      <button
        type="button"
        class="ctrl-btn mono"
        class:active={direction === 'LR'}
        onclick={() => onDirectionChange('LR')}
        title="Left-to-right layout"
      >
        LR
      </button>
      <button
        type="button"
        class="ctrl-btn mono"
        class:active={direction === 'TD'}
        onclick={() => onDirectionChange('TD')}
        title="Top-down layout"
      >
        TD
      </button>
    </div>

    <div class="control-group" role="group" aria-label="Zoom controls">
      <button type="button" class="ctrl-btn mono" onclick={() => stepZoom(-0.15)} title="Zoom out">
        −
      </button>
      <span class="zoom-readout mono">{Math.round(zoom * 100)}%</span>
      <button type="button" class="ctrl-btn mono" onclick={() => stepZoom(0.15)} title="Zoom in">
        +
      </button>
      <button type="button" class="ctrl-btn mono" onclick={fitToView} title="Fit graph to view">
        Fit
      </button>
    </div>
  </div>
</div>

<style>
  .canvas-shell {
    position: relative;
    flex: 1;
    min-width: 0;
    height: 100%;
    background-color: var(--bg);
    background-image: radial-gradient(var(--grid-dot) 1px, transparent 1px);
    background-size: 20px 20px;
    overflow: hidden;
  }

  .viewport {
    width: 100%;
    height: 100%;
    cursor: grab;
    user-select: none;
    touch-action: none;
  }

  .viewport.panning {
    cursor: grabbing;
  }

  .empty-canvas {
    height: 100%;
    display: grid;
    place-items: center;
    color: var(--text-muted);
  }

  .stage {
    position: relative;
    transform-origin: 0 0;
  }

  .edges-layer {
    position: absolute;
    inset: 0;
    pointer-events: none;
    overflow: visible;
  }

  .edge-path {
    stroke: var(--border);
    stroke-width: 1.6;
    transition: stroke 160ms ease;
  }

  .edge-path.conditional {
    stroke-dasharray: 5 4;
  }

  .edge-path.active {
    stroke: var(--accent);
    stroke-width: 2;
  }

  .edge-path.flowing {
    stroke: var(--accent);
    stroke-width: 2;
    stroke-dasharray: 6 4;
    animation: dash-flow 0.7s linear infinite;
  }

  .cond-pill {
    fill: var(--surface);
    stroke: var(--border);
    stroke-width: 1;
  }

  .cond-text {
    fill: var(--text-muted);
    font-size: 9px;
  }

  .node-card {
    position: absolute;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    padding: 10px 12px;
    text-align: left;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 6px;
    box-shadow: var(--shadow-sm);
    transition:
      border-color 140ms ease,
      box-shadow 140ms ease,
      opacity 140ms ease,
      background-color 140ms ease;
  }

  .node-card:hover {
    border-color: var(--accent);
  }

  .node-card.selected {
    border-color: var(--accent);
    box-shadow: 0 0 0 2px color-mix(in srgb, var(--accent) 26%, transparent);
  }

  .node-card.state-running,
  .node-card.state-retrying {
    border-color: var(--accent);
    border-width: 1.5px;
    animation: pulse-ring 1.6s infinite;
  }

  .node-card.state-succeeded {
    border-color: var(--accent);
  }

  .node-card.state-failed {
    background: var(--accent);
    color: var(--accent-fg);
    border-color: var(--accent);
  }

  .node-card.state-failed .node-id,
  .node-card.state-failed .node-meta {
    color: color-mix(in srgb, var(--accent-fg) 78%, transparent);
  }

  .node-card.state-failed .node-badge {
    background: color-mix(in srgb, var(--accent-fg) 16%, transparent);
    color: var(--accent-fg);
    border-color: color-mix(in srgb, var(--accent-fg) 30%, transparent);
  }

  .node-card.state-skipped,
  .node-card.state-cancelled {
    border-style: dashed;
    opacity: 0.62;
  }

  .node-top {
    display: flex;
    align-items: center;
    gap: 7px;
    min-width: 0;
  }

  .status-glyph {
    flex-shrink: 0;
    width: 16px;
    height: 16px;
    border-radius: 999px;
    display: grid;
    place-items: center;
    border: 1px solid var(--border);
    color: var(--text-muted);
  }

  .status-glyph.state-succeeded {
    background: var(--accent);
    border-color: var(--accent);
    color: var(--accent-fg);
  }

  .status-glyph.state-failed {
    background: var(--accent-fg);
    border-color: var(--accent-fg);
    color: var(--accent);
  }

  .status-glyph.state-running,
  .status-glyph.state-retrying {
    border-color: var(--accent);
  }

  .pulse-dot {
    width: 6px;
    height: 6px;
    border-radius: 999px;
    background: var(--accent);
  }

  .idle-ring {
    width: 5px;
    height: 5px;
    border-radius: 999px;
    border: 1.2px solid var(--text-muted);
  }

  .dash-mark {
    width: 7px;
    height: 1.5px;
    background: var(--text-muted);
  }

  .node-name {
    flex: 1;
    min-width: 0;
    font-weight: 600;
    font-size: 12.5px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .node-badge {
    flex-shrink: 0;
    font-size: 10px;
    padding: 1px 5px;
    border-radius: 4px;
    border: 1px solid var(--border);
    color: var(--text-muted);
    background: var(--surface-subtle);
  }

  .node-id {
    font-size: 10.5px;
    color: var(--text-muted);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .node-meta {
    display: flex;
    gap: 8px;
    font-size: 10px;
    color: var(--text-muted);
  }

  .canvas-controls {
    position: absolute;
    right: 16px;
    bottom: 16px;
    display: flex;
    gap: 8px;
    z-index: 10;
  }

  .control-group {
    display: flex;
    align-items: center;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 2px;
    box-shadow: var(--shadow-sm);
  }

  .ctrl-btn {
    border: none;
    background: transparent;
    color: var(--text-muted);
    padding: 4px 8px;
    border-radius: 4px;
    font-size: 11px;
    transition: background-color 120ms ease, color 120ms ease;
  }

  .ctrl-btn:hover {
    background: var(--surface-subtle);
    color: var(--text-primary);
  }

  .ctrl-btn.active {
    background: var(--accent);
    color: var(--accent-fg);
  }

  .zoom-readout {
    min-width: 42px;
    text-align: center;
    font-size: 11px;
    color: var(--text-muted);
  }
</style>
