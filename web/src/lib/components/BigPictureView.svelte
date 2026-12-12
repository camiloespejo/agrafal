<script lang="ts">
  import { onMount } from 'svelte';
  import {
    ApiError,
    getWorkflowGraph,
    listRuns,
    listSchedules,
    pauseSchedule,
    resumeSchedule,
  } from '../api';
  import {
    computeHourlyForecast,
    computeUpcomingRuns,
    formatCountdown,
    type HourlyForecastBucket,
  } from '../cron';
  import type {
    HealthResponse,
    OpsDrawerTab,
    RunRecord,
    ScheduleRecord,
    WorkflowGraphInfo,
  } from '../types';

  interface Props {
    workflows: string[];
    health: HealthResponse | null;
    healthOnline: boolean;
    nowMs: number;
    refreshTick?: number;
    onOpenWorkflow: (workflow: string, runId?: string) => void;
    onTriggerWorkflow: (workflow: string) => void;
    onOpenOps: (tab: OpsDrawerTab) => void;
    onNotify: (msg: string) => void;
    onAuthError?: () => void;
  }

  let {
    workflows,
    health,
    healthOnline,
    nowMs,
    refreshTick = 0,
    onOpenWorkflow,
    onTriggerWorkflow,
    onOpenOps,
    onNotify,
    onAuthError,
  }: Props = $props();

  type ActivityWindow = '1h' | '24h' | '7d';
  type FeedFilter = 'All' | 'Active' | 'Failed' | 'Succeeded';

  const TERMINAL_STATUSES = new Set(['Succeeded', 'Failed', 'Cancelled', 'TimedOut']);
  const FAILED_STATUSES = new Set(['Failed', 'TimedOut']);
  const FEED_FILTERS: FeedFilter[] = ['All', 'Active', 'Failed', 'Succeeded'];

  let allRuns = $state<RunRecord[]>([]);
  let schedules = $state<ScheduleRecord[]>([]);
  let graphMap = $state<Record<string, WorkflowGraphInfo>>({});
  let loading = $state(true);
  let lastUpdatedMs = $state<number | null>(null);
  let busyScheduleId = $state<string | null>(null);

  let activityWindow = $state<ActivityWindow>('24h');
  let feedFilter = $state<FeedFilter>('All');
  let feedWorkflow = $state<string>('ALL');

  let hoveredActivityIdx = $state<number | null>(null);
  let hoveredForecastIdx = $state<number | null>(null);

  // Minute-granularity clock so cron forecast recalculates once a minute, while countdowns tick every second
  const nowMinuteMs = $derived(Math.floor(nowMs / 60_000) * 60_000);

  async function loadAllData(silent = false) {
    if (!silent) loading = true;
    try {
      const [runsRes, schedRes] = await Promise.all([
        listRuns({ limit: 200 }),
        listSchedules(),
      ]);
      allRuns = runsRes;
      schedules = schedRes;
      lastUpdatedMs = Date.now();
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthError?.();
      } else if (!silent) {
        onNotify(err instanceof Error ? err.message : 'Failed to load Big Picture metrics');
      }
    } finally {
      loading = false;
    }
  }

  async function loadMissingGraphs(wfList: string[]) {
    const missing = wfList.filter((name) => !(name in graphMap));
    if (missing.length === 0) return;

    const settled = await Promise.allSettled(
      missing.map(async (name) => [name, await getWorkflowGraph(name)] as const),
    );
    const next = { ...graphMap };
    let changed = false;
    for (const item of settled) {
      if (item.status === 'fulfilled') {
        const [name, info] = item.value;
        next[name] = info;
        changed = true;
      }
    }
    if (changed) {
      graphMap = next;
    }
  }

  $effect(() => {
    const list = [...workflows];
    if (list.length > 0) {
      void loadMissingGraphs(list);
    }
  });

  $effect(() => {
    if (refreshTick > 0) {
      void loadAllData(true);
    }
  });

  onMount(() => {
    void loadAllData(false);
    const interval = window.setInterval(() => {
      void loadAllData(true);
    }, 5000);
    return () => window.clearInterval(interval);
  });

  async function toggleSchedulePause(sched: ScheduleRecord) {
    busyScheduleId = sched.id;
    try {
      const updated = sched.paused
        ? await resumeSchedule(sched.id)
        : await pauseSchedule(sched.id);
      schedules = schedules.map((s) => (s.id === sched.id ? updated : s));
      onNotify(
        updated.paused
          ? `Paused schedule for ${updated.workflow_name}`
          : `Resumed schedule for ${updated.workflow_name}`,
      );
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthError?.();
      } else {
        onNotify(err instanceof Error ? err.message : 'Failed to update schedule');
      }
    } finally {
      busyScheduleId = null;
    }
  }

  // ---- Derived KPI Metrics ----
  const kpi = $derived.by(() => {
    let succeeded = 0;
    let failed = 0;
    let cancelled = 0;
    let active = 0;
    const durations: number[] = [];

    for (const r of allRuns) {
      if (r.status === 'Succeeded') {
        succeeded += 1;
        durations.push(r.total_duration_ms);
      } else if (FAILED_STATUSES.has(r.status)) {
        failed += 1;
        if (r.total_duration_ms > 0) durations.push(r.total_duration_ms);
      } else if (r.status === 'Cancelled') {
        cancelled += 1;
      } else {
        active += 1;
      }
    }

    const finishedWithOutcome = succeeded + failed;
    const successRate =
      finishedWithOutcome > 0 ? (succeeded / finishedWithOutcome) * 100 : null;

    durations.sort((a, b) => a - b);
    const medianMs =
      durations.length > 0 ? durations[Math.floor((durations.length - 1) / 2)] : null;
    const p95Ms =
      durations.length > 0
        ? durations[Math.min(durations.length - 1, Math.floor(durations.length * 0.95))]
        : null;
    const avgMs =
      durations.length > 0
        ? durations.reduce((acc, v) => acc + v, 0) / durations.length
        : null;

    const totalTasks = Object.values(graphMap).reduce((sum, g) => sum + g.nodes.length, 0);
    const activeSchedules = schedules.filter((s) => !s.paused).length;
    const pausedSchedules = schedules.length - activeSchedules;

    return {
      totalRuns: allRuns.length,
      succeeded,
      failed,
      cancelled,
      active: Math.max(active, health?.active_runs ?? 0),
      successRate,
      medianMs,
      p95Ms,
      avgMs,
      totalTasks,
      activeSchedules,
      pausedSchedules,
    };
  });

  // ---- Expected Runs Forecast & Upcoming Queue ----
  const forecast = $derived(computeHourlyForecast(schedules, nowMinuteMs, 24));
  const upcomingRuns = $derived(computeUpcomingRuns(schedules, nowMinuteMs, 10));
  const nextScheduledRun = $derived(upcomingRuns[0] ?? null);

  const maxForecastCount = $derived(
    Math.max(1, ...forecast.buckets.map((b) => b.count)),
  );

  // ---- Run Volume & Outcome Activity Chart ----
  interface ActivityBucket {
    startMs: number;
    endMs: number;
    label: string;
    succeeded: number;
    failed: number;
    active: number;
    total: number;
  }

  const activityBuckets = $derived.by<ActivityBucket[]>(() => {
    const bucketCount = activityWindow === '1h' ? 12 : activityWindow === '24h' ? 24 : 14;
    const stepMs =
      activityWindow === '1h'
        ? 5 * 60_000
        : activityWindow === '24h'
          ? 3_600_000
          : 12 * 3_600_000;

    const alignedEnd = Math.ceil(nowMinuteMs / stepMs) * stepMs;
    const windowStart = alignedEnd - bucketCount * stepMs;

    const buckets: ActivityBucket[] = Array.from({ length: bucketCount }, (_, i) => {
      const startMs = windowStart + i * stepMs;
      const endMs = startMs + stepMs;
      const d = new Date(startMs);
      let label: string;
      if (activityWindow === '1h') {
        label = `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`;
      } else if (activityWindow === '24h') {
        label = `${String(d.getHours()).padStart(2, '0')}:00`;
      } else {
        label = `${d.getMonth() + 1}/${d.getDate()}`;
      }
      return { startMs, endMs, label, succeeded: 0, failed: 0, active: 0, total: 0 };
    });

    for (const run of allRuns) {
      if (run.created_at_ms < windowStart || run.created_at_ms > alignedEnd) continue;
      const idx = Math.min(
        bucketCount - 1,
        Math.max(0, Math.floor((run.created_at_ms - windowStart) / stepMs)),
      );
      const b = buckets[idx];
      if (run.status === 'Succeeded') {
        b.succeeded += 1;
      } else if (FAILED_STATUSES.has(run.status) || run.status === 'Cancelled') {
        b.failed += 1;
      } else {
        b.active += 1;
      }
      b.total += 1;
    }

    return buckets;
  });

  const maxActivityTotal = $derived(
    Math.max(1, ...activityBuckets.map((b) => b.total)),
  );

  // ---- Per-Workflow Fleet Summary ----
  interface WorkflowSummary {
    name: string;
    nodeCount: number | null;
    totalRuns: number;
    succeeded: number;
    failed: number;
    active: number;
    successRate: number | null;
    avgDurationMs: number | null;
    recentRuns: RunRecord[];
    scheduleCron: string | null;
    schedulePaused: boolean;
  }

  const workflowSummaries = $derived.by<WorkflowSummary[]>(() => {
    const byWorkflow = new Map<string, RunRecord[]>();
    for (const r of allRuns) {
      const list = byWorkflow.get(r.workflow_name);
      if (list) list.push(r);
      else byWorkflow.set(r.workflow_name, [r]);
    }

    const schedByWf = new Map<string, ScheduleRecord>();
    for (const s of schedules) {
      const existing = schedByWf.get(s.workflow_name);
      if (!existing || (existing.paused && !s.paused)) {
        schedByWf.set(s.workflow_name, s);
      }
    }

    const names = Array.from(new Set([...workflows, ...byWorkflow.keys()])).sort();

    return names.map((name) => {
      const wfRuns = (byWorkflow.get(name) ?? []).slice().sort((a, b) => b.created_at_ms - a.created_at_ms);
      let succeeded = 0;
      let failed = 0;
      let active = 0;
      let durationSum = 0;
      let durationCount = 0;

      for (const r of wfRuns) {
        if (r.status === 'Succeeded') {
          succeeded += 1;
          durationSum += r.total_duration_ms;
          durationCount += 1;
        } else if (FAILED_STATUSES.has(r.status)) {
          failed += 1;
          if (r.total_duration_ms > 0) {
            durationSum += r.total_duration_ms;
            durationCount += 1;
          }
        } else if (!TERMINAL_STATUSES.has(r.status)) {
          active += 1;
        }
      }

      const decided = succeeded + failed;
      const sched = schedByWf.get(name);
      const g = graphMap[name];

      return {
        name,
        nodeCount: g ? g.nodes.length : null,
        totalRuns: wfRuns.length,
        succeeded,
        failed,
        active,
        successRate: decided > 0 ? (succeeded / decided) * 100 : null,
        avgDurationMs: durationCount > 0 ? durationSum / durationCount : null,
        recentRuns: wfRuns.slice(0, 8).reverse(),
        scheduleCron: sched?.cron ?? g?.default_schedule ?? null,
        schedulePaused: sched ? sched.paused : false,
      };
    });
  });

  // ---- Recent Runs Table Filtering ----
  const filteredFeedRuns = $derived.by(() => {
    return allRuns
      .filter((r) => {
        if (feedWorkflow !== 'ALL' && r.workflow_name !== feedWorkflow) return false;
        if (feedFilter === 'Active') return !TERMINAL_STATUSES.has(r.status);
        if (feedFilter === 'Failed') return FAILED_STATUSES.has(r.status) || r.status === 'Cancelled';
        if (feedFilter === 'Succeeded') return r.status === 'Succeeded';
        return true;
      })
      .slice(0, 30);
  });

  // ---- Formatting helpers ----
  function formatDuration(ms: number | null): string {
    if (ms === null) return '—';
    const safe = Math.max(0, ms);
    if (safe < 1000) return `${Math.round(safe)}ms`;
    if (safe < 60_000) return `${(safe / 1000).toFixed(1)}s`;
    const mins = Math.floor(safe / 60_000);
    const secs = ((safe % 60_000) / 1000).toFixed(0);
    return `${mins}m ${secs}s`;
  }

  function formatRelative(ms: number, now: number): string {
    const diffSec = Math.max(0, Math.floor((now - ms) / 1000));
    if (diffSec < 60) return `${diffSec}s ago`;
    if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
    if (diffSec < 86_400) return `${Math.floor(diffSec / 3600)}h ago`;
    return `${Math.floor(diffSec / 86_400)}d ago`;
  }

  function formatFireTime(ms: number): string {
    const d = new Date(ms);
    const hh = String(d.getHours()).padStart(2, '0');
    const mm = String(d.getMinutes()).padStart(2, '0');
    const utcH = String(d.getUTCHours()).padStart(2, '0');
    const utcM = String(d.getUTCMinutes()).padStart(2, '0');
    return `${hh}:${mm} (${utcH}:${utcM} UTC)`;
  }

  function completedNodeCount(run: RunRecord): number {
    return Object.keys(run.node_results).length;
  }

  function formatForecastTooltip(bucket: HourlyForecastBucket): string {
    const entries = Object.entries(bucket.workflows);
    if (entries.length === 0) return `${bucket.label} · 0 scheduled runs`;
    const detail = entries.map(([wf, c]) => `${wf} ×${c}`).join(', ');
    return `${bucket.label} · ${bucket.count} expected (${detail})`;
  }

  // Donut gauge geometry (r = 20, circumference = 2 * pi * 20 ≈ 125.66)
  const RING_R = 20;
  const RING_C = 2 * Math.PI * RING_R;
  const ringDashOffset = $derived(
    kpi.successRate === null ? RING_C : RING_C * (1 - kpi.successRate / 100),
  );
</script>

<section class="bp-shell" aria-label="Big Picture Overview">
  <div class="bp-container">
    <!-- Header Row -->
    <div class="bp-header">
      <div>
        <h1 class="bp-title">Big Picture</h1>
        <p class="bp-subtitle">
          Fleet health, recent execution telemetry, and upcoming scheduled load at a glance.
        </p>
      </div>
      <div class="bp-header-actions">
        {#if lastUpdatedMs}
          <span class="updated-chip mono">
            updated {formatRelative(lastUpdatedMs, nowMs)}
          </span>
        {/if}
        <button
          type="button"
          class="bp-btn mono"
          onclick={() => onOpenOps('schedules')}
        >
          Manage Schedules
        </button>
        <button
          type="button"
          class="bp-btn bp-btn-primary mono"
          onclick={() => void loadAllData(false)}
          disabled={loading}
        >
          {loading ? 'Refreshing…' : '↻ Refresh'}
        </button>
      </div>
    </div>

    <!-- Row 1: Big Hero KPI Cards -->
    <div class="kpi-grid">
      <!-- 1. Success Rate with Ring Gauge -->
      <article class="kpi-card">
        <div class="kpi-top">
          <span class="kpi-label">Success Rate</span>
          <span class="kpi-tag mono">reliability</span>
        </div>
        <div class="kpi-body-ring">
          <div class="kpi-big mono">
            {kpi.successRate !== null ? `${kpi.successRate.toFixed(1)}%` : '—'}
          </div>
          <svg
            class="ring-gauge"
            viewBox="0 0 52 52"
            width="48"
            height="48"
            aria-hidden="true"
          >
            <circle
              cx="26"
              cy="26"
              r={RING_R}
              fill="none"
              stroke="var(--border)"
              stroke-width="4.5"
            />
            <circle
              cx="26"
              cy="26"
              r={RING_R}
              fill="none"
              stroke="var(--accent)"
              stroke-width="4.5"
              stroke-linecap="round"
              stroke-dasharray={RING_C}
              stroke-dashoffset={ringDashOffset}
              transform="rotate(-90 26 26)"
              class="ring-arc"
            />
          </svg>
        </div>
        <div class="kpi-foot mono">
          <span>{kpi.succeeded} ok</span>
          <span class="sep">·</span>
          <span>{kpi.failed} failed</span>
          {#if kpi.cancelled > 0}
            <span class="sep">·</span>
            <span>{kpi.cancelled} cancelled</span>
          {/if}
        </div>
      </article>

      <!-- 2. Total Runs + Sparkline -->
      <article class="kpi-card">
        <div class="kpi-top">
          <span class="kpi-label">Recent Runs</span>
          {#if kpi.active > 0}
            <span class="live-badge mono">
              <span class="live-dot"></span>
              {kpi.active} active
            </span>
          {:else}
            <span class="kpi-tag mono">idle</span>
          {/if}
        </div>
        <div class="kpi-body-spark">
          <div class="kpi-big mono">{kpi.totalRuns}</div>
          <svg
            class="mini-spark"
            viewBox="0 0 96 32"
            width="96"
            height="32"
            aria-hidden="true"
          >
            {#each activityBuckets.slice(-12) as b, idx (b.startMs)}
              {@const h = Math.max(2, Math.round((b.total / maxActivityTotal) * 28))}
              <rect
                x={idx * 8 + 1}
                y={30 - h}
                width="5.5"
                height={h}
                rx="1.5"
                fill={b.total > 0 ? 'var(--accent)' : 'var(--border)'}
                opacity={b.total > 0 ? 0.85 : 0.45}
              />
            {/each}
          </svg>
        </div>
        <div class="kpi-foot mono">
          <span>last 200 persisted</span>
          <span class="sep">·</span>
          <span>{kpi.active} running now</span>
        </div>
      </article>

      <!-- 3. Expected Runs Next 24h -->
      <article class="kpi-card">
        <div class="kpi-top">
          <span class="kpi-label">Expected (24h)</span>
          <span class="kpi-tag mono">{kpi.activeSchedules} active cron</span>
        </div>
        <div class="kpi-big mono">{forecast.totalExpected}</div>
        <div class="kpi-foot mono truncate">
          {#if nextScheduledRun}
            <span class="accent-strong">
              {formatCountdown(nextScheduledRun.nextAtMs, nowMs)}
            </span>
            <span class="sep">·</span>
            <span title={nextScheduledRun.schedule.workflow_name}>
              {nextScheduledRun.schedule.workflow_name}
            </span>
          {:else}
            <span>
              {kpi.pausedSchedules > 0
                ? `${kpi.pausedSchedules} paused schedule(s)`
                : 'No recurring schedules'}
            </span>
          {/if}
        </div>
      </article>

      <!-- 4. Median / P95 Latency -->
      <article class="kpi-card">
        <div class="kpi-top">
          <span class="kpi-label">Median Duration</span>
          <span class="kpi-tag mono">latency</span>
        </div>
        <div class="kpi-big mono">{formatDuration(kpi.medianMs)}</div>
        <div class="kpi-foot mono">
          <span>p95 {formatDuration(kpi.p95Ms)}</span>
          <span class="sep">·</span>
          <span>avg {formatDuration(kpi.avgMs)}</span>
        </div>
      </article>

      <!-- 5. Workflow Fleet -->
      <article class="kpi-card">
        <div class="kpi-top">
          <span class="kpi-label">Workflow Fleet</span>
          <span class="kpi-tag mono">{healthOnline ? 'online' : 'offline'}</span>
        </div>
        <div class="kpi-big mono">{workflows.length}</div>
        <div class="kpi-foot mono">
          <span>{kpi.totalTasks || '—'} total tasks</span>
          <span class="sep">·</span>
          <span>{schedules.length} schedules</span>
        </div>
      </article>
    </div>

    <!-- Row 2: Visual Charts -->
    <div class="charts-grid">
      <!-- Chart 1: Run Activity & Outcomes -->
      <article class="panel-card">
        <div class="panel-head">
          <div>
            <h2 class="panel-title">Run Activity &amp; Outcomes</h2>
            <p class="panel-desc">
              Completed, active, and failed executions grouped over time.
            </p>
          </div>
          <div class="seg-group" role="group" aria-label="Activity time window">
            {#each ['1h', '24h', '7d'] as win (win)}
              <button
                type="button"
                class="seg-btn mono"
                class:active={activityWindow === win}
                onclick={() => (activityWindow = win as ActivityWindow)}
              >
                {win}
              </button>
            {/each}
          </div>
        </div>

        <div class="chart-meta-row">
          <div class="legend mono">
            <span class="legend-item">
              <span class="swatch swatch-ok"></span>Succeeded
            </span>
            <span class="legend-item">
              <span class="swatch swatch-active"></span>Active
            </span>
            <span class="legend-item">
              <span class="swatch swatch-fail"></span>Failed / Cancelled
            </span>
          </div>
          <div class="hover-readout mono">
            {#if hoveredActivityIdx !== null && activityBuckets[hoveredActivityIdx]}
              {@const b = activityBuckets[hoveredActivityIdx]}
              {b.label} — {b.total} total ({b.succeeded} ok, {b.failed} failed{b.active > 0
                ? `, ${b.active} active`
                : ''})
            {:else}
              Hover bars for exact counts
            {/if}
          </div>
        </div>

        <div class="svg-chart-wrap">
          <svg
            class="bar-svg"
            viewBox="0 0 600 180"
            preserveAspectRatio="none"
            role="img"
            aria-label="Run volume and outcomes over time"
          >
            <defs>
              <pattern
                id="bp-hatch-fail"
                width="6"
                height="6"
                patternUnits="userSpaceOnUse"
                patternTransform="rotate(45)"
              >
                <line
                  x1="0"
                  y1="0"
                  x2="0"
                  y2="6"
                  stroke="var(--text-primary)"
                  stroke-width="2"
                />
              </pattern>
            </defs>

            <!-- Horizontal gridlines -->
            {#each [0, 0.25, 0.5, 0.75, 1] as ratio (ratio)}
              {@const y = 148 - ratio * 130}
              <line
                x1="34"
                y1={y}
                x2="594"
                y2={y}
                stroke="var(--border)"
                stroke-width="1"
                stroke-dasharray={ratio === 0 ? undefined : '3 3'}
                opacity={ratio === 0 ? 1 : 0.7}
              />
              {#if ratio === 0 || ratio === 0.5 || ratio === 1}
                <text
                  x="28"
                  y={y + 3}
                  text-anchor="end"
                  class="axis-label mono"
                >
                  {Math.round(maxActivityTotal * ratio)}
                </text>
              {/if}
            {/each}

            <!-- Stacked bars -->
            {#each activityBuckets as b, i (b.startMs)}
              {@const plotW = 556}
              {@const slotW = plotW / activityBuckets.length}
              {@const barW = Math.max(6, Math.min(26, slotW * 0.64))}
              {@const x = 36 + i * slotW + (slotW - barW) / 2}
              {@const okH = (b.succeeded / maxActivityTotal) * 128}
              {@const actH = (b.active / maxActivityTotal) * 128}
              {@const failH = (b.failed / maxActivityTotal) * 128}
              {@const okY = 148 - okH}
              {@const actY = okY - actH}
              {@const failY = actY - failH}
              {@const isHovered = hoveredActivityIdx === i}
              {@const showLabel =
                activityBuckets.length <= 14 ||
                i === 0 ||
                i === activityBuckets.length - 1 ||
                i % 4 === 0}

              <!-- svelte-ignore a11y_no_static_element_interactions -->
              <g
                class="bar-slot"
                onpointerenter={() => (hoveredActivityIdx = i)}
                onpointerleave={() => {
                  if (hoveredActivityIdx === i) hoveredActivityIdx = null;
                }}
              >
                <rect
                  x={36 + i * slotW}
                  y="14"
                  width={slotW}
                  height="136"
                  fill={isHovered ? 'var(--surface-subtle)' : 'transparent'}
                  opacity={isHovered ? 0.7 : 0}
                />

                {#if b.total === 0}
                  <rect
                    x={x}
                    y="146"
                    width={barW}
                    height="2"
                    rx="1"
                    fill="var(--border)"
                  />
                {:else}
                  {#if okH > 0}
                    <rect
                      x={x}
                      y={okY}
                      width={barW}
                      height={okH}
                      rx="2"
                      fill="var(--accent)"
                    />
                  {/if}
                  {#if actH > 0}
                    <rect
                      x={x}
                      y={actY}
                      width={barW}
                      height={actH}
                      rx="2"
                      fill="var(--accent)"
                      opacity="0.4"
                    />
                  {/if}
                  {#if failH > 0}
                    <rect
                      x={x}
                      y={failY}
                      width={barW}
                      height={failH}
                      rx="2"
                      fill="url(#bp-hatch-fail)"
                      stroke="var(--text-primary)"
                      stroke-width="1"
                    />
                  {/if}
                {/if}

                {#if showLabel}
                  <text
                    x={x + barW / 2}
                    y="166"
                    text-anchor="middle"
                    class="axis-label mono"
                  >
                    {b.label}
                  </text>
                {/if}
              </g>
            {/each}
          </svg>
        </div>
      </article>

      <!-- Chart 2: Expected Runs Forecast (Next 24h) -->
      <article class="panel-card">
        <div class="panel-head">
          <div>
            <h2 class="panel-title">Expected Load · Next 24h</h2>
            <p class="panel-desc">
              Hourly cron projection across all active UTC schedules.
            </p>
          </div>
          <button
            type="button"
            class="mini-action mono"
            onclick={() => onOpenOps('schedules')}
          >
            + Schedule
          </button>
        </div>

        <div class="chart-meta-row">
          <div class="legend mono">
            <span class="legend-item">
              <span class="swatch swatch-forecast"></span>Scheduled fires / hr
            </span>
          </div>
          <div class="hover-readout mono truncate">
            {#if hoveredForecastIdx !== null && forecast.buckets[hoveredForecastIdx]}
              {formatForecastTooltip(forecast.buckets[hoveredForecastIdx])}
            {:else if forecast.totalExpected > 0}
              {forecast.totalExpected} total runs projected
            {:else}
              No active cron schedules
            {/if}
          </div>
        </div>

        <div class="svg-chart-wrap">
          <svg
            class="bar-svg"
            viewBox="0 0 460 180"
            preserveAspectRatio="none"
            role="img"
            aria-label="Projected scheduled runs over the next 24 hours"
          >
            {#each [0, 0.5, 1] as ratio (ratio)}
              {@const y = 148 - ratio * 130}
              <line
                x1="30"
                y1={y}
                x2="454"
                y2={y}
                stroke="var(--border)"
                stroke-width="1"
                stroke-dasharray={ratio === 0 ? undefined : '3 3'}
                opacity={ratio === 0 ? 1 : 0.7}
              />
              <text x="24" y={y + 3} text-anchor="end" class="axis-label mono">
                {Math.round(maxForecastCount * ratio)}
              </text>
            {/each}

            {#each forecast.buckets as b, i (b.hourStartMs)}
              {@const plotW = 420}
              {@const slotW = plotW / forecast.buckets.length}
              {@const barW = Math.max(6, slotW * 0.62)}
              {@const x = 32 + i * slotW + (slotW - barW) / 2}
              {@const h = b.count > 0 ? Math.max(4, (b.count / maxForecastCount) * 126) : 2}
              {@const y = 148 - h}
              {@const isHovered = hoveredForecastIdx === i}
              {@const showLabel = i === 0 || i === 6 || i === 12 || i === 18 || i === 23}

              <!-- svelte-ignore a11y_no_static_element_interactions -->
              <g
                class="bar-slot"
                onpointerenter={() => (hoveredForecastIdx = i)}
                onpointerleave={() => {
                  if (hoveredForecastIdx === i) hoveredForecastIdx = null;
                }}
              >
                <rect
                  x={32 + i * slotW}
                  y="14"
                  width={slotW}
                  height="136"
                  fill={isHovered ? 'var(--surface-subtle)' : 'transparent'}
                  opacity={isHovered ? 0.7 : 0}
                />
                <rect
                  x={x}
                  y={y}
                  width={barW}
                  height={h}
                  rx="2"
                  fill={b.count > 0 ? 'var(--accent)' : 'var(--border)'}
                  opacity={b.count > 0 ? (isHovered ? 1 : 0.72) : 0.45}
                />
                {#if showLabel}
                  <text
                    x={x + barW / 2}
                    y="166"
                    text-anchor="middle"
                    class="axis-label mono"
                  >
                    {i === 0 ? 'Now' : b.label}
                  </text>
                {/if}
              </g>
            {/each}
          </svg>
        </div>
      </article>
    </div>

    <!-- Row 3: Workflow Fleet Health & Upcoming Expected Runs -->
    <div class="mid-grid">
      <!-- Workflow Fleet Table -->
      <article class="panel-card">
        <div class="panel-head">
          <div>
            <h2 class="panel-title">Workflow Health</h2>
            <p class="panel-desc">
              Per-DAG reliability, recent streak, and average duration.
            </p>
          </div>
          <span class="count-pill mono">{workflowSummaries.length} DAGs</span>
        </div>

        {#if workflowSummaries.length === 0}
          <div class="empty-block mono">No workflows registered on server.</div>
        {:else}
          <div class="fleet-list">
            {#each workflowSummaries as wf (wf.name)}
              <div class="fleet-row">
                <div class="fleet-main">
                  <button
                    type="button"
                    class="wf-link mono"
                    onclick={() => onOpenWorkflow(wf.name)}
                    title="Open workflow DAG in Workspace"
                  >
                    {wf.name}
                  </button>
                  <div class="wf-sub mono">
                    {#if wf.nodeCount !== null}
                      <span>{wf.nodeCount} tasks</span>
                      <span class="sep">·</span>
                    {/if}
                    <span>{wf.totalRuns} runs</span>
                    {#if wf.scheduleCron}
                      <span class="sep">·</span>
                      <span class="cron-inline" class:paused={wf.schedulePaused}>
                        {wf.scheduleCron}{wf.schedulePaused ? ' (paused)' : ''}
                      </span>
                    {/if}
                  </div>
                </div>

                <!-- Last 8 runs streak -->
                <div class="streak-dots" title="Recent runs (oldest → newest)">
                  {#if wf.recentRuns.length === 0}
                    <span class="muted-dash mono">—</span>
                  {:else}
                    {#each wf.recentRuns as run (run.run_id)}
                      <button
                        type="button"
                        class="streak-dot status-{run.status.toLowerCase()}"
                        title="{run.status} · {formatDuration(run.total_duration_ms)} ({formatRelative(run.created_at_ms, nowMs)})"
                        onclick={() => onOpenWorkflow(wf.name, run.run_id)}
                        aria-label="Inspect run {run.run_id}"
                      ></button>
                    {/each}
                  {/if}
                </div>

                <div class="fleet-metrics mono">
                  <span class="rate-val">
                    {wf.successRate !== null ? `${Math.round(wf.successRate)}%` : '—'}
                  </span>
                  <span class="lat-val">{formatDuration(wf.avgDurationMs)}</span>
                </div>

                <button
                  type="button"
                  class="mini-action mono"
                  onclick={() => onTriggerWorkflow(wf.name)}
                  title="Trigger {wf.name}"
                >
                  Run
                </button>
              </div>
            {/each}
          </div>
        {/if}
      </article>

      <!-- Upcoming Expected Runs -->
      <article class="panel-card">
        <div class="panel-head">
          <div>
            <h2 class="panel-title">Upcoming Expected Runs</h2>
            <p class="panel-desc">
              Live countdown to the next scheduled UTC cron triggers.
            </p>
          </div>
          <span class="count-pill mono">{kpi.activeSchedules} active</span>
        </div>

        {#if upcomingRuns.length === 0}
          <div class="empty-block">
            <p class="mono">No upcoming scheduled runs.</p>
            <button
              type="button"
              class="mini-action mono"
              onclick={() => onOpenOps('schedules')}
            >
              Create or resume a schedule
            </button>
          </div>
        {:else}
          <div class="upcoming-list">
            {#each upcomingRuns as item (`${item.schedule.id}:${item.nextAtMs}`)}
              <div class="upcoming-row">
                <div class="upcoming-countdown mono">
                  {formatCountdown(item.nextAtMs, nowMs)}
                </div>
                <div class="upcoming-info">
                  <div class="upcoming-top">
                    <button
                      type="button"
                      class="wf-link mono"
                      onclick={() => onOpenWorkflow(item.schedule.workflow_name)}
                    >
                      {item.schedule.workflow_name}
                    </button>
                    <span class="cron-chip mono">{item.schedule.cron}</span>
                  </div>
                  <div class="upcoming-sub mono">
                    <span>{formatFireTime(item.nextAtMs)}</span>
                    <span class="sep">·</span>
                    <span>{item.schedule.trigger_count} prior fires</span>
                  </div>
                </div>
                <button
                  type="button"
                  class="mini-action mono"
                  disabled={busyScheduleId === item.schedule.id}
                  onclick={() => void toggleSchedulePause(item.schedule)}
                  title="Pause this schedule"
                >
                  Pause
                </button>
              </div>
            {/each}
          </div>
        {/if}

        {#if kpi.pausedSchedules > 0}
          <div class="paused-footer mono">
            <span>{kpi.pausedSchedules} paused schedule(s) hidden from queue</span>
            <button
              type="button"
              class="text-link mono"
              onclick={() => onOpenOps('schedules')}
            >
              Review →
            </button>
          </div>
        {/if}
      </article>
    </div>

    <!-- Row 4: Cross-Workflow Recent Runs Feed -->
    <article class="panel-card">
      <div class="panel-head feed-head">
        <div>
          <h2 class="panel-title">Recent Runs Feed</h2>
          <p class="panel-desc">
            Click any run to inspect its live DAG, node timings, and context snapshot.
          </p>
        </div>
        <div class="feed-controls">
          <div class="seg-group" role="group" aria-label="Filter recent runs">
            {#each FEED_FILTERS as f (f)}
              <button
                type="button"
                class="seg-btn mono"
                class:active={feedFilter === f}
                onclick={() => (feedFilter = f)}
              >
                {f}
              </button>
            {/each}
          </div>
          <select
            class="wf-select mono"
            aria-label="Filter by workflow"
            bind:value={feedWorkflow}
          >
            <option value="ALL">All workflows</option>
            {#each workflows as wf (wf)}
              <option value={wf}>{wf}</option>
            {/each}
          </select>
        </div>
      </div>

      {#if filteredFeedRuns.length === 0}
        <div class="empty-block mono">
          No runs match the current filter. Trigger a workflow to populate telemetry.
        </div>
      {:else}
        <div class="table-wrap">
          <table class="runs-table">
            <thead>
              <tr>
                <th>Status</th>
                <th>Workflow</th>
                <th>Run ID</th>
                <th>Tasks</th>
                <th>Duration</th>
                <th>Started</th>
                <th>Note</th>
              </tr>
            </thead>
            <tbody>
              {#each filteredFeedRuns as run (run.run_id)}
                {@const isLive = !TERMINAL_STATUSES.has(run.status)}
                {@const totalNodes = graphMap[run.workflow_name]?.nodes.length}
                <tr
                  class="run-tr"
                  onclick={() => onOpenWorkflow(run.workflow_name, run.run_id)}
                >
                  <td>
                    <span class="status-pill mono status-{run.status.toLowerCase()}">
                      {run.status}
                    </span>
                  </td>
                  <td class="mono wf-cell">{run.workflow_name}</td>
                  <td class="mono muted-cell">{run.run_id}</td>
                  <td class="mono">
                    {completedNodeCount(run)}{totalNodes ? `/${totalNodes}` : ''}
                  </td>
                  <td class="mono">
                    {isLive
                      ? formatDuration(Math.max(0, nowMs - run.created_at_ms))
                      : formatDuration(run.total_duration_ms)}
                  </td>
                  <td class="mono muted-cell">
                    {formatRelative(run.created_at_ms, nowMs)}
                  </td>
                  <td class="mono note-cell" title={run.error_message ?? ''}>
                    {run.error_message ?? '—'}
                  </td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {/if}
    </article>
  </div>
</section>

<style>
  .bp-shell {
    flex: 1;
    min-height: 0;
    overflow-y: auto;
    background: var(--bg);
    padding: 24px 28px 40px;
  }

  .bp-container {
    max-width: 1420px;
    margin: 0 auto;
    display: flex;
    flex-direction: column;
    gap: 18px;
  }

  .bp-header {
    display: flex;
    align-items: flex-end;
    justify-content: space-between;
    gap: 16px;
    flex-wrap: wrap;
    padding-bottom: 4px;
  }

  .bp-title {
    margin: 0;
    font-size: 20px;
    font-weight: 600;
    letter-spacing: -0.025em;
    color: var(--text-primary);
  }

  .bp-subtitle {
    margin: 3px 0 0;
    font-size: 12.5px;
    color: var(--text-muted);
  }

  .bp-header-actions {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }

  .updated-chip {
    font-size: 11px;
    color: var(--text-muted);
    padding: 4px 8px;
  }

  .bp-btn {
    padding: 6px 12px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--surface);
    color: var(--text-primary);
    font-size: 11.5px;
    transition: border-color 120ms ease, opacity 120ms ease;
  }

  .bp-btn:hover:not(:disabled) {
    border-color: var(--accent);
  }

  .bp-btn-primary {
    border-color: var(--accent);
    background: var(--accent);
    color: var(--accent-fg);
  }

  .bp-btn:disabled {
    opacity: 0.55;
    cursor: not-allowed;
  }

  /* Row 1: KPI Cards */
  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(5, minmax(0, 1fr));
    gap: 12px;
  }

  .kpi-card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 15px 16px;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    gap: 10px;
    box-shadow: var(--shadow-sm);
    min-width: 0;
  }

  .kpi-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .kpi-label {
    font-size: 11px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    color: var(--text-muted);
  }

  .kpi-tag {
    font-size: 10px;
    padding: 1px 6px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-muted);
    white-space: nowrap;
  }

  .live-badge {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    font-size: 10px;
    padding: 1px 7px;
    border-radius: 999px;
    border: 1px solid var(--accent);
    background: var(--surface-subtle);
    color: var(--text-primary);
  }

  .live-dot {
    width: 6px;
    height: 6px;
    border-radius: 999px;
    background: var(--accent);
    animation: pulse-subtle 1.4s ease-in-out infinite;
  }

  .kpi-big {
    font-size: 30px;
    font-weight: 600;
    line-height: 1.05;
    letter-spacing: -0.03em;
    font-variant-numeric: tabular-nums;
    color: var(--text-primary);
  }

  .kpi-body-ring,
  .kpi-body-spark {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .ring-gauge {
    flex-shrink: 0;
  }

  .ring-arc {
    transition: stroke-dashoffset 280ms ease;
  }

  .mini-spark {
    flex-shrink: 0;
  }

  .kpi-foot {
    font-size: 11px;
    color: var(--text-muted);
    display: flex;
    align-items: center;
    gap: 5px;
    min-width: 0;
  }

  .truncate {
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .accent-strong {
    color: var(--text-primary);
    font-weight: 600;
  }

  .sep {
    opacity: 0.5;
  }

  /* Panels & Charts */
  .charts-grid {
    display: grid;
    grid-template-columns: 1.35fr 1fr;
    gap: 14px;
  }

  .mid-grid {
    display: grid;
    grid-template-columns: 1.15fr 1fr;
    gap: 14px;
  }

  .panel-card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 16px 18px;
    display: flex;
    flex-direction: column;
    gap: 12px;
    box-shadow: var(--shadow-sm);
    min-width: 0;
  }

  .panel-head {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 12px;
    flex-wrap: wrap;
  }

  .panel-title {
    margin: 0;
    font-size: 13.5px;
    font-weight: 600;
    letter-spacing: -0.01em;
    color: var(--text-primary);
  }

  .panel-desc {
    margin: 2px 0 0;
    font-size: 11.5px;
    color: var(--text-muted);
  }

  .seg-group {
    display: inline-flex;
    align-items: center;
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
    font-size: 10.5px;
    padding: 3px 8px;
    border-radius: 4px;
  }

  .seg-btn:hover {
    color: var(--text-primary);
  }

  .seg-btn.active {
    background: var(--accent);
    color: var(--accent-fg);
  }

  .chart-meta-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    flex-wrap: wrap;
    font-size: 10.5px;
    color: var(--text-muted);
  }

  .legend {
    display: flex;
    align-items: center;
    gap: 12px;
  }

  .legend-item {
    display: inline-flex;
    align-items: center;
    gap: 5px;
  }

  .swatch {
    width: 9px;
    height: 9px;
    border-radius: 2px;
    display: inline-block;
  }

  .swatch-ok {
    background: var(--accent);
  }

  .swatch-active {
    background: var(--accent);
    opacity: 0.4;
  }

  .swatch-fail {
    border: 1px solid var(--text-primary);
    background: repeating-linear-gradient(
      45deg,
      transparent,
      transparent 2px,
      var(--text-primary) 2px,
      var(--text-primary) 3.5px
    );
  }

  .swatch-forecast {
    background: var(--accent);
    opacity: 0.72;
  }

  .hover-readout {
    color: var(--text-primary);
    max-width: 100%;
  }

  .svg-chart-wrap {
    width: 100%;
    height: 188px;
  }

  .bar-svg {
    width: 100%;
    height: 100%;
    display: block;
    overflow: visible;
  }

  .axis-label {
    fill: var(--text-muted);
    font-size: 9.5px;
  }

  .bar-slot {
    cursor: crosshair;
  }

  .count-pill {
    font-size: 10.5px;
    padding: 2px 8px;
    border-radius: 999px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-muted);
  }

  .mini-action {
    padding: 4px 9px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-primary);
    font-size: 11px;
    white-space: nowrap;
  }

  .mini-action:hover:not(:disabled) {
    border-color: var(--accent);
  }

  .mini-action:disabled {
    opacity: 0.5;
    cursor: not-allowed;
  }

  /* Fleet Health List */
  .fleet-list,
  .upcoming-list {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }

  .fleet-row {
    display: grid;
    grid-template-columns: minmax(0, 1.5fr) auto auto auto;
    align-items: center;
    gap: 12px;
    padding: 9px 11px;
    border-radius: 6px;
    border: 1px solid var(--border);
    background: var(--bg);
  }

  .fleet-main {
    min-width: 0;
    display: flex;
    flex-direction: column;
    gap: 2px;
  }

  .wf-link {
    border: none;
    background: transparent;
    padding: 0;
    text-align: left;
    font-size: 12px;
    font-weight: 600;
    color: var(--text-primary);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .wf-link:hover {
    text-decoration: underline;
    text-underline-offset: 2px;
  }

  .wf-sub {
    font-size: 10.5px;
    color: var(--text-muted);
    display: flex;
    align-items: center;
    gap: 5px;
    flex-wrap: wrap;
  }

  .cron-inline {
    color: var(--text-primary);
  }

  .cron-inline.paused {
    color: var(--text-muted);
    text-decoration: line-through;
  }

  .streak-dots {
    display: flex;
    align-items: center;
    gap: 4px;
  }

  .streak-dot {
    width: 9px;
    height: 9px;
    padding: 0;
    border-radius: 999px;
    border: 1.5px solid var(--border);
    background: transparent;
  }

  .streak-dot.status-succeeded {
    border-color: var(--accent);
    background: var(--accent);
  }

  .streak-dot.status-failed,
  .streak-dot.status-timedout {
    border-color: var(--text-primary);
    background: var(--text-primary);
    border-radius: 2px;
  }

  .streak-dot.status-running,
  .streak-dot.status-pending {
    border-color: var(--accent);
    background: transparent;
    animation: pulse-subtle 1.2s infinite;
  }

  .streak-dot.status-cancelled {
    border-style: dashed;
    border-color: var(--text-muted);
  }

  .muted-dash {
    font-size: 11px;
    color: var(--text-muted);
  }

  .fleet-metrics {
    display: flex;
    flex-direction: column;
    align-items: flex-end;
    font-size: 11px;
    font-variant-numeric: tabular-nums;
    min-width: 56px;
  }

  .rate-val {
    color: var(--text-primary);
    font-weight: 600;
  }

  .lat-val {
    font-size: 10px;
    color: var(--text-muted);
  }

  /* Upcoming Expected Runs */
  .upcoming-row {
    display: grid;
    grid-template-columns: 88px minmax(0, 1fr) auto;
    align-items: center;
    gap: 10px;
    padding: 9px 11px;
    border-radius: 6px;
    border: 1px solid var(--border);
    background: var(--bg);
  }

  .upcoming-countdown {
    font-size: 11.5px;
    font-weight: 600;
    font-variant-numeric: tabular-nums;
    color: var(--text-primary);
    padding: 3px 7px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--surface);
    text-align: center;
    white-space: nowrap;
  }

  .upcoming-info {
    min-width: 0;
    display: flex;
    flex-direction: column;
    gap: 3px;
  }

  .upcoming-top {
    display: flex;
    align-items: center;
    gap: 7px;
    min-width: 0;
  }

  .cron-chip {
    font-size: 10px;
    padding: 1px 6px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--surface);
    color: var(--text-muted);
    white-space: nowrap;
  }

  .upcoming-sub {
    font-size: 10.5px;
    color: var(--text-muted);
    display: flex;
    align-items: center;
    gap: 5px;
  }

  .paused-footer {
    margin-top: auto;
    padding-top: 8px;
    border-top: 1px solid var(--border);
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 11px;
    color: var(--text-muted);
  }

  .text-link {
    border: none;
    background: transparent;
    color: var(--text-primary);
    font-size: 11px;
    padding: 0;
  }

  .text-link:hover {
    text-decoration: underline;
  }

  /* Recent Runs Table */
  .feed-controls {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }

  .wf-select {
    padding: 4px 8px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-primary);
    font-size: 11px;
  }

  .table-wrap {
    width: 100%;
    overflow-x: auto;
  }

  .runs-table {
    width: 100%;
    border-collapse: collapse;
    font-size: 12px;
  }

  .runs-table th {
    text-align: left;
    font-size: 10.5px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    color: var(--text-muted);
    padding: 8px 10px;
    border-bottom: 1px solid var(--border);
    white-space: nowrap;
  }

  .runs-table td {
    padding: 9px 10px;
    border-bottom: 1px solid var(--border);
    color: var(--text-primary);
    font-variant-numeric: tabular-nums;
    white-space: nowrap;
  }

  .run-tr {
    cursor: pointer;
    transition: background-color 110ms ease;
  }

  .run-tr:hover {
    background: var(--surface-subtle);
  }

  .run-tr:last-child td {
    border-bottom: none;
  }

  .wf-cell {
    font-weight: 600;
  }

  .muted-cell {
    color: var(--text-muted);
    font-size: 11px;
  }

  .note-cell {
    color: var(--text-muted);
    font-size: 11px;
    max-width: 260px;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .status-pill {
    display: inline-block;
    font-size: 10px;
    padding: 2px 7px;
    border-radius: 999px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-primary);
  }

  .status-pill.status-succeeded {
    border-color: var(--accent);
    background: var(--surface-subtle);
  }

  .status-pill.status-failed,
  .status-pill.status-timedout {
    border-color: var(--accent);
    background: var(--accent);
    color: var(--accent-fg);
  }

  .status-pill.status-running,
  .status-pill.status-pending {
    border-color: var(--accent);
    border-style: dashed;
  }

  .empty-block {
    padding: 26px 14px;
    text-align: center;
    color: var(--text-muted);
    font-size: 12px;
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 10px;
    border: 1px dashed var(--border);
    border-radius: 6px;
  }

  @media (max-width: 1160px) {
    .kpi-grid {
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }
    .charts-grid,
    .mid-grid {
      grid-template-columns: 1fr;
    }
  }

  @media (max-width: 720px) {
    .bp-shell {
      padding: 16px;
    }
    .kpi-grid {
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }
  }
</style>
