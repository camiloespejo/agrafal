<script lang="ts">
  import {
    ApiError,
    createSchedule,
    deleteSchedule,
    listSchedules,
    listWatermarks,
    pauseSchedule,
    resumeSchedule,
    setWatermark,
  } from '../api';
  import type { OpsDrawerTab, ScheduleRecord, WatermarkRecord } from '../types';

  interface Props {
    open: boolean;
    initialTab?: OpsDrawerTab;
    workflows: string[];
    selectedWorkflow: string | null;
    onClose: () => void;
    onNotify: (msg: string) => void;
    onAuthError?: () => void;
  }

  const CRON_PRESETS = ['@every_minute', '@hourly', '@daily'] as const;

  let {
    open,
    initialTab = 'schedules',
    workflows,
    selectedWorkflow,
    onClose,
    onNotify,
    onAuthError,
  }: Props = $props();

  let activeTab = $state<OpsDrawerTab>('schedules');

  // Schedules state
  let schedules = $state<ScheduleRecord[]>([]);
  let loadingSchedules = $state(false);
  let schedulesError = $state<string | null>(null);
  let scheduleFilter = $state<'all' | 'current'>('all');
  let busyScheduleId = $state<string | null>(null);

  // New schedule form state
  let newSchedWorkflow = $state('');
  let newSchedCron = $state('@hourly');
  let newSchedInputText = $state('{}');
  let newSchedPaused = $state(false);
  let newSchedError = $state<string | null>(null);
  let creatingSchedule = $state(false);

  // Watermarks state
  let watermarkWorkflow = $state('');
  let watermarks = $state<WatermarkRecord[]>([]);
  let loadingWatermarks = $state(false);
  let watermarksError = $state<string | null>(null);

  // Inline watermark edit state
  let editingKey = $state<string | null>(null);
  let editingValue = $state('');
  let savingEdit = $state(false);

  // Upsert watermark form state
  let upsertKey = $state('');
  let upsertValue = $state('');
  let upsertError = $state<string | null>(null);
  let upsertingWatermark = $state(false);

  // Non-reactive request guards
  let wasOpen = false;
  let schedReqSeq = 0;
  let wmReqSeq = 0;

  const filteredSchedules = $derived(
    scheduleFilter === 'current' && selectedWorkflow
      ? schedules.filter((s) => s.workflow_name === selectedWorkflow)
      : schedules,
  );

  function handleApiError(err: unknown, fallback: string): string {
    if (err instanceof ApiError && err.status === 401) {
      onAuthError?.();
    }
    return err instanceof Error ? err.message : fallback;
  }

  async function loadSchedules() {
    const seq = ++schedReqSeq;
    loadingSchedules = true;
    schedulesError = null;
    try {
      const data = await listSchedules();
      if (seq === schedReqSeq) {
        schedules = data;
      }
    } catch (err) {
      if (seq === schedReqSeq) {
        schedulesError = handleApiError(err, 'Failed to load schedules');
      }
    } finally {
      if (seq === schedReqSeq) {
        loadingSchedules = false;
      }
    }
  }

  async function loadWatermarks(workflow: string) {
    if (!workflow) {
      watermarks = [];
      watermarksError = null;
      return;
    }
    const seq = ++wmReqSeq;
    loadingWatermarks = true;
    watermarksError = null;
    try {
      const data = await listWatermarks(workflow);
      if (seq === wmReqSeq) {
        watermarks = data;
      }
    } catch (err) {
      if (seq === wmReqSeq) {
        watermarksError = handleApiError(err, 'Failed to load watermarks');
      }
    } finally {
      if (seq === wmReqSeq) {
        loadingWatermarks = false;
      }
    }
  }

  $effect(() => {
    if (open && !wasOpen) {
      wasOpen = true;
      activeTab = initialTab ?? 'schedules';
      const defaultWf = selectedWorkflow ?? workflows[0] ?? '';
      newSchedWorkflow = defaultWf;
      watermarkWorkflow = defaultWf;
      if (!selectedWorkflow) {
        scheduleFilter = 'all';
      }
      editingKey = null;
      newSchedError = null;
      upsertError = null;
      void loadSchedules();
      if (defaultWf) {
        void loadWatermarks(defaultWf);
      } else {
        watermarks = [];
      }
    } else if (!open && wasOpen) {
      wasOpen = false;
      editingKey = null;
    }
  });

  $effect(() => {
    if (open && initialTab) {
      activeTab = initialTab;
    }
  });

  async function handleTogglePause(record: ScheduleRecord) {
    busyScheduleId = record.id;
    schedulesError = null;
    try {
      const updated = record.paused
        ? await resumeSchedule(record.id)
        : await pauseSchedule(record.id);
      schedules = schedules.map((item) => (item.id === updated.id ? updated : item));
      onNotify(
        updated.paused
          ? `Paused schedule ${updated.id}`
          : `Resumed schedule ${updated.id}`,
      );
    } catch (err) {
      schedulesError = handleApiError(err, 'Failed to update schedule');
    } finally {
      busyScheduleId = null;
    }
  }

  async function handleDeleteSchedule(record: ScheduleRecord) {
    busyScheduleId = record.id;
    schedulesError = null;
    try {
      await deleteSchedule(record.id);
      schedules = schedules.filter((item) => item.id !== record.id);
      onNotify(`Deleted schedule ${record.id}`);
    } catch (err) {
      schedulesError = handleApiError(err, 'Failed to delete schedule');
    } finally {
      busyScheduleId = null;
    }
  }

  async function handleCreateSchedule(e: SubmitEvent) {
    e.preventDefault();
    newSchedError = null;

    const workflowName = newSchedWorkflow.trim();
    if (!workflowName) {
      newSchedError = 'Select a workflow.';
      return;
    }

    const cronExpr = newSchedCron.trim();
    if (!cronExpr) {
      newSchedError = 'Enter a cron expression or preset.';
      return;
    }

    let parsedInput: Record<string, unknown> = {};
    const trimmedJson = newSchedInputText.trim();
    if (trimmedJson.length > 0) {
      let raw: unknown;
      try {
        raw = JSON.parse(trimmedJson);
      } catch (err) {
        newSchedError = err instanceof Error ? err.message : 'Invalid JSON input';
        return;
      }
      if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
        newSchedError = 'Schedule input must be a JSON object ({ ... }).';
        return;
      }
      parsedInput = raw as Record<string, unknown>;
    }

    creatingSchedule = true;
    try {
      const created = await createSchedule({
        workflow_name: workflowName,
        cron: cronExpr,
        input: parsedInput,
        paused: newSchedPaused,
      });
      schedules = [...schedules, created].sort((a, b) => a.id.localeCompare(b.id));
      newSchedInputText = '{}';
      newSchedPaused = false;
      onNotify(`Created schedule ${created.id} (${created.cron})`);
    } catch (err) {
      newSchedError = handleApiError(err, 'Failed to create schedule');
    } finally {
      creatingSchedule = false;
    }
  }

  function startEditWatermark(record: WatermarkRecord) {
    editingKey = record.cursor_key;
    editingValue = record.cursor_value;
    watermarksError = null;
  }

  function cancelEditWatermark() {
    editingKey = null;
    editingValue = '';
  }

  async function saveEditWatermark(cursorKey: string) {
    if (!watermarkWorkflow) return;
    savingEdit = true;
    watermarksError = null;
    try {
      const updated = await setWatermark(watermarkWorkflow, cursorKey, editingValue);
      watermarks = watermarks.map((item) =>
        item.cursor_key === updated.cursor_key ? updated : item,
      );
      editingKey = null;
      editingValue = '';
      onNotify(`Updated watermark ${updated.cursor_key}`);
    } catch (err) {
      watermarksError = handleApiError(err, 'Failed to update watermark');
    } finally {
      savingEdit = false;
    }
  }

  async function handleUpsertWatermark(e: SubmitEvent) {
    e.preventDefault();
    upsertError = null;

    if (!watermarkWorkflow) {
      upsertError = 'Select a workflow first.';
      return;
    }
    const key = upsertKey.trim();
    if (!key) {
      upsertError = 'Cursor key is required.';
      return;
    }

    upsertingWatermark = true;
    try {
      const saved = await setWatermark(watermarkWorkflow, key, upsertValue);
      const exists = watermarks.some((item) => item.cursor_key === saved.cursor_key);
      watermarks = exists
        ? watermarks.map((item) => (item.cursor_key === saved.cursor_key ? saved : item))
        : [...watermarks, saved].sort((a, b) => a.cursor_key.localeCompare(b.cursor_key));
      upsertKey = '';
      upsertValue = '';
      onNotify(`Saved watermark ${saved.cursor_key}`);
    } catch (err) {
      upsertError = handleApiError(err, 'Failed to save watermark');
    } finally {
      upsertingWatermark = false;
    }
  }

  function handleWatermarkWorkflowChange(e: Event) {
    const target = e.currentTarget as HTMLSelectElement;
    watermarkWorkflow = target.value;
    editingKey = null;
    upsertError = null;
    void loadWatermarks(watermarkWorkflow);
  }

  function handleKeydown(e: KeyboardEvent) {
    if (!open) return;
    if (e.key === 'Escape') {
      if (editingKey !== null) {
        e.preventDefault();
        cancelEditWatermark();
        return;
      }
      e.preventDefault();
      onClose();
    }
  }

  function formatTimestamp(ms: number | null): string {
    if (ms === null) return '—';
    return new Date(ms).toLocaleString([], {
      month: 'short',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false,
    });
  }

  function hasNonEmptyInput(input: Record<string, unknown>): boolean {
    return Object.keys(input).length > 0;
  }
</script>

<svelte:window onkeydown={handleKeydown} />

{#if open}
  <div
    class="backdrop"
    role="presentation"
    onclick={(e) => {
      if (e.target === e.currentTarget) onClose();
    }}
  >
    <div
      class="drawer"
      role="dialog"
      aria-modal="true"
      aria-labelledby="ops-drawer-title"
      tabindex="-1"
    >
      <header class="drawer-header">
        <div>
          <h2 id="ops-drawer-title">Operations</h2>
          <p class="subtitle">Manage recurring schedules and workflow watermarks.</p>
        </div>
        <button type="button" class="close-btn mono" onclick={onClose} aria-label="Close drawer">
          ×
        </button>
      </header>

      <div class="tabs" role="tablist">
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === 'schedules'}
          class="tab"
          class:active={activeTab === 'schedules'}
          onclick={() => (activeTab = 'schedules')}
        >
          Schedules
          <span class="tab-count mono">{schedules.length}</span>
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === 'watermarks'}
          class="tab"
          class:active={activeTab === 'watermarks'}
          onclick={() => (activeTab = 'watermarks')}
        >
          Watermarks
          <span class="tab-count mono">{watermarks.length}</span>
        </button>
      </div>

      <div class="drawer-body">
        {#if activeTab === 'schedules'}
          <div class="toolbar">
            <div class="segmented" role="group" aria-label="Schedule filter">
              <button
                type="button"
                class="seg-btn"
                class:active={scheduleFilter === 'all'}
                onclick={() => (scheduleFilter = 'all')}
              >
                All
              </button>
              <button
                type="button"
                class="seg-btn"
                class:active={scheduleFilter === 'current'}
                disabled={!selectedWorkflow}
                onclick={() => (scheduleFilter = 'current')}
              >
                {selectedWorkflow ? selectedWorkflow : 'Current'}
              </button>
            </div>

            <button
              type="button"
              class="mini-btn"
              onclick={() => void loadSchedules()}
              disabled={loadingSchedules}
            >
              {loadingSchedules ? 'Loading…' : 'Refresh'}
            </button>
          </div>

          {#if schedulesError}
            <div class="error-box mono" role="alert">{schedulesError}</div>
          {/if}

          <section class="section">
            <div class="section-title">
              Active &amp; Paused Schedules ({filteredSchedules.length})
            </div>

            {#if loadingSchedules && schedules.length === 0}
              <div class="empty-note">Loading schedules…</div>
            {:else if filteredSchedules.length === 0}
              <div class="empty-note">
                {scheduleFilter === 'current' && selectedWorkflow
                  ? `No schedules registered for ${selectedWorkflow}.`
                  : 'No recurring schedules yet. Create one below.'}
              </div>
            {:else}
              <ul class="item-list">
                {#each filteredSchedules as sched (sched.id)}
                  {@const isBusy = busyScheduleId === sched.id}
                  <li class="item-card">
                    <div class="card-top">
                      <div class="card-title-group">
                        <span class="card-title">{sched.workflow_name}</span>
                        <span class="card-id mono">{sched.id}</span>
                      </div>
                      <span class="badge mono" class:paused={sched.paused}>
                        {sched.paused ? 'paused' : 'active'}
                      </span>
                    </div>

                    <div class="cron-line mono">{sched.cron}</div>

                    <dl class="meta-grid">
                      <dt>Triggers</dt>
                      <dd class="mono">{sched.trigger_count}</dd>
                      <dt>Last triggered</dt>
                      <dd class="mono">{formatTimestamp(sched.last_triggered_at_ms)}</dd>
                      <dt>Last run</dt>
                      <dd class="mono">
                        {sched.last_run_id ? sched.last_run_id : '—'}
                      </dd>
                    </dl>

                    {#if hasNonEmptyInput(sched.input)}
                      <pre class="input-preview mono">{JSON.stringify(sched.input)}</pre>
                    {/if}

                    <div class="card-actions">
                      <button
                        type="button"
                        class="mini-btn"
                        disabled={isBusy}
                        onclick={() => void handleTogglePause(sched)}
                      >
                        {sched.paused ? 'Resume' : 'Pause'}
                      </button>
                      <button
                        type="button"
                        class="mini-btn"
                        disabled={isBusy}
                        onclick={() => void handleDeleteSchedule(sched)}
                      >
                        Delete
                      </button>
                    </div>
                  </li>
                {/each}
              </ul>
            {/if}
          </section>

          <section class="section">
            <div class="section-title">New Schedule</div>
            <form class="form" onsubmit={handleCreateSchedule}>
              <label class="field">
                <span class="field-label">Workflow</span>
                <select
                  class="select-input"
                  bind:value={newSchedWorkflow}
                  disabled={workflows.length === 0 || creatingSchedule}
                >
                  {#if workflows.length === 0}
                    <option value="">No workflows available</option>
                  {:else}
                    {#each workflows as wf (wf)}
                      <option value={wf}>{wf}</option>
                    {/each}
                  {/if}
                </select>
              </label>

              <div class="field">
                <label for="ops-cron-input" class="field-label">
                  Cron expression (5-field UTC or preset)
                </label>
                <div class="preset-row">
                  {#each CRON_PRESETS as preset (preset)}
                    <button
                      type="button"
                      class="preset-btn mono"
                      class:active={newSchedCron.trim() === preset}
                      onclick={() => (newSchedCron = preset)}
                    >
                      {preset}
                    </button>
                  {/each}
                </div>
                <input
                  id="ops-cron-input"
                  type="text"
                  class="text-input mono"
                  placeholder="*/5 * * * *"
                  spellcheck="false"
                  bind:value={newSchedCron}
                  disabled={creatingSchedule}
                />
              </div>

              <label class="field">
                <span class="field-label">Input Context (optional JSON)</span>
                <textarea
                  class="json-input mono"
                  rows="3"
                  spellcheck="false"
                  bind:value={newSchedInputText}
                  disabled={creatingSchedule}
                ></textarea>
              </label>

              <label class="checkbox-row">
                <input
                  type="checkbox"
                  bind:checked={newSchedPaused}
                  disabled={creatingSchedule}
                />
                <span>Start paused</span>
              </label>

              {#if newSchedError}
                <div class="error-box mono" role="alert">{newSchedError}</div>
              {/if}

              <button
                type="submit"
                class="primary-btn"
                disabled={creatingSchedule || workflows.length === 0}
              >
                {creatingSchedule ? 'Creating…' : 'Create Schedule'}
              </button>
            </form>
          </section>
        {:else}
          <div class="toolbar">
            <select
              class="select-input toolbar-select"
              aria-label="Workflow for watermarks"
              value={watermarkWorkflow}
              onchange={handleWatermarkWorkflowChange}
              disabled={workflows.length === 0}
            >
              {#if workflows.length === 0}
                <option value="">No workflows loaded</option>
              {:else}
                {#each workflows as wf (wf)}
                  <option value={wf}>{wf}</option>
                {/each}
              {/if}
            </select>

            <button
              type="button"
              class="mini-btn"
              onclick={() => void loadWatermarks(watermarkWorkflow)}
              disabled={loadingWatermarks || !watermarkWorkflow}
            >
              {loadingWatermarks ? 'Loading…' : 'Refresh'}
            </button>
          </div>

          {#if watermarksError}
            <div class="error-box mono" role="alert">{watermarksError}</div>
          {/if}

          {#if !watermarkWorkflow}
            <div class="empty-note">
              Select a workflow to inspect and update its incremental watermarks.
            </div>
          {:else}
            <section class="section">
              <div class="section-title">
                Watermarks for {watermarkWorkflow} ({watermarks.length})
              </div>

              {#if loadingWatermarks && watermarks.length === 0}
                <div class="empty-note">Loading watermarks…</div>
              {:else if watermarks.length === 0}
                <div class="empty-note">
                  No watermarks stored for this workflow yet.
                </div>
              {:else}
                <ul class="item-list">
                  {#each watermarks as wm (wm.cursor_key)}
                    <li class="item-card">
                      <div class="card-top">
                        <span class="wm-key mono">{wm.cursor_key}</span>
                        <span class="wm-time mono">{formatTimestamp(wm.updated_at_ms)}</span>
                      </div>

                      {#if editingKey === wm.cursor_key}
                        <form
                          class="inline-edit"
                          onsubmit={(e) => {
                            e.preventDefault();
                            void saveEditWatermark(wm.cursor_key);
                          }}
                        >
                          <input
                            type="text"
                            class="text-input mono"
                            aria-label={`Edit cursor value for ${wm.cursor_key}`}
                            bind:value={editingValue}
                            disabled={savingEdit}
                          />
                          <div class="inline-edit-actions">
                            <button
                              type="button"
                              class="mini-btn"
                              onclick={cancelEditWatermark}
                              disabled={savingEdit}
                            >
                              Cancel
                            </button>
                            <button
                              type="submit"
                              class="mini-primary-btn"
                              disabled={savingEdit}
                            >
                              {savingEdit ? 'Saving…' : 'Save'}
                            </button>
                          </div>
                        </form>
                      {:else}
                        <button
                          type="button"
                          class="wm-value-btn mono"
                          title="Click to edit cursor value"
                          onclick={() => startEditWatermark(wm)}
                        >
                          <span class="wm-value-text">{wm.cursor_value || '""'}</span>
                          <span class="edit-hint">Edit</span>
                        </button>
                      {/if}
                    </li>
                  {/each}
                </ul>
              {/if}
            </section>

            <section class="section">
              <div class="section-title">Upsert Watermark</div>
              <form class="form" onsubmit={handleUpsertWatermark}>
                <label class="field">
                  <span class="field-label">Cursor Key</span>
                  <input
                    type="text"
                    class="text-input mono"
                    placeholder="e.g. last_event_id"
                    spellcheck="false"
                    bind:value={upsertKey}
                    disabled={upsertingWatermark}
                  />
                </label>

                <label class="field">
                  <span class="field-label">Cursor Value</span>
                  <input
                    type="text"
                    class="text-input mono"
                    placeholder="e.g. 2026-01-01T00:00:00Z"
                    spellcheck="false"
                    bind:value={upsertValue}
                    disabled={upsertingWatermark}
                  />
                </label>

                {#if upsertError}
                  <div class="error-box mono" role="alert">{upsertError}</div>
                {/if}

                <button
                  type="submit"
                  class="primary-btn"
                  disabled={upsertingWatermark || !watermarkWorkflow}
                >
                  {upsertingWatermark ? 'Saving…' : 'Upsert Watermark'}
                </button>
              </form>
            </section>
          {/if}
        {/if}
      </div>
    </div>
  </div>
{/if}

<style>
  .backdrop {
    position: fixed;
    inset: 0;
    z-index: 45;
    background: rgba(16, 23, 20, 0.42);
    backdrop-filter: blur(2px);
    display: flex;
    justify-content: flex-end;
  }

  .drawer {
    width: min(460px, 100vw);
    height: 100%;
    background: var(--surface);
    border-left: 1px solid var(--border);
    box-shadow: var(--shadow-md);
    display: flex;
    flex-direction: column;
  }

  .drawer-header {
    padding: 16px 18px 12px;
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 12px;
  }

  .drawer-header h2 {
    margin: 0;
    font-size: 15px;
    font-weight: 600;
    color: var(--text-primary);
  }

  .subtitle {
    margin: 3px 0 0;
    font-size: 12px;
    color: var(--text-muted);
  }

  .close-btn {
    border: 1px solid var(--border);
    background: transparent;
    color: var(--text-muted);
    width: 26px;
    height: 26px;
    border-radius: 4px;
    font-size: 16px;
    line-height: 1;
    flex-shrink: 0;
  }

  .close-btn:hover {
    color: var(--text-primary);
    border-color: var(--accent);
  }

  .tabs {
    display: flex;
    border-bottom: 1px solid var(--border);
    padding: 0 18px;
    gap: 18px;
  }

  .tab {
    position: relative;
    border: none;
    background: transparent;
    padding: 10px 2px;
    font-size: 12px;
    font-weight: 500;
    color: var(--text-muted);
    display: flex;
    align-items: center;
    gap: 6px;
  }

  .tab:hover,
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

  .drawer-body {
    flex: 1;
    overflow-y: auto;
    padding: 16px 18px 24px;
    display: flex;
    flex-direction: column;
    gap: 16px;
  }

  .toolbar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
  }

  .toolbar-select {
    flex: 1;
    min-width: 0;
  }

  .segmented {
    display: inline-flex;
    border: 1px solid var(--border);
    border-radius: 5px;
    background: var(--bg);
    padding: 2px;
    gap: 2px;
    min-width: 0;
    max-width: 75%;
  }

  .seg-btn {
    border: none;
    background: transparent;
    color: var(--text-muted);
    font-size: 11px;
    font-weight: 500;
    padding: 4px 9px;
    border-radius: 4px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .seg-btn.active {
    background: var(--accent);
    color: var(--accent-fg);
  }

  .seg-btn:disabled {
    opacity: 0.45;
    cursor: not-allowed;
  }

  .section {
    display: flex;
    flex-direction: column;
    gap: 10px;
    padding-bottom: 16px;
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

  .empty-note {
    font-size: 12px;
    color: var(--text-muted);
    padding: 10px 12px;
    border: 1px dashed var(--border);
    border-radius: 5px;
    background: var(--bg);
  }

  .item-list {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 10px;
  }

  .item-card {
    padding: 11px 12px;
    border-radius: 6px;
    border: 1px solid var(--border);
    background: var(--bg);
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .card-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .card-title-group {
    display: flex;
    align-items: baseline;
    gap: 7px;
    min-width: 0;
  }

  .card-title {
    font-size: 12.5px;
    font-weight: 600;
    color: var(--text-primary);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .card-id {
    font-size: 10.5px;
    color: var(--text-muted);
    flex-shrink: 0;
  }

  .badge {
    font-size: 10px;
    font-weight: 500;
    padding: 2px 7px;
    border-radius: 999px;
    border: 1px solid var(--accent);
    background: var(--accent);
    color: var(--accent-fg);
    flex-shrink: 0;
  }

  .badge.paused {
    border-color: var(--border);
    background: var(--surface-subtle);
    color: var(--text-muted);
  }

  .cron-line {
    font-size: 11.5px;
    color: var(--text-primary);
    padding: 4px 8px;
    border-radius: 4px;
    background: var(--surface-subtle);
    border: 1px solid var(--border);
    align-self: flex-start;
  }

  .meta-grid {
    margin: 0;
    display: grid;
    grid-template-columns: auto 1fr;
    row-gap: 4px;
    column-gap: 12px;
    font-size: 11px;
  }

  .meta-grid dt {
    color: var(--text-muted);
  }

  .meta-grid dd {
    margin: 0;
    color: var(--text-primary);
    text-align: right;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .input-preview {
    margin: 0;
    padding: 6px 8px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--surface);
    font-size: 10.5px;
    color: var(--text-muted);
    overflow-x: auto;
    white-space: pre-wrap;
    word-break: break-word;
  }

  .card-actions {
    display: flex;
    justify-content: flex-end;
    gap: 6px;
    padding-top: 2px;
  }

  .wm-key {
    font-size: 12px;
    font-weight: 600;
    color: var(--text-primary);
    word-break: break-word;
  }

  .wm-time {
    font-size: 10px;
    color: var(--text-muted);
    flex-shrink: 0;
  }

  .wm-value-btn {
    width: 100%;
    text-align: left;
    padding: 7px 9px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--surface);
    color: var(--text-primary);
    font-size: 11.5px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .wm-value-btn:hover {
    border-color: var(--accent);
  }

  .wm-value-text {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    min-width: 0;
  }

  .edit-hint {
    font-family: inherit;
    font-size: 10px;
    color: var(--text-muted);
    flex-shrink: 0;
  }

  .inline-edit {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }

  .inline-edit-actions {
    display: flex;
    justify-content: flex-end;
    gap: 6px;
  }

  .form {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }

  .field {
    display: flex;
    flex-direction: column;
    gap: 5px;
  }

  .field-label {
    font-size: 11px;
    font-weight: 500;
    color: var(--text-muted);
  }

  .preset-row {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }

  .preset-btn {
    padding: 3px 8px;
    font-size: 10.5px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-muted);
  }

  .preset-btn:hover {
    color: var(--text-primary);
    border-color: var(--accent);
  }

  .preset-btn.active {
    background: var(--accent);
    border-color: var(--accent);
    color: var(--accent-fg);
  }

  .text-input,
  .select-input,
  .json-input {
    width: 100%;
    padding: 8px 10px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-primary);
    font-size: 12px;
  }

  .select-input:focus-visible {
    outline: 2px solid var(--accent);
    outline-offset: 1px;
  }

  .json-input {
    resize: vertical;
    line-height: 1.45;
  }

  .checkbox-row {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    font-size: 12px;
    color: var(--text-muted);
    cursor: pointer;
    align-self: flex-start;
  }

  .error-box {
    padding: 8px 10px;
    border-radius: 5px;
    border: 1px solid var(--accent);
    background: var(--surface-subtle);
    font-size: 11px;
    color: var(--text-primary);
    word-break: break-word;
  }

  .mini-btn,
  .mini-primary-btn {
    padding: 4px 10px;
    font-size: 11px;
    font-weight: 500;
    border-radius: 4px;
    flex-shrink: 0;
  }

  .mini-btn {
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-primary);
  }

  .mini-btn:hover:not(:disabled) {
    border-color: var(--accent);
  }

  .mini-primary-btn {
    border: 1px solid var(--accent);
    background: var(--accent);
    color: var(--accent-fg);
  }

  .primary-btn {
    padding: 8px 14px;
    border-radius: 5px;
    border: 1px solid var(--accent);
    background: var(--accent);
    color: var(--accent-fg);
    font-size: 12px;
    font-weight: 500;
    align-self: flex-start;
  }

  .mini-btn:disabled,
  .mini-primary-btn:disabled,
  .primary-btn:disabled {
    opacity: 0.5;
    cursor: not-allowed;
  }
</style>
