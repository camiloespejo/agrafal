<script lang="ts">
  interface Props {
    mode: 'trigger' | 'resume';
    workflowName: string;
    initialJson: string;
    busy: boolean;
    onClose: () => void;
    onSubmit: (payload: Record<string, unknown>, idempotencyKey?: string) => void;
  }

  let { mode, workflowName, initialJson, busy, onClose, onSubmit }: Props = $props();

  let jsonText = $state('');
  let idempotencyKey = $state('');
  let parseError = $state<string | null>(null);

  $effect(() => {
    jsonText = initialJson;
    idempotencyKey = '';
    parseError = null;
  });

  function submitPayload() {
    parseError = null;
    let parsed: unknown;
    try {
      parsed = jsonText.trim() ? JSON.parse(jsonText) : {};
    } catch (err) {
      parseError = err instanceof Error ? err.message : 'Invalid JSON syntax';
      return;
    }

    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      parseError = 'Payload must be a JSON object ({ ... }).';
      return;
    }

    onSubmit(
      parsed as Record<string, unknown>,
      mode === 'trigger' ? idempotencyKey.trim() || undefined : undefined,
    );
  }

  function handleSubmit(e: SubmitEvent) {
    e.preventDefault();
    submitPayload();
  }

  function formatJson() {
    parseError = null;
    if (!jsonText.trim()) {
      jsonText = '{}';
      return;
    }
    try {
      const parsed = JSON.parse(jsonText);
      jsonText = JSON.stringify(parsed, null, 2);
    } catch (err) {
      parseError = err instanceof Error ? err.message : 'Invalid JSON syntax';
    }
  }

  function handleTextareaKeydown(e: KeyboardEvent) {
    if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
      e.preventDefault();
      if (!busy) {
        submitPayload();
      }
    }
  }

  function handleKeydown(e: KeyboardEvent) {
    if (e.key === 'Escape') {
      onClose();
    }
  }
</script>

<svelte:window onkeydown={handleKeydown} />

<div
  class="backdrop"
  role="presentation"
  onclick={(e) => {
    if (e.target === e.currentTarget) onClose();
  }}
>
  <div
    class="modal"
    role="dialog"
    aria-modal="true"
    aria-labelledby="modal-title"
    tabindex="-1"
  >
    <div class="modal-header">
      <div>
        <h2 id="modal-title">
          {mode === 'trigger' ? `Trigger ${workflowName}` : `Resume ${workflowName}`}
        </h2>
        <p class="subtitle">
          {mode === 'trigger'
            ? 'Provide initial JSON context for this asynchronous run.'
            : 'Optionally provide JSON keys to override in the restored checkpoint context.'}
        </p>
      </div>
      <button type="button" class="close-btn mono" onclick={onClose} aria-label="Close">
        ×
      </button>
    </div>

    <form class="modal-form" onsubmit={handleSubmit}>
      {#if mode === 'trigger'}
        <label class="field">
          <span class="field-label">Idempotency Key (optional)</span>
          <input
            type="text"
            class="text-input mono"
            placeholder="e.g. order-2026-001"
            bind:value={idempotencyKey}
          />
        </label>
      {/if}

      <div class="field">
        <div class="field-header">
          <label for="run-modal-json" class="field-label">
            {mode === 'trigger' ? 'Input Context (JSON)' : 'Context Overrides (JSON)'}
          </label>
          <div class="field-tools">
            <span class="shortcut-hint mono">⌘/Ctrl+Enter</span>
            <button type="button" class="mini-btn mono" onclick={formatJson} disabled={busy}>
              Format
            </button>
          </div>
        </div>
        <textarea
          id="run-modal-json"
          class="json-input mono"
          rows="10"
          spellcheck="false"
          onkeydown={handleTextareaKeydown}
          bind:value={jsonText}
        ></textarea>
      </div>

      {#if parseError}
        <div class="error-box mono">{parseError}</div>
      {/if}

      <div class="modal-actions">
        <button type="button" class="ghost-btn" onclick={onClose} disabled={busy}>
          Cancel
        </button>
        <button type="submit" class="primary-btn" disabled={busy}>
          {#if busy}
            Submitting…
          {:else if mode === 'trigger'}
            Start Run
          {:else}
            Resume Run
          {/if}
        </button>
      </div>
    </form>
  </div>
</div>

<style>
  .backdrop {
    position: fixed;
    inset: 0;
    z-index: 50;
    background: rgba(16, 23, 20, 0.5);
    backdrop-filter: blur(2px);
    display: grid;
    place-items: center;
    padding: 20px;
  }

  .modal {
    width: 100%;
    max-width: 520px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 8px;
    box-shadow: var(--shadow-md);
    padding: 20px;
    display: flex;
    flex-direction: column;
    gap: 16px;
  }

  .modal-header {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 12px;
  }

  .modal-header h2 {
    margin: 0;
    font-size: 15px;
    font-weight: 600;
  }

  .subtitle {
    margin: 4px 0 0;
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
  }

  .close-btn:hover {
    color: var(--text-primary);
    border-color: var(--accent);
  }

  .modal-form {
    display: flex;
    flex-direction: column;
    gap: 12px;
  }

  .field {
    display: flex;
    flex-direction: column;
    gap: 5px;
  }

  .field-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .field-label {
    font-size: 11px;
    font-weight: 500;
    color: var(--text-muted);
  }

  .field-tools {
    display: flex;
    align-items: center;
    gap: 8px;
  }

  .shortcut-hint {
    font-size: 10px;
    color: var(--text-muted);
  }

  .mini-btn {
    padding: 2px 8px;
    font-size: 10.5px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-primary);
  }

  .mini-btn:hover:not(:disabled) {
    border-color: var(--accent);
  }

  .mini-btn:disabled {
    opacity: 0.5;
    cursor: not-allowed;
  }

  .text-input,
  .json-input {
    width: 100%;
    padding: 9px 10px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-primary);
    font-size: 12px;
  }

  .json-input {
    resize: vertical;
    line-height: 1.5;
  }

  .error-box {
    padding: 8px 10px;
    border-radius: 5px;
    border: 1px solid var(--accent);
    background: var(--surface-subtle);
    font-size: 11px;
    color: var(--text-primary);
  }

  .modal-actions {
    display: flex;
    justify-content: flex-end;
    gap: 8px;
    margin-top: 4px;
  }

  .ghost-btn,
  .primary-btn {
    padding: 8px 14px;
    border-radius: 5px;
    font-size: 12px;
    font-weight: 500;
  }

  .ghost-btn {
    border: 1px solid var(--border);
    background: transparent;
    color: var(--text-primary);
  }

  .ghost-btn:hover:not(:disabled) {
    border-color: var(--accent);
  }

  .primary-btn {
    border: 1px solid var(--accent);
    background: var(--accent);
    color: var(--accent-fg);
  }

  .primary-btn:disabled,
  .ghost-btn:disabled {
    opacity: 0.55;
    cursor: not-allowed;
  }
</style>
