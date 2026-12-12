<script lang="ts">
  import { getApiKey, hasApiKey, setApiKey } from '../api';

  interface Props {
    open: boolean;
    reason?: string | null;
    onClose: () => void;
    onSaved: (hasKey: boolean) => void;
  }

  let { open, reason = null, onClose, onSaved }: Props = $props();

  let keyInput = $state('');
  let revealed = $state(false);
  let storedHasKey = $state(false);

  $effect(() => {
    if (open) {
      keyInput = getApiKey();
      storedHasKey = hasApiKey();
      revealed = false;
    }
  });

  function handleSave(e: SubmitEvent) {
    e.preventDefault();
    setApiKey(keyInput);
    onSaved(hasApiKey());
  }

  function handleClear() {
    setApiKey('');
    keyInput = '';
    storedHasKey = false;
    onSaved(hasApiKey());
  }

  function handleKeydown(e: KeyboardEvent) {
    if (open && e.key === 'Escape') {
      e.preventDefault();
      onClose();
    }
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
      class="modal"
      role="dialog"
      aria-modal="true"
      aria-labelledby="api-key-dialog-title"
      tabindex="-1"
    >
      <div class="modal-header">
        <div>
          <h2 id="api-key-dialog-title">API Key</h2>
          <p class="subtitle">
            Stored in session storage for this browser tab and sent via <code class="mono">X-API-Key</code>.
          </p>
        </div>
        <button type="button" class="close-btn mono" onclick={onClose} aria-label="Close">
          ×
        </button>
      </div>

      {#if reason}
        <div class="reason-box" role="alert">
          <div class="reason-label mono">AUTHENTICATION REQUIRED</div>
          <div class="reason-text">{reason}</div>
        </div>
      {/if}

      <form class="modal-form" onsubmit={handleSave}>
        <div class="field">
          <label for="agrafal-api-key-input" class="field-label mono">AGRAFAL_API_KEY</label>
          <div class="input-row">
            <input
              id="agrafal-api-key-input"
              type={revealed ? 'text' : 'password'}
              class="text-input mono"
              placeholder="Enter API key"
              autocomplete="off"
              spellcheck="false"
              bind:value={keyInput}
            />
            <button
              type="button"
              class="reveal-btn mono"
              onclick={() => (revealed = !revealed)}
              aria-label={revealed ? 'Hide API key' : 'Show API key'}
            >
              {revealed ? 'Hide' : 'Show'}
            </button>
          </div>
        </div>

        <div class="modal-actions">
          <button
            type="button"
            class="ghost-btn"
            onclick={handleClear}
            disabled={!storedHasKey && keyInput.trim().length === 0}
          >
            Clear
          </button>
          <div class="right-actions">
            <button type="button" class="ghost-btn" onclick={onClose}>
              Cancel
            </button>
            <button type="submit" class="primary-btn">
              Save
            </button>
          </div>
        </div>
      </form>
    </div>
  </div>
{/if}

<style>
  .backdrop {
    position: fixed;
    inset: 0;
    z-index: 60;
    background: rgba(16, 23, 20, 0.5);
    backdrop-filter: blur(2px);
    display: grid;
    place-items: center;
    padding: 20px;
  }

  .modal {
    width: 100%;
    max-width: 440px;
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
    color: var(--text-primary);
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
    flex-shrink: 0;
  }

  .close-btn:hover {
    color: var(--text-primary);
    border-color: var(--accent);
  }

  .reason-box {
    padding: 9px 11px;
    border-radius: 5px;
    border: 1px solid var(--accent);
    background: var(--surface-subtle);
    display: flex;
    flex-direction: column;
    gap: 3px;
  }

  .reason-label {
    font-size: 9.5px;
    font-weight: 600;
    letter-spacing: 0.08em;
    color: var(--text-muted);
  }

  .reason-text {
    font-size: 12px;
    color: var(--text-primary);
  }

  .modal-form {
    display: flex;
    flex-direction: column;
    gap: 14px;
  }

  .field {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }

  .field-label {
    font-size: 11px;
    font-weight: 500;
    color: var(--text-muted);
  }

  .input-row {
    display: flex;
    gap: 6px;
  }

  .text-input {
    flex: 1;
    min-width: 0;
    padding: 9px 10px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--text-primary);
    font-size: 12px;
  }

  .reveal-btn {
    padding: 0 11px;
    border-radius: 5px;
    border: 1px solid var(--border);
    background: var(--surface-subtle);
    color: var(--text-primary);
    font-size: 11px;
    flex-shrink: 0;
  }

  .reveal-btn:hover {
    border-color: var(--accent);
  }

  .modal-actions {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    margin-top: 2px;
  }

  .right-actions {
    display: flex;
    align-items: center;
    gap: 8px;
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
    opacity: 0.5;
    cursor: not-allowed;
  }
</style>
