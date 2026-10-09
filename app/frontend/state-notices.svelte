<!--
  The ambient workspace-state notices, a chrome contribution to the `app-shell-overlay` slot: the
  removed and suspended states from the daemon's status stream (never polled here), and the
  conflict toast. Removed carries "Sign out and unbind", which asks the same confirmation as the account card. Suspended says the local database keeps
  working and that Sync checks again by itself, and clears when the status returns to active.
  The conflict toast merges a burst into one toast. What is shown is decided by
  workspace-state.ts; this file renders it.
-->
<script lang="ts">
  import { onMount } from 'svelte';
  import { Button } from '@nodespace/extension-api/ui';
  import {
    dismissToast,
    expireToast,
    initialToaster,
    noticeOf,
    onConflictEvent,
    TOAST_VISIBLE_MS,
    toastLines,
    type ConflictToaster
  } from './workspace-state';
  import UnbindConfirm from './unbind-confirm.svelte';
  import type { SyncStatus } from './account';
  import {
    currentStatus,
    failureText,
    onConflict,
    onStatus,
    signOutAndUnbind,
    subscribeConflicts,
    subscribeStatus
  } from './sync-api';

  let status = $state<SyncStatus | null>(null);
  let suspendedDismissed = $state(false);
  let toaster = $state<ConflictToaster>(initialToaster);
  let busy = $state(false);
  let confirmingUnbind = $state(false);
  let actionError = $state('');
  let loaded = false;
  let hideTimer: ReturnType<typeof setTimeout> | undefined;

  const notice = $derived(noticeOf(status));
  const lines = $derived(toastLines(toaster));
  const showNotice = $derived(notice !== null && !(notice.kind === 'suspended' && suspendedDismissed));
  const showToast = $derived(toaster.visible && lines.length > 0);

  function setStatus(next: SyncStatus | null) {
    status = next;
    const kind = noticeOf(next)?.kind;
    // A dismissed suspended notice returns with the next suspension, and the unbind error goes with the state.
    if (kind !== 'suspended') suspendedDismissed = false;
    if (!kind) actionError = '';
    if (kind !== 'removed') confirmingUnbind = false;
  }

  onMount(() => {
    const unlisten: Array<() => void> = [];
    let gone = false;
    const keep = (stop: () => void) => (gone ? stop() : unlisten.push(stop));
    (async () => {
      try {
        keep(
          await onStatus((next) => {
            loaded = true;
            setStatus(next);
          })
        );
        keep(await onConflict((event) => (toaster = onConflictEvent(toaster, event, Date.now()))));
        await Promise.all([subscribeStatus(), subscribeConflicts()]);
        const read = await currentStatus();
        if (!loaded) setStatus(read);
      } catch {
        // The daemon is not reachable yet; later events still arrive once the plugin is linked.
      }
    })();
    return () => {
      gone = true;
      for (const stop of unlisten) stop();
      clearTimeout(hideTimer);
    };
  });

  // The toast hides itself once its burst has been quiet for a while.
  $effect(() => {
    clearTimeout(hideTimer);
    const last = toaster.lastAt;
    if (toaster.visible && last !== null) {
      hideTimer = setTimeout(() => (toaster = expireToast(toaster, Date.now())), Math.max(0, last + TOAST_VISIBLE_MS - Date.now()));
    }
    return () => clearTimeout(hideTimer);
  });

  async function unbind() {
    busy = true;
    actionError = '';
    try {
      await signOutAndUnbind();
      confirmingUnbind = false;
    } catch (error) {
      actionError = failureText(error);
    } finally {
      busy = false;
    }
  }
</script>

{#if showNotice || showToast}
<div class="flex w-[22rem] max-w-[calc(100vw-1.5rem)] flex-col gap-2" data-testid="sync-state-notices">
  {#if notice && showNotice}
    <section
      class="bg-card text-card-foreground border-border rounded-lg border p-3 text-sm shadow-md"
      aria-label={notice.kind === 'removed' ? 'Removed from workspace' : 'Sync suspended'}
      data-testid="workspace-notice"
      data-kind={notice.kind}
    >
      <p class="m-0 font-medium" role={notice.kind === 'removed' ? 'alert' : 'status'} data-testid="workspace-notice-message">
        {notice.message}
      </p>
      <p class="text-muted-foreground m-0 mt-1 text-xs leading-relaxed" data-testid="workspace-notice-note">{notice.note}</p>
      {#if notice.kind === 'removed' && confirmingUnbind}
        <UnbindConfirm {busy} onconfirm={unbind} oncancel={() => (confirmingUnbind = false)} />
      {:else}
        <div class="mt-2 flex gap-2">
          {#if notice.kind === 'removed'}
            <Button size="sm" disabled={busy} onclick={() => (confirmingUnbind = true)}>Sign out and unbind</Button>
          {:else}
            <Button variant="outline" size="sm" onclick={() => (suspendedDismissed = true)}>Dismiss</Button>
          {/if}
        </div>
      {/if}
      {#if actionError}
        <p class="text-destructive m-0 mt-2 text-xs" role="alert" data-testid="workspace-notice-error">{actionError}</p>
      {/if}
    </section>
  {/if}
  {#if showToast}
    <section
      class="bg-card text-card-foreground border-border rounded-lg border p-3 text-sm shadow-md"
      aria-label="Sync conflict"
      data-testid="conflict-toast"
    >
      <div role="status">
        {#each lines as line (line)}
          <p class="m-0 leading-relaxed" data-testid="conflict-toast-line">{line}</p>
        {/each}
      </div>
      <div class="mt-2">
        <Button variant="outline" size="sm" onclick={() => (toaster = dismissToast(toaster))}>Dismiss</Button>
      </div>
    </section>
  {/if}
</div>
{/if}
