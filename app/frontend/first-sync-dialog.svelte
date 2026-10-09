<!--
  The first-sync confirmation (ADR-096 section 5): after a workspace is bound the daemon pushes
  nothing until the person confirms, and shows the workspace name and the number of nodes about to
  be shared with the team. It is a chrome contribution to the `app-shell-modal` slot, driven by
  the daemon's status stream. Confirm calls the plugin; Not now (or Escape, or the close button)
  keeps the database bound and shares nothing, and the daemon asks again at its next start. The
  account card offers a "Review and confirm" button to bring the dialog back meanwhile. What is shown is
  decided by workspace-state.ts; this file renders it.
-->
<script lang="ts">
  import { onMount } from 'svelte';
  import { Button, Dialog } from '@nodespace/extension-api/ui';
  import { focusNoButton } from './dialog-focus';
  import {
    FIRST_SYNC_NOT_NOW_NOTE,
    FIRST_SYNC_TITLE,
    REVIEW_FIRST_SYNC_EVENT,
    firstSyncDescription,
    firstSyncDialogOpen,
    firstSyncOnConfirmEnded,
    firstSyncOnConfirmStarted,
    firstSyncOnDismiss,
    firstSyncOnReview,
    firstSyncOnStatus,
    initialFirstSync,
    type FirstSyncState
  } from './workspace-state';
  import { confirmFirstSync, currentStatus, failureText, onStatus, subscribeStatus } from './sync-api';

  let state = $state<FirstSyncState>(initialFirstSync);
  let loaded = false;
  const keepButtonsUnfocused = (event: Event) => focusNoButton(event, 'first-sync-dialog');

  const open = $derived(firstSyncDialogOpen(state));

  onMount(() => {
    let unlisten: (() => void) | undefined;
    let gone = false;
    const review = () => {
      state = firstSyncOnReview(state);
    };
    window.addEventListener(REVIEW_FIRST_SYNC_EVENT, review);
    (async () => {
      try {
        // Listen first so no change between the read and the subscription is lost.
        const stop = await onStatus((status) => {
          loaded = true;
          state = firstSyncOnStatus(state, status);
        });
        if (gone) stop();
        else unlisten = stop;
        await subscribeStatus();
        const read = await currentStatus();
        // An event that arrived while the read was in flight is newer than the read.
        if (!loaded) state = firstSyncOnStatus(state, read);
      } catch {
        // The daemon is not reachable yet; a later status event can still open the dialog.
      }
    })();
    return () => {
      gone = true;
      unlisten?.();
      window.removeEventListener(REVIEW_FIRST_SYNC_EVENT, review);
    };
  });

  async function confirm() {
    if (state.confirming) return;
    state = firstSyncOnConfirmStarted(state);
    try {
      await confirmFirstSync();
      state = firstSyncOnConfirmEnded(state, null);
    } catch (error) {
      state = firstSyncOnConfirmEnded(state, failureText(error));
    }
  }
</script>

<Dialog.Root {open} onOpenChange={(next: boolean) => !next && (state = firstSyncOnDismiss(state))}>
  <Dialog.Content class="outline-none sm:max-w-md" data-testid="first-sync-dialog" onOpenAutoFocus={keepButtonsUnfocused}>
    <Dialog.Header>
      <Dialog.Title>{FIRST_SYNC_TITLE}</Dialog.Title>
      <Dialog.Description data-testid="first-sync-description">
        {state.prompt ? firstSyncDescription(state.prompt) : ''}
      </Dialog.Description>
    </Dialog.Header>
    <p class="text-muted-foreground m-0 text-sm leading-relaxed" data-testid="first-sync-not-now-note">
      {FIRST_SYNC_NOT_NOW_NOTE}
    </p>
    {#if state.error}
      <p class="text-destructive m-0 text-sm" role="alert" data-testid="first-sync-error">{state.error}</p>
    {/if}
    <Dialog.Footer>
      <Button variant="outline" disabled={state.confirming} onclick={() => (state = firstSyncOnDismiss(state))}>
        Not now
      </Button>
      <Button disabled={state.confirming} onclick={confirm}>
        {state.confirming ? 'Confirming…' : 'Confirm and start syncing'}
      </Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
