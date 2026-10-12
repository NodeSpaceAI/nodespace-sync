<!--
  The first-sync confirmation (ADR-096 section 5): after a workspace is bound the daemon pushes
  nothing until the person confirms, and shows the workspace name and the number of nodes about to
  be shared with the team. It is a chrome contribution to the `app-shell-modal` slot, driven by
  the daemon's status stream. Confirm calls the plugin; Not now (or Escape, or the close button)
  keeps the database bound and shares nothing, and the daemon asks again at its next start. The
  account card offers a "Review and confirm" button to bring the dialog back meanwhile. What is shown is
  decided by workspace-state.ts; this file renders it. While Confirm is being sent the dialog cannot be
  closed (no Escape, outside click or close button): core's dialog would close itself and the reason
  of a failed send would then have no place to be shown. It takes its turn with other modals
  (modal-turn.ts): it waits while core's first-launch wizard or any other modal is on screen and
  steps aside, still unanswered, if one appears; when it is the only one it is a modal consent gate.
-->
<script lang="ts">
  import { onMount } from 'svelte';
  import { Button, Dialog } from '@nodespace/extension-api/ui';
  import { focusNoButton } from './dialog-focus';
  import { keepFocusWithOtherModal, takeModalTurn } from './modal-turn';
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

  let flow = $state<FirstSyncState>(initialFirstSync);
  let loaded = false;
  const keepButtonsUnfocused = (event: Event) => focusNoButton(event, 'first-sync-dialog');

  /** Whether the dialog wants to be open; it is shown (`shown`) when it is also its turn. */
  const open = $derived(firstSyncDialogOpen(flow));
  let shown = $state(false);
  const turn = takeModalTurn((next) => (shown = next));
  $effect(() => turn.want(open));

  onMount(() => {
    let unlisten: (() => void) | undefined;
    let gone = false;
    const review = () => {
      flow = firstSyncOnReview(flow);
    };
    window.addEventListener(REVIEW_FIRST_SYNC_EVENT, review);
    (async () => {
      try {
        // Listen first so no change between the read and the subscription is lost.
        const stop = await onStatus((status) => {
          loaded = true;
          flow = firstSyncOnStatus(flow, status);
        });
        if (gone) stop();
        else unlisten = stop;
        await subscribeStatus();
        const read = await currentStatus();
        // An event that arrived while the read was in flight is newer than the read.
        if (!loaded) flow = firstSyncOnStatus(flow, read);
      } catch {
        // The daemon is not reachable yet; a later status event can still open the dialog.
      }
    })();
    return () => {
      gone = true;
      unlisten?.();
      window.removeEventListener(REVIEW_FIRST_SYNC_EVENT, review);
      turn.dispose();
    };
  });

  async function confirm() {
    if (flow.confirming) return;
    flow = firstSyncOnConfirmStarted(flow);
    try {
      await confirmFirstSync();
      flow = firstSyncOnConfirmEnded(flow, null);
    } catch (error) {
      flow = firstSyncOnConfirmEnded(flow, failureText(error));
    }
  }
</script>

<Dialog.Root open={shown} onOpenChange={(next: boolean) => !next && (flow = firstSyncOnDismiss(flow))}>
  <Dialog.Content
    class="outline-none sm:max-w-md"
    data-testid="first-sync-dialog"
    data-sync-chrome-modal=""
    showCloseButton={!flow.confirming}
    escapeKeydownBehavior={flow.confirming ? 'ignore' : 'close'}
    interactOutsideBehavior={flow.confirming ? 'ignore' : 'close'}
    onOpenAutoFocus={keepButtonsUnfocused}
    onCloseAutoFocus={keepFocusWithOtherModal}
  >
    <Dialog.Header>
      <Dialog.Title>{FIRST_SYNC_TITLE}</Dialog.Title>
      <Dialog.Description data-testid="first-sync-description">
        {flow.prompt ? firstSyncDescription(flow.prompt) : ''}
      </Dialog.Description>
    </Dialog.Header>
    <p class="text-muted-foreground m-0 text-sm leading-relaxed" data-testid="first-sync-not-now-note">
      {FIRST_SYNC_NOT_NOW_NOTE}
    </p>
    {#if flow.error}
      <p class="text-destructive m-0 text-sm" role="alert" data-testid="first-sync-error">{flow.error}</p>
    {/if}
    <Dialog.Footer>
      <Button variant="outline" disabled={flow.confirming} onclick={() => (flow = firstSyncOnDismiss(flow))}>
        Not now
      </Button>
      <Button disabled={flow.confirming} onclick={confirm}>
        {flow.confirming ? 'Confirming…' : 'Confirm and start syncing'}
      </Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
