<!--
  The bind choice (ADR-106): after the browser sign-in names a workspace the daemon asks how to bind it
  and creates, binds and shares nothing until the person answers. A person who is not the owner, and the
  owner on another device, can only create a new empty database that fills from the workspace; the
  dialog names the workspace and says the current database is kept and set aside. At the owner's first
  bind it also offers to bind the database they have, whose content then goes through the first-sync
  confirmation. Not now (or Escape, or the close button) answers nothing: the account card keeps a
  Choose button and a Cancel button. What is shown is decided by workspace-state.ts; this file renders
  it. It takes its turn with other modals (modal-turn.ts) like the first-sync confirmation.
-->
<script lang="ts">
  import { onMount } from 'svelte';
  import { Button, Dialog } from '@nodespace/extension-api/ui';
  import { focusNoButton } from './dialog-focus';
  import { keepFocusWithOtherModal, takeModalTurn } from './modal-turn';
  import {
    REVIEW_BIND_CHOICE_EVENT,
    bindChoiceDescription,
    bindChoiceDialogOpen,
    bindChoiceKeptNote,
    bindChoiceOnConfirmEnded,
    bindChoiceOnConfirmStarted,
    bindChoiceOnDismiss,
    bindChoiceOnReview,
    bindChoiceOnStatus,
    bindChoiceTitle,
    initialBindChoice,
    type BindChoice,
    type BindChoiceState
  } from './workspace-state';
  import { confirmBind, currentStatus, failureText, onStatus, subscribeStatus } from './sync-api';

  let flow = $state<BindChoiceState>(initialBindChoice);
  let loaded = false;
  const keepButtonsUnfocused = (event: Event) => focusNoButton(event, 'bind-choice-dialog');

  const open = $derived(bindChoiceDialogOpen(flow));
  let shown = $state(false);
  const turn = takeModalTurn((next) => (shown = next));
  $effect(() => turn.want(open));

  onMount(() => {
    let unlisten: (() => void) | undefined;
    let gone = false;
    const review = () => {
      flow = bindChoiceOnReview(flow);
    };
    window.addEventListener(REVIEW_BIND_CHOICE_EVENT, review);
    (async () => {
      try {
        // Listen first so no change between the read and the subscription is lost.
        const stop = await onStatus((status) => {
          loaded = true;
          flow = bindChoiceOnStatus(flow, status);
        });
        if (gone) stop();
        else unlisten = stop;
        await subscribeStatus();
        const read = await currentStatus();
        if (!loaded) flow = bindChoiceOnStatus(flow, read);
      } catch {
        // The daemon is not reachable yet; a later status event can still open the dialog.
      }
    })();
    return () => {
      gone = true;
      unlisten?.();
      window.removeEventListener(REVIEW_BIND_CHOICE_EVENT, review);
      turn.dispose();
    };
  });

  async function answer(choice: BindChoice) {
    if (flow.confirming) return;
    flow = bindChoiceOnConfirmStarted(flow);
    try {
      await confirmBind(choice);
      flow = bindChoiceOnConfirmEnded(flow, null);
    } catch (error) {
      flow = bindChoiceOnConfirmEnded(flow, failureText(error));
    }
  }
</script>

<Dialog.Root open={shown} onOpenChange={(next: boolean) => !next && (flow = bindChoiceOnDismiss(flow))}>
  <Dialog.Content
    class="outline-none sm:max-w-md"
    data-testid="bind-choice-dialog"
    data-sync-chrome-modal=""
    showCloseButton={!flow.confirming}
    escapeKeydownBehavior={flow.confirming ? 'ignore' : 'close'}
    interactOutsideBehavior={flow.confirming ? 'ignore' : 'close'}
    onOpenAutoFocus={keepButtonsUnfocused}
    onCloseAutoFocus={keepFocusWithOtherModal}
  >
    {#if flow.prompt}
      <Dialog.Header>
        <Dialog.Title>{bindChoiceTitle(flow.prompt)}</Dialog.Title>
        <Dialog.Description data-testid="bind-choice-description">
          {bindChoiceDescription(flow.prompt)}
        </Dialog.Description>
      </Dialog.Header>
      <p class="text-muted-foreground m-0 text-sm leading-relaxed" data-testid="bind-choice-kept-note">
        {bindChoiceKeptNote(flow.prompt)}
      </p>
    {/if}
    {#if flow.error}
      <p class="text-destructive m-0 text-sm" role="alert" data-testid="bind-choice-error">{flow.error}</p>
    {/if}
    <Dialog.Footer>
      <Button variant="outline" disabled={flow.confirming} onclick={() => (flow = bindChoiceOnDismiss(flow))}>
        Not now
      </Button>
      {#if flow.prompt?.ownerFirstBind}
        <Button variant="outline" disabled={flow.confirming} onclick={() => answer('use_current')}>
          Use my current database
        </Button>
      {/if}
      <Button disabled={flow.confirming} onclick={() => answer('start_fresh')}>
        {flow.confirming ? 'Working…' : 'Create a new database'}
      </Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
