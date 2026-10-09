<!--
  The first-launch prompt (ADR-084 section 2): once, when the app starts signed out, it explains
  that syncing needs a NodeSpace account and that the workspace owner or an admin adds the
  person's email address in the app, and offers to sign in. It is a chrome contribution to the
  `app-shell-modal` slot. "Not now" keeps the local database; the choice is remembered on this
  device so the prompt does not return on every launch (the Sync card in settings stays).
-->
<script lang="ts">
  import { onMount } from 'svelte';
  import { Button, Dialog } from '@nodespace/extension-api/ui';
  import { focusNoButton } from './dialog-focus';
  import { FIRST_LAUNCH_SEEN_KEY, SIGN_IN_EXPLANATION, viewOfStatus, type SyncStatus } from './account';
  import { currentStatus, onStatus, signIn, subscribeStatus } from './sync-api';

  let open = $state(false);
  let failure = $state('');
  const keepButtonsUnfocused = (event: Event) => focusNoButton(event, 'first-launch-prompt');

  function seen(): boolean {
    try {
      return localStorage.getItem(FIRST_LAUNCH_SEEN_KEY) === '1';
    } catch {
      return false;
    }
  }

  function remember() {
    try {
      localStorage.setItem(FIRST_LAUNCH_SEEN_KEY, '1');
    } catch {
      // Storage may be unavailable; the prompt then shows again next launch.
    }
  }

  let shownOnce = false;
  let starting = $state(false);

  function consider(status: SyncStatus | null) {
    if (shownOnce || seen()) return;
    if (viewOfStatus(status).kind === 'signed-out') {
      shownOnce = true;
      open = true;
    }
  }

  onMount(() => {
    if (seen()) return;
    let unlisten: (() => void) | undefined;
    let gone = false;
    (async () => {
      try {
        // The daemon may not be up yet at launch: act on the first signed-out report, whenever it comes.
        const stop = await onStatus(consider);
        if (gone) stop();
        else unlisten = stop;
        await subscribeStatus();
        consider(await currentStatus());
      } catch {
        // The daemon is not reachable yet; a later status event can still open the prompt.
      }
    })();
    return () => {
      gone = true;
      unlisten?.();
    };
  });

  function dismiss() {
    remember();
    open = false;
  }

  async function startSignIn() {
    if (starting) return;
    starting = true;
    failure = '';
    try {
      await signIn();
      dismiss();
    } catch (error) {
      failure = typeof error === 'string' ? error : String(error);
    } finally {
      starting = false;
    }
  }
</script>

<Dialog.Root bind:open onOpenChange={(next: boolean) => !next && remember()}>
  <Dialog.Content class="outline-none sm:max-w-md" data-testid="first-launch-prompt" onOpenAutoFocus={keepButtonsUnfocused}>
    <Dialog.Header>
      <Dialog.Title>Sign in to sync</Dialog.Title>
      <Dialog.Description>{SIGN_IN_EXPLANATION}</Dialog.Description>
    </Dialog.Header>
    {#if failure}
      <p class="text-destructive m-0 text-sm" role="alert" data-testid="first-launch-failure">{failure}</p>
    {/if}
    <Dialog.Footer>
      <Button variant="outline" onclick={dismiss}>Not now</Button>
      <Button disabled={starting} onclick={startSignIn}>Sign in</Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
