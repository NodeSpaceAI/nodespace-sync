<!--
  The Sync account card: the sign-in action, the signed-in person and workspace, "Sign in again",
  the bind-failure messages and sign-out (ADR-096 sections 5 and 7). It is the content of the
  `collaboration.entry` slot on the Labs page and of the Sync settings section.

  Signed out is a normal state: the local database works, and sign-in is offered where the
  person binds or syncs. The card has no email or password field; the browser page lists the
  identity providers. What the card shows is decided by `viewOf` (account.ts); this file only
  renders that view and calls the plugin.
-->
<script lang="ts">
  import { onMount } from 'svelte';
  import { Button, Card, CardContent, CardHeader } from '@nodespace/extension-api/ui';
  import {
    HEALTH_LABELS,
    SIGN_IN_EXPLANATION,
    SIGN_IN_TIMED_OUT,
    SIGN_IN_WAIT_MS,
    boundWorkspace,
    initialAccountState,
    onSignInEnded,
    onSignInStarted,
    onStatusEvent,
    onStatusFailed,
    onStatusRead,
    roleLabel,
    viewOf,
    type AccountState,
    type Workspace
  } from './account';
  import {
    currentStatus,
    failureText,
    listWorkspaces,
    onStatus,
    signIn,
    signOut,
    signOutAndUnbind,
    subscribeStatus
  } from './sync-api';
  import { REVIEW_FIRST_SYNC_EVENT } from './workspace-state';

  let account = $state<AccountState>(initialAccountState);
  let workspace = $state<Workspace | null>(null);
  let busy = $state(false);
  let confirmingUnbind = $state(false);
  let actionError = $state('');
  let confirmBox = $state<HTMLElement | null>(null);
  let waitTimer: ReturnType<typeof setTimeout> | undefined;

  const view = $derived(viewOf(account));
  const attempting = $derived(account.attempt);
  const signedInEmail = $derived(
    view.kind === 'signed-in' || view.kind === 'workspace-stopped' || view.kind === 'first-sync-pending'
      ? view.email
      : ''
  );

  onMount(() => {
    let unlisten: (() => void) | undefined;
    let gone = false;
    (async () => {
      try {
        // Listen first so no change between the read and the subscription is lost.
        const stop = await onStatus((status) => {
          account = onStatusEvent(account, status);
        });
        if (gone) stop();
        else unlisten = stop;
        await subscribeStatus();
        const read = await currentStatus();
        // `account` is read after the await: events that arrived meanwhile are in it.
        account = onStatusRead(account, read);
      } catch (error) {
        account = onStatusFailed(account, failureText(error));
      }
    })();
    return () => {
      gone = true;
      unlisten?.();
      clearTimeout(waitTimer);
    };
  });

  // The workspace line is read when a session appears and cleared when it goes.
  $effect(() => {
    if (signedInEmail) {
      let current = true;
      listWorkspaces()
        .then((rows) => {
          if (current) workspace = boundWorkspace(rows);
        })
        .catch(() => {
          if (current) workspace = null;
        });
      return () => {
        current = false;
      };
    }
    workspace = null;
  });

  // A sign-in the daemon never ends (it times out itself after five minutes) stops being awaited.
  $effect(() => {
    clearTimeout(waitTimer);
    if (attempting) {
      waitTimer = setTimeout(() => {
        account = onSignInEnded(account, SIGN_IN_TIMED_OUT);
      }, SIGN_IN_WAIT_MS);
    }
    return () => clearTimeout(waitTimer);
  });

  $effect(() => {
    if (confirmingUnbind) confirmBox?.focus();
  });

  async function startSignIn() {
    actionError = '';
    account = onSignInStarted(account);
    try {
      await signIn();
    } catch (error) {
      account = onSignInEnded(account, failureText(error));
    }
  }

  function stopWaiting() {
    account = onSignInEnded(account, null);
  }

  async function run(action: () => Promise<void>) {
    busy = true;
    actionError = '';
    try {
      await action();
      confirmingUnbind = false;
    } catch (error) {
      actionError = failureText(error);
    } finally {
      busy = false;
    }
  }
</script>

{#snippet signOutControls(primaryUnbind: boolean)}
  {#if confirmingUnbind}
    <div class="mt-3" role="group" aria-label="Confirm sign out and unbind" tabindex="-1" bind:this={confirmBox}>
      <p class="text-foreground m-0 mb-2 text-sm leading-relaxed" data-testid="unbind-confirm-text">
        This disconnects this database from the workspace. The database and your local-only AI chats stay on
        this device.
      </p>
      <div class="flex gap-2">
        <Button variant="destructive" size="sm" disabled={busy} onclick={() => run(signOutAndUnbind)}>
          Sign out and unbind
        </Button>
        <Button variant="outline" size="sm" disabled={busy} onclick={() => (confirmingUnbind = false)}>
          Cancel
        </Button>
      </div>
    </div>
  {:else}
    <div class="mt-3 flex flex-wrap gap-2">
      <Button variant="outline" size="sm" disabled={busy} onclick={() => run(signOut)}>Sign out</Button>
      <Button
        variant={primaryUnbind ? 'default' : 'outline'}
        size="sm"
        disabled={busy}
        onclick={() => (confirmingUnbind = true)}
      >
        Sign out and unbind
      </Button>
    </div>
    {#if !primaryUnbind}
      <p class="text-muted-foreground m-0 mt-2 text-xs leading-relaxed">
        Sign out stops syncing on this device. Sign out and unbind also disconnects this database from the
        workspace. Either way the database stays here.
      </p>
    {/if}
  {/if}
  {#if actionError}
    <p class="text-destructive m-0 mt-2 text-sm" role="alert" data-testid="account-action-error">{actionError}</p>
  {/if}
{/snippet}

<Card class="mb-4 gap-0 rounded-lg py-0" data-testid="sync-account-card" data-view={view.kind}>
  <CardHeader class="p-5 pb-2">
    <h3 class="text-foreground m-0 text-[0.9375rem] font-semibold">NodeSpace Sync</h3>
  </CardHeader>
  <CardContent class="p-5 pt-0">
    {#if view.kind === 'loading'}
      <p class="text-muted-foreground m-0 text-sm" role="status" data-testid="account-loading">Checking Sync…</p>
    {:else if view.kind === 'unavailable'}
      <p class="text-foreground m-0 text-sm leading-relaxed" data-testid="account-unavailable">
        Sync is not responding. Your local database works as usual.
      </p>
      {#if view.detail}
        <p class="text-muted-foreground m-0 mt-1 text-xs" data-testid="account-unavailable-detail">{view.detail}</p>
      {/if}
    {:else if view.kind === 'signed-out'}
      <p class="text-foreground m-0 mb-1 text-sm font-medium" data-testid="account-signed-out">
        Not signed in. Your local database is in use.
      </p>
      <p class="text-muted-foreground m-0 text-sm leading-relaxed" data-testid="account-explanation">
        {SIGN_IN_EXPLANATION}
      </p>
      <div class="mt-3"><Button size="sm" onclick={startSignIn}>Sign in</Button></div>
    {:else if view.kind === 'signing-in'}
      <p class="text-foreground m-0 text-sm font-medium" role="status" data-testid="account-signing-in">
        Waiting for you to sign in in your browser…
      </p>
      <p class="text-muted-foreground m-0 mt-1 text-sm leading-relaxed">
        Finish in the browser window that opened. Your local database stays available meanwhile.
      </p>
      <div class="mt-3 flex flex-wrap items-center gap-2">
        <Button variant="outline" size="sm" onclick={stopWaiting}>Cancel</Button>
        <span class="text-muted-foreground text-xs">
          Cancel stops waiting here; a sign-in you finish later still signs you in.
        </span>
      </div>
    {:else if view.kind === 'sign-in-failed'}
      <p class="text-destructive m-0 text-sm font-medium" role="alert" data-testid="account-sign-in-failed">
        {view.message}
      </p>
      <p class="text-muted-foreground m-0 mt-1 text-sm">Nothing was changed. Your local database is still in use.</p>
      <div class="mt-3"><Button size="sm" onclick={startSignIn}>Try again</Button></div>
    {:else if view.kind === 'bind-failed'}
      <p class="text-destructive m-0 text-sm font-medium" role="alert" data-testid="account-bind-failed" data-outcome={view.outcome}>
        {view.message}
      </p>
      <p class="text-muted-foreground m-0 mt-1 text-sm">Nothing was shared. Your local database is still in use.</p>
      <div class="mt-3"><Button size="sm" onclick={startSignIn}>Try again</Button></div>
    {:else if view.kind === 'sign-in-again'}
      <p class="text-foreground m-0 text-sm font-medium" data-testid="account-sign-in-again">
        Your sign-in has expired.
      </p>
      <p class="text-muted-foreground m-0 mt-1 text-sm leading-relaxed">
        Sign in again to resume syncing. Your database keeps working on this device meanwhile.
      </p>
      <div class="mt-3"><Button size="sm" onclick={startSignIn}>Sign in again</Button></div>
      {@render signOutControls(false)}
    {:else}
      <!-- A person is signed in: a workspace session, the first-sync wait, or a stopped workspace. -->
      <dl class="m-0 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 text-sm" data-testid="account-details">
        <dt class="text-muted-foreground">Signed in as</dt>
        <dd class="text-foreground m-0" data-testid="account-email">{view.email || 'Unknown account'}</dd>
        {#if workspace}
          <dt class="text-muted-foreground">Workspace</dt>
          <dd class="text-foreground m-0" data-testid="account-workspace">{workspace.display_name}</dd>
          <dt class="text-muted-foreground">Role</dt>
          <dd class="text-foreground m-0" data-testid="account-role">{roleLabel(workspace.role)}</dd>
        {/if}
        <dt class="text-muted-foreground">Status</dt>
        <dd class="text-foreground m-0" data-testid="account-status"><span role="status">
          {#if view.kind === 'signed-in'}
            {HEALTH_LABELS[view.health]}
          {:else if view.kind === 'first-sync-pending'}
            Waiting for you to confirm the first sync
          {:else if view.reason === 'removed'}
            Removed from the workspace
          {:else}
            Suspended
          {/if}
        </span></dd>
      </dl>
      {#if view.kind === 'signed-in' && view.health === 'problem' && view.detail}
        <p class="text-destructive m-0 mt-2 text-sm" data-testid="account-problem">{view.detail}</p>
      {:else if view.kind === 'workspace-stopped' && view.message}
        <p class="text-muted-foreground m-0 mt-2 text-sm" data-testid="account-stopped-message">{view.message}</p>
      {/if}
      {#if view.kind === 'first-sync-pending'}
        <div class="mt-3">
          <Button size="sm" onclick={() => window.dispatchEvent(new CustomEvent(REVIEW_FIRST_SYNC_EVENT))}>
            Review and confirm
          </Button>
        </div>
      {/if}
      {@render signOutControls(view.kind === 'workspace-stopped' && view.reason === 'removed')}
    {/if}
  </CardContent>
</Card>
