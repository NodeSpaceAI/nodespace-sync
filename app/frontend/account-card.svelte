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
    SIGN_IN_NEEDS_SERVICE,
    SIGN_IN_TIMED_OUT,
    SYNC_NO_ANSWER,
    SYNC_UNAVAILABLE_TEXT,
    SIGN_IN_WAIT_MS,
    WORKSPACE_STATUS_LABELS,
    boundWorkspace,
    CONNECTING_HOLD_OFF_MS,
    holdingOff,
    noHold,
    stepHold,
    viewShown,
    initialAccountState,
    onSignInEnded,
    onSignInStarted,
    onStatusEvent,
    onStatusFailed,
    onStatusRead,
    onStatusRechecked,
    offersSignIn,
    otherWorkspaces,
    roleLabel,
    viewOf,
    workspaceAction,
    type AccountState,
    type Hold,
    type Workspace
  } from './account';
  import {
    currentStatus,
    cancelSignIn,
    failureText,
    listWorkspaces,
    onStatus,
    signIn,
    signOut,
    signOutAndUnbind,
    subscribeStatus,
    switchWorkspace
  } from './sync-api';
  import UnbindConfirm from './unbind-confirm.svelte';
  import { REVIEW_BIND_CHOICE_EVENT, REVIEW_FIRST_SYNC_EVENT } from './workspace-state';

  let account = $state<AccountState>(initialAccountState);
  let workspaces = $state<Workspace[]>([]);
  // Bumped to read the workspaces again after an action that changes them.
  let workspacesStamp = $state(0);
  let busy = $state(false);
  let confirmingUnbind = $state(false);
  let actionError = $state('');
  let waitTimer: ReturnType<typeof setTimeout> | undefined;

  const current = $derived(viewOf(account));
  // A steady session that drops to Connecting keeps showing its status for a moment: a routine
  // socket close would otherwise flash Connecting. The wait ends early when anything else arrives.
  let hold = $state.raw<Hold>(noHold);
  let holdTimer: ReturnType<typeof setTimeout> | undefined;
  $effect(() => {
    const next = stepHold(hold, current);
    if (next.steady !== hold.steady || next.expired !== hold.expired) hold = next;
    clearTimeout(holdTimer);
    if (holdingOff(next, current)) {
      holdTimer = setTimeout(() => (hold = { ...hold, expired: true }), CONNECTING_HOLD_OFF_MS);
    }
    return () => clearTimeout(holdTimer);
  });
  const view = $derived(viewShown(hold, current));
  const attempting = $derived(account.attempt);
  const workspace = $derived(boundWorkspace(workspaces));
  const others = $derived(otherWorkspaces(workspaces));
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

  // The workspace rows are read when a session appears, when the daemon's state moves (a sign-in
  // to another workspace, a switch) and after an action here; they are cleared when the session goes.
  $effect(() => {
    void workspacesStamp;
    void account.status?.state_name;
    if (signedInEmail) {
      let current = true;
      listWorkspaces()
        .then((rows) => {
          if (current) workspaces = Array.isArray(rows) ? rows : [];
        })
        .catch(() => {
          // A read that fails while the session is down (the list needs the cloud) keeps the last
          // good rows; they are cleared only when the session goes (below).
        });
      return () => {
        current = false;
      };
    }
    workspaces = [];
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

  async function startSignIn() {
    actionError = '';
    account = onSignInStarted(account);
    try {
      await signIn();
    } catch (error) {
      account = onSignInEnded(account, failureText(error));
    }
  }

  // The unavailable view's actions. The card also recovers by itself: the plugin forwards the
  // daemon's status as soon as core connects it, and again when a lost daemon comes back.
  let checking = $state(false);
  // Shown in the unavailable view only, and cleared when the card leaves it.
  let serviceNote = $state('');
  $effect(() => {
    if (view.kind !== 'unavailable') serviceNote = '';
  });

  /** Reads the status again; whether the Sync service answered (a read with no status is no answer). */
  async function checkAgain(): Promise<boolean> {
    checking = true;
    serviceNote = '';
    const before = account.status;
    try {
      const read = await currentStatus();
      // An event that arrived during the read is the service answering, whatever the read says.
      if (account.status !== before) return true;
      if (read === null) {
        account = onStatusFailed(account, SYNC_NO_ANSWER);
        return false;
      }
      account = onStatusRechecked(account, read, before);
      return true;
    } catch (error) {
      if (account.status !== before) return true;
      account = onStatusFailed(account, failureText(error));
      return false;
    } finally {
      checking = false;
    }
  }

  /** Sign in from the unavailable view: only once the service answers, and only if the card then offers it. */
  async function signInWhenAnswering() {
    if (!(await checkAgain())) {
      serviceNote = SIGN_IN_NEEDS_SERVICE;
      return;
    }
    if (offersSignIn(viewOf(account))) await startSignIn();
  }

  async function switchTo(databaseId: string) {
    await run(async () => {
      try {
        await switchWorkspace(databaseId);
      } finally {
        workspacesStamp += 1;
      }
    });
  }

  async function stopWaiting() {
    account = onSignInEnded(account, null);
    try {
      await cancelSignIn();
    } catch (error) {
      actionError = failureText(error);
    }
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
    <UnbindConfirm {busy} onconfirm={() => run(signOutAndUnbind)} oncancel={() => (confirmingUnbind = false)} />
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
        Sign out stops syncing on this device for all your workspaces. Sign out and unbind also disconnects this
        database from its workspace. Either way the databases stay here.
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
        {SYNC_UNAVAILABLE_TEXT}
      </p>
      {#if view.detail}
        <p class="text-muted-foreground m-0 mt-1 text-xs" data-testid="account-unavailable-detail">{view.detail}</p>
      {/if}
      <div class="mt-3 flex flex-wrap gap-2">
        <Button size="sm" disabled={checking} onclick={signInWhenAnswering}>Sign in</Button>
        <Button variant="outline" size="sm" disabled={checking} onclick={checkAgain}>Try again</Button>
      </div>
      {#if serviceNote}
        <p class="text-destructive m-0 mt-2 text-sm" role="alert" data-testid="account-service-note">{serviceNote}</p>
      {/if}
    {:else if view.kind === 'signed-out'}
      <p class="text-foreground m-0 mb-1 text-sm font-medium" data-testid="account-signed-out">
        Not signed in. Your local database is in use.
      </p>
      <p class="text-muted-foreground m-0 text-sm leading-relaxed" data-testid="account-explanation">
        {SIGN_IN_EXPLANATION}
      </p>
      <div class="mt-3"><Button size="sm" onclick={startSignIn}>Sign in</Button></div>
      {#if actionError}
        <p class="text-destructive m-0 mt-2 text-sm" role="alert" data-testid="account-action-error">{actionError}</p>
      {/if}
    {:else if view.kind === 'signing-in'}
      <p class="text-foreground m-0 text-sm font-medium" role="status" data-testid="account-signing-in">
        Waiting for you to sign in in your browser…
      </p>
      <p class="text-muted-foreground m-0 mt-1 text-sm leading-relaxed">
        Finish in the browser window that opened. Your local database stays available meanwhile.
      </p>
      <div class="mt-3 flex flex-wrap items-center gap-2">
        <Button variant="outline" size="sm" onclick={stopWaiting}>Cancel</Button>
        <span class="text-muted-foreground text-xs">Cancel ends this sign-in if it has not finished yet.</span>
      </div>
    {:else if view.kind === 'bind-choice-pending'}
      <p class="text-foreground m-0 text-sm font-medium" role="status" data-testid="account-bind-choice">
        Waiting for you to choose how to set up {view.workspaceName ? `"${view.workspaceName}"` : 'this workspace'}…
      </p>
      <p class="text-muted-foreground m-0 mt-1 text-sm leading-relaxed">
        Nothing is created or shared until you choose. Your current database stays as it is.
      </p>
      <div class="mt-3 flex flex-wrap items-center gap-2">
        <Button size="sm" onclick={() => window.dispatchEvent(new CustomEvent(REVIEW_BIND_CHOICE_EVENT))}>Choose</Button>
        <Button variant="outline" size="sm" onclick={stopWaiting}>Cancel</Button>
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
    {:else if view.kind === 'sign-in-refused'}
      <p class="text-destructive m-0 text-sm font-medium" role="alert" data-testid="account-sign-in-refused" data-refusal={view.refusal}>
        {view.message}
      </p>
      <p class="text-muted-foreground m-0 mt-1 text-sm">Nothing was changed. Your local database is still in use.</p>
      <div class="mt-3"><Button size="sm" onclick={startSignIn}>Sign in</Button></div>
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
        {/if}
        {#if workspace && view.kind !== 'workspace-stopped'}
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
      {/if}
      {#if others.length > 0}
        <div class="mt-4" data-testid="account-workspaces">
          <h4 class="text-foreground m-0 mb-1 text-sm font-medium">Your other workspaces</h4>
          <ul class="m-0 list-none p-0">
            {#each others as other (other.tenant_schema)}
              {@const action = workspaceAction(other)}
              <li class="flex items-center justify-between gap-2 py-1 text-sm" data-testid="account-workspace-row" data-schema={other.tenant_schema}>
                <span class="text-foreground">
                  {other.display_name}
                  <span class="text-muted-foreground text-xs">
                    {roleLabel(other.role)}{WORKSPACE_STATUS_LABELS[other.status] ? `, ${WORKSPACE_STATUS_LABELS[other.status]}` : ''}
                  </span>
                </span>
                {#if action === 'switch'}
                  <Button variant="outline" size="sm" disabled={busy || attempting} onclick={() => switchTo(other.database_id)}>Switch</Button>
                {:else if action === 'sign-in'}
                  <Button variant="outline" size="sm" disabled={busy || attempting} onclick={startSignIn}>Sign in</Button>
                {/if}
              </li>
            {/each}
          </ul>
        </div>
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
