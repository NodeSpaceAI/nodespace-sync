<!--
  The People section of the Sync settings (ADR-096 section 5): who is in the workspace, with Add
  person, Remove and (owner only) a role change. Rendered for the owner and tenant admins; for a
  plain member, an unknown role or no session it renders nothing at all.

  The database enforces every rule; this component only hides the controls the signed-in role may
  not use. What each role sees is decided by people.ts, and a refusal that still arrives is shown
  as the database's own text. The list is never edited locally: after a change it is read again.
-->
<script lang="ts">
  import { onMount, untrack } from 'svelte';
  import { Button, Input } from '@nodespace/extension-api/ui';
  import { initialAccountState, onStatusEvent, onStatusFailed, onStatusRead, viewOf, type AccountState } from './account';
  import {
    ADD_EXPLANATION,
    addableRoles,
    addedNotice,
    checkEmail,
    composeCachedView,
    composeRefresh,
    composeView,
    mayPollIntents,
    mayRefresh,
    readdRole,
    REFRESH_INTERVAL_MS,
    initialPeopleState,
    INTENT_POLL_MS,
    isBusy,
    onActionDone,
    onActionRefused,
    onActionStarted,
    onLoaded,
    otherRole,
    removeConfirmation,
    REMOVED_NOTICE,
    roleConfirmation,
    ROLE_CHANGED_NOTICE,
    roleName,
    rowActions,
    type AddableRole,
    type Loaded,
    type PeopleState,
    type PersonEntry,
    type PersonRow
  } from './people';
  import {
    autoDismiss,
    describeIntent,
    needsAttention,
    newlyApplied,
    offlineBanner,
    overlayFor,
    overlayNote,
    pendingAdds,
    visibleIntents,
    type IntentEntry
  } from './people-queue';
  import {
    addPerson,
    cancelIntent,
    confirmIntent,
    currentStatus,
    discardIntent,
    getCachedPeople,
    listIntents,
    failureText,
    listPeople,
    listTenantMembers,
    onStatus,
    removePerson,
    setPersonRole,
    subscribeStatus
  } from './sync-api';

  let account = $state<AccountState>(initialAccountState);
  let people = $state<PeopleState>(initialPeopleState);
  let emailInput = $state('');
  let roleInput = $state<AddableRole>('member');
  let emailError = $state('');
  let confirming = $state<{ kind: 'remove' | 'role'; row: PersonRow; to?: AddableRole } | null>(null);
  let confirmBox = $state<HTMLElement | null>(null);
  /** The changes saved on this device, read from the daemon (never edited here). */
  let intents = $state<IntentEntry[]>([]);
  /** The saved change a Cancel, Send anyway, Discard or Dismiss is in flight for: one at a time. */
  let pendingIntent = $state<string | null>(null);
  /** When the list was last read from the workspace itself (ms), for the age of a list kept while it cannot be reached. */
  let lastGoodAt: number | undefined;
  /** Applied changes already on screen for one read: marked as seen on the next. */
  let shownApplied = new Set<string>();

  const accountView = $derived(viewOf(account));
  const signedInEmail = $derived(accountView.kind === 'signed-in' ? accountView.email : '');
  const view = $derived(people.view);
  const viewer = $derived(view.kind === 'ready' || view.kind === 'failed' ? view.viewer : null);
  // Controls only for a list the database served: a refused list offers none.
  const roles = $derived(view.kind === 'ready' ? addableRoles(view.viewer) : []);
  const busy = $derived(isBusy(people));

  onMount(() => {
    let unlisten: (() => void) | undefined;
    let gone = false;
    (async () => {
      try {
        const stop = await onStatus((status) => {
          account = onStatusEvent(account, status);
          refresh();
        });
        if (gone) stop();
        else unlisten = stop;
        await subscribeStatus();
        account = onStatusRead(account, await currentStatus());
      } catch (error) {
        account = onStatusFailed(account, failureText(error));
      }
    })();
    return () => {
      gone = true;
      unlisten?.();
    };
  });

  /** A read replaced by a newer one is dropped, so a slow answer never overwrites a fresh list. */
  let generation = 0;

  async function attempt<T>(call: () => Promise<T>): Promise<Loaded<T>> {
    try {
      return { ok: true, value: await call() };
    } catch (error) {
      return { ok: false, message: failureText(error) };
    }
  }

  // A foreground read or a background refresh is running: another refresh does not start.
  let inFlight = false;

  async function load(email: string, background = false) {
    const mine = ++generation;
    if (!email) {
      people = onLoaded(people, { kind: 'hidden' });
      return;
    }
    // A reply that is not a list is a failed read: the role stays unknown and nothing is shown.
    const asList = <T,>(read: Loaded<T[]>): Loaded<T[]> =>
      read.ok && !Array.isArray(read.value) ? { ok: false, message: 'Unexpected reply.' } : read;
    inFlight = true;
    try {
      const members = asList(await attempt(listTenantMembers));
      // Only an owner or an admin asks for the list: for anyone else the call is never made.
      const first = composeView(email, members, null);
      let next = first;
      let list: Loaded<PersonEntry[]> | null = null;
      if (first.kind === 'loading') {
        list = asList(await attempt(listPeople));
        next = composeView(email, members, list);
      } else if (!members.ok && !background) {
        // The workspace could not be reached: the last good read, with its age, if there is one.
        const cachedRead = await attempt(getCachedPeople);
        next = (cachedRead.ok ? composeCachedView(email, cachedRead.value) : null) ?? first;
      }
      if (mine === generation) {
        if (background) {
          // A failed refresh keeps the rows; an open confirmation stays (it is checked against the list when confirmed).
          people = onLoaded(people, composeRefresh(people.view, email, members, list, lastGoodAt));
          if (members.ok && (list === null || list.ok) && people.view.kind === 'ready') lastGoodAt = Date.now();
        } else {
          people = onLoaded(people, next);
          if (next.kind === 'ready' && next.asOf === undefined) lastGoodAt = Date.now();
          // A confirmation belongs to the list it was opened on.
          confirming = null;
        }
      }
    } finally {
      if (mine === generation) inFlight = false;
    }
  }

  /** Bumped when the account changes: a read begun for the old account is dropped when it returns. */
  let intentsGeneration = 0;
  let intentsInFlight = -1;

  /** Reads the saved changes; a change that just went through brings a re-read of the list, and an applied one already shown is marked as seen. */
  async function loadIntents() {
    if (!signedInEmail) return;
    const mine = intentsGeneration;
    if (intentsInFlight === mine) return;
    intentsInFlight = mine;
    try {
      const read = await attempt(listIntents);
      if (mine !== intentsGeneration || !read.ok || !Array.isArray(read.value)) return;
      const before = intents;
      intents = read.value;
      if (newlyApplied(before, intents)) refresh();
      for (const id of autoDismiss(intents, shownApplied)) {
        shownApplied.delete(id);
        try {
          await discardIntent(id);
        } catch {
          // Seen again on the next read.
        }
        if (mine !== intentsGeneration) return;
      }
      for (const i of intents) if (i.state === 'applied' && !i.result_shown) shownApplied.add(i.intent_id);
    } finally {
      if (intentsInFlight === mine) intentsInFlight = -1;
    }
  }

  /** Cancel, send anyway, drop or dismiss one saved change; the daemon's refusal text is shown as it is. */
  async function intentAction(call: (id: string) => Promise<unknown>, id: string) {
    if (pendingIntent !== null) return;
    pendingIntent = id;
    people = { ...people, error: null, notice: null };
    const who = signedInEmail;
    try {
      await call(id);
    } catch (error) {
      if (who === signedInEmail) people = onActionRefused(people, failureText(error));
    } finally {
      pendingIntent = null;
    }
    await loadIntents();
    refresh();
  }

  const nameOf = (i: IntentEntry): string => {
    const row = view.kind === 'ready' ? view.rows.find((r) => r.personId !== null && r.personId === i.target_person_id) : undefined;
    return row?.email ? row.email : 'this person';
  };
  const lines = $derived(visibleIntents(intents).map((i) => ({ intent: i, line: describeIntent(i, nameOf, Date.now()) })));
  const attention = $derived(needsAttention(intents));
  const adds = $derived(view.kind === 'ready' ? pendingAdds(view.rows, intents) : []);

  /** Reads the list again while the section is open, so a person who signed in shows as active. */
  function refresh() {
    const visible = typeof document === 'undefined' || document.visibilityState !== 'hidden';
    if (!mayRefresh(people, inFlight, visible, signedInEmail)) return;
    void load(signedInEmail, true);
  }

  onMount(() => {
    const timer = setInterval(refresh, REFRESH_INTERVAL_MS);
    const intentTimer = setInterval(() => {
      const visible = typeof document === 'undefined' || document.visibilityState !== 'hidden';
      if (mayPollIntents(people.view, visible)) void loadIntents();
    }, INTENT_POLL_MS);
    window.addEventListener('focus', refresh);
    document.addEventListener('visibilitychange', refresh);
    return () => {
      clearInterval(timer);
      clearInterval(intentTimer);
      window.removeEventListener('focus', refresh);
      document.removeEventListener('visibilitychange', refresh);
    };
  });

  $effect(() => {
    const email = signedInEmail;
    // Only the address is a dependency: the reset and the reads must not re-run this effect.
    untrack(() => {
      people = initialPeopleState;
      confirming = null;
      emailInput = '';
      emailError = '';
      intents = [];
      pendingIntent = null;
      lastGoodAt = undefined;
      intentsGeneration++;
      shownApplied = new Set();
      load(email);
      void loadIntents();
    });
  });

  $effect(() => {
    if (confirming) confirmBox?.focus();
  });

  $effect(() => {
    if (!roles.includes(roleInput)) roleInput = 'member';
  });

  async function act<T>(kind: 'add' | 'remove' | 'role', email: string, call: () => Promise<T>, notice: (result: T) => string, onOk?: () => void): Promise<void> {
    people = onActionStarted(people, kind, email);
    const who = signedInEmail;
    try {
      const result = await call();
      if (who !== signedInEmail) return;
      people = onActionDone(people, notice(result));
      onOk?.();
      // Confirmed by the database, then shown: the list is read again, not edited.
      await load(signedInEmail);
      await loadIntents();
    } catch (error) {
      if (who !== signedInEmail) return;
      people = onActionRefused(people, failureText(error));
      // A refusal may mean the rules changed since the list was read: read it again.
      await load(signedInEmail);
      await loadIntents();
    }
  }

  async function addWithRole(email: string, role: AddableRole, onOk?: () => void) {
    await act('add', email, () => addPerson(email, role), addedNotice, onOk);
  }

  async function submitAdd(event: Event) {
    event.preventDefault();
    if (busy) return;
    const checked = checkEmail(emailInput);
    if (!checked.ok) {
      emailError = checked.message;
      return;
    }
    emailError = '';
    const role = roles.includes(roleInput) ? roleInput : 'member';
    await addWithRole(checked.email, role, () => {
      emailInput = '';
      roleInput = 'member';
    });
  }

  // Adds the removed person again, in the role the row shows, through the same call as Add person;
  // the database says whether it was a re-add, and the list is read again afterwards. The form is left as it is.
  async function addAgain(row: PersonRow) {
    if (busy || !row.email) return;
    emailError = '';
    await addWithRole(row.email, readdRole(row, roles));
  }

  async function confirmed() {
    const pending = confirming;
    if (!pending) return;
    confirming = null;
    // Act only if the row is still offered this action in the list as it is now.
    if (view.kind !== 'ready') return;
    // The same person in the same role: same address, person id and role as when the confirmation opened.
    const current = view.rows.find((r) => r.email === pending.row.email && r.personId === pending.row.personId && r.role === pending.row.role);
    if (!current) return;
    const offered = rowActions(view.viewer, current);
    if (pending.kind === 'remove' ? !offered.remove : !offered.changeRole) return;
    if (pending.kind === 'remove') {
      await act('remove', pending.row.email, () => removePerson(pending.row.email), (r) => REMOVED_NOTICE(pending.row.email, r));
    } else if (pending.to && pending.row.personId) {
      const to = pending.to;
      const personId = pending.row.personId;
      await act('role', pending.row.email, () => setPersonRole(personId, to), (r) => ROLE_CHANGED_NOTICE(pending.row.email, to, r));
    }
  }
</script>

<!-- Escape leaves the open confirmation the way Cancel does; nothing is sent. -->
<svelte:window onkeydown={(e) => { if (e.key === 'Escape' && !e.defaultPrevented && confirming) confirming = null; }} />

{#if view.kind === 'ready' || view.kind === 'failed'}
  <section class="mt-6 mb-6" data-testid="people-section" data-viewer={view.viewer}>
    <h3 class="text-foreground m-0 mb-1 text-[0.9375rem] font-semibold">People</h3>
    <p class="text-muted-foreground m-0 mb-4 text-sm leading-relaxed" data-testid="people-explanation">
      {ADD_EXPLANATION}
    </p>

    {#if people.notice}
      <p class="text-foreground m-0 mb-3 text-sm" role="status" data-testid="people-notice">{people.notice}</p>
    {/if}
    {#if people.error}
      <p class="text-destructive m-0 mb-3 text-sm" role="alert" data-testid="people-error">{people.error}</p>
    {/if}

    {#if view.kind === 'ready' && view.asOf !== undefined}
      <p class="border-border text-foreground m-0 mb-3 rounded-md border p-2 text-sm" role="status" data-testid="people-offline">{offlineBanner(view.asOf)}</p>
    {/if}

    {#if lines.length > 0}
      <div class="mb-4" data-testid="people-changes">
        <h4 class="text-foreground m-0 mb-1 text-sm font-semibold">
          Changes on this device{#if attention > 0}<span class="text-destructive ml-2 text-xs" data-testid="people-attention">{attention} need{attention === 1 ? 's' : ''} your attention</span>{/if}
        </h4>
        <ul class="m-0 list-none p-0">
          {#each lines as { intent, line } (intent.intent_id)}
            <li class="border-border border-b py-2 text-sm last:border-b-0" data-testid="people-change" data-state={intent.state} data-tone={line.tone}>
              <p class="text-foreground m-0 font-medium">{line.title}</p>
              <p class="m-0 text-xs leading-relaxed {line.tone === 'refused' ? 'text-destructive' : 'text-muted-foreground'}" data-testid="people-change-detail">{line.detail}</p>
              {#if line.cloudText}
                <p class="text-muted-foreground m-0 text-xs" data-testid="people-change-cloud">The cloud said: {line.cloudText}</p>
              {/if}
              {#if line.canCancel || line.canConfirm || line.canDiscard || line.canDismiss}
                <div class="mt-1 flex flex-wrap gap-2">
                  {#if line.canConfirm}
                    <Button size="sm" variant="default" disabled={pendingIntent !== null} onclick={() => intentAction(confirmIntent, line.id)}>Send anyway</Button>
                  {/if}
                  {#if line.canCancel}
                    <Button size="sm" variant="outline" disabled={pendingIntent !== null} onclick={() => intentAction(cancelIntent, line.id)}>Cancel change</Button>
                  {/if}
                  {#if line.canDiscard}
                    <Button size="sm" variant="outline" disabled={pendingIntent !== null} onclick={() => intentAction(discardIntent, line.id)}>Discard</Button>
                  {/if}
                  {#if line.canDismiss}
                    <Button size="sm" variant="outline" disabled={pendingIntent !== null} onclick={() => intentAction(discardIntent, line.id)}>Dismiss</Button>
                  {/if}
                </div>
              {/if}
            </li>
          {/each}
        </ul>
      </div>
    {/if}

    {#if roles.length > 0}
      <form class="mb-4 flex flex-wrap items-start gap-2" onsubmit={submitAdd} data-testid="people-add-form" novalidate>
        <div class="min-w-[220px] flex-1">
          <label class="text-muted-foreground mb-1 block text-xs" for="people-email">Email address</label>
          <Input
            id="people-email"
            type="email"
            autocomplete="off"
            placeholder="name@example.com"
            bind:value={emailInput}
            aria-invalid={emailError ? 'true' : undefined}
            disabled={busy}
          />
          {#if emailError}
            <p class="text-destructive m-0 mt-1 text-xs" role="alert" data-testid="people-email-error">{emailError}</p>
          {/if}
        </div>
        {#if roles.length > 1}
          <div>
            <label class="text-muted-foreground mb-1 block text-xs" for="people-role">Role</label>
            <select
              id="people-role"
              class="border-input bg-background text-foreground h-9 rounded-md border px-2 text-sm"
              value={roleInput}
              onchange={(event) => (roleInput = event.currentTarget.value as AddableRole)}
              disabled={busy}
              data-testid="people-role-select"
            >
              {#each roles as role (role)}
                <option value={role} selected={role === roleInput}>{roleName(role)}</option>
              {/each}
            </select>
          </div>
        {/if}
        <div class="self-end">
          <Button type="submit" size="sm" disabled={busy}>Add person</Button>
        </div>
      </form>
    {/if}

    {#if confirming}
      <div class="border-border mb-3 rounded-md border p-3" role="group" aria-label="Confirm" tabindex="-1" bind:this={confirmBox} data-testid="people-confirm">
        <p class="text-foreground m-0 mb-2 text-sm leading-relaxed" data-testid="people-confirm-text">
          {confirming.kind === 'remove' ? removeConfirmation(confirming.row.email) : roleConfirmation(confirming.row.email, confirming.to ?? 'member')}
        </p>
        <div class="flex gap-2">
          <Button variant={confirming.kind === 'remove' ? 'destructive' : 'default'} size="sm" disabled={busy} onclick={confirmed}>
            {confirming.kind === 'remove' ? 'Remove' : 'Change role'}
          </Button>
          <Button variant="outline" size="sm" onclick={() => (confirming = null)}>Cancel</Button>
        </div>
      </div>
    {/if}

    {#if view.kind === 'failed'}
      <p class="text-destructive m-0 text-sm" role="alert" data-testid="people-load-failed">{view.message}</p>
    {:else}
      <ul class="m-0 list-none p-0" data-testid="people-list">
        {#each view.rows as row, i (`${row.email}|${row.personId ?? ''}|${row.email || row.personId ? '' : i}`)}
          {@const actions = rowActions(view.viewer, row)}
          {@const overlay = overlayFor(row, intents)}
          {@const note = overlayNote(overlay)}
          <li
            class="border-border grid grid-cols-[minmax(0,1fr)_4rem_11rem] items-center gap-x-3 gap-y-2 border-b py-2 text-sm last:border-b-0 {row.status === 'removed' ? 'opacity-60' : ''}"
            data-testid="people-row"
            data-email={row.email}
            data-status={row.status}
            data-role={row.role}
          >
            <span class="text-foreground break-all">
              {row.email || 'Workspace owner'}{#if row.isViewer}<span class="text-muted-foreground ml-1">(you)</span>{/if}
            </span>
            <span class="text-foreground" data-testid="people-row-role">{roleName(row.role)}</span>
            <span class="text-muted-foreground text-xs" data-testid="people-row-status">
              {row.status === 'removed' ? 'Removed' : row.claimed ? 'Active, signed in' : 'Added, not signed in yet'}
            </span>
            <span class="col-span-full flex flex-wrap items-center justify-end gap-2 empty:hidden" data-testid="people-row-actions">
              {#if note}
                <span class="text-destructive text-xs" data-testid="people-row-pending">{note}</span>
              {/if}
              {#if actions.changeRole}
                <Button
                  variant="outline"
                  size="sm"
                  disabled={busy || overlay.role !== null || overlay.removal !== null}
                  onclick={() => (confirming = { kind: 'role', row, to: otherRole(row.role) })}
                >
                  {otherRole(row.role) === 'tenant_admin' ? 'Make admin' : 'Make member'}
                </Button>
              {:else if actions.roleChangeNote}
                <span class="text-muted-foreground text-xs" data-testid="people-role-note">{actions.roleChangeNote}</span>
              {/if}
              {#if actions.remove}
                <Button variant="outline" size="sm" disabled={busy || overlay.removal !== null} onclick={() => (confirming = { kind: 'remove', row })}>Remove</Button>
              {/if}
              {#if actions.readd}
                <Button variant="outline" size="sm" disabled={busy || adds.some((a) => a.target_address.trim().toLowerCase() === row.email)} onclick={() => addAgain(row)}>Add again</Button>
              {/if}
            </span>
          </li>
        {/each}
        {#each adds as add (add.intent_id)}
          <li
            class="border-border grid grid-cols-[minmax(0,1fr)_4rem_11rem] items-center gap-x-3 border-b py-2 text-sm last:border-b-0"
            data-testid="people-row"
            data-email={add.target_address}
            data-status="queued"
            data-role={add.role}
          >
            <span class="text-foreground break-all">{add.target_address}</span>
            <span class="text-foreground" data-testid="people-row-role">{roleName(add.role)}</span>
            <span class="text-muted-foreground text-xs" data-testid="people-row-status">Not in the workspace yet</span>
          </li>
        {/each}
      </ul>
    {/if}
  </section>
{/if}
