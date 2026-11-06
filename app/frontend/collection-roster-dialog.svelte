<!--
  The collaboration dialog for one collection (sync#535), an `app-shell-modal` chrome contribution
  opened by the lock on a tree row (collab-store.ts holds which collection). It shows who has which
  level on the collection (Admin, Editor or Viewer, on the `admin`, `modify` and `readOnly` tiers of
  the member_of edge), lets an admin change a level or remove a person, adds a person who is already
  in the workspace, and opens the collection to everyone after a confirmation.

  There are no invites and nothing here adds anyone to the workspace or removes them from it: that is
  the People section. The database decides every rule. This file only hides what `collection_admin_state`
  says the caller may not do, reads the list again after every change (it never edits it locally) and
  words the refusals that still arrive (collection-admin.ts). A part of the dialog that throws is
  replaced by a short message; it cannot take the app's UI with it.
-->
<script lang="ts">
  import { tick, untrack } from 'svelte';
  import { nodes } from '@nodespace/extension-api';
  import { Button, Dialog } from '@nodespace/extension-api/ui';
  import {
    addablePeople,
    BACKSTOP_NOTE,
    controlsOf,
    DONE_HERE,
    EVERYONE_LISTED,
    explainRefusal,
    isKnownPermission,
    LEVELS,
    NO_LONGER_ALLOWED,
    NOBODY_ELSE,
    OFFLINE_NOTE,
    OPEN_CONFIRM_TITLE,
    OPEN_EXPLANATION,
    offeredLevels,
    OPEN_BUTTON_LABEL,
    OPEN_CONFIRM_BUTTON_LABEL,
    openConfirmLines,
    PEOPLE_ELSEWHERE,
    PRIVATE_NOTE,
    RESTRICTED_EXPLANATION,
    rosterRows,
    type CollectionAdminState,
    type CollectionPermission,
    type CollectionRoster,
    type DirectoryEntry,
    type Refusal
  } from './collection-admin';
  import { closeRoster, entryOf, isOffline, refreshState, rememberedRoster, rememberRoster, rosterTarget } from './collab-store';
  import { focusNoButton } from './dialog-focus';
  import { failureText, listMembers, listTenantMembers, openCollectionToEveryone, removeMember, setMember } from './sync-api';

  type Phase = 'loading' | 'ready' | 'failed';

  let phase = $state<Phase>('loading');
  let failure = $state('');
  let adminState = $state<CollectionAdminState | null>(null);
  let roster = $state<CollectionRoster>({ members: [], stakeholder_gate_allows_caller: null });
  let directory = $state<DirectoryEntry[]>([]);
  let directoryFailure = $state('');
  let refusal = $state<Refusal | null>(null);
  let notice = $state('');
  /** A change is being sent: the dialog cannot be closed (its answer would have no place to be shown). */
  let busy = $state(false);
  /** The answers are being read again after a change: the controls wait, but the dialog can be closed. */
  let refreshing = $state(false);
  /** The session is down: the dialog shows what was last known and changes nothing. */
  const offline = $derived(isOffline());
  const locked = $derived(busy || refreshing || offline);
  /** The collection the dialog was opened for, to give focus back to its lock when it closes. */
  let openedFor = '';
  let confirmingOpen = $state(false);
  let pickedPerson = $state('');
  let pickedLevel = $state<CollectionPermission>('modify');
  /** The collection's name, or `null` while it is not known (the words then say "this collection"). */
  let name = $state<string | null>(null);

  /** A read replaced by a newer one (or by closing the dialog) is dropped. */
  let generation = 0;

  const target = $derived(rosterTarget());
  const controls = $derived(controlsOf(adminState));
  const rows = $derived(rosterRows(roster, directory));
  const candidates = $derived(addablePeople(roster, directory));
  const levels = $derived(offeredLevels(controls));
  const restricted = $derived(adminState?.is_restricted ?? false);

  /** The collection's name from the host's node store (read from the daemon when it is not loaded), else a plain stand-in. */
  async function collectionName(id: string): Promise<string | null> {
    try {
      const node = nodes.getNode(id) ?? (await nodes.fetchNode(id));
      return node?.content?.trim() || null;
    } catch {
      return null;
    }
  }

  /** Reads the database's answers: what the caller may do, the members, and who is in the workspace. */
  async function load(id: string, keepMessages = false) {
    const mine = ++generation;
    if (!keepMessages) {
      refusal = null;
      notice = '';
    }
    const [state, members, people] = await Promise.all([
      refreshState(id),
      listMembers(id).then(
        (value) => ({ ok: true as const, value }),
        (error: unknown) => ({ ok: false as const, error })
      ),
      listTenantMembers().then(
        (value) => ({ ok: true as const, value }),
        (error: unknown) => ({ ok: false as const, message: failureText(error) })
      )
    ]);
    if (mine !== generation) return;
    // Offline the reads fail: show what the dialog last read for this collection, if it read anything.
    const known = entryOf(id);
    const last = rememberedRoster(id);
    if (isOffline() && last && known?.phase === 'ready' && (!state || !members.ok)) {
      adminState = known.state;
      roster = last.roster;
      directory = last.directory;
      directoryFailure = last.directoryFailure;
      phase = 'ready';
      return;
    }
    if (!state) {
      adminState = null;
      failure = "The workspace could not say what you may do on this collection. Close this window and try again.";
      phase = 'failed';
      return;
    }
    adminState = state;
    if (!members.ok || !Array.isArray(members.value?.members)) {
      failure = members.ok ? 'Unexpected reply.' : explainRefusal(members.error).message;
      phase = 'failed';
      return;
    }
    roster = members.value;
    directory = people.ok && Array.isArray(people.value) ? people.value : [];
    directoryFailure = people.ok ? '' : people.message;
    rememberRoster(id, { roster, directory, directoryFailure });
    phase = 'ready';
  }

  // Opening or switching the target reads afresh; closing forgets everything.
  $effect(() => {
    const id = target;
    untrack(() => {
      generation++;
      confirmingOpen = false;
      busy = false;
      refreshing = false;
      pickedPerson = '';
      pickedLevel = 'modify';
      if (!id) {
        phase = 'loading';
        adminState = null;
        refusal = null;
        notice = '';
        return;
      }
      name = null;
      openedFor = id;
      void collectionName(id).then((found) => {
        if (target === id) name = found;
      });
      phase = 'loading';
      void load(id);
    });
  });

  // The connection coming back reads the answers again, so the controls match what the database says now.
  let wasOffline = false;
  $effect(() => {
    const off = offline;
    untrack(() => {
      const id = target;
      if (wasOffline && !off && id) void load(id, true);
      wasOffline = off;
    });
  });

  /** One change: sent, then every answer is read again, whether it went through or was refused. */
  async function change(call: () => Promise<unknown>, done: string) {
    const id = target;
    if (!id || locked) return;
    busy = true;
    refusal = null;
    notice = '';
    try {
      await call();
      notice = done;
    } catch (error) {
      refusal = explainRefusal(error);
    } finally {
      if (target === id) busy = false;
    }
    // The dialog moved to another collection (or closed) meanwhile: the answer belongs to the old one.
    if (target !== id) return;
    refreshing = true;
    try {
      await load(id, true);
    } finally {
      if (target === id) refreshing = false;
    }
    if (target !== id) return;
    // The control that was used may be gone (a removed row, a vanished button): focus goes to what the change said.
    await tick();
    // The dialog's focus trap may move focus to the dialog when the focused control goes: set it after that.
    setTimeout(() => document.querySelector<HTMLElement>(refusal ? '[data-testid="roster-error"]' : '[data-testid="roster-notice"]')?.focus(), 0);
  }

  const who = (personId: string) => rows.find((r) => r.personId === personId)?.name ?? 'The person';

  const changeLevel = (personId: string, permission: CollectionPermission) =>
    target && change(() => setMember(target, personId, permission), `${who(personId)} is now ${LEVELS.find((l) => l.permission === permission)?.label}.`);

  const remove = (personId: string) => target && change(() => removeMember(target, personId), `${who(personId)} was removed from this collection.`);

  async function add(event: Event) {
    event.preventDefault();
    const personId = pickedPerson;
    const permission = levels.some((l) => l.permission === pickedLevel) ? pickedLevel : 'modify';
    if (!target || !personId || !controls.addMember) return;
    const label = candidates.find((c) => c.person_id === personId)?.email ?? 'The person';
    pickedPerson = '';
    await change(() => setMember(target!, personId, permission), `${label} was added as ${LEVELS.find((l) => l.permission === permission)?.label}.`);
  }

  async function openToEveryone() {
    confirmingOpen = false;
    if (!target || !controls.openToEveryone || offline) return;
    await change(() => openCollectionToEveryone(target!), 'This collection is now open to everyone in the workspace.');
  }

  function focusCancel(event: Event) {
    // The safe choice holds the focus, so Enter right after opening cannot confirm.
    event.preventDefault();
    setTimeout(() => document.querySelector<HTMLElement>('[data-testid="open-cancel"]')?.focus(), 0);
  }

  /** Closing gives focus back to the lock the dialog was opened from, when that row still has one. */
  function returnFocusToLock(event: Event) {
    const lock = document.querySelector<HTMLElement>(`[data-testid="collection-lock"][data-collection-id="${CSS.escape(openedFor)}"]`);
    if (!lock) return;
    event.preventDefault();
    lock.focus();
  }

  const levelHelp = LEVELS.map((l) => `${l.label} ${l.help}`).join(' ');
</script>

<Dialog.Root open={target !== undefined} onOpenChange={(next: boolean) => !next && !busy && closeRoster()}>
  <Dialog.Content
    class="outline-none sm:max-w-lg"
    data-testid="roster-dialog"
    onOpenAutoFocus={(event: Event) => focusNoButton(event, 'roster-dialog')}
    onCloseAutoFocus={returnFocusToLock}
    showCloseButton={!busy} escapeKeydownBehavior={busy ? 'ignore' : 'close'} interactOutsideBehavior={busy ? 'ignore' : 'close'}>
    <Dialog.Header>
      <Dialog.Title data-testid="roster-title">{name ? `Who can use "${name}"` : 'Who can use this collection'}</Dialog.Title>
      <Dialog.Description data-testid="roster-explanation">
        {#if adminState?.is_private}
          {PRIVATE_NOTE}
        {:else if phase === 'ready' && controls.lock}
          {restricted ? RESTRICTED_EXPLANATION : OPEN_EXPLANATION}
        {:else}
          Access to this collection.
        {/if}
      </Dialog.Description>
    </Dialog.Header>

    <!-- A persistent live region, so a screen reader announces what a change said; focus moves here after a change. -->
    <p class="text-foreground m-0 text-sm empty:hidden" role="status" aria-live="polite" tabindex="-1" data-testid="roster-notice">{notice}</p>
    {#if refusal}
      <div class="text-destructive text-sm" role="alert" tabindex="-1" data-testid="roster-error">
        <p class="m-0" data-testid="roster-error-message">{refusal.message}</p>
        {#if refusal.guidance}<p class="m-0 mt-1" data-testid="roster-error-guidance">{refusal.guidance}</p>{/if}
      </div>
    {/if}

    {#if offline}
      <p class="text-muted-foreground m-0 text-sm" role="status" data-testid="roster-offline">{OFFLINE_NOTE}</p>
    {/if}

    <svelte:boundary onerror={(error) => console.error('nodespace-sync: the collaboration dialog threw and was replaced by a message', error)}>
      {#if phase === 'loading'}
        <p class="text-muted-foreground m-0 text-sm" role="status" data-testid="roster-loading">Loading…</p>
      {:else if phase === 'failed'}
        <p class="text-destructive m-0 text-sm" role="alert" data-testid="roster-failed">{failure}</p>
      {:else}
        {#if !controls.lock}
          {#if adminState?.is_private}
            <p class="text-muted-foreground m-0 text-sm" data-testid="roster-private">{PRIVATE_NOTE}</p>
          {:else}
            <p class="text-muted-foreground m-0 text-sm" data-testid="roster-not-allowed">{notice ? DONE_HERE : NO_LONGER_ALLOWED}</p>
          {/if}
        {:else}
          {#if controls.asBackstop}
            <p class="text-muted-foreground m-0 text-sm" data-testid="roster-backstop">{BACKSTOP_NOTE}</p>
          {/if}

          {#if restricted}
            <ul class="m-0 max-h-64 list-none overflow-y-auto p-0" data-testid="roster-list" aria-label="People with access">
              {#each rows as row (row.personId)}
                <li class="border-border flex flex-wrap items-center gap-2 border-b py-2 text-sm last:border-b-0" data-testid="roster-row" data-person-id={row.personId} data-permission={row.permission}>
                  <span class="text-foreground min-w-0 flex-1 break-all">
                    {row.name}{#if row.removed}<span class="text-muted-foreground ml-1">(removed from the workspace)</span>{/if}
                  </span>
                  {#if controls.manage}
                    <select
                      class="border-input bg-background text-foreground h-8 rounded-md border px-2 text-sm"
                      aria-label={`Level for ${row.name}`}
                      value={row.permission}
                      disabled={locked}
                      data-testid="roster-level"
                      onchange={(event) => {
                        const next = event.currentTarget.value;
                        // The row shows what the database holds until it has changed it (or refused).
                        event.currentTarget.value = row.permission;
                        if (isKnownPermission(next) && next !== row.permission) void changeLevel(row.personId, next);
                      }}
                    >
                      {#each LEVELS.filter((l) => l.permission === row.permission || levels.some((o) => o.permission === l.permission)) as l (l.permission)}
                        <option value={l.permission} selected={l.permission === row.permission}>{l.label}</option>
                      {/each}
                      {#if !isKnownPermission(row.permission)}<option value={row.permission} selected>{row.level}</option>{/if}
                    </select>
                    <Button variant="outline" size="sm" disabled={locked} aria-label={`Remove ${row.name} from this collection`} onclick={() => remove(row.personId)}>Remove</Button>
                  {:else}
                    <span class="text-foreground" data-testid="roster-level-text">{row.level}</span>
                  {/if}
                </li>
              {/each}
            </ul>
            <p class="text-muted-foreground m-0 text-xs leading-relaxed" data-testid="roster-levels-help">{levelHelp}</p>
          {/if}

          {#if controls.addMember}
            <form class="flex flex-wrap items-end gap-2" onsubmit={add} data-testid="roster-add-form">
              <div class="min-w-[180px] flex-1">
                <label class="text-muted-foreground mb-1 block text-xs" for="roster-person">{restricted ? 'Add a person' : 'Add the first person'}</label>
                <select
                  id="roster-person"
                  class="border-input bg-background text-foreground h-9 w-full rounded-md border px-2 text-sm"
                  value={pickedPerson}
                  onchange={(event) => (pickedPerson = event.currentTarget.value)}
                  disabled={locked || candidates.length === 0}
                  data-testid="roster-person"
                >
                  <option value="">Choose a person</option>
                  {#each candidates as c (c.person_id)}
                    <option value={c.person_id} selected={c.person_id === pickedPerson}>{c.email}</option>
                  {/each}
                </select>
              </div>
              <div>
                <label class="text-muted-foreground mb-1 block text-xs" for="roster-new-level">Level</label>
                <select
                  id="roster-new-level"
                  class="border-input bg-background text-foreground h-9 rounded-md border px-2 text-sm"
                  value={pickedLevel}
                  onchange={(event) => {
                    const next = event.currentTarget.value;
                    if (isKnownPermission(next)) pickedLevel = next;
                  }}
                  disabled={locked}
                  data-testid="roster-new-level"
                >
                  {#each levels as l (l.permission)}
                    <option value={l.permission} selected={l.permission === pickedLevel}>{l.label}</option>
                  {/each}
                </select>
              </div>
              <Button type="submit" size="sm" disabled={locked || !pickedPerson}>Add</Button>
            </form>
            {#if !directoryFailure && candidates.length === 0}
              <p class="text-muted-foreground m-0 text-xs" data-testid="roster-nobody-left">{restricted ? EVERYONE_LISTED : NOBODY_ELSE}</p>
            {/if}
            <p class="text-muted-foreground m-0 text-xs" data-testid="roster-people-elsewhere">{PEOPLE_ELSEWHERE}</p>
          {/if}
          {#if directoryFailure}
            <p class="text-destructive m-0 text-xs" role="alert" data-testid="roster-directory-failed">The list of people in the workspace could not be read: {directoryFailure}</p>
          {/if}
        {/if}
      {/if}

      {#snippet failed()}
        <p class="text-destructive m-0 text-sm" role="alert" data-testid="roster-broken">Something went wrong showing this list. Close this window and try again.</p>
      {/snippet}
    </svelte:boundary>

    {#if phase === 'ready' && controls.openToEveryone}
      <Dialog.Footer class="sm:justify-between">
        <Button variant="outline" disabled={locked} onclick={() => (confirmingOpen = true)} data-testid="open-to-everyone">{OPEN_BUTTON_LABEL}</Button>
      </Dialog.Footer>
    {/if}
  </Dialog.Content>
</Dialog.Root>

<Dialog.Root open={confirmingOpen} onOpenChange={(next: boolean) => !next && (confirmingOpen = false)}>
  <Dialog.Content class="outline-none sm:max-w-md" data-testid="open-confirm" onOpenAutoFocus={focusCancel}>
    <Dialog.Header>
      <Dialog.Title>{OPEN_CONFIRM_TITLE}</Dialog.Title>
      <Dialog.Description class="sr-only">Opening a collection to everyone removes its list of people.</Dialog.Description>
    </Dialog.Header>
    <ul class="text-foreground m-0 list-disc space-y-1 pl-5 text-sm leading-relaxed" data-testid="open-confirm-text">
      {#each openConfirmLines(name) as line (line)}
        <li>{line}</li>
      {/each}
    </ul>
    <Dialog.Footer>
      <Button variant="outline" onclick={() => (confirmingOpen = false)} data-testid="open-cancel">Cancel</Button>
      <Button variant="destructive" onclick={openToEveryone} data-testid="open-confirm-yes">{OPEN_CONFIRM_BUTTON_LABEL}</Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
