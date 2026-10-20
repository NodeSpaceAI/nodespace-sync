<!--
  "Saved copies" in the Sync settings: the texts the local conflict journal holds, newest first.
  An edit that a later one replaced, and a note that had not been synced when the person was
  removed from a workspace, are kept on this Mac; the notices promise it, and this is where the
  person gets the text back. Shown whenever there is at least one record, signed in or not, and
  nothing at all otherwise. The words and the copy flow are in saved-copies.ts. Nothing is
  restored into the database from here: the person copies the text out.
-->
<script lang="ts">
  import { onMount, tick } from 'svelte';
  import { Button, Card, CardContent, CardHeader } from '@nodespace/extension-api/ui';
  import {
    SAVED_COPIES_COPIED,
    SAVED_COPIES_COPY,
    SAVED_COPIES_CLEAR_ALL,
    SAVED_COPIES_CLEAR_CONFIRM,
    SAVED_COPIES_CONFIRM_NO,
    SAVED_COPIES_CONFIRM_YES,
    SAVED_COPIES_COPY_FAILED,
    SAVED_COPIES_CUT_NOTE,
    SAVED_COPIES_DELETE,
    SAVED_COPIES_DELETE_CONFIRM,
    SAVED_COPIES_INTRO,
    SAVED_COPIES_KEPT_NOTE,
    SAVED_COPIES_NO_TEXT,
    SAVED_COPIES_TITLE,
    canCopy,
    canDelete,
    deleteFailureMessage,
    deleteLabel,
    copyText,
    entryKey,
    entryTitle,
    formatWhen,
    initialSavedCopiesState,
    kindLabel,
    moreNote,
    onSavedCopiesRead,
    parseSavedCopies,
    workspaceLine,
    type SavedCopy,
    type SavedCopiesState
  } from './saved-copies';
  import { clearSavedCopies, deleteSavedCopy, listSavedCopies, onConflict, onStatus } from './sync-api';

  let view = $state<SavedCopiesState>(initialSavedCopiesState);
  // The entry whose copy button was last pressed, and how it went.
  let copied = $state<{ key: string; ok: boolean } | null>(null);

  // What the person is being asked to confirm: one entry's key, `'all'`, or nothing. Deleting
  // is final (the journal holds the only copy of the text), so it takes a second press.
  let confirming = $state<string | null>(null);
  // A delete is in flight: the question's buttons are off until it answers.
  let busy = $state(false);
  // A refused delete, said next to the control that asked (an entry's key, or `'all'`).
  let failure = $state<{ key: string; message: string } | null>(null);
  let heading = $state<HTMLElement | null>(null);

  // A read replaced by a newer one is dropped, so a slow answer never overwrites a fresh one.
  let generation = 0;

  async function read() {
    const mine = ++generation;
    let result = null;
    try {
      result = parseSavedCopies(await listSavedCopies());
    } catch {
      result = null;
    }
    if (mine === generation) view = onSavedCopiesRead(view, result);
  }

  // Read when shown, when the daemon announces a new record, and when the signed-in-ness
  // changes (a removal signs the person out right after it saves their notes).
  onMount(() => {
    void read();
    const stops: Array<() => void> = [];
    let gone = false;
    const keep = (stop: () => void) => (gone ? stop() : stops.push(stop));
    (async () => {
      try {
        keep(await onConflict(() => void read()));
      } catch {
        // No conflict events: the list is read again the next time the section is shown.
      }
      try {
        let last = '';
        keep(
          await onStatus((status) => {
            const now = `${status.state_name}|${status.user_email}`;
            if (now === last) return;
            last = now;
            void read();
          })
        );
      } catch {
        // No status stream: the same.
      }
    })();
    return () => {
      gone = true;
      stops.forEach((stop) => stop());
    };
  });

  async function copy(key: string, entry: SavedCopy) {
    const ok = await copyText(entry, (text) => navigator.clipboard.writeText(text));
    copied = { key, ok };
  }

  async function remove(key: string, run: () => Promise<unknown>) {
    if (busy) return;
    busy = true;
    failure = null;
    try {
      await run();
    } catch (e) {
      failure = { key, message: deleteFailureMessage(e) };
    }
    busy = false;
    confirming = null;
    await read();
    // The question is gone and so may be the row: focus goes to the section heading, not the page.
    await tick();
    heading?.focus();
  }

  // Cancelling the question puts focus back on the control that opened it.
  async function cancel(opener: string) {
    if (busy) return;
    confirming = null;
    await tick();
    document.getElementById(opener)?.focus();
  }

  // Escape answers the open question "keep", from wherever focus is.
  function onKey(event: KeyboardEvent) {
    if (event.key !== 'Escape' || confirming === null) return;
    const index = copies.findIndex((c, i) => entryKey(c, i) === confirming);
    event.stopPropagation();
    void cancel(confirming === 'all' ? 'saved-copies-clear' : `saved-copy-delete-${index}`);
  }

  const copies = $derived(view.kind === 'ready' ? view.copies : []);
  const more = $derived(view.kind === 'ready' ? moreNote(view.copies.length, view.total) : '');
</script>

<svelte:window onkeydown={onKey} />

{#if view.kind === 'ready'}
  <Card class="mb-4 gap-0 rounded-lg py-0" data-testid="saved-copies">
    <CardHeader class="p-5 pb-2">
      <h3 class="text-foreground m-0 text-[0.9375rem] font-semibold" tabindex="-1" bind:this={heading}>{SAVED_COPIES_TITLE}</h3>
    </CardHeader>
    <CardContent class="p-5 pt-0">
      <p class="text-muted-foreground m-0 mb-3 text-sm leading-relaxed">{SAVED_COPIES_INTRO} {SAVED_COPIES_KEPT_NOTE}</p>
      <ul class="m-0 flex list-none flex-col gap-3 p-0">
        {#each copies as entry, index (entryKey(entry, index))}
          {@const key = entryKey(entry, index)}
          <li class="border-border rounded-md border p-3" data-testid="saved-copy" data-kind={entry.kind}>
            <p class="text-foreground m-0 text-sm font-medium" data-testid="saved-copy-kind">{kindLabel(entry)}</p>
            <p class="text-muted-foreground m-0 mb-2 text-xs" data-testid="saved-copy-when">
              {formatWhen(entry.when)}{#if workspaceLine(entry)}<span> · {workspaceLine(entry)}</span>{/if}
            </p>
            {#if canCopy(entry)}
              <p class="text-foreground m-0 mb-1 text-sm font-medium" data-testid="saved-copy-title">{entryTitle(entry)}</p>
              <pre
                class="bg-muted text-foreground m-0 mb-2 max-h-48 overflow-auto rounded p-2 text-xs leading-relaxed whitespace-pre-wrap"
                data-testid="saved-copy-text">{entry.text}</pre>
              {#if entry.text_truncated}
                <p class="text-muted-foreground m-0 mb-2 text-xs">{SAVED_COPIES_CUT_NOTE}</p>
              {/if}
              <div class="flex items-center gap-2">
                <Button variant="outline" size="sm" onclick={() => copy(key, entry)}>{SAVED_COPIES_COPY}</Button>
                {#if copied && copied.key === key}
                  {#if copied.ok}
                    <span class="text-muted-foreground text-xs" role="status" data-testid="saved-copy-copied">{SAVED_COPIES_COPIED}</span>
                  {:else}
                    <span class="text-destructive text-xs" role="alert" data-testid="saved-copy-copy-failed">{SAVED_COPIES_COPY_FAILED}</span>
                  {/if}
                {/if}
              </div>
            {:else}
              <p class="text-muted-foreground m-0 text-xs">{SAVED_COPIES_NO_TEXT}</p>
            {/if}
            {#if canDelete(entry)}
              <div class="mt-2 flex flex-wrap items-center gap-2" role="group" aria-label="Delete">
                {#if confirming === key}
                  <span class="text-foreground text-xs" role="alert">{SAVED_COPIES_DELETE_CONFIRM}</span>
                  <Button variant="destructive" size="sm" data-testid="saved-copy-delete-yes" disabled={busy} onclick={() => remove(key, () => deleteSavedCopy(entry.entry_id))}>{SAVED_COPIES_CONFIRM_YES}</Button>
                  <Button variant="outline" size="sm" disabled={busy} onclick={() => cancel(`saved-copy-delete-${index}`)}>{SAVED_COPIES_CONFIRM_NO}</Button>
                {:else}
                  <Button id={`saved-copy-delete-${index}`} variant="outline" size="sm" data-testid="saved-copy-delete" aria-label={deleteLabel(entry)} onclick={() => (confirming = key)}>{SAVED_COPIES_DELETE}</Button>
                {/if}
                {#if failure && failure.key === key}
                  <span class="text-destructive text-xs" role="alert" data-testid="saved-copy-delete-failed">{failure.message}</span>
                {/if}
              </div>
            {/if}
          </li>
        {/each}
      </ul>
      {#if more}
        <p class="text-muted-foreground m-0 mt-3 text-xs" data-testid="saved-copies-more">{more}</p>
      {/if}
      <div class="mt-3 flex flex-wrap items-center gap-2" role="group" aria-label="Delete all">
        {#if confirming === 'all'}
          <span class="text-foreground text-xs" role="alert">{SAVED_COPIES_CLEAR_CONFIRM(view.total)}</span>
          <Button variant="destructive" size="sm" data-testid="saved-copies-clear-yes" disabled={busy} onclick={() => remove('all', () => clearSavedCopies())}>{SAVED_COPIES_CONFIRM_YES}</Button>
          <Button variant="outline" size="sm" disabled={busy} onclick={() => cancel('saved-copies-clear')}>{SAVED_COPIES_CONFIRM_NO}</Button>
        {:else}
          <Button id="saved-copies-clear" variant="outline" size="sm" data-testid="saved-copies-clear" onclick={() => (confirming = 'all')}>{SAVED_COPIES_CLEAR_ALL}</Button>
        {/if}
        {#if failure && failure.key === 'all'}
          <span class="text-destructive text-xs" role="alert" data-testid="saved-copies-clear-failed">{failure.message}</span>
        {/if}
      </div>
    </CardContent>
  </Card>
{/if}
