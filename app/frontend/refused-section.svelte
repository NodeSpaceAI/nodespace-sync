<!--
  "Not synced" in the Sync settings: the relationships between items that were not synced (the
  workspace refused them, or this device could not apply them), each with a Dismiss button, and
  a Dismiss all button. Shown only while there is one. Dismissing is kept by the daemon on this
  device: the relationship is no longer listed or offered again while its refusal stays the
  same, and no item or relationship changes. The words are in refused.ts.
-->
<script lang="ts">
  import { onMount, tick } from 'svelte';
  import { Button, Card, CardContent, CardHeader } from '@nodespace/extension-api/ui';
  import {
    REFUSED_DISMISS,
    REFUSED_DISMISS_ALL,
    REFUSED_DISMISS_FAILED,
    REFUSED_INTRO,
    REFUSED_TITLE,
    dismissLabel,
    initialRefusedState,
    moreNote,
    onRefusedRead,
    parseRefused,
    rowLine,
    type RefusedState
  } from './refused';
  import { dismissAllRefusedRelationships, dismissRefusedRelationship, listRefusedRelationships, onStatus } from './sync-api';

  let view = $state<RefusedState>(initialRefusedState);
  // A dismissal is in flight: the buttons are off until it answers.
  let busy = $state(false);
  // A refused dismissal, said next to the control that asked (a row's edge id, or `'all'`).
  let failure = $state<{ key: string; message: string } | null>(null);
  let heading = $state<HTMLElement | null>(null);

  // A read replaced by a newer one is dropped, so a slow answer never overwrites a fresh one.
  let generation = 0;

  async function read() {
    const mine = ++generation;
    let result = null;
    try {
      result = parseRefused(await listRefusedRelationships());
    } catch {
      result = null;
    }
    if (mine === generation) view = onRefusedRead(view, result);
  }

  // Read when shown and whenever the daemon's status text changes: that text counts these
  // relationships, so a new refusal (or one forgotten) changes it.
  onMount(() => {
    void read();
    let stop: (() => void) | null = null;
    let gone = false;
    (async () => {
      try {
        let last: string | null = null;
        const unlisten = await onStatus((status) => {
          const now = `${status.state_name}|${status.detail}`;
          if (now === last) return;
          last = now;
          void read();
        });
        if (gone) unlisten();
        else stop = unlisten;
      } catch {
        // No status stream: the list is read again the next time the section is shown.
      }
    })();
    return () => {
      gone = true;
      stop?.();
    };
  });

  async function dismiss(key: string, run: () => Promise<unknown>) {
    if (busy) return;
    busy = true;
    failure = null;
    try {
      await run();
    } catch {
      failure = { key, message: REFUSED_DISMISS_FAILED };
    }
    busy = false;
    await read();
    // The row may be gone: focus goes to the section heading, not the page.
    await tick();
    heading?.focus();
  }

  const rows = $derived(view.kind === 'ready' ? view.relationships : []);
  const more = $derived(view.kind === 'ready' ? moreNote(view.relationships.length, view.total) : '');
</script>

{#if view.kind === 'ready'}
  <Card class="mb-4 gap-0 rounded-lg py-0" data-testid="refused-relationships">
    <CardHeader class="p-5 pb-2">
      <h3 class="text-foreground m-0 text-[0.9375rem] font-semibold" tabindex="-1" bind:this={heading}>{REFUSED_TITLE}</h3>
    </CardHeader>
    <CardContent class="p-5 pt-0">
      <p class="text-muted-foreground m-0 mb-3 text-sm leading-relaxed">{REFUSED_INTRO}</p>
      <ul class="m-0 flex list-none flex-col gap-3 p-0">
        {#each rows as row (row.edge_id)}
          <li class="border-border rounded-md border p-3" data-testid="refused-relationship">
            <p class="text-foreground m-0 text-sm font-medium" data-testid="refused-relationship-line">{rowLine(row)}</p>
            {#if row.reason}
              <p class="text-muted-foreground m-0 mb-2 text-xs" data-testid="refused-relationship-reason">{row.reason}</p>
            {/if}
            <div class="flex flex-wrap items-center gap-2">
              <Button variant="outline" size="sm" data-testid="refused-relationship-dismiss" aria-label={dismissLabel(row)} disabled={busy} onclick={() => dismiss(row.edge_id, () => dismissRefusedRelationship(row.edge_id))}>{REFUSED_DISMISS}</Button>
              {#if failure && failure.key === row.edge_id}
                <span class="text-destructive text-xs" role="alert" data-testid="refused-relationship-dismiss-failed">{failure.message}</span>
              {/if}
            </div>
          </li>
        {/each}
      </ul>
      {#if more}
        <p class="text-muted-foreground m-0 mt-3 text-xs" data-testid="refused-relationships-more">{more}</p>
      {/if}
      <div class="mt-3 flex flex-wrap items-center gap-2">
        <Button variant="outline" size="sm" data-testid="refused-relationships-dismiss-all" disabled={busy} onclick={() => dismiss('all', () => dismissAllRefusedRelationships())}>{REFUSED_DISMISS_ALL}</Button>
        {#if failure && failure.key === 'all'}
          <span class="text-destructive text-xs" role="alert" data-testid="refused-relationships-dismiss-all-failed">{failure.message}</span>
        {/if}
      </div>
    </CardContent>
  </Card>
{/if}
