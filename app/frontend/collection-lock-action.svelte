<!--
  The lock on a collection's row in the sidebar tree (sync#535): a tree-item action that opens the
  roster dialog. The host mounts it for each collection whose `when()` holds and reveals it while the
  row is hovered or holds focus; it stays in the tab order while hidden, so tabbing onto it reveals it.

  What it shows comes from the database's answer for this collection (collab-store.ts and
  `controlsOf`): the collection's admin, the owner only as the backstop of a collection with no
  active admin, someone who may restrict an open collection; never for a private collection, never
  for an Editor or Viewer. Until the answer arrives, and when it says no, it renders nothing.
-->
<script lang="ts">
  import { untrack } from 'svelte';
  import { nodes } from '@nodespace/extension-api';
  import { controlsOf, lockLabel } from './collection-admin';
  import { ensureState, entryOf, openRoster } from './collab-store';

  let { nodeId }: { nodeId: string; nodeType: string } = $props();

  const entry = $derived(entryOf(nodeId));

  // The question is asked when there is no answer: on mount, and again after the answers were dropped
  // (the session changed). Asking itself reads the cache, so that read is not a dependency.
  $effect(() => {
    const id = nodeId;
    if (entryOf(id) === undefined) untrack(() => ensureState(id));
  });
  /** The collection's name from the host's node store, for the label (the host's node store is reactive per node, so the label follows the name when it loads or changes). */
  const label = $derived(lockLabel(nodes.getNode(nodeId)?.content ?? null));
  const shown = $derived(entry?.phase === 'ready' && controlsOf(entry.state).lock);
</script>

{#if shown}
  <button
    type="button"
    class="text-muted-foreground hover:text-foreground focus-visible:ring-ring inline-flex h-6 w-6 items-center justify-center rounded focus-visible:ring-2 focus-visible:outline-none"
    aria-label={label}
    title={label}
    data-testid="collection-lock"
    data-collection-id={nodeId}
    onclick={(event) => {
      event.stopPropagation();
      openRoster(nodeId);
    }}
  >
    <svg class="h-3.5 w-3.5" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
      <rect x="4" y="11" width="16" height="10" rx="2" />
      <path d="M8 11V7a4 4 0 0 1 8 0v4" />
    </svg>
  </button>
{/if}
