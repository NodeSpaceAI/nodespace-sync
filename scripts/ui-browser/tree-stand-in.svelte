<!--
  A stand-in for core's sidebar collection tree in the browser simulation: one row per collection and,
  in each, the tree-item actions whose `when(item)` holds, as core's TreeItemActionsOutlet renders them
  (a `.tree-item-actions` container that the row reveals while hovered or focused; core's CSS repeated).
  `when()` is asked in a derivation, so a row's lock appears and goes as the database's answers do.
-->
<script lang="ts">
  import type { Component } from 'svelte';

  type Action = { id: string; when?: (item: { nodeId: string; nodeType: string }) => boolean; load: () => Promise<{ default: unknown }> };
  let { rows, actions }: { rows: { id: string; name: string }[]; actions: Action[] } = $props();
</script>

{#each rows as row (row.id)}
  {@const item = { nodeId: row.id, nodeType: 'collection' }}
  <div class="row hover:bg-border flex items-center justify-between rounded px-2 py-1 text-sm" data-collection={row.id}>
    <button type="button" class="name">{row.name}</button>
    <div class="tree-item-actions">
      {#each actions.filter((a) => (a.when ? a.when(item) : true)) as action (action.id)}
        {#await action.load() then mod}
          {@const Loaded = mod.default as Component<{ nodeId: string; nodeType: string }>}
          <Loaded {...item} />
        {/await}
      {/each}
    </div>
  </div>
{/each}

<style>
  .tree-item-actions {
    display: flex;
    margin-left: 0.25rem;
    opacity: 0;
  }
  .row:hover .tree-item-actions,
  .row:focus-within .tree-item-actions {
    opacity: 1;
  }
</style>
