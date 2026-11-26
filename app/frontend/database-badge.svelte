<!--
  The badge on a database's row in Settings > Databases (core's `database.row` slot): "Syncs to
  workspace" for a database signed in to a workspace, "Local only" for one that is not. Core renders
  the slot once per row with that row's database id; the answer comes from the registry the host
  holds (database-badge.ts), so it follows a sign-in or an unbind without asking the daemon. Nothing
  shows for a database the registry does not hold.
-->
<script lang="ts">
  import { databases } from '@nodespace/extension-api';
  import { databaseBadge } from './database-badge';

  let { databaseId }: { databaseId: string } = $props();

  const badge = $derived(databaseBadge(databaseId, databases.list));
</script>

{#if badge}
  <span
    class="text-muted-foreground inline-flex items-center rounded border px-1.5 py-0.5 text-xs"
    data-testid="database-sync-badge"
    data-state={badge.state}
    data-database-id={databaseId}
  >
    {badge.label}
  </span>
{/if}
