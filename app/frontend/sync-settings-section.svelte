<!--
  The Sync settings section: the account card under a heading. More of the Sync screens (people,
  workspace states) are contributed separately and sit beside it.
-->
<script lang="ts">
  import AccountCard from './account-card.svelte';

  // A settings section is mounted with `{ navigate }` (core's SettingsSectionContribution
  // props). This section links nowhere, so it reads none of them; the declaration keeps its
  // type the one core's contribution expects.
  let {}: { navigate: (sectionId: string) => void } = $props();
</script>

<div class="max-w-[640px]" data-testid="sync-settings-section">
  <h2 class="text-foreground mb-1.5 text-xl font-semibold">Sync</h2>
  <p class="text-muted-foreground mb-6 text-sm leading-relaxed">
    Your account and workspace for NodeSpace Sync. Your local database works without signing in.
  </p>
  <AccountCard />
</div>
