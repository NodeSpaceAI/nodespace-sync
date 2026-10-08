<!--
  The placeholder Sync settings section: it shows what the Sync plugin reports about the daemon,
  through the plugin's status command, once on mount (the live `sync:status` events come with the
  real screens). The Sync screens replace it as their features land.
-->
<script lang="ts">
  import { onMount } from 'svelte';
  import { invoke } from '@tauri-apps/api/core';

  // A settings section is mounted with `{ navigate }` (core's SettingsSectionContribution props).
  let { navigate }: { navigate: (sectionId: string) => void } = $props();

  type SyncStatus = { state: number; state_name: string; detail: string; user_email: string };

  let status = $state<SyncStatus | null>(null);
  let failure = $state('');

  onMount(async () => {
    try {
      status = await invoke<SyncStatus | null>('plugin:nodespace-sync|current_status');
    } catch (error) {
      failure = String(error);
    }
  });
</script>

<div data-testid="sync-settings-section">
  <h2>NodeSpace Sync</h2>
  {#if failure}
    <p data-testid="sync-status-failure">{failure}</p>
  {:else if status}
    <p data-testid="sync-status">{status.state_name}{status.user_email ? ` (${status.user_email})` : ''}</p>
  {:else}
    <p data-testid="sync-status">Status unknown</p>
  {/if}
  <button onclick={() => navigate('database')}>Go to Database</button>
</div>
