<!-- The spike's one trivial UI element: a settings section that calls the Sync plugin's ping command. -->
<script lang="ts">
  import { invoke } from '@tauri-apps/api/core';

  // A settings section is mounted with `{ navigate }` (core's SettingsSectionContribution props).
  let { navigate }: { navigate: (sectionId: string) => void } = $props();

  let reply = $state('not called yet');

  async function ping() {
    reply = await invoke<string>('plugin:nodespace-sync|ping');
  }
</script>

<div data-testid="sync-settings-section">
  <h2>NodeSpace Sync</h2>
  <button onclick={ping}>Ping the Sync plugin</button>
  <p>{reply}</p>
  <button onclick={() => navigate('database')}>Go to Database</button>
</div>
