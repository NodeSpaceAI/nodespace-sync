<!--
  The Sync settings section: the account card under a heading. The People section sits below it
  (it renders for the owner and tenant admins only), then the Sync AI chats setting, then the relationships that were not synced (only when there is one), then the saved copies (only when there is one), then the uninstall command; the workspace-state screens are contributed separately.
-->
<script lang="ts">
  import AccountCard from './account-card.svelte';
  import ChatSyncSection from './chat-sync-section.svelte';
  import PeopleSection from './people-section.svelte';
  import RefusedSection from './refused-section.svelte';
  import SavedCopiesSection from './saved-copies-section.svelte';
  import UninstallSection from './uninstall-section.svelte';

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
  <PeopleSection />
  <ChatSyncSection />
  <RefusedSection />
  <SavedCopiesSection />
  <UninstallSection />
</div>
