<!--
  The confirmation for "Sign out and unbind" (ADR-096 section 7), shared by the account card and
  the removed notice so the two entry points ask the same question in the same words. Unbinding
  sets the database's sign-in status to local and clears its keychain item; the database and the
  local-only AI chats stay on this device. The destructive choice is the filled button only because
  it is the action being confirmed; focus moves to the group, not to either button.
-->
<script lang="ts">
  import { onMount } from 'svelte';
  import { Button } from '@nodespace/extension-api/ui';
  import { UNBIND_CONFIRM_TEXT } from './account';

  let { busy, onconfirm, oncancel }: { busy: boolean; onconfirm: () => void; oncancel: () => void } = $props();
  let box = $state<HTMLElement | null>(null);

  onMount(() => box?.focus());
</script>

<div class="mt-3" role="group" aria-label="Confirm sign out and unbind" tabindex="-1" bind:this={box} data-testid="unbind-confirm">
  <p class="text-foreground m-0 mb-2 text-sm leading-relaxed" data-testid="unbind-confirm-text">{UNBIND_CONFIRM_TEXT}</p>
  <div class="flex gap-2">
    <Button variant="destructive" size="sm" disabled={busy} onclick={onconfirm}>Sign out and unbind</Button>
    <Button variant="outline" size="sm" disabled={busy} onclick={oncancel}>Cancel</Button>
  </div>
</div>
