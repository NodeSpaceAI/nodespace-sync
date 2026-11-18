<!--
  The confirmation for "Sign out and unbind" (ADR-096 section 7), shared by the account card and
  the removed notice so the two entry points ask the same question in the same words. Unbinding
  sets the database's sign-in status to local and clears its keychain item; the database and the
  local-only AI chats stay on this device. The destructive choice is the filled button only because
  it is the action being confirmed; focus moves to the group, not to either button.

  Unbinding also discards the changes to the workspace's people that are saved on this device and have
  not been sent (they would hold other people's addresses for a workspace this database no longer
  belongs to), so the number is read from the daemon and said before the person confirms. A count that
  cannot be read says nothing rather than a guess.
-->
<script lang="ts">
  import { onMount } from 'svelte';
  import { Button } from '@nodespace/extension-api/ui';
  import { UNBIND_CONFIRM_TEXT } from './account';
  import { unbindWarning, unsentCount } from './people-queue';
  import { listIntents } from './sync-api';

  let { busy, onconfirm, oncancel }: { busy: boolean; onconfirm: () => void; oncancel: () => void } = $props();
  let box = $state<HTMLElement | null>(null);

  let unsent = $state(0);

  onMount(() => {
    box?.focus();
    let gone = false;
    (async () => {
      try {
        const intents = await listIntents();
        if (!gone && Array.isArray(intents)) unsent = unsentCount(intents);
      } catch {
        // No count: the confirmation stands without the line.
      }
    })();
    return () => {
      gone = true;
    };
  });

  const warning = $derived(unbindWarning(unsent));
</script>

<div class="mt-3" role="group" aria-label="Confirm sign out and unbind" tabindex="-1" bind:this={box} data-testid="unbind-confirm">
  <p class="text-foreground m-0 mb-2 text-sm leading-relaxed" data-testid="unbind-confirm-text">{UNBIND_CONFIRM_TEXT}</p>
  {#if warning}
    <p class="text-destructive m-0 mb-2 text-sm leading-relaxed" role="alert" data-testid="unbind-unsent">{warning}</p>
  {/if}
  <div class="flex gap-2">
    <Button variant="destructive" size="sm" disabled={busy} onclick={onconfirm}>Sign out and unbind</Button>
    <Button variant="outline" size="sm" disabled={busy} onclick={oncancel}>Cancel</Button>
  </div>
</div>
