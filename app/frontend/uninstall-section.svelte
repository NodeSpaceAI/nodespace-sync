<!--
  "Uninstall NodeSpace Sync..." (ADR-084 section 6.1): the command, its confirmation (what is
  removed, what stays) and the result. Core has no app-menu extension point, so the command
  lives in the Sync settings section. The flow is in uninstall.ts; nothing is removed until the
  person presses Uninstall in the confirmation.
-->
<script lang="ts">
  import { Button, Card, CardContent, CardHeader } from '@nodespace/extension-api/ui';
  import {
    uninstallCancelledText,
    UNINSTALL_NOTHING_TEXT,
    UNINSTALL_CANCEL_BUTTON,
    UNINSTALL_CONFIRM_BUTTON,
    UNINSTALL_CONFIRM_TITLE,
    UNINSTALL_DATABASE_NOTE,
    UNINSTALL_DONE_TEXT,
    UNINSTALL_KEEPS,
    UNINSTALL_LABEL,
    UNINSTALL_PASSWORD_NOTE,
    UNINSTALL_REMOVES,
    confirmUninstall,
    declineUninstall,
    initialUninstallState,
    requestUninstall,
    type UninstallState
  } from './uninstall';
  import { uninstallSync } from './sync-api';

  let state = $state<UninstallState>(initialUninstallState);

  async function confirm() {
    state = await confirmUninstall(state, uninstallSync, () => (state = { kind: 'running' }));
  }
</script>

<Card class="mb-4 gap-0 rounded-lg py-0" data-testid="sync-uninstall" data-state={state.kind}>
  <CardHeader class="p-5 pb-2">
    <h3 class="text-foreground m-0 text-[0.9375rem] font-semibold">Remove NodeSpace Sync</h3>
  </CardHeader>
  <CardContent class="p-5 pt-0">
    {#if state.kind === 'confirming' || state.kind === 'running'}
      <div role="group" aria-label={UNINSTALL_CONFIRM_TITLE} data-testid="uninstall-confirm">
        <p class="text-foreground m-0 mb-2 text-sm font-medium">{UNINSTALL_CONFIRM_TITLE}</p>
        <p class="text-foreground m-0 text-sm font-medium">Removed</p>
        <ul class="text-foreground m-0 mb-2 list-disc pl-5 text-sm leading-relaxed" data-testid="uninstall-removes">
          {#each UNINSTALL_REMOVES as item}<li>{item}</li>{/each}
        </ul>
        <p class="text-foreground m-0 text-sm font-medium">Kept</p>
        <ul class="text-foreground m-0 mb-2 list-disc pl-5 text-sm leading-relaxed" data-testid="uninstall-keeps">
          {#each UNINSTALL_KEEPS as item}<li>{item}</li>{/each}
        </ul>
        <p class="text-muted-foreground m-0 mb-2 text-sm leading-relaxed" data-testid="uninstall-database-note">
          {UNINSTALL_DATABASE_NOTE}
        </p>
        <p class="text-muted-foreground m-0 mb-3 text-sm leading-relaxed">{UNINSTALL_PASSWORD_NOTE}</p>
        <div class="flex gap-2">
          <Button variant="destructive" size="sm" disabled={state.kind === 'running'} onclick={confirm}>
            {UNINSTALL_CONFIRM_BUTTON}
          </Button>
          <Button variant="outline" size="sm" disabled={state.kind === 'running'} onclick={() => (state = declineUninstall(state))}>
            {UNINSTALL_CANCEL_BUTTON}
          </Button>
        </div>
      </div>
    {:else}
      {#if state.kind === 'removed'}
        <p class="text-foreground m-0 mb-3 text-sm leading-relaxed" role="status" data-testid="uninstall-done">{UNINSTALL_DONE_TEXT}</p>
      {:else if state.kind === 'cancelled'}
        <p class="text-muted-foreground m-0 mb-3 text-sm leading-relaxed" role="status" data-testid="uninstall-cancelled">{uninstallCancelledText(state)}</p>
      {:else if state.kind === 'nothing'}
        <p class="text-muted-foreground m-0 mb-3 text-sm leading-relaxed" role="status" data-testid="uninstall-nothing">{UNINSTALL_NOTHING_TEXT}</p>
      {:else if state.kind === 'failed'}
        <p class="text-destructive m-0 mb-3 text-sm leading-relaxed" role="alert" data-testid="uninstall-failed">{state.message}</p>
      {/if}
      {#if state.kind !== 'removed'}
        <Button variant="outline" size="sm" onclick={() => (state = requestUninstall(state))}>{UNINSTALL_LABEL}</Button>
      {/if}
    {/if}
  </CardContent>
</Card>
