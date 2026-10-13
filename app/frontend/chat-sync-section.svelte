<!--
  "Sync AI chats" (ADR-085 section 4): one setting per person per workspace, off by default.
  While it is off, AI chats never leave this Mac. Turning it on shows how many chats will be
  uploaded and asks for confirmation first; the flow is in chat-sync.ts. The daemon holds the
  setting in the person's own row in the workspace. The section renders nothing when there is
  no signed-in workspace to read it from, and while the workspace has stopped for the person (removed or suspended).
-->
<script lang="ts">
  import { onMount } from 'svelte';
  import { Button, Card, CardContent, CardHeader } from '@nodespace/extension-api/ui';
  import {
    CHAT_SYNC_CANCEL,
    CHAT_SYNC_CONFIRM,
    CHAT_SYNC_OFF_NOTE,
    CHAT_SYNC_RETRY,
    CHAT_SYNC_TITLE,
    CHAT_SYNC_TURN_OFF,
    CHAT_SYNC_TURN_ON,
    cancelTurnOn,
    confirmTurnOn,
    describeChatSync,
    initialChatSyncState,
    initialChatSyncWatch,
    nextChatSyncWatch,
    onChatSyncRead,
    parseChatSync,
    requestTurnOn,
    turnOff,
    uploadConfirmation,
    type ChatSyncState
  } from './chat-sync';
  import { getChatSync, onStatus, setChatSync } from './sync-api';

  let state = $state<ChatSyncState>(initialChatSyncState);

  // A read replaced by a newer one is dropped, so a slow answer never overwrites a fresh one.
  let generation = 0;

  // Counts the times the workspace stopped for the person (removed or suspended). A turn on or off
  // that was in flight then must not bring the card back when the plugin call settles.
  let stops = 0;

  async function read() {
    const mine = ++generation;
    let info = null;
    try {
      info = parseChatSync(await getChatSync());
    } catch {
      info = null;
    }
    if (mine === generation) state = onChatSyncRead(state, info);
  }

  // The setting is readable only with a workspace session, and this section is mounted before
  // sign-in finishes (the account card sits in the same pane): read again whenever the daemon
  // reports a different person or a different signed-in-ness, so it appears on sign-in and goes
  // on sign-out, and whenever the status moves into SYNCING or CONNECTED (a first-sync
  // confirmation ends that way for the same person, and the read fails until it has). Not on
  // every flap between SYNCING and CONNECTED.
  onMount(() => {
    void read();
    let unlisten: (() => void) | undefined;
    let gone = false;
    let watch = initialChatSyncWatch;
    (async () => {
      try {
        const stop = await onStatus((status) => {
          const next = nextChatSyncWatch(watch, status);
          watch = next.watch;
          if (next.hide) {
            // Removed or suspended: drop what was read, and any read still in flight.
            generation++;
            stops++;
            state = { kind: 'hidden' };
          } else if (next.read) void read();
        });
        if (gone) stop();
        else unlisten = stop;
      } catch {
        // No status stream: the section keeps what it read when it was shown.
      }
    })();
    return () => {
      gone = true;
      unlisten?.();
    };
  });

  async function confirm() {
    const current = state;
    const stopsAtStart = stops;
    const next = await confirmTurnOn(state, setChatSync, () => {
      if (current.kind === 'confirming') state = { kind: 'saving', info: current.info };
    });
    if (stops !== stopsAtStart) return;
    state = next;
    // A refused confirmation may mean the number changed: read again so the person sees it.
    if (state.kind === 'failed') await read();
  }

  // The number shown is the one the daemon will check: read it fresh when the person asks.
  async function turnOn() {
    await read();
    state = requestTurnOn(state);
  }

  async function off() {
    const current = state;
    const stopsAtStart = stops;
    const next = await turnOff(state, setChatSync, () => {
      if (current.kind === 'ready' || current.kind === 'failed') state = { kind: 'saving', info: current.info };
    });
    if (stops !== stopsAtStart) return;
    state = next;
    // A refused or timed-out turn-off may still have been applied: read it again.
    if (state.kind === 'failed') await read();
  }
</script>

<!-- Escape leaves the open confirmation the way Cancel does; nothing is uploaded. -->
<svelte:window onkeydown={(e) => { if (e.key === 'Escape' && !e.defaultPrevented && state.kind === 'confirming') state = cancelTurnOn(state); }} />

{#if state.kind !== 'hidden'}
  <Card class="mb-4 gap-0 rounded-lg py-0" data-testid="chat-sync" data-state={state.kind} data-value={state.info.value}>
    <CardHeader class="p-5 pb-2">
      <h3 class="text-foreground m-0 text-[0.9375rem] font-semibold">{CHAT_SYNC_TITLE}</h3>
    </CardHeader>
    <CardContent class="p-5 pt-0">
      <p class="text-foreground m-0 mb-3 text-sm leading-relaxed" data-testid="chat-sync-text">{describeChatSync(state.info)}</p>
      {#if state.kind === 'confirming'}
        <div role="group" aria-label={CHAT_SYNC_TITLE} data-testid="chat-sync-confirm">
          <p class="text-foreground m-0 mb-3 text-sm leading-relaxed" data-testid="chat-sync-upload">{uploadConfirmation(state.info)}</p>
          <div class="flex gap-2">
            <Button size="sm" onclick={confirm}>{CHAT_SYNC_CONFIRM}</Button>
            <Button variant="outline" size="sm" onclick={() => (state = cancelTurnOn(state))}>{CHAT_SYNC_CANCEL}</Button>
          </div>
        </div>
      {:else}
        {#if state.kind === 'failed'}
          <p class="text-destructive m-0 mb-3 text-sm leading-relaxed" role="alert" data-testid="chat-sync-failed">{state.message}</p>
        {/if}
        {#if state.info.value === 'off'}
          <Button variant="outline" size="sm" disabled={state.kind === 'saving'} onclick={turnOn}>{CHAT_SYNC_TURN_ON}</Button>
        {:else if state.info.value === 'on'}
          <p class="text-muted-foreground m-0 mb-3 text-sm leading-relaxed">{CHAT_SYNC_OFF_NOTE}</p>
          <Button variant="outline" size="sm" disabled={state.kind === 'saving'} onclick={off}>{CHAT_SYNC_TURN_OFF}</Button>
        {:else}
          <Button variant="outline" size="sm" disabled={state.kind === 'saving'} onclick={read}>{CHAT_SYNC_RETRY}</Button>
        {/if}
      {/if}
    </CardContent>
  </Card>
{/if}
