// The Tauri side of core's real app in a browser. Bundled into one script and injected before
// core's built frontend loads (Playwright `addInitScript`), it stands in for the Rust app process:
//
// - Tauri's own IPC mock (`@tauri-apps/api/mocks`, with its event plugin) carries `invoke` and events;
// - the Sync plugin's commands go to the browser simulation's fake daemon (scripts/ui-browser/tauri-mock.ts,
//   the default) or, with `?bridge=http`, to the web harness bridge and a real daemon
//   (scripts/ui-browser/http-bridge.ts; the token comes in the URL fragment); the plugin's events are
//   re-emitted as Tauri events;
// - core's own commands are answered by core-commands.ts, as the app process answers them on a fresh install.
//
// `window.__uiApp` is what the journeys drive: the recorded calls, `emit` for core events, and the fake
// daemon's controls (`window.__mock`, mock bridge only).
import { mockConvertFileSrc, mockIPC, mockWindows } from '@tauri-apps/api/mocks';
import * as fake from '../ui-browser/tauri-mock';
import * as http from '../ui-browser/http-bridge';
import { answerCore, type CoreCall } from './core-commands';

declare const __EVENTS__: { status: string; conflict: string };

const PLUGIN = 'plugin:nodespace-sync|';
const useHttp = new URLSearchParams(location.search).get('bridge') === 'http';
const sync = useHttp ? http : fake;

const calls: CoreCall[] = [];
const unanswered = new Set<string>();

function emit(event: string, payload: unknown) {
  return (window as any).__TAURI_INTERNALS__.invoke('plugin:event|emit', { event, payload });
}

mockWindows('main');
mockConvertFileSrc('macos');
mockIPC(
  async (cmd: string, args: unknown) => {
    if (cmd.startsWith(PLUGIN)) return sync.invoke(cmd, args as Record<string, unknown> | undefined);
    calls.push({ cmd, args });
    const answer = answerCore(cmd, args as Record<string, unknown> | undefined);
    if (answer.kind === 'unknown') unanswered.add(cmd);
    if (answer.kind === 'error') throw answer.error;
    return answer.value;
  },
  { shouldMockEvents: true }
);
(window as any).isTauri = true;

// The plugin's event streams, as the plugin forwards them to the webview.
for (const event of [__EVENTS__.status, __EVENTS__.conflict]) {
  void sync.listen(event, ({ payload }) => void emit(event, payload));
}

(window as any).__uiApp = {
  bridge: useHttp ? 'http' : 'mock',
  coreCalls: () => calls.map((c) => c.cmd),
  unanswered: () => [...unanswered].sort(),
  emit
};
