// The HTTP bridge for the harness page (web mode): the same `invoke` / `listen` surface as the Tauri
// bridge, backed by scripts/web-harness/bridge.ts. The token arrives once in the URL fragment
// (`#token=...`, never sent to a server or logged), is kept in sessionStorage and removed from the address bar.
declare const __REGISTERED__: string[];
declare const __EVENTS__: { status: string; conflict: string };

const PREFIX = 'plugin:nodespace-sync|';
type Listener = (event: { payload: unknown }) => void;

function readToken(): string {
  try {
    const m = /(?:^|[#&])token=([0-9a-fA-F]+)/.exec(location.hash);
    if (m) {
      sessionStorage.setItem('web-harness-token', m[1]);
      history.replaceState(null, '', location.pathname + location.search);
    }
    return sessionStorage.getItem('web-harness-token') ?? '';
  } catch {
    return '';
  }
}
const token = readToken();
const auth = () => ({ authorization: `Bearer ${token}` });

export async function invoke<T>(command: string, args?: Record<string, unknown>): Promise<T> {
  if (!command.startsWith(PREFIX)) throw `Command ${command} not found`;
  const name = command.slice(PREFIX.length);
  if (!__REGISTERED__.includes(name)) throw `Command ${name} not found`;
  if (!token) throw 'The web bridge token is missing: open the URL printed by `bun run web-harness`, including the part after #.';
  let response: Response;
  try {
    response = await fetch(`/invoke/${name}`, { method: 'POST', headers: { ...auth(), 'content-type': 'application/json' }, body: JSON.stringify(args ?? {}) });
  } catch (e) {
    throw `The web bridge is not reachable: ${String(e)}`;
  }
  const body = await response.json().catch(() => null);
  if (response.ok) return body as T;
  // A string, or the collection admin commands' `{ message, marker? }`, exactly as the plugin rejects.
  if (typeof body === 'string' || (body !== null && typeof body === 'object' && typeof (body as { message?: unknown }).message === 'string')) throw body;
  throw `The web bridge refused the request (${response.status}).`;
}

const listeners = new Map<string, Set<Listener>>();
let streaming = false;

function dispatch(event: string, data: string) {
  let payload: unknown;
  try {
    payload = JSON.parse(data);
  } catch {
    return;
  }
  // The sign-in link is only for the attempt in progress.
  if (event === __EVENTS__.status && (payload as { state_name?: string }).state_name !== 'AUTHENTICATING') document.getElementById('web-harness-signin')?.remove();
  for (const l of listeners.get(event) ?? []) l({ payload });
}

/**
 * The daemon on the other machine asked to open a browser for the sign-in; this page's own browser does it.
 * A link the person clicks (a window.open from an event is blocked by popup rules). Only http(s) URLs.
 */
function showSignIn(data: string) {
  let url: URL;
  try {
    url = new URL(JSON.parse(data).url);
  } catch {
    return;
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') return;
  document.getElementById('web-harness-signin')?.remove();
  const bar = document.createElement('div');
  bar.id = 'web-harness-signin';
  bar.style.cssText = 'position:fixed;left:0;right:0;bottom:0;z-index:99999;padding:12px 16px;background:#1d4ed8;color:#fff;font:14px system-ui;display:flex;gap:12px;align-items:center';
  const text = document.createElement('span');
  text.textContent = `The daemon wants you to sign in (${url.host}). `;
  const link = document.createElement('a');
  link.href = url.toString();
  link.target = '_blank';
  link.rel = 'noopener';
  link.textContent = 'Open the sign-in page';
  link.style.cssText = 'color:#fff;font-weight:600;text-decoration:underline';
  link.id = 'web-harness-signin-link';
  link.addEventListener('click', () => setTimeout(() => bar.remove(), 100));
  const dismiss = document.createElement('button');
  dismiss.textContent = 'Dismiss';
  dismiss.style.cssText = 'margin-left:auto;color:#fff;background:transparent;border:1px solid #fff;border-radius:4px;padding:2px 8px';
  dismiss.addEventListener('click', () => bar.remove());
  bar.append(text, link, dismiss);
  document.body.append(bar);
}

function showNotice(text: string) {
  const bar = document.createElement('div');
  bar.style.cssText = 'position:fixed;left:0;right:0;bottom:0;z-index:99999;padding:12px 16px;background:#b91c1c;color:#fff;font:14px system-ui';
  bar.textContent = text;
  document.body.append(bar);
}

/** One long-lived fetch stream (EventSource cannot carry the Authorization header); reconnects until the page closes. */
async function stream() {
  for (;;) {
    try {
      const response = await fetch('/events', { headers: auth() });
      if (response.status === 401 || response.status === 403 || response.status === 429) {
        // A wrong token never becomes right by retrying: stop, forget it, say what to do.
        try { sessionStorage.removeItem('web-harness-token'); } catch { /* storage unavailable */ }
        showNotice('The web bridge rejected this tab\'s token. Open the URL printed by `bun run web-harness` again (it includes the token after #).');
        return;
      }
      if (!response.ok || !response.body) throw new Error(`events ${response.status}`);
      const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
      let buffer = '';
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += value;
        let end: number;
        while ((end = buffer.indexOf('\n\n')) >= 0) {
          const block = buffer.slice(0, end);
          buffer = buffer.slice(end + 2);
          const event = /^event: (.+)$/m.exec(block)?.[1];
          const data = /^data: (.+)$/m.exec(block)?.[1];
          if (event === 'web:open' && data) showSignIn(data);
          else if (event && data) dispatch(event, data);
        }
      }
    } catch {
      /* retry */
    }
    await new Promise((r) => setTimeout(r, 2000));
  }
}

export async function listen(event: string, handler: Listener): Promise<() => void> {
  if (event !== __EVENTS__.status && event !== __EVENTS__.conflict) throw `The plugin emits no event named ${event}`;
  if (!listeners.has(event)) listeners.set(event, new Set());
  listeners.get(event)!.add(handler);
  if (!streaming && token) {
    streaming = true;
    void stream();
  }
  return () => listeners.get(event)?.delete(handler);
}

/**
 * Core modules the page imports ask whether they run under Tauri. They are told yes, as in the
 * simulation (tauri-mock.ts); the commands this bridge does not serve are refused as unknown.
 */
export function isTauri() {
  return true;
}

export function convertFileSrc(path: string) {
  return path;
}
