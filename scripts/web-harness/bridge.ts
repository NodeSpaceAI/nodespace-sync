// The web-mode bridge: serves the harness page and exposes the plugin's commands to a browser.
//
//   POST /invoke/<command>   JSON arguments in, the command's JSON result out (200); a command the plugin
//                            would reject answers 422 with the message as a JSON string; 404 unknown command
//   GET  /events             Server-Sent Events: `sync:status` and `sync:conflict`, payloads as the plugin emits
//   GET  /...                the static page (no token needed: it holds no secret and no daemon access)
//
// It can drive a signed-in daemon, so it is locked down: loopback only unless --host names an address, a random
// 256-bit token (Authorization: Bearer) on /invoke and /events, a Host allow-list (DNS rebinding), an Origin
// check and JSON-only POSTs (cross-site requests), no CORS, no preflight, a body limit, a cap on event streams,
// and a failure throttle on the token.
import { createHash, randomBytes, timingSafeEqual } from 'crypto';
import { existsSync, lstatSync, readFileSync, realpathSync, rmSync, statSync } from 'fs';
import { isIP } from 'net';
import { join, normalize, resolve, sep } from 'path';
import { COMMANDS, CommandError, checkArgs, disconnectedStatus, toConflict, toStatus, type Ctx, type Surface } from './commands';
import type { DaemonLink, Stream } from './daemon';

export const STATUS_EVENT = 'sync:status';
export const CONFLICT_EVENT = 'sync:conflict';
/** Web mode only (not a plugin event): the daemon wanted to open this sign-in URL in a browser. */
export const OPEN_EVENT = 'web:open';

const MAX_BODY = 64 * 1024;
const MAX_STREAMS = 8;
const FAILURES_PER_MINUTE = 30;
const RELAY_BACKOFF_MS = 2_000;
const HEARTBEAT_MS = 15_000;

export interface BridgeOptions {
  daemon: DaemonLink;
  surface: Surface;
  /** Directory of the built harness page; without it the bridge serves only the API. */
  staticDir?: string;
  /** Address to listen on. Default 127.0.0.1. A wildcard address is refused. */
  host?: string;
  /** Extra Host header values to accept (e.g. the tailnet name of this machine). Without a port, the bridge's port is used. */
  allowHosts?: string[];
  port?: number;
  /** Default: 32 random bytes, hex. */
  token?: string;
  relayBackoffMs?: number;
  /**
   * The file the daemon's `open` shim writes the sign-in URL to (see start-daemon.sh). The bridge relays it to
   * the page as `web:open` so the person's own browser opens it. Must be a regular file owned by this user.
   */
  openFile?: string;
}

export interface Bridge {
  url: string;
  host: string;
  port: number;
  token: string;
  stop(): Promise<void>;
}

export const isLoopback = (h: string) => h === '127.0.0.1' || h === 'localhost' || h === '::1' || h === '[::1]';
const sha = (s: string) => createHash('sha256').update(s).digest();
const tokenOk = (given: string, token: string) => timingSafeEqual(sha(given), sha(token));

export async function startBridge(opts: BridgeOptions): Promise<Bridge> {
  const host = opts.host ?? '127.0.0.1';
  if (host === '0.0.0.0' || host === '::' || host === '' || host === '*') {
    throw new Error(`refusing to listen on the wildcard address '${host}': pass the one address to serve (loopback, or this machine's tailnet address)`);
  }
  if (host !== 'localhost' && !isIP(host)) throw new Error(`--host must be an IP address, got '${host}'`);
  const token = opts.token ?? randomBytes(32).toString('hex');
  if (token.length < 32) throw new Error('the bridge token must be at least 32 characters');
  const backoff = opts.relayBackoffMs ?? RELAY_BACKOFF_MS;
  const staticDir = opts.staticDir ? resolve(opts.staticDir) : undefined;

  // ---- relays: one upstream watcher per event kind, fanned out to every connected page ----
  type Client = { send(event: string, payload: unknown): void; close(): void };
  const clients = new Set<Client>();
  let lastStatus: unknown = null;
  // The sign-in URL waits for a page to take it (a page opened after the click still gets it); replaced by the next one.
  let pendingOpen: { url: string } | null = null;
  let stopped = false;
  let relaysStarted = false;
  const timers = new Set<ReturnType<typeof setTimeout>>();
  const streams = new Set<Stream>();
  const broadcast = (event: string, payload: unknown) => clients.forEach((c) => c.send(event, payload));
  const later = (fn: () => void, ms: number) => {
    const t = setTimeout(() => { timers.delete(t); fn(); }, ms);
    timers.add(t);
  };

  function relay(method: 'WatchSyncStatus' | 'WatchConflicts') {
    let told = false; // one DISCONNECTED report per outage, as the plugin does
    const open = () => {
      if (stopped) return;
      let stream: Stream | undefined;
      const retry = (reason: string) => {
        if (stream) streams.delete(stream);
        if (method === 'WatchSyncStatus' && !told) {
          told = true;
          lastStatus = disconnectedStatus(opts.surface, reason);
          broadcast(STATUS_EVENT, lastStatus);
        }
        later(open, backoff);
      };
      try {
        stream = opts.daemon.watch(
          method,
          (e) => {
            if (method === 'WatchSyncStatus') {
              told = false;
              lastStatus = toStatus(opts.surface, e);
              if ((lastStatus as { state_name: string }).state_name !== 'AUTHENTICATING') pendingOpen = null;
              broadcast(STATUS_EVENT, lastStatus);
            } else {
              broadcast(CONFLICT_EVENT, toConflict(e));
            }
          },
          (err) => retry(err ? `status stream failed: ${err.message}` : 'status stream ended')
        );
        streams.add(stream);
      } catch (e) {
        retry(`status subscribe failed: ${String((e as Error)?.message ?? e)}`);
      }
    };
    open();
  }
  const ensureRelays = () => {
    if (relaysStarted || stopped) return;
    relaysStarted = true;
    relay('WatchSyncStatus');
    relay('WatchConflicts');
  };
  function pollOpenFile() {
    const file = opts.openFile;
    if (!file) return;
    try {
      const st = lstatSync(file);
      if (!st.isFile() || st.uid !== process.getuid!() || st.size > 8192) return;
      const text = readFileSync(file, 'utf8').trim();
      rmSync(file, { force: true });
      const url = new URL(text);
      if (url.protocol !== 'http:' && url.protocol !== 'https:') return;
      pendingOpen = { url: url.toString() };
      broadcast(OPEN_EVENT, pendingOpen);
    } catch {
      /* no file yet, or not a URL */
    }
  }
  const openPoll = opts.openFile ? setInterval(pollOpenFile, 300) : undefined;
  const ctx: Ctx = { daemon: opts.daemon, surface: opts.surface, ensureRelays };

  // ---- request checks ----
  let allowed = new Set<string>();
  const failures: number[] = [];
  const throttled = () => {
    const now = Date.now();
    while (failures.length && failures[0] < now - 60_000) failures.shift();
    return failures.length >= FAILURES_PER_MINUTE;
  };

  const headers = (extra: Record<string, string> = {}) => ({
    'cache-control': 'no-store',
    'x-content-type-options': 'nosniff',
    'referrer-policy': 'no-referrer',
    'x-frame-options': 'DENY',
    'content-security-policy': "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
    ...extra
  });
  const json = (status: number, body: unknown) => new Response(JSON.stringify(body), { status, headers: headers({ 'content-type': 'application/json' }) });
  const refuse = (status: number, why: string) => json(status, `bridge: ${why}`);

  /** Host (DNS rebinding) and Origin (cross-site) checks, for every request. */
  function guard(req: Request): Response | null {
    const hostHeader = (req.headers.get('host') ?? '').toLowerCase();
    if (!allowed.has(hostHeader)) return refuse(403, 'host not allowed');
    const origin = req.headers.get('origin');
    if (origin !== null && !allowed.has(origin.replace(/^http:\/\//, '').toLowerCase())) return refuse(403, 'origin not allowed');
    if (origin !== null && !origin.startsWith('http://')) return refuse(403, 'origin not allowed');
    const site = req.headers.get('sec-fetch-site');
    if (site !== null && site !== 'same-origin' && site !== 'none') return refuse(403, 'cross-site request');
    return null;
  }

  function authenticate(req: Request): Response | null {
    const m = /^Bearer (.+)$/.exec(req.headers.get('authorization') ?? '');
    // The right token always passes: the throttle only slows wrong guesses, so another local user cannot lock the owner out.
    if (m && tokenOk(m[1], token)) return null;
    const slow = throttled();
    failures.push(Date.now());
    return slow ? refuse(429, 'too many failed attempts; wait a minute') : refuse(401, 'missing or wrong token');
  }

  async function invoke(req: Request, name: string): Promise<Response> {
    if (!/^[a-z_]+$/.test(name) || !Object.hasOwn(COMMANDS, name)) return refuse(404, `command ${name} not found`);
    if (!(req.headers.get('content-type') ?? '').toLowerCase().startsWith('application/json')) return refuse(415, 'the body must be application/json');
    const length = Number(req.headers.get('content-length') ?? '0');
    if (length > MAX_BODY) return refuse(413, 'body too large');
    const text = await req.text();
    if (Buffer.byteLength(text) > MAX_BODY) return refuse(413, 'body too large');
    let args: unknown;
    try {
      args = text.trim() === '' ? {} : JSON.parse(text);
    } catch {
      return refuse(400, 'the body is not valid JSON');
    }
    const command = COMMANDS[name];
    try {
      const result = await command.run(ctx, checkArgs(command, args));
      return json(200, result === undefined ? null : result);
    } catch (e) {
      if (e instanceof CommandError) return json(422, e.body);
      console.error(`[web-harness] ${name} failed unexpectedly:`, e);
      return json(422, `${name} failed: ${String((e as Error)?.message ?? e)}`);
    }
  }

  function events(): Response {
    if (clients.size >= MAX_STREAMS) {
      // Not a token problem: the page keeps its token and retries.
      const full = refuse(503, 'too many event streams; close another tab');
      full.headers.set('Retry-After', '2');
      return full;
    }
    ensureRelays();
    let client: Client;
    let beat: ReturnType<typeof setInterval>;
    const enc = new TextEncoder();
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        const write = (s: string) => { try { controller.enqueue(enc.encode(s)); } catch { /* closed */ } };
        client = {
          send: (event, payload) => write(`event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`),
          close: () => { try { controller.close(); } catch { /* closed */ } }
        };
        clients.add(client);
        write(': connected\n\n');
        if (lastStatus) client.send(STATUS_EVENT, lastStatus);
        if (pendingOpen) client.send(OPEN_EVENT, pendingOpen);
        beat = setInterval(() => write(': keep-alive\n\n'), HEARTBEAT_MS);
      },
      cancel() {
        clients.delete(client);
        clearInterval(beat);
      }
    });
    return new Response(body, { headers: headers({ 'content-type': 'text/event-stream', connection: 'keep-alive' }) });
  }

  function page(path: string): Response {
    if (!staticDir) return refuse(404, 'not found');
    const rel = normalize(decodeURIComponent(path === '/' ? '/index.html' : path)).replace(/^[/\\]+/, '');
    const file = resolve(join(staticDir, rel));
    if (!file.startsWith(staticDir + sep) || rel.split(sep).some((p) => p.startsWith('.')) || !existsSync(file) || !statSync(file).isFile()) return refuse(404, 'not found');
    // a symlink inside the page directory must not lead out of it
    if (!realpathSync(file).startsWith(realpathSync(staticDir) + sep)) return refuse(404, 'not found');
    return new Response(Bun.file(file), { headers: headers() });
  }

  const server = Bun.serve({
    hostname: host,
    port: opts.port ?? 0,
    idleTimeout: 120,
    maxRequestBodySize: MAX_BODY + 1024,
    async fetch(req) {
      const denied = guard(req);
      if (denied) return denied;
      const url = new URL(req.url);
      if (url.pathname === '/events') {
        if (req.method !== 'GET') return refuse(405, 'method not allowed');
        return authenticate(req) ?? events();
      }
      if (url.pathname.startsWith('/invoke/')) {
        if (req.method !== 'POST') return refuse(405, 'method not allowed');
        return authenticate(req) ?? (await invoke(req, url.pathname.slice('/invoke/'.length)));
      }
      if (req.method !== 'GET' && req.method !== 'HEAD') return refuse(405, 'method not allowed');
      try {
        return page(url.pathname);
      } catch {
        return refuse(400, 'bad path');
      }
    }
  });

  const port = server.port as number;
  const names = new Set<string>([...(isLoopback(host) ? ['127.0.0.1', 'localhost', '[::1]'] : [host.includes(':') ? `[${host}]` : host]), ...(opts.allowHosts ?? [])]);
  allowed = new Set([...names].map((n) => (/:\d+$/.test(n) ? n.toLowerCase() : `${n.toLowerCase()}:${port}`)));
  const shown = host.includes(':') ? `[${host}]` : host;

  return {
    url: `http://${shown}:${port}`,
    host,
    port,
    token,
    async stop() {
      stopped = true;
      if (openPoll) clearInterval(openPoll);
      timers.forEach(clearTimeout);
      streams.forEach((s) => s.cancel());
      clients.forEach((c) => c.close());
      await server.stop(true);
      opts.daemon.close();
    }
  };
}
