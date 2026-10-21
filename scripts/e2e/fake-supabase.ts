// fake-supabase.ts: ONE local port standing in for a Supabase project, for the e2e rig.
//   /auth/v1/*      GoTrue-lite: authorize (instant "Google"), token (pkce, refresh_token), user, logout
//   /rest/v1/*      reverse proxy to a real local PostgREST (JWT checked there; auth.uid() via request.jwt.claims)
//   /realtime/v1/*  Phoenix-channels shim: phx_join / heartbeat / postgres_changes fed by Postgres NOTIFY
//   /__e2e/user     control: POST {id,email} picks the account the next authorize signs in as
//   /__e2e/delay     control: POST {dev,ms} holds that device's REST writes for ms (a stale push); ms=0 clears
//   /__e2e/failrpc  control: POST {dev,name,on} makes REST calls of rpc/<name> from that device fail (503) while the rest of REST works
//   /__e2e/failwrites control: POST {dev,table,on,methods?} makes writes (POST/PATCH/DELETE, or only the listed methods) to /rest/v1/<table> from that device fail (503) while reads and every other table work
//   /__e2e/swallowwrites control: POST {dev,table,on,methods?} makes writes to /rest/v1/<table> from that device answer 200 with an empty body array without reaching the database (what a row-level-security refusal looks like to a PATCH/DELETE: zero rows affected)
//   /__e2e/failreads control: POST {dev,table,on,status?,retryAfter?} makes GETs of /rest/v1/<table> from that device fail (503, or status) with a Retry-After of retryAfter seconds when given; GET /__e2e/readsrefused?dev=&table= returns the number refused so far
//   /__e2e/ttl       control: POST {seconds} sets the lifetime of the access tokens issued from now on (default 3600)
//   /__e2e/failrefresh control: POST {responses:[{status,retryAfter?}...]} makes the next refresh-token grants fail in that order (e.g. 503, 503, 429 with Retry-After), then refreshes work again; GET /__e2e/refreshes returns {ok, failed, pending}
//   /__e2e/logouts  control: GET the query strings of the /auth/v1/logout calls so far (the daemon must send scope=local)
//   /__e2e/rtdrop    control: POST {dev,table,on} stops Realtime rows of that table reaching that device (the REST side is untouched)
//   /__e2e/writes  control: GET?dev=<d> lists every REST write (POST/PATCH/DELETE) that device sent so far: {method,path,search,body,refused} (refused = answered 503 by failwrites)
//   /__e2e/partition control: POST {dev,on} makes REST/realtime for that device (anon-key `dev` claim) fail (503), to simulate being offline
// NOT real Supabase: no email flows, no rate limits, no real Google. Local use only; never contacts the internet.
import { createHash, createHmac, randomBytes } from "node:crypto";
import { sign } from "./gen-anon.ts";
import { SQL } from "bun";

const PORT = Number(process.env.SUPA_PORT), REST = `http://127.0.0.1:${process.env.REST_PORT}`;
const SECRET = process.env.JWT_SECRET!;
const pg = new SQL({ url: `postgres://postgres@127.0.0.1:${process.env.PGPORT}/postgres`, max: 4 });
const log = (...a: unknown[]) => console.log(new Date().toISOString(), ...a);

type User = { id: string; email: string };
let current: User | null = null;
const partitioned = new Set<string>();
const dropRt = new Set<string>(); // `${dev}:${table}`: realtime rows of that table are not delivered to that device
const failedRpc = new Set<string>(); // `${dev}:${rpc name}`
const failedWrites = new Map<string, Set<string> | null>(); // `${dev}:${table}` -> the methods refused (null: every write)
const swallowedWrites = new Map<string, Set<string> | null>(); // same shape as failedWrites: answered `[]` (zero rows), never forwarded
const failedReads = new Map<string, { status: number; retryAfter?: number }>(); // `${dev}:${table}`
const readsRefused = new Map<string, number>();
const delays = new Map<string, number>(); // dev -> ms to hold REST writes (POST/PATCH/DELETE), to make a push arrive stale
// A device is identified by the `dev` claim in the anon key it was started with (run per daemon by lib.ts), so two
// devices of the SAME person can be cut off / delayed independently.
const devFromKey = (key: string) => { try { const [h, p, sg] = key.split("."); if (createHmac("sha256", SECRET).update(`${h}.${p}`).digest("base64url") !== sg) return ""; return (JSON.parse(Buffer.from(p, "base64url").toString()).dev as string) ?? ""; } catch { return ""; } };
const devOf = (req: Request) => devFromKey(req.headers.get("apikey") ?? "");
const codes = new Map<string, { user: User; challenge: string }>();
const refresh = new Map<string, User>();

const refreshFailures: { status: number; retryAfter?: number }[] = []; // consumed one per refresh_token grant
const refreshStats = { ok: 0, failed: 0 };
const writeLog: { dev: string; method: string; path: string; search: string; body: string; refused: boolean }[] = []; // every REST write a device sent; refused = answered 503 by /__e2e/failwrites
const logouts: string[] = []; // query strings of the logout calls
let ttl = 3600; // access-token lifetime in seconds; /__e2e/ttl shortens it so the daemon's in-session refresh path runs often
const s256 = (v: string) => createHash("sha256").update(v).digest("base64url");
function session(u: User) {
  const iat = Math.floor(Date.now() / 1000), exp = iat + ttl;
  const access = sign({ aud: "authenticated", sub: u.id, role: "authenticated", email: u.email, iat, exp, session_id: randomBytes(8).toString("hex") }, SECRET);
  const rt = randomBytes(12).toString("base64url");
  refresh.set(rt, u);
  return { access_token: access, token_type: "bearer", expires_in: ttl, expires_at: exp, refresh_token: rt,
    user: { id: u.id, aud: "authenticated", role: "authenticated", email: u.email, email_confirmed_at: new Date().toISOString(),
      app_metadata: { provider: "google", providers: ["google"] }, user_metadata: { email: u.email, email_verified: true },
      identities: [{ provider: "google", identity_data: { email: u.email, email_verified: true } }] } };
}
const json = (o: unknown, status = 200) => new Response(JSON.stringify(o), { status, headers: { "content-type": "application/json" } });
function claims(req: Request): any | null {
  const t = (req.headers.get("authorization") ?? "").replace(/^Bearer /i, ""); const [h, p, s] = t.split(".");
  if (!s || createHmac("sha256", SECRET).update(`${h}.${p}`).digest("base64url") !== s) return null;
  const c = JSON.parse(Buffer.from(p, "base64url").toString()); return c.exp > Date.now() / 1000 ? c : null;
}

// ---- realtime shim ----
type Sub = { dev: string; ws: any; topic: string; schema: string; table: string; jwt: string; id: number };
const subs = new Set<Sub>(); let subId = 0;
const send = (ws: any, m: object) => ws.send(JSON.stringify(m));
async function visibleRow(sub: Sub, id: string) {
  const c = claims(new Request("http://x", { headers: { authorization: `Bearer ${sub.jwt}` } }));
  if (!c) return null;
  return await pg.begin(async (tx) => {
    await tx`select set_config('request.jwt.claims', ${JSON.stringify(c)}, true)`;
    await tx.unsafe("set local role authenticated");
    const rows = await tx.unsafe(`select to_jsonb(t) as r from "${sub.schema}"."${sub.table}" t where id::text = $1`, [id]);
    return rows[0]?.r ?? null;
  });
}
async function dispatch(n: any) {
  for (const sub of subs) {
    if (sub.schema !== n.s || sub.table !== n.t) continue;
    if (dropRt.has(`${sub.dev}:${n.t}`)) continue;
    try {
      let record: unknown = null, old: unknown = null;
      if (n.type === "DELETE") old = n.old; else { record = await visibleRow(sub, n.id); if (!record) continue; }
      send(sub.ws, { topic: sub.topic, event: "postgres_changes", ref: null, payload: { ids: [sub.id], data: {
        schema: n.s, table: n.t, type: n.type, commit_timestamp: new Date().toISOString(), record, old_record: old, errors: null } } });
    } catch (e) { log("rt dispatch error", String(e)); }
  }
}
const listener = new SQL({ url: `postgres://postgres@127.0.0.1:${process.env.PGPORT}/postgres`, max: 1 });
await listener.listen?.("e2e_rt", (p: string) => { try { dispatch(JSON.parse(p)); } catch (e) { log("bad notify", e); } });
// Bun's SQL has no stable LISTEN in every version: fall back to a tiny poll of a notification table if missing.
if (!listener.listen) log("WARNING: Bun.SQL has no listen(); realtime events will not flow");

Bun.serve({
  port: PORT, hostname: "127.0.0.1",
  async fetch(req, server) {
    const url = new URL(req.url), p = url.pathname;
    if (p.startsWith("/realtime/v1/websocket")) { return server.upgrade(req, { data: { dev: devFromKey(url.searchParams.get("apikey") ?? "") } }) ? undefined : new Response("upgrade failed", { status: 400 }); }
    if (p === "/__e2e/partition" && req.method === "POST") {
      const b: any = await req.json(); b.on ? partitioned.add(b.dev) : partitioned.delete(b.dev);
      if (b.on) for (const s of [...subs]) if (s.dev === b.dev) { s.ws.close(); subs.delete(s); }
      log("partition", b.dev, b.on); return json({ ok: true });
    }
    if (p === "/__e2e/rtdrop" && req.method === "POST") {
      const b: any = await req.json(); const k = `${b.dev}:${b.table}`; b.on ? dropRt.add(k) : dropRt.delete(k);
      log("rtdrop", k, b.on); return json({ ok: true });
    }
    if (p === "/__e2e/failrpc" && req.method === "POST") {
      const b: any = await req.json(); const k = `${b.dev}:${b.name}`; b.on ? failedRpc.add(k) : failedRpc.delete(k);
      log("failrpc", k, b.on); return json({ ok: true });
    }
    if (p === "/__e2e/writes" && req.method === "GET") return json(writeLog.filter((w) => w.dev === url.searchParams.get("dev")));
    if (p === "/__e2e/failwrites" && req.method === "POST") {
      const b: any = await req.json(); const k = `${b.dev}:${b.table}`; b.on ? failedWrites.set(k, Array.isArray(b.methods) ? new Set(b.methods.map((m: string) => m.toUpperCase())) : null) : failedWrites.delete(k);
      log("failwrites", k, b.on, b.methods ?? "all writes"); return json({ ok: true });
    }
    if (p === "/__e2e/swallowwrites" && req.method === "POST") {
      const b: any = await req.json(); const k = `${b.dev}:${b.table}`; b.on ? swallowedWrites.set(k, Array.isArray(b.methods) ? new Set(b.methods.map((m: string) => m.toUpperCase())) : null) : swallowedWrites.delete(k);
      log("swallowwrites", k, b.on, b.methods ?? "all writes"); return json({ ok: true });
    }
    if (p === "/__e2e/failreads" && req.method === "POST") {
      const b: any = await req.json(); const k = `${b.dev}:${b.table}`; b.on ? failedReads.set(k, { status: b.status ?? 503, retryAfter: b.retryAfter }) : failedReads.delete(k);
      log("failreads", k, b.on, b.status ?? 503, b.retryAfter ?? "no retry-after"); return json({ ok: true });
    }
    if (p === "/__e2e/readsrefused") return json({ count: readsRefused.get(`${url.searchParams.get("dev")}:${url.searchParams.get("table")}`) ?? 0 });
    if (p === "/__e2e/failrefresh" && req.method === "POST") {
      const b: any = await req.json(); refreshFailures.splice(0, refreshFailures.length, ...(b.responses ?? []));
      log("failrefresh", JSON.stringify(refreshFailures)); return json({ ok: true });
    }
    if (p === "/__e2e/refreshes") return json({ ...refreshStats, pending: refreshFailures.length });
    if (p === "/__e2e/ttl" && req.method === "POST") {
      const b: any = await req.json(); ttl = b.seconds > 0 ? b.seconds : 3600; log("ttl", ttl); return json({ ok: true });
    }
    if (p === "/__e2e/delay" && req.method === "POST") {
      const b: any = await req.json(); b.ms ? delays.set(b.dev, b.ms) : delays.delete(b.dev); log("delay", b.dev, b.ms); return json({ ok: true });
    }
    if (p === "/__e2e/user" && req.method === "POST") {
      const u = (await req.json()) as User; current = u;
      await pg.unsafe(`insert into auth.users(id,email,email_confirmed_at) values ($1,$2,now()) on conflict (id) do update set email=excluded.email, email_confirmed_at=now()`, [u.id, u.email]);
      await pg.unsafe(`insert into auth.identities(user_id,provider,identity_data) values ($1,'google',jsonb_build_object('email',$2::text,'email_verified',true,'name',$3::text)) on conflict (user_id,provider) do update set identity_data=excluded.identity_data`,
        [u.id, u.email, u.email.split("@")[0]]);
      log("signin user ->", u.email); return json({ ok: true });
    }
    if (p === "/auth/v1/authorize") {
      if (!current) return json({ error: "no test user selected (POST /__e2e/user)" }, 400);
      const redirect = url.searchParams.get("redirect_to"), ch = url.searchParams.get("code_challenge");
      if (url.searchParams.get("provider") !== "google" || !redirect || !ch) return json({ error: "bad authorize request" }, 400);
      const code = randomBytes(16).toString("hex"); codes.set(code, { user: current, challenge: ch });
      const loc = new URL(redirect); loc.searchParams.set("code", code);
      log("authorize ->", current.email); return new Response(null, { status: 302, headers: { location: loc.toString() } });
    }
    if (p === "/auth/v1/token" && req.method === "POST") {
      const gt = url.searchParams.get("grant_type"), body: any = await req.json().catch(() => ({}));
      if (gt === "pkce") {
        const c = codes.get(body.auth_code); codes.delete(body.auth_code);
        if (!c || s256(body.code_verifier ?? "") !== c.challenge) return json({ error: "invalid_grant", error_description: "bad code or verifier" }, 400);
        return json(session(c.user));
      }
      if (gt === "refresh_token") {
        if (!req.headers.get("apikey")) return json({ message: "No API key found in request" }, 401); // GoTrue behind the gateway requires it
        const injected = refreshFailures.shift();
        if (injected) {
          refreshStats.failed++;
          return new Response(JSON.stringify({ code: injected.status, error_code: "e2e_injected", msg: "e2e injected refresh failure" }),
            { status: injected.status, headers: { "content-type": "application/json", ...(injected.retryAfter ? { "retry-after": String(injected.retryAfter) } : {}) } });
        }
        refreshStats.ok++;
        const u = refresh.get(body.refresh_token); if (!u) return json({ error: "invalid_grant", error_description: "Invalid Refresh Token" }, 400);
        refresh.delete(body.refresh_token); return json(session(u));
      }
      return json({ error: "unsupported_grant_type" }, 400);
    }
    if (p === "/auth/v1/user") { const c = claims(req); return c ? json({ id: c.sub, email: c.email, aud: "authenticated" }) : json({ msg: "invalid JWT" }, 401); }
    if (p === "/__e2e/logouts") return json(logouts);
    if (p === "/auth/v1/logout") { logouts.push(url.search); return new Response(null, { status: 204 }); }
    if (p.startsWith("/rest/v1/") && partitioned.has(devOf(req))) return json({ message: "e2e partition" }, 503);
    if (p.startsWith("/rest/v1/rpc/") && failedRpc.has(`${devOf(req)}:${p.slice("/rest/v1/rpc/".length)}`)) return json({ message: "e2e rpc failure" }, 503);
    if (req.method === "GET" && p.startsWith("/rest/v1/")) {
      const k = `${devOf(req)}:${p.slice("/rest/v1/".length)}`, failing = failedReads.get(k);
      if (failing) {
        readsRefused.set(k, (readsRefused.get(k) ?? 0) + 1);
        return new Response(JSON.stringify({ message: "e2e read failure" }), { status: failing.status, headers: { "content-type": "application/json", ...(failing.retryAfter ? { "retry-after": String(failing.retryAfter) } : {}) } });
      }
    }
    if (req.method !== "GET" && p.startsWith("/rest/v1/")) {
      let search = url.search; try { search = decodeURIComponent(url.search); } catch { /* keep the raw query */ }
      const entry = { dev: devOf(req), method: req.method, path: p, search, body: (await req.clone().text()).slice(0, 2000), refused: false };
      writeLog.push(entry);
      const refused = failedWrites.get(`${devOf(req)}:${p.slice("/rest/v1/".length)}`);
      if (refused !== undefined && (refused === null || refused.has(req.method))) { entry.refused = true; return json({ message: "e2e write failure" }, 503); }
      const swallowed = swallowedWrites.get(`${devOf(req)}:${p.slice("/rest/v1/".length)}`);
      if (swallowed !== undefined && (swallowed === null || swallowed.has(req.method))) return json([], 200);
    }
    if (p.startsWith("/rest/v1/")) {
      if (req.method !== "GET" && delays.has(devOf(req))) await new Promise((r) => setTimeout(r, delays.get(devOf(req))));
      const target = REST + p.slice("/rest/v1".length) + url.search;
      const h = new Headers(req.headers); h.delete("host");
      const r = await fetch(target, { method: req.method, headers: h, body: ["GET", "HEAD"].includes(req.method) ? undefined : await req.arrayBuffer(), redirect: "manual" });
      const out = new Headers(r.headers); out.delete("content-encoding"); out.delete("content-length"); out.delete("transfer-encoding");
      return new Response(await r.arrayBuffer(), { status: r.status, headers: out });
    }
    return json({ error: "not found", path: p }, 404);
  },
  websocket: {
    message(ws, raw) {
      let m: any; try { m = JSON.parse(String(raw)); } catch { return; }
      if (m.event === "heartbeat") return send(ws, { topic: "phoenix", event: "phx_reply", ref: m.ref, payload: { status: "ok", response: {} } });
      if (m.event === "phx_join") {
        const pc = m.payload?.config?.postgres_changes?.[0]; const jwt = m.payload?.access_token ?? "";
        const jc = claims(new Request("http://x", { headers: { authorization: `Bearer ${jwt}` } }));
        if (!pc || !jc || partitioned.has((ws.data as any).dev))
          return send(ws, { topic: m.topic, event: "phx_reply", ref: m.ref, payload: { status: "error", response: { reason: "invalid token or subscription" } } });
        const sub: Sub = { dev: (ws.data as any).dev, ws, topic: m.topic, schema: pc.schema, table: pc.table, jwt, id: ++subId }; subs.add(sub); (ws.data as any).subs ??= []; (ws.data as any).subs.push(sub);
        send(ws, { topic: m.topic, event: "phx_reply", ref: m.ref, payload: { status: "ok", response: { postgres_changes: [{ id: sub.id, event: "*", schema: pc.schema, table: pc.table }] } } });
        send(ws, { topic: m.topic, event: "system", ref: null, payload: { message: "Subscribed to PostgreSQL", status: "ok", extension: "postgres_changes", channel: m.topic } });
        return;
      }
      if (m.event === "phx_leave") { for (const s of [...subs]) if (s.ws === ws && s.topic === m.topic) subs.delete(s); return send(ws, { topic: m.topic, event: "phx_reply", ref: m.ref, payload: { status: "ok", response: {} } }); }
    },
    close(ws) { for (const s of [...subs]) if (s.ws === ws) subs.delete(s); },
  },
});
log(`fake supabase on http://127.0.0.1:${PORT} (auth + rest proxy -> ${REST} + realtime shim)`);
