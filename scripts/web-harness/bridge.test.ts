import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { readFileSync } from 'fs';
import { startBridge, type Bridge } from './bridge';
import { connectDaemon } from './daemon';
import { startFakeDaemon, type FakeDaemon } from './fake-daemon';
import { COMMANDS, toConflict } from './commands';
import { registeredCommands } from '../lib/plugin-commands';

const ROOT = join(import.meta.dir, '..', '..');
const proto = readFileSync(join(ROOT, 'nodespaced-sync/proto/nodespace_sync.proto'), 'utf8');
const enumOf = (name: string) => Object.fromEntries([...proto.split(`enum ${name} {`)[1].split('}')[0].matchAll(/^\s*([A-Z_]+)\s*=\s*(\d+);/gm)].map((m) => [m[1], Number(m[2])]));
const surface = { states: enumOf('State'), reasons: enumOf('Reason') };

let daemon: FakeDaemon;
let bridge: Bridge;
let dir: string;
const openFile = () => join(dir, 'open.url');

beforeAll(async () => {
  daemon = await startFakeDaemon();
  dir = mkdtempSync(join(tmpdir(), 'whb-'));
  writeFileSync(join(dir, 'index.html'), '<html>page</html>');
  writeFileSync(join(dir, '.secret'), 'x');
  bridge = await startBridge({ daemon: connectDaemon(daemon.socket), surface, staticDir: dir, openFile: openFile(), relayBackoffMs: 100 });
});
afterAll(async () => {
  await bridge.stop();
  await daemon.stop();
  rmSync(dir, { recursive: true, force: true });
});

const auth = () => ({ authorization: `Bearer ${bridge.token}` });
const post = (command: string, args: unknown = {}, headers: Record<string, string> = {}) =>
  fetch(`${bridge.url}/invoke/${command}`, { method: 'POST', headers: { ...auth(), 'content-type': 'application/json', ...headers }, body: JSON.stringify(args) });
const invoke = async (command: string, args: unknown = {}) => {
  const r = await post(command, args);
  return { status: r.status, body: await r.json() };
};
// fetch cannot set Host; raw sockets can.
async function raw(request: string): Promise<string> {
  let out = '';
  await new Promise<void>((resolve) => {
    void Bun.connect({ hostname: '127.0.0.1', port: bridge.port, socket: { open: (s) => { s.write(request); }, data: (_, d) => { out += d.toString(); }, close: () => resolve(), end: () => resolve(), error: () => resolve() } });
    setTimeout(resolve, 600);
  });
  return out;
}

describe('access control', () => {
  test('binds 127.0.0.1 only and refuses a wildcard host', async () => {
    expect(bridge.host).toBe('127.0.0.1');
    await expect(startBridge({ daemon: connectDaemon(daemon.socket), surface, host: '0.0.0.0' })).rejects.toThrow('wildcard');
    await expect(startBridge({ daemon: connectDaemon(daemon.socket), surface, host: '::' })).rejects.toThrow('wildcard');
    await expect(startBridge({ daemon: connectDaemon(daemon.socket), surface, host: 'my-mac.example' })).rejects.toThrow('IP address');
  });
  test('the token is random, long, and a short one is refused', async () => {
    expect(bridge.token).toMatch(/^[0-9a-f]{64}$/);
    await expect(startBridge({ daemon: connectDaemon(daemon.socket), surface, token: 'short' })).rejects.toThrow('at least 32');
  });
  test('no token, a wrong token and a token in the query are refused', async () => {
    const body = JSON.stringify({});
    const h = { 'content-type': 'application/json' };
    expect((await fetch(`${bridge.url}/invoke/current_status`, { method: 'POST', headers: h, body })).status).toBe(401);
    expect((await fetch(`${bridge.url}/invoke/current_status`, { method: 'POST', headers: { ...h, authorization: 'Bearer nope' }, body })).status).toBe(401);
    expect((await fetch(`${bridge.url}/invoke/current_status?token=${bridge.token}`, { method: 'POST', headers: h, body })).status).toBe(401);
    expect((await fetch(`${bridge.url}/events`)).status).toBe(401);
    expect((await fetch(`${bridge.url}/events?token=${bridge.token}`)).status).toBe(401);
    expect(daemon.requests.length).toBe(0);
  });
  test('a foreign Host header (DNS rebinding) is refused, even with the token', async () => {
    const res = await raw(`POST /invoke/sign_in HTTP/1.1\r\nHost: evil.example:${bridge.port}\r\nAuthorization: Bearer ${bridge.token}\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}`);
    expect(res).toContain('403');
    const noPort = await raw(`GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n`);
    expect(noPort).toContain('403');
    expect(daemon.requests.length).toBe(0);
  });
  test('localhost and 127.0.0.1 Host names are accepted', async () => {
    const r = await raw(`GET / HTTP/1.1\r\nHost: localhost:${bridge.port}\r\nConnection: close\r\n\r\n`);
    expect(r).toContain('200');
  });
  test('a cross-site Origin is refused, even with the token; no CORS headers are ever sent', async () => {
    for (const origin of ['http://evil.example', 'https://127.0.0.1:' + bridge.port, 'null', `http://127.0.0.1:${bridge.port + 1}`]) {
      const r = await post('sign_in', {}, { origin });
      expect(r.status).toBe(403);
      expect(r.headers.get('access-control-allow-origin')).toBeNull();
    }
    const ok = await post('list_workspaces', {}, { origin: bridge.url });
    expect(ok.headers.get('access-control-allow-origin')).toBeNull();
    const pre = await fetch(`${bridge.url}/invoke/sign_in`, { method: 'OPTIONS', headers: { origin: 'http://evil.example', 'access-control-request-method': 'POST' } });
    expect(pre.status).toBe(403);
    const same = await fetch(`${bridge.url}/invoke/sign_in`, { method: 'OPTIONS', headers: { origin: bridge.url } });
    expect(same.status).toBe(405);
    const site = await post('sign_in', {}, { 'sec-fetch-site': 'cross-site' });
    expect(site.status).toBe(403);
    expect(daemon.requests.find((r) => r.method === 'InitiateOAuth')).toBeUndefined();
  });
  test('only JSON bodies, only POST, bounded size, only known commands', async () => {
    const mark = daemon.requests.length;
    expect((await fetch(`${bridge.url}/invoke/sign_in`, { method: 'POST', headers: { ...auth(), 'content-type': 'text/plain' }, body: '{}' })).status).toBe(415);
    expect((await fetch(`${bridge.url}/invoke/sign_in`, { method: 'GET', headers: auth() })).status).toBe(405);
    expect((await post('sign_in', { pad: 'x'.repeat(70_000) })).status).toBe(413);
    expect((await fetch(`${bridge.url}/invoke/sign_in`, { method: 'POST', headers: { ...auth(), 'content-type': 'application/json' }, body: '{nope' })).status).toBe(400);
    for (const bad of ['nope', '__proto__', 'constructor', 'toString', '..%2f..', 'Sign_In']) expect((await post(bad)).status).toBe(404);
    expect(daemon.requests.length).toBe(mark);
  });
  test('repeated wrong tokens are throttled', async () => {
    const small = await startBridge({ daemon: connectDaemon(daemon.socket), surface });
    let last = 0;
    for (let i = 0; i < 40; i++) last = (await fetch(`${small.url}/events`, { headers: { authorization: 'Bearer wrong' } })).status;
    expect(last).toBe(429);
    // the right token still works: another local user cannot lock the owner out by guessing
    const ok = await fetch(`${small.url}/events`, { headers: { authorization: `Bearer ${small.token}` } });
    expect(ok.status).toBe(200);
    await ok.body!.cancel();
    await small.stop();
  });
  test('a symlink in the page directory does not lead out of it', async () => {
    symlinkSync('/etc/hosts', join(dir, 'link.txt'));
    expect((await fetch(bridge.url + '/link.txt')).status).toBe(404);
    rmSync(join(dir, 'link.txt'));
  });
  test('a body over the cap is refused whatever its framing', async () => {
    const r = await fetch(`${bridge.url}/invoke/sign_in`, { method: 'POST', headers: { ...auth(), 'content-type': 'application/json' }, body: new ReadableStream({ start(c) { c.enqueue(new TextEncoder().encode('{"p":"' + 'x'.repeat(200_000) + '"}')); c.close(); } }), duplex: 'half' } as any).catch(() => null);
    expect(r === null || r.status === 413).toBe(true);
  });
  test('the static page is served without a token, with hardening headers; dotfiles and traversal are not', async () => {
    const r = await fetch(bridge.url + '/');
    expect(r.status).toBe(200);
    expect(await r.text()).toContain('page');
    expect(r.headers.get('content-security-policy')).toContain("default-src 'self'");
    expect(r.headers.get('x-frame-options')).toBe('DENY');
    expect((await fetch(bridge.url + '/.secret')).status).toBe(404);
    expect((await raw(`GET /../../etc/passwd HTTP/1.1\r\nHost: 127.0.0.1:${bridge.port}\r\nConnection: close\r\n\r\n`))).not.toContain('root:');
    expect((await fetch(bridge.url + '/%2e%2e/%2e%2e/etc/passwd')).status).toBe(404);
    expect((await fetch(bridge.url + '/..%2f..%2fetc%2fpasswd')).status).toBe(404);
  });
});

describe('the commands', () => {
  test('every registered command is served (an unimplemented RPC is a refusal, never a missing endpoint)', async () => {
    const registered = registeredCommands(readFileSync(join(ROOT, 'app/plugin/build.rs'), 'utf8'));
    expect(Object.keys(COMMANDS).sort()).toEqual([...registered].sort());
  });

  test('sign_in returns the attempt id; cancel_sign_in the flag', async () => {
    daemon.unary.InitiateOAuth = () => ({ attemptId: 'a-1' });
    daemon.unary.CancelSignIn = () => ({ wasInProgress: true });
    expect(await invoke('sign_in')).toEqual({ status: 200, body: 'a-1' });
    expect(await invoke('cancel_sign_in')).toEqual({ status: 200, body: true });
  });
  test('a refusal is the daemon message as a JSON string with status 422', async () => {
    daemon.unary.InitiateOAuth = () => { throw { code: 9, details: 'no network' }; };
    expect(await invoke('sign_in')).toEqual({ status: 422, body: 'InitiateOAuth failed: no network' });
    daemon.unary.AddPerson = () => { throw { code: 7, details: 'permission denied: members cannot add people' }; };
    expect(await invoke('add_person', { email: 'a@b.test', role: 'member' })).toEqual({ status: 422, body: 'permission denied: members cannot add people' });
    daemon.unary.AddPerson = () => { throw { code: 7, details: '' }; };
    expect((await invoke('add_person', { email: 'a@b.test', role: 'member' })).body).toBe('The request was refused (PermissionDenied).');
  });
  test('collection admin commands reject with { message, marker } as the plugin does', async () => {
    const calls: [string, Record<string, string>][] = [
      ['list_members', { collectionId: 'c1' }],
      ['set_member', { collectionId: 'c1', personId: 'p1', permission: 'modify' }],
      ['remove_member', { collectionId: 'c1', personId: 'p1' }],
      ['open_collection_to_everyone', { collectionId: 'c1' }],
      ['collection_admin_state', { collectionId: 'c1' }]
    ];
    const rpc: Record<string, string> = { list_members: 'ListMembers', set_member: 'SetMember', remove_member: 'RemoveMember', open_collection_to_everyone: 'OpenCollectionToEveryone', collection_admin_state: 'GetCollectionAdminState' };
    for (const [command, args] of calls) {
      daemon.unary[rpc[command]] = () => { throw { code: 7, details: 'not authorized to change members of collection c1' }; };
      expect(await invoke(command, args)).toEqual({ status: 422, body: { message: 'not authorized to change members of collection c1', marker: 'access_refused' } });
      daemon.unary[rpc[command]] = () => { throw { code: 9, details: "You can't remove or demote the last admin" }; };
      expect(await invoke(command, args)).toEqual({ status: 422, body: { message: "You can't remove or demote the last admin" } });
      daemon.unary[rpc[command]] = () => { throw { code: 12, details: '' }; };
      expect(await invoke(command, args)).toEqual({
        status: 422,
        body: { message: 'This version of NodeSpace Sync does not support that yet. Update NodeSpace Sync and try again.' }
      });
      daemon.unary[rpc[command]] = () => { throw { code: 12, details: 'the workspace has no such function' }; };
      expect((await invoke(command, args)).body).toEqual({ message: 'the workspace has no such function' });
    }
  });
  test('a standing refusal on a People command stays a bare string, as in the plugin', async () => {
    daemon.unary.RemovePerson = () => { throw { code: 7, details: 'permission denied' }; };
    expect(await invoke('remove_person', { email: 'a@b.test' })).toEqual({ status: 422, body: 'permission denied' });
  });
  test('people commands map the fields as the plugin does', async () => {
    daemon.unary.ListPeople = () => ({ people: [{ email: 'a@b.test', role: 'member', status: 'active', claimed: false, personNodeId: 'n7' }] });
    daemon.unary.ListTenantMembers = () => ({ members: [{ personId: 'p1', email: 'a@b.test', role: 'owner', status: 'active' }] });
    daemon.unary.AddPerson = (r: any) => ({ outcome: 'added', email: r.email, role: r.role, personNodeId: 'n1', intentId: 'i1', intentState: 'applied' });
    daemon.unary.RemovePerson = (r: any) => ({ outcome: 'queued', email: r.email, personNodeId: 'n1', intentId: 'i2', intentState: 'pending' });
    daemon.unary.SetPersonRole = () => ({ intentId: 'i3', intentState: 'needs_confirmation' });
    expect((await invoke('list_people')).body).toEqual([{ email: 'a@b.test', role: 'member', status: 'active', claimed: false, person_node_id: 'n7' }]);
    expect((await invoke('list_tenant_members')).body).toEqual([{ person_id: 'p1', email: 'a@b.test', role: 'owner', status: 'active' }]);
    expect((await invoke('add_person', { email: 'n@b.test', role: 'member' })).body).toEqual({ outcome: 'added', email: 'n@b.test', role: 'member', person_node_id: 'n1', intent_id: 'i1', intent_state: 'applied' });
    expect((await invoke('remove_person', { email: 'n@b.test' })).body).toEqual({ outcome: 'queued', email: 'n@b.test', person_node_id: 'n1', intent_id: 'i2', intent_state: 'pending' });
    expect(await invoke('set_person_role', { personId: 'p1', role: 'tenant_admin' })).toEqual({ status: 200, body: { intent_id: 'i3', intent_state: 'needs_confirmation' } });
    expect(daemon.requests.at(-1)).toEqual({ method: 'SetPersonRole', request: { personId: 'p1', role: 'tenant_admin', intentId: '' } });
  });
  test('the saved-change commands map the daemon fields with snake_case names and numeric counts and times', async () => {
    const wire = { intentId: 'i1', kind: 'add_person', targetAddress: 'a@b.test', targetPersonId: '', role: 'member', state: 'pending', attempts: 2, retries: 1, lastErrorKind: 'transient', resultOutcome: '', resultHttpStatus: 0, resultCode: '', resultHint: '', resultMessage: '', createdAtMs: '5', finishedAtMs: '0', nextAttemptAtMs: '9', resultShown: false };
    const plain = { intent_id: 'i1', kind: 'add_person', target_address: 'a@b.test', target_person_id: '', role: 'member', state: 'pending', attempts: 2, retries: 1, last_error_kind: 'transient', result_outcome: '', result_http_status: 0, result_code: '', result_hint: '', result_message: '', created_at_ms: 5, finished_at_ms: 0, next_attempt_at_ms: 9, result_shown: false };
    daemon.unary.ListIntents = () => ({ intents: [wire] });
    daemon.unary.CancelIntent = () => ({ ...wire, state: 'cancelled' });
    daemon.unary.ConfirmIntent = () => wire;
    daemon.unary.DiscardIntent = () => wire;
    daemon.unary.GetCachedPeople = () => ({ hasPeople: true, peopleReadAtMs: '1700', people: [{ email: 'a@b.test', role: 'member', status: 'active', claimed: false, personNodeId: 'n7' }], hasRoster: false, rosterReadAtMs: '0', roster: [] });
    expect((await invoke('list_intents')).body).toEqual([plain]);
    expect((await invoke('cancel_intent', { intentId: 'i1' })).body).toEqual({ ...plain, state: 'cancelled' });
    expect(daemon.requests.at(-1)).toEqual({ method: 'CancelIntent', request: { intentId: 'i1' } });
    expect((await invoke('confirm_intent', { intentId: 'i1' })).body).toEqual(plain);
    expect((await invoke('discard_intent', { intentId: 'i1' })).body).toEqual(plain);
    expect((await invoke('get_cached_people')).body).toEqual({
      people: { read_at_ms: 1700, rows: [{ email: 'a@b.test', role: 'member', status: 'active', claimed: false, person_node_id: 'n7' }] },
      roster: null
    });
  });
  test('list_workspaces marks the bound workspace current, and none when the identity read fails', async () => {
    daemon.unary.ListWorkspaces = () => ({ workspaces: [
      { tenantSchema: 't_a', displayName: 'A', personNodeId: 'n1', role: 'owner', status: 'active', source: 'bound', databaseId: 'db1', active: true },
      { tenantSchema: 't_b', displayName: 'B', personNodeId: 'n2', role: 'member', status: 'active', source: 'entry', databaseId: '', active: false }
    ] });
    daemon.unary.GetIdentity = () => ({ personNodeId: 'n1', email: 'o@x.test' });
    const ok = (await invoke('list_workspaces')).body;
    expect(ok.map((w: any) => w.current)).toEqual([true, false]);
    expect(ok[0]).toEqual({ tenant_schema: 't_a', display_name: 'A', person_node_id: 'n1', role: 'owner', status: 'active', source: 'bound', current: true, database_id: 'db1', active: true });
    // an owner's first bind has no person node yet: an empty id on both sides is not a match
    daemon.unary.ListWorkspaces = () => ({ workspaces: [{ tenantSchema: 't_a', displayName: 'A', personNodeId: '', role: 'owner', status: 'active', source: 'owner', databaseId: '', active: false }] });
    daemon.unary.GetIdentity = () => ({ personNodeId: '', email: '' });
    expect((await invoke('list_workspaces')).body.map((w: any) => w.current)).toEqual([false]);
    daemon.unary.ListWorkspaces = () => ({ workspaces: [
      { tenantSchema: 't_a', displayName: 'A', personNodeId: 'n1', role: 'owner', status: 'active', source: 'bound', databaseId: 'db1', active: true },
      { tenantSchema: 't_b', displayName: 'B', personNodeId: 'n2', role: 'member', status: 'active', source: 'entry', databaseId: '', active: false }
    ] });
    daemon.unary.GetIdentity = () => { throw { code: 14, details: 'down' }; };
    expect((await invoke('list_workspaces')).body.map((w: any) => w.current)).toEqual([false, false]);
  });
  test('list_saved_copies asks for the newest 100 and renames the fields', async () => {
    daemon.unary.ListSavedCopies = () => ({ copies: [{ entryId: 'e1', kind: 'superseded_edit', when: '2026-10-12T10:00:00Z', nodeId: 'n1', title: 'T', text: 'T body', textTruncated: false, cause: 'occ', reason: '', workspace: 'W' }], total: 7 });
    const r = (await invoke('list_saved_copies')).body;
    expect(daemon.requests.at(-1)).toEqual({ method: 'ListSavedCopies', request: { limit: 100 } });
    expect(r).toEqual({ copies: [{ entry_id: 'e1', kind: 'superseded_edit', when: '2026-10-12T10:00:00Z', node_id: 'n1', title: 'T', text: 'T body', text_truncated: false, cause: 'occ', reason: '', workspace: 'W' }], total: 7 });
    daemon.unary.ListSavedCopies = () => ({ total: 0 });
    expect((await invoke('list_saved_copies')).body).toEqual({ copies: [], total: 0 });
  });
  test('delete_saved_copy and clear_saved_copies pass the entry id through and return the removed count', async () => {
    daemon.unary.DeleteSavedCopy = () => ({ removed: 1 });
    daemon.unary.ClearSavedCopies = () => ({ removed: 4 });
    expect((await invoke('delete_saved_copy', { entryId: 'e1' })).body).toBe(1);
    expect(daemon.requests.at(-1)).toEqual({ method: 'DeleteSavedCopy', request: { entryId: 'e1' } });
    expect((await invoke('clear_saved_copies')).body).toBe(4);
    expect(daemon.requests.at(-1)?.method).toBe('ClearSavedCopies');
  });
  test('the refused relationship commands rename the fields and pass the edge id through', async () => {
    daemon.unary.ListRefusedRelationships = () => ({ relationships: [{ edgeId: 'e1', relType: 'tasks', fromId: 'a', toId: 'b', fromTitle: 'A', toTitle: '', reason: 'r' }], total: 3 });
    expect((await invoke('list_refused_relationships')).body).toEqual({ relationships: [{ edge_id: 'e1', rel_type: 'tasks', from_id: 'a', to_id: 'b', from_title: 'A', to_title: '', reason: 'r' }], total: 3 });
    daemon.unary.ListRefusedRelationships = () => ({});
    expect((await invoke('list_refused_relationships')).body).toEqual({ relationships: [], total: 0 });
    daemon.unary.DismissRefusedRelationship = () => ({ dismissed: true });
    daemon.unary.DismissAllRefusedRelationships = () => ({ dismissed: 2 });
    expect((await invoke('dismiss_refused_relationship', { edgeId: 'e1' })).body).toBe(true);
    expect(daemon.requests.at(-1)).toEqual({ method: 'DismissRefusedRelationship', request: { edgeId: 'e1' } });
    expect((await invoke('dismiss_all_refused_relationships')).body).toBe(2);
    expect(daemon.requests.at(-1)?.method).toBe('DismissAllRefusedRelationships');
  });
  test('toConflict passes PUSHED_EDIT_LOST through and still maps an unknown cause to UNSPECIFIED', () => {
    expect(toConflict({ nodeId: 'n1', cause: 'PUSHED_EDIT_LOST', detectedAt: 't' })).toEqual({ node_id: 'n1', cause: 'PUSHED_EDIT_LOST', detected_at: 't' });
    expect(toConflict({ nodeId: 'n1', cause: 'NEW_THING', detectedAt: 't' }).cause).toBe('UNSPECIFIED');
  });
  test('chat sync: names, numbers, and the confirmed count passed as a u64', async () => {
    daemon.unary.GetChatSync = () => ({ value: 'OFF', uploadCount: '3', privateCollectionReady: true, workspaceName: 'W' });
    daemon.unary.SetChatSync = () => ({ value: 'ON', uploadCount: '0', privateCollectionReady: true, workspaceName: 'W' });
    expect((await invoke('get_chat_sync')).body).toEqual({ value: 'off', upload_count: 3, private_collection_ready: true, workspace_name: 'W' });
    expect((await invoke('set_chat_sync', { enabled: true, confirmedUploadCount: 3 })).body.value).toBe('on');
    expect(daemon.requests.at(-1)?.request).toEqual({ enabled: true, confirmedUploadCount: '3' });
  });
  test('switch_workspace refuses an empty id without calling the daemon; confirm_first_sync and sign_out work', async () => {
    const before = daemon.requests.length;
    expect((await invoke('switch_workspace', { databaseId: '  ' })).body).toBe('This workspace has no database on this device yet. Sign in to it first.');
    expect(daemon.requests.length).toBe(before);
    daemon.unary.ActivateDatabase = () => ({});
    daemon.unary.ConfirmFirstSync = () => ({});
    daemon.unary.ConfirmBind = () => ({});
    daemon.unary.SignOut = () => ({});
    daemon.unary.BindTenant = () => ({});
    expect((await invoke('switch_workspace', { databaseId: 'db2' })).status).toBe(200);
    expect((await invoke('confirm_first_sync')).status).toBe(200);
    expect((await invoke('confirm_bind', { choice: 'start_fresh' })).status).toBe(200);
    expect(daemon.requests.at(-1)?.request).toEqual({ choice: 'BIND_CHOICE_START_FRESH' });
    expect((await invoke('confirm_bind', { choice: 'merge' })).body).toBe('unknown bind choice "merge"');
    expect((await invoke('sign_out')).status).toBe(200);
    const mark = daemon.requests.length;
    expect((await invoke('sign_out_and_unbind')).status).toBe(200);
    expect(daemon.requests.slice(mark).map((r) => r.method)).toEqual(['BindTenant', 'SignOut']);
  });
  test('sign_out_and_unbind stops at a refused unbind', async () => {
    daemon.unary.BindTenant = () => { throw { code: 9, details: 'busy' }; };
    const mark = daemon.requests.length;
    expect((await invoke('sign_out_and_unbind')).body).toBe('BindTenant (unbind) failed: busy');
    expect(daemon.requests.slice(mark).map((r) => r.method)).toEqual(['BindTenant']);
  });
  test('wrong argument keys or types are refused before the daemon is called', async () => {
    const mark = daemon.requests.length;
    expect((await invoke('add_person', { email: 'a@b.test' })).status).toBe(422);
    expect((await invoke('add_person', { email: 'a@b.test', role: 'member', extra: 1 })).status).toBe(422);
    expect((await invoke('add_person', { email: 5, role: 'member' })).status).toBe(422);
    expect((await invoke('set_chat_sync', { enabled: true, confirmedUploadCount: -1 })).status).toBe(422);
    expect((await invoke('set_chat_sync', { enabled: 'yes', confirmedUploadCount: 1 })).status).toBe(422);
    expect((await invoke('sign_in', { x: 1 })).status).toBe(422);
    expect(daemon.requests.length).toBe(mark);
  });
  test('uninstall_sync never runs the uninstaller: it reports a failure', async () => {
    const mark = daemon.requests.length;
    const r = await invoke('uninstall_sync');
    expect(r.body).toMatchObject({ outcome: 'failed', signed_out: false, sign_out_error: null });
    expect(r.body.detail).toContain('web mode');
    expect(daemon.requests.length).toBe(mark);
  });
  test('current_status returns the first event, as the plugin reports it', async () => {
    const ready = new Promise((r) => setTimeout(r, 200)).then(() => daemon.pushStatus({ state: 'AWAITING_FIRST_SYNC_CONFIRMATION', detail: '', userEmail: 'o@x.test', reason: 'REASON_UNSPECIFIED', firstSync: { workspaceName: 'W', nodeCount: '7' } }));
    const r = await invoke('current_status');
    await ready;
    expect(r.body).toEqual({ state: surface.states.AWAITING_FIRST_SYNC_CONFIRMATION, state_name: 'AWAITING_FIRST_SYNC_CONFIRMATION', detail: '', reason: 0, reason_name: 'REASON_UNSPECIFIED', user_email: 'o@x.test', first_sync: { workspace_name: 'W', node_count: 7 }, bind_choice: null });
  });
});

describe('the event stream', () => {
  async function open(b: Bridge = bridge) {
    const response = await fetch(`${b.url}/events`, { headers: { authorization: `Bearer ${b.token}` } });
    expect(response.status).toBe(200);
    expect(response.headers.get('content-type')).toBe('text/event-stream');
    const reader = response.body!.pipeThrough(new TextDecoderStream()).getReader();
    let buffer = '';
    const events: { event: string; data: any }[] = [];
    void (async () => {
      for (;;) {
        const { value, done } = await reader.read().catch(() => ({ value: undefined, done: true }));
        if (done) return;
        buffer += value;
        let i;
        while ((i = buffer.indexOf('\n\n')) >= 0) {
          const block = buffer.slice(0, i);
          buffer = buffer.slice(i + 2);
          const event = /^event: (.+)$/m.exec(block)?.[1];
          const data = /^data: (.+)$/m.exec(block)?.[1];
          if (event && data) events.push({ event, data: JSON.parse(data) });
        }
      }
    })();
    const until = async (fn: () => boolean, ms = 4000) => { const t = Date.now(); while (!fn()) { if (Date.now() - t > ms) throw new Error('timed out; got ' + JSON.stringify(events)); await new Promise((r) => setTimeout(r, 25)); } };
    return { events, until, close: () => reader.cancel() };
  }

  test('relays status and conflict events as the plugin emits them, and a late page gets the current status', async () => {
    const a = await open();
    await new Promise((r) => setTimeout(r, 300));
    daemon.pushStatus({ state: 'SYNCING', detail: 'x', userEmail: 'o@x.test', reason: 'REASON_UNSPECIFIED', firstSync: null });
    daemon.pushConflict({ nodeId: 'n9', cause: 'OCC', detectedAt: '2026-10-09T00:00:00Z' });
    await a.until(() => a.events.some((e) => e.event === 'sync:status' && e.data.state_name === 'SYNCING') && a.events.some((e) => e.event === 'sync:conflict'));
    expect(a.events.find((e) => e.event === 'sync:conflict')!.data).toEqual({ node_id: 'n9', cause: 'OCC', detected_at: '2026-10-09T00:00:00Z' });
    const b = await open();
    await b.until(() => b.events.some((e) => e.event === 'sync:status' && e.data.state_name === 'SYNCING'));
    await a.close();
    await b.close();
  });
  test('a daemon that goes away is reported DISCONNECTED once, then relayed again when it is back', async () => {
    const a = await open();
    await new Promise((r) => setTimeout(r, 200));
    daemon.dropStreams();
    await a.until(() => a.events.some((e) => e.data.state_name === 'DISCONNECTED'));
    await new Promise((r) => setTimeout(r, 600));
    expect(a.events.filter((e) => e.data.state_name === 'DISCONNECTED').length).toBe(1);
    daemon.pushStatus({ state: 'CONNECTED', detail: '', userEmail: '', reason: 'REASON_UNSPECIFIED', firstSync: null });
    await a.until(() => a.events.some((e) => e.data.state_name === 'CONNECTED'));
    await a.close();
  });
  async function ownBridge() {
    const file = join(dir, `open-${Math.random().toString(36).slice(2)}.url`);
    return { file, b: await startBridge({ daemon: connectDaemon(daemon.socket), surface, openFile: file, relayBackoffMs: 100 }) };
  }
  test('the sign-in URL the daemon shim writes reaches the page as web:open; other schemes are dropped', async () => {
    const { file, b } = await ownBridge();
    const a = await open(b);
    writeFileSync(file, 'javascript:alert(1)\n');
    await new Promise((r) => setTimeout(r, 700));
    expect(a.events.some((e) => e.event === 'web:open')).toBe(false);
    writeFileSync(file, 'http://127.0.0.1:1/authorize?x=1\n');
    await a.until(() => a.events.some((e) => e.event === 'web:open'));
    expect(a.events.find((e) => e.event === 'web:open')!.data).toEqual({ url: 'http://127.0.0.1:1/authorize?x=1' });
    await a.close();
    await b.stop();
  });
  test('a link or a file owned by someone else is not trusted as the sign-in URL', async () => {
    const { file, b } = await ownBridge();
    const a = await open(b);
    const target = join(dir, 'real.url');
    writeFileSync(target, 'http://127.0.0.1:1/via-symlink\n');
    symlinkSync(target, file);
    await new Promise((r) => setTimeout(r, 700));
    expect(a.events.some((e) => e.event === 'web:open')).toBe(false);
    await a.close();
    await b.stop();
  });
  test('a sign-in URL written before any page is connected is delivered to the next page', async () => {
    const { file, b } = await ownBridge();
    writeFileSync(file, 'http://127.0.0.1:1/early\n');
    await new Promise((r) => setTimeout(r, 700));
    const a = await open(b);
    await a.until(() => a.events.some((e) => e.event === 'web:open' && e.data.url.endsWith('/early')));
    await a.close();
    await b.stop();
  });
  test('an unreachable daemon is reported DISCONNECTED once, not on every retry', async () => {
    const dead = await startBridge({ daemon: connectDaemon(join(dir, 'missing.sock')), surface, relayBackoffMs: 50 });
    const response = await fetch(`${dead.url}/events`, { headers: { authorization: `Bearer ${dead.token}` } });
    const reader = response.body!.pipeThrough(new TextDecoderStream()).getReader();
    let text = '';
    const stop = Date.now() + 1200;
    while (Date.now() < stop) {
      const r = await Promise.race([reader.read(), new Promise<{ value: undefined }>((res) => setTimeout(() => res({ value: undefined }), 200))]);
      if (r.value) text += r.value;
    }
    expect((text.match(/event: sync:status/g) ?? []).length).toBe(1);
    expect(text).toContain('DISCONNECTED');
    await reader.cancel();
    await dead.stop();
  });
  test('the number of event streams is capped', async () => {
    const opened = [];
    for (let i = 0; i < 8; i++) opened.push(await open());
    const full = await fetch(`${bridge.url}/events`, { headers: auth() });
    expect(full.status).toBe(503);
    expect(full.headers.get('retry-after')).toBe('2');
    for (const o of opened) await o.close();
  });
});
