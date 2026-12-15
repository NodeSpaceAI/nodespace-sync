// The plugin's commands (app/plugin/src), re-implemented over the daemon's gRPC for a browser. Each
// handler returns what the Tauri command returns (same JSON shape, snake_case fields) and refuses with
// the message string the plugin would reject with (the collection admin commands: `{ message, marker? }`). A command the plugin registers and this table lacks,
// or the reverse, fails scripts/web-harness/commands-agree.test.ts.
import type { DaemonLink } from './daemon';
import { GrpcStatus } from './daemon';

/**
 * What a command reports as its failure: Tauri rejects with this string. The collection admin commands
 * reject with `{ message, marker? }` instead (collections.rs `CollectionAdminError`): they pass a marker
 * argument, `null` for a failure with no marker, and the bridge then sends that object.
 */
export class CommandError extends Error {
  constructor(message: string, readonly marker?: string | null) {
    super(message);
  }
  /** The body of a refused call: the plugin's rejection value. */
  get body(): string | { message: string; marker?: string } {
    if (this.marker === undefined) return this.message;
    return this.marker === null ? { message: this.message } : { message: this.message, marker: this.marker };
  }
}

/** collections.rs `ACCESS_REFUSED`: the marker on a refusal of the caller's standing. */
export const ACCESS_REFUSED = 'access_refused';
/** collections.rs `NOT_SUPPORTED`: shown when the daemon does not offer a collection admin call. */
export const NOT_SUPPORTED = 'This version of NodeSpace Sync does not support that yet. Update NodeSpace Sync and try again.';

export interface Surface {
  states: Record<string, number>;
  reasons: Record<string, number>;
}

type ArgType = 'string' | 'boolean' | 'number';
interface Command {
  /** The argument keys the frontend sends (Tauri maps camelCase keys to the Rust parameters) and their types. */
  args: Record<string, ArgType>;
  run(ctx: Ctx, args: Record<string, any>): Promise<unknown>;
}
export interface Ctx {
  daemon: DaemonLink;
  surface: Surface;
  /** Makes sure the status and conflict relays are running (subscribe_status / subscribe_conflicts). */
  ensureRelays(): void;
}

const NAMES = ['Ok', 'Cancelled', 'Unknown', 'InvalidArgument', 'DeadlineExceeded', 'NotFound', 'AlreadyExists', 'PermissionDenied', 'ResourceExhausted', 'FailedPrecondition', 'Aborted', 'OutOfRange', 'Unimplemented', 'Internal', 'Unavailable', 'DataLoss', 'Unauthenticated'];
const codeName = (code: number) => NAMES[code] ?? `Code${code}`;
const isDeadline = (e: unknown) => e instanceof GrpcStatus && e.code === 4;

/** people.rs `refusal`: the daemon's message, or a generic line naming the code. */
const refusal = (e: GrpcStatus) => (e.details.trim() ? e.details.trim() : `The request was refused (${codeName(e.code)}).`);

/**
 * people.rs `call`: a refusal or a timeout becomes the user-facing string. With `asCollection` the failure is
 * in the collection commands' shape (collections.rs): PERMISSION_DENIED carries the access_refused marker and an
 * UNIMPLEMENTED with no text says to update; every failure then has a (possibly null) marker.
 */
async function people<T>(ctx: Ctx, method: string, request: object = {}, asCollection = false): Promise<T> {
  const none = asCollection ? null : undefined;
  try {
    return await ctx.daemon.call<T>(method, request, 15_000);
  } catch (e) {
    if (isDeadline(e)) throw new CommandError('The request timed out. Try again.', none);
    if (e instanceof GrpcStatus) {
      if (asCollection && e.code === 12 && !e.details.trim()) throw new CommandError(NOT_SUPPORTED, null);
      throw new CommandError(refusal(e), asCollection && e.code === 7 ? ACCESS_REFUSED : none);
    }
    throw new CommandError(String((e as Error)?.message ?? e), none);
  }
}

/** people.rs `Intent`: the daemon's `IntentInfo` with snake_case names (counts and times as numbers). */
function intentOf(i: any) {
  return {
    intent_id: i.intentId ?? '', kind: i.kind ?? '', target_address: i.targetAddress ?? '', target_person_id: i.targetPersonId ?? '', role: i.role ?? '', state: i.state ?? '',
    attempts: Number(i.attempts ?? 0), retries: Number(i.retries ?? 0), last_error_kind: i.lastErrorKind ?? '', result_outcome: i.resultOutcome ?? '',
    result_http_status: Number(i.resultHttpStatus ?? 0), result_code: i.resultCode ?? '', result_hint: i.resultHint ?? '', result_message: i.resultMessage ?? '',
    created_at_ms: Number(i.createdAtMs ?? 0), finished_at_ms: Number(i.finishedAtMs ?? 0), next_attempt_at_ms: Number(i.nextAttemptAtMs ?? 0), result_shown: Boolean(i.resultShown)
  };
}

/** commands.rs: `<Rpc> failed: <message>` or `<Rpc> timed out`. */
async function timed<T>(ctx: Ctx, method: string, request: object, ms: number, label = method): Promise<T> {
  try {
    return await ctx.daemon.call<T>(method, request, ms);
  } catch (e) {
    if (isDeadline(e)) throw new CommandError(`${label} timed out`);
    if (e instanceof GrpcStatus) throw new CommandError(`${label} failed: ${e.details}`);
    throw new CommandError(`${label} failed: ${String((e as Error)?.message ?? e)}`);
  }
}

export function toStatus(surface: Surface, event: any) {
  const stateName = typeof event.state === 'string' && event.state in surface.states ? event.state : 'UNKNOWN';
  const reasonName = typeof event.reason === 'string' && event.reason in surface.reasons ? event.reason : 'UNKNOWN';
  return {
    state: surface.states[stateName] ?? event.state,
    state_name: stateName,
    detail: event.detail ?? '',
    reason: surface.reasons[reasonName] ?? event.reason,
    reason_name: reasonName,
    user_email: event.userEmail ?? '',
    first_sync: event.firstSync ? { workspace_name: event.firstSync.workspaceName ?? '', node_count: Number(event.firstSync.nodeCount ?? 0) } : null,
    bind_choice: event.bindChoice
      ? { workspace_name: event.bindChoice.workspaceName ?? '', owner_first_bind: Boolean(event.bindChoice.ownerFirstBind), current_database_name: event.bindChoice.currentDatabaseName ?? '' }
      : null
  };
}

export function disconnectedStatus(surface: Surface, detail: string) {
  return toStatus(surface, { state: 'DISCONNECTED', detail, userEmail: '', firstSync: null, reason: 'REASON_UNSPECIFIED' });
}

export function toConflict(n: any) {
  const cause = n.cause === 'OCC' || n.cause === 'DELETE_WINS' || n.cause === 'RLS' || n.cause === 'UNSYNCED_AT_REMOVAL' || n.cause === 'PUSHED_EDIT_LOST' ? n.cause : 'UNSPECIFIED';
  return { node_id: n.nodeId ?? '', cause, detected_at: n.detectedAt ?? '' };
}

const chatSync = (info: any) => ({
  value: info.value === 'ON' ? 'on' : info.value === 'OFF' ? 'off' : 'unread',
  upload_count: Number(info.uploadCount ?? 0),
  private_collection_ready: Boolean(info.privateCollectionReady),
  workspace_name: info.workspaceName ?? ''
});

async function signOut(ctx: Ctx) {
  try {
    await ctx.daemon.call('SignOut', {}, 5_000);
  } catch (e) {
    if (isDeadline(e)) throw new CommandError('SignOut timed out');
    if (e instanceof GrpcStatus) throw new CommandError(`SignOut failed: status: ${codeName(e.code)}, message: "${e.details}"`);
    throw new CommandError(`SignOut failed: ${String((e as Error)?.message ?? e)}`);
  }
  return null;
}

export const COMMANDS: Record<string, Command> = {
  current_status: {
    args: {},
    // The first event of a status watch, or null when none arrives within 2 seconds.
    run: (ctx) =>
      new Promise((resolve, reject) => {
        let done = false;
        const finish = (fn: () => void) => { if (!done) { done = true; clearTimeout(timer); stream.cancel(); fn(); } };
        let timer: ReturnType<typeof setTimeout>;
        timer = setTimeout(() => finish(() => resolve(null)), 2_000);
        let stream: { cancel(): void } = { cancel() {} };
        try {
          stream = ctx.daemon.watch('WatchSyncStatus', (e) => finish(() => resolve(toStatus(ctx.surface, e))), (err) =>
            finish(() => (err ? reject(new CommandError(`WatchSyncStatus failed: ${err.message}`)) : resolve(null)))
          );
        } catch (e) {
          finish(() => reject(new CommandError(`WatchSyncStatus failed: ${String((e as Error)?.message ?? e)}`)));
        }
      })
  },
  subscribe_status: { args: {}, run: async (ctx) => { ctx.ensureRelays(); return null; } },
  subscribe_conflicts: { args: {}, run: async (ctx) => { ctx.ensureRelays(); return null; } },
  sign_in: { args: {}, run: async (ctx) => (await timed<any>(ctx, 'InitiateOAuth', {}, 10_000)).attemptId },
  cancel_sign_in: { args: {}, run: async (ctx) => Boolean((await timed<any>(ctx, 'CancelSignIn', {}, 10_000)).wasInProgress) },
  sign_out: { args: {}, run: (ctx) => signOut(ctx) },
  sign_out_and_unbind: {
    args: {},
    run: async (ctx) => {
      await timed(ctx, 'BindTenant', {}, 10_000, 'BindTenant (unbind)');
      return signOut(ctx);
    }
  },
  list_people: {
    args: {},
    run: async (ctx) =>
      (await people<any>(ctx, 'ListPeople')).people.map((p: any) => ({ email: p.email, role: p.role, status: p.status, claimed: Boolean(p.claimed), person_node_id: String(p.personNodeId ?? '') }))
  },
  list_tenant_members: {
    args: {},
    run: async (ctx) =>
      (await people<any>(ctx, 'ListTenantMembers')).members.map((m: any) => ({ person_id: m.personId, email: m.email, role: m.role, status: m.status }))
  },
  add_person: {
    args: { email: 'string', role: 'string' },
    run: async (ctx, a) => {
      const r = await people<any>(ctx, 'AddPerson', { email: a.email, role: a.role });
      return { outcome: r.outcome, email: r.email, role: r.role, person_node_id: r.personNodeId, intent_id: r.intentId ?? '', intent_state: r.intentState ?? '' };
    }
  },
  remove_person: {
    args: { email: 'string' },
    run: async (ctx, a) => {
      const r = await people<any>(ctx, 'RemovePerson', { email: a.email });
      return { outcome: r.outcome, email: r.email, person_node_id: r.personNodeId, intent_id: r.intentId ?? '', intent_state: r.intentState ?? '' };
    }
  },
  set_person_role: {
    args: { personId: 'string', role: 'string' },
    run: async (ctx, a) => {
      const r = await people<any>(ctx, 'SetPersonRole', { personId: a.personId, role: a.role });
      return { intent_id: r.intentId ?? '', intent_state: r.intentState ?? '' };
    }
  },
  // people.rs: the changes saved on this device, and the last good lists for when the workspace cannot be reached.
  list_intents: { args: {}, run: async (ctx) => (await people<any>(ctx, 'ListIntents')).intents.map(intentOf) },
  cancel_intent: { args: { intentId: 'string' }, run: async (ctx, a) => intentOf(await people(ctx, 'CancelIntent', { intentId: a.intentId })) },
  confirm_intent: { args: { intentId: 'string' }, run: async (ctx, a) => intentOf(await people(ctx, 'ConfirmIntent', { intentId: a.intentId })) },
  discard_intent: { args: { intentId: 'string' }, run: async (ctx, a) => intentOf(await people(ctx, 'DiscardIntent', { intentId: a.intentId })) },
  get_cached_people: {
    args: {},
    run: async (ctx) => {
      const r = await people<any>(ctx, 'GetCachedPeople');
      return {
        people: r.hasPeople
          ? { read_at_ms: Number(r.peopleReadAtMs), rows: (r.people ?? []).map((p: any) => ({ email: p.email, role: p.role, status: p.status, claimed: Boolean(p.claimed), person_node_id: String(p.personNodeId ?? '') })) }
          : null,
        roster: r.hasRoster
          ? { read_at_ms: Number(r.rosterReadAtMs), rows: (r.roster ?? []).map((m: any) => ({ person_id: m.personId, email: m.email, role: m.role, status: m.status })) }
          : null
      };
    }
  },
  // collections.rs: the collection admin commands; the same JSON shapes (snake_case) and the daemon's own refusal text.
  list_members: {
    args: { collectionId: 'string' },
    run: async (ctx, a) => {
      const r = await people<any>(ctx, 'ListMembers', { collectionId: a.collectionId }, true);
      return {
        members: (r.members ?? []).map((m: any) => ({ person_id: m.personId, permission: m.permission })),
        stakeholder_gate_allows_caller: typeof r.stakeholderGateAllowsCaller === 'boolean' ? r.stakeholderGateAllowsCaller : null
      };
    }
  },
  set_member: {
    args: { collectionId: 'string', personId: 'string', permission: 'string' },
    run: async (ctx, a) => {
      await people(ctx, 'SetMember', { collectionId: a.collectionId, personId: a.personId, permission: a.permission }, true);
      return null;
    }
  },
  remove_member: {
    args: { collectionId: 'string', personId: 'string' },
    run: async (ctx, a) => {
      await people(ctx, 'RemoveMember', { collectionId: a.collectionId, personId: a.personId }, true);
      return null;
    }
  },
  open_collection_to_everyone: {
    args: { collectionId: 'string' },
    run: async (ctx, a) => {
      await people(ctx, 'OpenCollectionToEveryone', { collectionId: a.collectionId }, true);
      return null;
    }
  },
  collection_admin_state: {
    args: { collectionId: 'string' },
    run: async (ctx, a) => {
      const s = await people<any>(ctx, 'GetCollectionAdminState', { collectionId: a.collectionId }, true);
      return {
        caller_is_admin: Boolean(s.callerIsAdmin),
        has_active_admin: Boolean(s.hasActiveAdmin),
        is_restricted: Boolean(s.isRestricted),
        is_private: Boolean(s.isPrivate),
        caller_may_restrict: Boolean(s.callerMayRestrict),
        caller_is_backstop: Boolean(s.callerIsBackstop)
      };
    }
  },
  list_workspaces: {
    args: {},
    run: async (ctx) => {
      const [rows, identity] = await Promise.allSettled([people<any>(ctx, 'ListWorkspaces'), people<any>(ctx, 'GetIdentity')]);
      if (rows.status === 'rejected') throw rows.reason;
      const bound = identity.status === 'fulfilled' ? identity.value.personNodeId ?? '' : '';
      return rows.value.workspaces.map((w: any) => ({
        tenant_schema: w.tenantSchema,
        display_name: w.displayName,
        person_node_id: w.personNodeId,
        role: w.role,
        status: w.status,
        source: w.source,
        current: bound !== '' && w.personNodeId === bound,
        database_id: w.databaseId,
        active: Boolean(w.active)
      }));
    }
  },
  get_chat_sync: { args: {}, run: async (ctx) => chatSync(await people(ctx, 'GetChatSync')) },
  set_chat_sync: {
    args: { enabled: 'boolean', confirmedUploadCount: 'number' },
    run: async (ctx, a) => chatSync(await people(ctx, 'SetChatSync', { enabled: a.enabled, confirmedUploadCount: String(a.confirmedUploadCount) }))
  },
  list_saved_copies: {
    args: {},
    run: async (ctx) => {
      // saved_copies.rs asks for the newest 100 and renames the fields.
      const r = await people<any>(ctx, 'ListSavedCopies', { limit: 100 });
      return {
        copies: (r.copies ?? []).map((c: any) => ({
          entry_id: c.entryId ?? '',
          kind: c.kind,
          when: c.when,
          node_id: c.nodeId,
          title: c.title,
          text: c.text,
          text_truncated: Boolean(c.textTruncated),
          cause: c.cause,
          reason: c.reason,
          workspace: c.workspace
        })),
        total: Number(r.total ?? 0)
      };
    }
  },
  delete_saved_copy: {
    args: { entryId: 'string' },
    run: async (ctx, a) => Number((await people<any>(ctx, 'DeleteSavedCopy', { entryId: a.entryId })).removed ?? 0)
  },
  clear_saved_copies: {
    args: {},
    run: async (ctx) => Number((await people<any>(ctx, 'ClearSavedCopies', {})).removed ?? 0)
  },
  list_refused_relationships: {
    args: {},
    run: async (ctx) => {
      // refused.rs renames the fields.
      const r = await people<any>(ctx, 'ListRefusedRelationships', {});
      return {
        relationships: (r.relationships ?? []).map((x: any) => ({
          edge_id: x.edgeId ?? '',
          rel_type: x.relType ?? '',
          from_id: x.fromId ?? '',
          to_id: x.toId ?? '',
          from_title: x.fromTitle ?? '',
          to_title: x.toTitle ?? '',
          reason: x.reason ?? ''
        })),
        total: Number(r.total ?? 0)
      };
    }
  },
  dismiss_refused_relationship: {
    args: { edgeId: 'string' },
    run: async (ctx, a) => Boolean((await people<any>(ctx, 'DismissRefusedRelationship', { edgeId: a.edgeId })).dismissed)
  },
  dismiss_all_refused_relationships: {
    args: {},
    run: async (ctx) => Number((await people<any>(ctx, 'DismissAllRefusedRelationships', {})).dismissed ?? 0)
  },
  switch_workspace: {
    args: { databaseId: 'string' },
    run: async (ctx, a) => {
      if (a.databaseId.trim() === '') throw new CommandError('This workspace has no database on this device yet. Sign in to it first.');
      await people(ctx, 'ActivateDatabase', { databaseId: a.databaseId });
      return null;
    }
  },
  confirm_first_sync: {
    args: {},
    run: async (ctx) => {
      await timed(ctx, 'ConfirmFirstSync', {}, 10_000);
      return null;
    }
  },
  confirm_bind: {
    args: { choice: 'string' },
    run: async (ctx, a) => {
      const choice = { use_current: 'BIND_CHOICE_USE_CURRENT', start_fresh: 'BIND_CHOICE_START_FRESH' }[a.choice as string];
      if (!choice) throw new CommandError(`unknown bind choice "${a.choice}"`);
      await timed(ctx, 'ConfirmBind', { choice }, 60_000);
      return null;
    }
  },
  // The real command runs the uninstaller as administrator through osascript. A browser must never
  // trigger that: the report is the plugin's own "failed" shape, which the UI shows as text.
  uninstall_sync: {
    args: {},
    run: async () => ({
      outcome: 'failed',
      signed_out: false,
      sign_out_error: null,
      detail: 'Uninstalling is not available in web mode. Run the uninstaller from the installed app.'
    })
  }
};

/** Validates the JSON arguments against the command's declared keys and types (strict: no extra keys). */
export function checkArgs(command: Command, args: unknown): Record<string, any> {
  if (args === undefined || args === null) args = {};
  if (typeof args !== 'object' || Array.isArray(args)) throw new CommandError('the arguments must be a JSON object');
  const given = Object.keys(args as object).sort().join(',');
  const wanted = Object.keys(command.args).sort().join(',');
  if (given !== wanted) throw new CommandError(`invalid args: got [${given}], expected [${wanted}]`);
  for (const [key, type] of Object.entries(command.args)) {
    const v = (args as any)[key];
    const ok = type === 'number' ? Number.isSafeInteger(v) && v >= 0 : typeof v === type;
    if (!ok) throw new CommandError(`invalid args: ${key} must be ${type === 'number' ? 'a non-negative integer' : `a ${type}`}`);
  }
  return args as Record<string, any>;
}
