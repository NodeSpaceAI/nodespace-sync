// Core's own Tauri commands, answered as core's app process answers them on a fresh install of the
// Sync app: no onboarding done yet, a blank local person, one empty database, the daemon reported
// healthy from the start (the slow-daemon cases are modelled on the Sync plugin's side, `linkLater`). A command not listed here
// answers null and is recorded (`window.__uiApp.unanswered()`), so a journey can show what core asked
// for that this stand-in does not model.
export type CoreCall = { cmd: string; args: unknown };
export type CoreAnswer = { kind: 'value'; value: unknown } | { kind: 'error'; error: string } | { kind: 'unknown'; value: null };

type Args = Record<string, unknown> | undefined;
/** A handler throws a string for a command that fails, as Tauri hands a command's error to the frontend. */

/** What a journey can change before the page loads (`window.__uiAppPreset`). */
export interface CorePreset {
  /** check_onboarding_status.completed: false shows core's first-launch wizard. */
  onboardingCompleted?: boolean;
  /** The PATH step's "Already configured" state, as on the tester's Mac. */
  pathAlreadyConfigured?: boolean;
  /** Agents the skill step offers to (none: the wizard goes from PATH to the summary). */
  agents?: string[];
  /**
   * The seeded local person as core reads it: `blank` (a fresh install: the wizard asks "Who are you?"
   * first, the default), `filled`, or `unavailable` (the read fails because the daemon is not up yet,
   * as on the first install test, where the wizard opened on the PATH step).
   */
  identity?: 'blank' | 'filled' | 'unavailable';
  /**
   * check_onboarding_status stays unanswered until `window.__releaseOnboarding()` is called: the Sync
   * prompt (daemon reported signed out) is already open when core decides to show its wizard.
   */
  holdOnboarding?: boolean;
  /**
   * The collections core's sidebar lists (`get_all_collections`): the node plus the member count and the
   * collections it is a member of, as the daemon reports them. Empty by default (an empty database).
   */
  collections?: { id: string; name: string; memberCount: number; parentCollectionIds: string[] }[];
}

const preset = (): CorePreset => ((globalThis as any).__uiAppPreset ?? {}) as CorePreset;

const DATABASE = {
  id: 'db-local',
  name: 'NodeSpace',
  path: '/Users/tester/.nodespace/database/nodespace.db',
  isDefault: true,
  status: 'open',
  createdAt: '2026-10-12T09:00:00Z',
  lastOpenedAt: '2026-10-12T09:00:00Z',
  extensions: {} as Record<string, string>
};

let onboarded: boolean | undefined;

const answers: Record<string, (args: Args) => unknown> = {
  // Onboarding (components/onboarding/onboarding-wizard.svelte, app-shell.svelte)
  check_onboarding_status: () => {
    const status = () => ({
      completed: onboarded ?? preset().onboardingCompleted ?? false,
      pathConfigured: false,
      skillConfigured: false,
      pathAlreadyConfigured: preset().pathAlreadyConfigured ?? true
    });
    if (!preset().holdOnboarding) return status();
    // Every pending ask is answered on release (core may ask more than once).
    const g = globalThis as any;
    const waiting: (() => void)[] = (g.__onboardingWaiting ??= []);
    g.__releaseOnboarding = () => {
      g.__onboardingReleased = true;
      waiting.splice(0).forEach((f) => f());
    };
    if (g.__onboardingReleased) return status();
    return new Promise((resolve) => waiting.push(() => resolve(status())));
  },
  should_prompt_identity_backfill: () => false,
  detect_agents: () => ({ agents: preset().agents ?? [], detectionFailed: false }),
  get_local_identity: () => {
    const identity = preset().identity ?? 'blank';
    if (identity === 'unavailable') throw 'the daemon is not running';
    return identity === 'blank'
      ? { nodeId: 'person-local', firstName: '', lastName: '', email: '', isBlank: true }
      : { nodeId: 'person-local', firstName: 'Tess', lastName: 'Tester', email: 'tess@example.test', isBlank: false };
  },
  get_identity_prefill: () => ({ name: null, email: null }),
  set_local_identity: () => null,
  dismiss_identity_backfill_prompt: () => null,
  configure_path: () => null,
  configure_skill: () => ({ success: true, agentsInstalled: preset().agents ?? [], agentsSkipped: [], cliOnPath: true, cliWarning: null, error: null, failureIsNew: false }),
  complete_onboarding: () => {
    onboarded = true;
    return null;
  },
  // Settings and the daemon (stores/settings.svelte.ts, services/daemon-status.ts)
  get_settings: () => ({ activeDatabasePath: DATABASE.path, display: { renderMarkdown: true, theme: 'light' } }),
  check_daemon_status: () => 'healthy',
  probe_and_recover_channel: () => true,
  get_incompatible_database: () => null,
  get_other_daemon: () => null,
  foreign_machine_wide_registration: () => false,
  // Databases (stores/database.svelte.ts)
  list_databases: () => ({ databases: [DATABASE], defaultDatabaseId: DATABASE.id }),
  initial_database_id: () => DATABASE.id,
  set_active_database: () => null,
  pin_window_database: () => null,
  take_pending_tray_database_selection: () => null,
  list_conflicts: () => [],
  // An empty database (the node stores and viewers)
  get_all_schemas: () => [],
  get_all_collections: () =>
    (preset().collections ?? []).map((c) => ({
      id: c.id,
      content: c.name,
      nodeType: 'collection',
      createdAt: '2026-10-14T09:00:00Z',
      modifiedAt: '2026-10-14T09:00:00Z',
      version: 1,
      lifecycleStatus: 'active',
      properties: {},
      memberCount: c.memberCount,
      parentCollectionIds: c.parentCollectionIds
    })),
  query_nodes_simple: () => [],
  get_node: () => null,
  get_children_tree: () => ({}),
  get_mentioning_roots: () => [],
  conflicts_for_node: () => [],
  list_pending_seed_updates: () => [],
  get_stale_root_count: () => 0,
  // No update offered (the Sync app's update source answers nothing on a dev host)
  check_for_update_command: () => ({ current: '0.1.0', latest: null, update_available: false, download_url: null }),
  frontend_log_enabled: () => false
};

export function answerCore(cmd: string, args: Args): CoreAnswer {
  const answer = answers[cmd];
  if (!answer) return { kind: 'unknown', value: null };
  try {
    return { kind: 'value', value: answer(args) };
  } catch (error) {
    return { kind: 'error', error: String(error) };
  }
}
