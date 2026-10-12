// Core's own Tauri commands, answered as core's app process answers them on a fresh install of the
// Sync app: no onboarding done yet, one empty database, the daemon healthy. A command not listed here
// answers null and is recorded (`window.__uiApp.unanswered()`), so a journey can show what core asked
// for that this stand-in does not model.
export type CoreCall = { cmd: string; args: unknown };
export type CoreAnswer = { kind: 'value'; value: unknown } | { kind: 'error'; error: string } | { kind: 'unknown'; value: null };

type Args = Record<string, unknown> | undefined;

/** What a journey can change before the page loads (`window.__uiAppPreset`). */
export interface CorePreset {
  /** check_onboarding_status.completed: false shows core's first-launch wizard. */
  onboardingCompleted?: boolean;
  /** The PATH step's "Already configured" state, as on the tester's Mac. */
  pathAlreadyConfigured?: boolean;
  /** Agents the skill step offers to (none: the wizard goes from PATH to the summary). */
  agents?: string[];
  /** A blank local person adds the identity step first. */
  blankIdentity?: boolean;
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
  check_onboarding_status: () => ({
    completed: onboarded ?? preset().onboardingCompleted ?? false,
    pathConfigured: false,
    skillConfigured: false,
    pathAlreadyConfigured: preset().pathAlreadyConfigured ?? true
  }),
  should_prompt_identity_backfill: () => false,
  detect_agents: () => ({ agents: preset().agents ?? [], detectionFailed: false }),
  get_local_identity: () =>
    preset().blankIdentity ? { nodeId: 'person-local', firstName: '', lastName: '', email: '', isBlank: true } : null,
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
  get_all_collections: () => [],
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
  return { kind: 'value', value: answer(args) };
}
