// The harness page: mounts the Sync extension the way core's shell does, from the extension's
// own default export (app/frontend/index.ts), so a contribution that is not wired there is not
// on the page. Settings sections go in the settings pane, chrome contributions in their slots
// (modal: the body; overlay: top-right of the shell, as core's app-shell places it).
//
// With `?shell` the modal chrome goes instead into core's real shell root next to core's real
// first-launch wizard (wizard-shell.svelte); `?shell&wizard` opens the wizard at load, as core
// does on a first launch. Core's onboarding commands are answered as on a fresh install whose
// shell profile already has the NodeSpace path.
import { mount } from 'svelte';
import './tauri-mock';
import '@core-app-css';
import extensions from '../../app/frontend/index';
import WizardShell from './wizard-shell.svelte';

const settings = document.getElementById('settings')!;
const labs = document.getElementById('labs')!;
const overlay = document.getElementById('overlay')!;
let modals = document.getElementById('modals')!;

async function load(contribution: { load: () => Promise<{ default: unknown }> }, target: HTMLElement, props: Record<string, unknown> = {}) {
  const module = await contribution.load();
  mount(module.default as never, { target, props });
}

function mountShell(params: URLSearchParams) {
  const mock = (window as any).__mock;
  mock.host('check_onboarding_status', { completed: false, pathConfigured: false, skillConfigured: false, pathAlreadyConfigured: true });
  mock.host('detect_agents', { agents: [], detectionFailed: false });
  mock.host('get_local_identity', null);
  mock.host('complete_onboarding', null);
  const root = document.createElement('div');
  root.style.display = 'contents';
  document.body.insertBefore(root, modals);
  const pageClicks = { count: 0 };
  const shell = mount(WizardShell, { target: root, props: { wizardOpen: params.has('wizard'), onPage: () => void (pageClicks.count += 1) } }) as {
    openWizard: (asIdentityNudge?: boolean) => void;
    wizardIsOpen: () => boolean;
  };
  (window as any).__shell = {
    openWizard: (asIdentityNudge?: boolean) => shell.openWizard(asIdentityNudge),
    wizardIsOpen: () => shell.wizardIsOpen(),
    pageClicks: () => pageClicks.count
  };
  modals = document.getElementById('modal-slot')!;
}

(async () => {
  const params = new URLSearchParams(location.search);
  if (params.has('shell')) mountShell(params);
  const mounts: Promise<void>[] = [];
  for (const extension of extensions) {
    for (const section of extension.settingsSections ?? []) mounts.push(load(section, settings, { navigate: () => {} }));
    for (const slot of extension.replaceableSlots ?? []) {
      if (slot.slot === 'collaboration.entry' && location.search.includes('labs')) mounts.push(load(slot, labs));
    }
    for (const chrome of extension.chrome ?? []) {
      mounts.push(load(chrome, chrome.slot === 'app-shell-overlay' ? overlay : modals));
    }
  }
  await Promise.all(mounts);
  document.body.dataset.ready = 'true';
})();
