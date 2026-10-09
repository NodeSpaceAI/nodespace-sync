// The harness page: mounts the Sync extension the way core's shell does, from the extension's
// own default export (app/frontend/index.ts), so a contribution that is not wired there is not
// on the page. Settings sections go in the settings pane, chrome contributions in their slots
// (modal: the body; overlay: top-right of the shell, as core's app-shell places it).
import { mount } from 'svelte';
import './tauri-mock';
import '@core-app-css';
import extensions from '../../app/frontend/index';

const settings = document.getElementById('settings')!;
const labs = document.getElementById('labs')!;
const overlay = document.getElementById('overlay')!;
const modals = document.getElementById('modals')!;

async function load(contribution: { load: () => Promise<{ default: unknown }> }, target: HTMLElement, props: Record<string, unknown> = {}) {
  const module = await contribution.load();
  mount(module.default as never, { target, props });
}

(async () => {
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
