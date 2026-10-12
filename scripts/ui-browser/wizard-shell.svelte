<!--
  Core's app shell around Sync's modal chrome, for the journeys that put Sync's dialogs next to
  core's own first-launch wizard. These are core's real components at the pin, not copies:
  ThemeProvider (the shell's root, its own stacking context) holding the page, the
  OnboardingWizard and the `app-shell-modal` slot, in the order app-shell.svelte renders them.
  The page mounts the Sync chrome into `modal-slot`.
-->
<script lang="ts">
  import ThemeProvider from '$lib/design/components/theme-provider.svelte';
  import OnboardingWizard from '$lib/components/onboarding/onboarding-wizard.svelte';

  let { wizardOpen = false, onPage }: { wizardOpen?: boolean; onPage: () => void } = $props();

  // The initial value only: afterwards the shell opens and closes the wizard itself.
  // svelte-ignore state_referenced_locally
  let open = $state(wizardOpen);
  let identityOnly = $state(false);

  /** Opens the wizard the way app-shell does once core reports onboarding not completed. */
  export function openWizard(asIdentityNudge = false) {
    identityOnly = asIdentityNudge;
    open = true;
  }

  export function wizardIsOpen() {
    return open;
  }
</script>

<ThemeProvider>
  <div class="app-container" data-testid="shell-page">
    <p>The page behind the dialogs.</p>
    <button type="button" data-testid="shell-page-button" onclick={onPage}>A control on the page</button>
  </div>

  <OnboardingWizard
    {open}
    {identityOnly}
    onClose={() => {
      open = false;
      identityOnly = false;
    }}
  />

  <div id="modal-slot"></div>
</ThemeProvider>
