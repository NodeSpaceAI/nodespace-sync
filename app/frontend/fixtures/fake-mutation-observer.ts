/**
 * For the Sync frontend's vitest files: core's test setup replaces `MutationObserver` with an
 * inert mock, so a test that needs one installs this stand-in. It does not watch the DOM: the test
 * changes the DOM and then calls `deliver()`, as the browser would after that change. The real
 * observer is exercised in a real browser by the ui-browser journeys.
 */
export function installFakeMutationObserver() {
  const live = new Set<FakeMutationObserver>();
  class FakeMutationObserver {
    options: MutationObserverInit | undefined;
    constructor(private readonly callback: MutationCallback) {}
    observe(_target: Node, options?: MutationObserverInit) {
      this.options = options;
      live.add(this);
    }
    disconnect() {
      live.delete(this);
    }
    takeRecords(): MutationRecord[] {
      return [];
    }
    deliver() {
      this.callback([], this as unknown as MutationObserver);
    }
  }
  const original = globalThis.MutationObserver;
  globalThis.MutationObserver = FakeMutationObserver as unknown as typeof MutationObserver;
  return {
    /** Runs every connected observer's callback, as after a DOM change. */
    deliver: () => [...live].forEach((o) => o.deliver()),
    /** How many observers are connected. */
    connected: () => live.size,
    /** What each connected observer was asked to watch (the fake delivers on `deliver()` whatever it is). */
    watched: () => [...live].map((o) => o.options),
    restore: () => {
      globalThis.MutationObserver = original;
    }
  };
}
