// The part of `@nodespace/extension-api` the Sync frontend reads at run time, for the browser
// simulation (core's real entry pulls in its whole node store). Node lookups answer with the
// collection names the page was given (`?tree=id:Name`, see main.ts); anything else is not found.
type Lookup = { id: string; content: string };
const names = () => ((window as unknown as { __collectionNames?: Record<string, string> }).__collectionNames ?? {});
const lookup = (id: string): Lookup | undefined => (id in names() ? { id, content: names()[id] } : undefined);

export const nodes = {
  getNode: (id: string) => lookup(id),
  fetchNode: async (id: string) => lookup(id)
};
