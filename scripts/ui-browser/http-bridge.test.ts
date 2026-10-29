import { afterAll, afterEach, beforeAll, describe, expect, test } from 'bun:test';

// The page-side bridge reads build-time constants and browser globals; give it what it needs.
let respond: () => Response;
const KEYS = ['__REGISTERED__', '__EVENTS__', 'location', 'history', 'sessionStorage', 'fetch'];
const saved = new Map<string, PropertyDescriptor | undefined>();
beforeAll(() => {
  for (const k of KEYS) saved.set(k, Object.getOwnPropertyDescriptor(globalThis, k));
  Object.assign(globalThis, {
    __REGISTERED__: ['list_members', 'sign_in'],
    __EVENTS__: { status: 'sync:status', conflict: 'sync:conflict' },
    location: { hash: '#token=abcdef', pathname: '/', search: '' },
    history: { replaceState: () => {} },
    sessionStorage: { getItem: () => 'abcdef', setItem: () => {} },
    fetch: async () => respond()
  });
});
afterAll(() => {
  for (const k of KEYS) {
    const d = saved.get(k);
    if (d) Object.defineProperty(globalThis, k, d);
    else delete (globalThis as Record<string, unknown>)[k];
  }
});
afterEach(() => { respond = () => new Response('null'); });

const reject = async (name: string): Promise<unknown> => {
  const { invoke } = await import('./http-bridge');
  try {
    await invoke(`plugin:nodespace-sync|${name}`, {});
  } catch (e) {
    return e;
  }
  throw new Error('invoke resolved');
};
const refused = (body: unknown) => (respond = () => new Response(JSON.stringify(body), { status: 422 }));

describe('invoke rejects with the plugin\'s value', () => {
  test('a string body is thrown as a string', async () => {
    refused('InitiateOAuth failed: no network');
    expect(await reject('sign_in')).toBe('InitiateOAuth failed: no network');
  });
  test('a { message, marker } body is thrown as that object', async () => {
    refused({ message: 'not authorized', marker: 'access_refused' });
    expect(await reject('list_members')).toEqual({ message: 'not authorized', marker: 'access_refused' });
  });
  test('any other body is a generic refusal', async () => {
    refused({ nope: 1 });
    expect(await reject('sign_in')).toBe('The web bridge refused the request (422).');
  });
});
