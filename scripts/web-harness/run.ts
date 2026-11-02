// `bun run web-harness`: builds the Sync UI harness page for web mode, starts the bridge (which serves the page and
// the plugin commands over HTTP) and prints what to do on the machine you browse from. It does not start the daemon:
// scripts/web-harness/start-daemon.sh does, with an isolated home and a shim that keeps any browser off this Mac's screen.
//
//   bun run web-harness [--port 47300] [--signin-port 47301] [--host 127.0.0.1] [--allow-host name[:port]]
//                       [--state-dir /private/tmp/nswh-<uid>] [--core <core checkout>]
import { hostname, userInfo } from 'os';
import { join } from 'path';
import { parseArgs } from 'util';
import { buildHarness, pluginSurface } from '../ui-browser/harness';
import { isLoopback, startBridge } from './bridge';
import { connectDaemon } from './daemon';
import { ensureStateDir } from './state-dir';

const { values } = parseArgs({
  options: {
    port: { type: 'string', default: '47300' },
    'signin-port': { type: 'string', default: '47301' },
    host: { type: 'string', default: '127.0.0.1' },
    'allow-host': { type: 'string', multiple: true, default: [] },
    'state-dir': { type: 'string', default: process.env.WEB_HARNESS_DIR ?? `/private/tmp/nswh-${process.getuid!()}` },
    core: { type: 'string' }
  }
});
if (values.core) process.env.NODESPACE_CORE_DIR = values.core;
const dir = values['state-dir']!;
const port = Number(values.port);
const signin = Number(values['signin-port']);
if (!Number.isInteger(port) || port < 1024 || port > 65535 || !Number.isInteger(signin) || signin < 1024 || signin > 65535 || port === signin) {
  throw new Error('--port and --signin-port must be two different ports from 1024 to 65535');
}
ensureStateDir(dir);

console.log('Building the page (core UI + the Sync frontend)...');
await buildHarness(join(dir, 'dist'), { bridge: 'switch' });

let bridge;
try {
  bridge = await startBridge({
    daemon: connectDaemon(join(dir, 'd.sock')),
    surface: pluginSurface(),
    staticDir: join(dir, 'dist'),
    host: values.host,
    allowHosts: values['allow-host'],
    port,
    openFile: join(dir, 'open.url')
  });
} catch (e) {
  throw new Error(`could not start the bridge on ${values.host}:${port}: ${(e as Error).message} (pick another port with --port)`);
}

const me = `${userInfo().username}@${hostname()}`;
const loopback = isLoopback(values.host!);
const shownHost = values.host!.includes(':') ? `[${values.host}]` : values.host;
const tunnel = loopback
  ? `1. Tunnel from YOUR computer (a new terminal there; keep it open). The second port carries the browser's sign-in redirect to the daemon:

   ssh -L ${port}:127.0.0.1:${port} -L ${signin}:127.0.0.1:${signin} ${me}`
  : `1. The bridge listens on ${values.host}:${port} only, so browse to it directly (for example over the tailnet; a name other than that address needs --allow-host). Tunnel just the sign-in port from YOUR computer (a new terminal there; keep it open); it carries the browser's sign-in redirect to the daemon:

   ssh -L ${signin}:127.0.0.1:${signin} ${me}`;
const pageUrl = loopback ? `http://127.0.0.1:${port}/` : `http://${shownHost}:${port}/`;
console.log(`
Web mode is up. Token-protected: anyone without the token cannot drive the daemon.

${tunnel}

2. Open this in YOUR browser (the part after # is the token and is never sent anywhere):

   ${pageUrl}#token=${bridge.token}

3. On this machine, start the daemon (a debug build of nodespaced; see the README for the build command):

   NODESPACED_SYNC_HOST=<worker host> NODESPACED_SYNC_SUPABASE_URL=<supabase url> NODESPACED_SYNC_ANON_KEY=<anon key> \\
     WEB_HARNESS_DIR=${dir} WEB_HARNESS_SIGNIN_PORT=${signin} bash scripts/web-harness/start-daemon.sh

Ctrl-C here stops the bridge. State and the built page are in ${dir}.
`);
process.on('SIGINT', async () => { await bridge.stop(); process.exit(0); });
process.on('SIGTERM', async () => { await bridge.stop(); process.exit(0); });
