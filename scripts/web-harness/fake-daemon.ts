// A stand-in daemon for the bridge's tests: the real CloudSyncService proto served over a Unix socket, with
// per-method handlers the test sets. Streams (WatchSyncStatus / WatchConflicts) are pushed by the test.
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';
import { mkdtempSync, rmSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { REPO } from './daemon';

export interface FakeDaemon {
  socket: string;
  /** Unary handlers by RPC name; return the reply or throw {code, details}. */
  unary: Record<string, (request: any) => any | Promise<any>>;
  requests: { method: string; request: any }[];
  pushStatus(event: object): void;
  pushConflict(event: object): void;
  /** Ends every open watch stream (a daemon restart). */
  dropStreams(): void;
  stop(): Promise<void>;
}

export async function startFakeDaemon(): Promise<FakeDaemon> {
  const dir = mkdtempSync(join(tmpdir(), 'wh-'));
  const socket = join(dir, 'd.sock');
  const protoDir = join(REPO, 'nodespaced-sync/proto');
  const def = loader.loadSync(join(protoDir, 'nodespace_sync.proto'), { keepCase: false, longs: String, enums: String, defaults: true, oneofs: true, includeDirs: [protoDir] });
  const pkg: any = grpc.loadPackageDefinition(def);
  const service = pkg.nodespace.sync.v1.CloudSyncService.service as Record<string, any>;
  const fake: FakeDaemon = {
    socket,
    unary: {},
    requests: [],
    pushStatus: (e) => statusStreams.forEach((s) => s.write(e)),
    pushConflict: (e) => conflictStreams.forEach((s) => s.write(e)),
    dropStreams: () => [...statusStreams, ...conflictStreams].forEach((s) => s.end()),
    stop: async () => {
      fake.dropStreams();
      await new Promise<void>((r) => server.tryShutdown(() => r()));
      rmSync(dir, { recursive: true, force: true });
    }
  };
  const statusStreams = new Set<any>();
  const conflictStreams = new Set<any>();
  const handlers: Record<string, any> = {};
  for (const [name, spec] of Object.entries(service)) {
    if (spec.responseStream) {
      const set = name === 'WatchConflicts' ? conflictStreams : statusStreams;
      handlers[name] = (call: any) => {
        set.add(call);
        call.on('cancelled', () => set.delete(call));
        call.on('close', () => set.delete(call));
      };
    } else {
      handlers[name] = async (call: any, cb: any) => {
        fake.requests.push({ method: name, request: call.request });
        try {
          const handler = fake.unary[name];
          if (!handler) return cb({ code: grpc.status.UNIMPLEMENTED, details: `fake daemon: no ${name}` });
          cb(null, await handler(call.request));
        } catch (e: any) {
          cb({ code: e.code ?? grpc.status.UNKNOWN, details: e.details ?? String(e) });
        }
      };
    }
  }
  const server = new grpc.Server();
  server.addService(pkg.nodespace.sync.v1.CloudSyncService.service, handlers);
  await new Promise<void>((resolve, reject) => server.bindAsync(`unix:${socket}`, grpc.ServerCredentials.createInsecure(), (e) => (e ? reject(e) : resolve())));
  return fake;
}
