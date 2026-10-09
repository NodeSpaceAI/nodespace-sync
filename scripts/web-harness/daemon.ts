// The bridge's gRPC link to the daemon: the sync proto loaded at run time over the daemon's Unix socket
// (the same approach as scripts/e2e/lib.ts, minus core's node proto, which the plugin never calls).
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';
import { join } from 'path';

export const REPO = join(import.meta.dir, '..', '..');
const PROTO_DIR = join(REPO, 'nodespaced-sync/proto');

export type Call = <T = any>(method: string, request?: object, timeoutMs?: number) => Promise<T>;

export interface Stream {
  cancel(): void;
}

export interface DaemonLink {
  /** A unary RPC of CloudSyncService; a gRPC failure rejects with the status (code, details). */
  call: Call;
  /** A server-streaming RPC; `onEnd` runs when it ends or fails. */
  watch(method: string, onData: (event: any) => void, onEnd: (error?: Error) => void): Stream;
  close(): void;
}

export class GrpcStatus extends Error {
  constructor(public code: number, public details: string, public method: string) {
    super(`${method}: ${details}`);
  }
}

export function connectDaemon(socket: string): DaemonLink {
  const definition = loader.loadSync(join(PROTO_DIR, 'nodespace_sync.proto'), {
    keepCase: false, longs: String, enums: String, defaults: true, oneofs: true, includeDirs: [PROTO_DIR]
  });
  const pkg: any = grpc.loadPackageDefinition(definition);
  const client = new pkg.nodespace.sync.v1.CloudSyncService(`unix:${socket}`, grpc.credentials.createInsecure());
  return {
    call(method, request = {}, timeoutMs = 15_000) {
      return new Promise((resolve, reject) => {
        if (typeof client[method] !== 'function') return reject(new Error(`the daemon proto has no ${method}`));
        client[method](request, { deadline: Date.now() + timeoutMs }, (e: any, r: any) =>
          e ? reject(new GrpcStatus(e.code, e.details ?? '', method)) : resolve(r)
        );
      });
    },
    watch(method, onData, onEnd) {
      const stream = client[method]({});
      let ended = false;
      const end = (e?: Error) => {
        if (!ended) {
          ended = true;
          onEnd(e);
        }
      };
      stream.on('data', onData);
      stream.on('error', (e: Error) => end(e));
      stream.on('end', () => end());
      return { cancel: () => { ended = true; stream.cancel(); } };
    },
    close: () => client.close()
  };
}
