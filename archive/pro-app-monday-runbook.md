# nodespace-pro — local two-window runbook (Day 1)

## Prereqs (already met)
- macOS, surreal 3.0.5 installed
- `core/` checked out (fork) and `sync/` on branch `feature/pro-app-monday`
- Local builds done (`cargo build -p nodespace-pro-app` from `sync/`)

## Steps to launch two windows

### 1. Start local SurrealDB
```bash
cd /Users/mayanktomar/nodespace/sync
surreal start memory --bind 127.0.0.1:8001 --user root --pass root
```
*Leave running. Stops with Ctrl-C when you're done.*

### 2. Bootstrap the namespace (idempotent)
```bash
NODESPACE_SYNC_ROOT_PASS=root cargo run --bin sync-bootstrap -- \
  --endpoint ws://127.0.0.1:8001 --namespace nodespace_demo --database main --user root
```
*Waits for "bootstrap complete" and exits.*

### 3. Start the OAuth PKCE cloud-worker (new terminal)
```bash
cd /Users/mayanktomar/nodespace/sync
cargo run -p nodespace-cloud-worker -- \
  --bind 127.0.0.1:8787 \
  --db-endpoint ws://127.0.0.1:8001 \
  --namespace nodespace_demo --database main \
  --held-tags col:demo:owner
```
*Leave running. Brokers `db.signup_or_signin` for the Tauri PKCE flow.*

### 4. Launch Alice's window
```bash
cargo run -p nodespace-pro-app --bin nodespace-pro -- --user alice
```
Tauri window opens. Header shows `alice · nodespace_demo · col:demo` and a green **Connected** pill once the orchestrator finishes setup (~1s).

### 5. Launch Bob's window (new terminal)
```bash
cargo run -p nodespace-pro-app --bin nodespace-pro -- --user bob
```
Same shape, header reads `bob · nodespace_demo · col:demo`.

## Demo flow

1. **In Alice's window:** type `hello from alice` in the input box, press Enter.
   - Alice's list grows immediately (NodeService broadcast).
   - Bob's list shows the new node within ~1s (cloud LIVE SELECT → apply closure → NodeService broadcast → frontend refresh).
2. **In Bob's window:** double-click the node's text, change it to `edited by bob`, press Enter or click away.
   - Bob's list updates (OCC v2).
   - Alice's list updates to match.
3. **In either window:** click the `×` button on the node.
   - Both windows clear the row.

## What's working
- Real `nodespace_core::NodeService` + `SurrealStore` per user (data dir: `~/Library/Application Support/nodespace-pro/<user>/db`).
- Push pipeline: NodeService events → `EventConsumer` → `CloudWriter` (CREATE/UPDATE-OCC/DELETE on cloud).
- Pull pipeline: cloud LIVE SELECT → `EventProcessor` → orchestrator's apply closure → `NodeService::with_client("sync-service")` write → L1 echo gate suppresses the resulting domain event from re-push.
- Stamping: every cloud-bound payload carries `access_tags = ["col:demo"]` (configurable via `--collection`).
- Echo gate: pre-recorded `cloud_written` entry (the May 14 race fix) keeps own writes from round-tripping.

## What's NOT working yet
- **Cross-machine:** points at `ws://127.0.0.1:8001` by default. Pass `--endpoint wss://your-host:port` to switch.
- **Reconnect:** the orchestrator surfaces `Degraded` if the stream drops; no auto-resubscribe yet (Day 3 if it lands).
- **Relationships UI:** the sync pipeline handles them; the UI doesn't render them.

## Troubleshooting

| Symptom | Fix |
|---|---|
| Tauri window never reaches Connected pill | Check Terminal 1 (surreal) is still running. Re-run bootstrap. |
| "no platform data_local_dir" | Should never happen on macOS — file an issue if it does. |
| Window shows nothing but title | Check the dev console (`option + cmd + i`). Look for `invoke` errors. |
| Two windows on same `--user` | Won't work — SurrealKV is single-writer. Use distinct `--user` values. |
| Mismatched `--collection` | UI header shows the resolved value. Both users must share one collection. |

## Custom config
All flags have `NODESPACE_PRO_<NAME>` env-var counterparts:
```bash
NODESPACE_PRO_USER=alice \
NODESPACE_PRO_ENDPOINT=wss://prod-cluster.example.com:443 \
NODESPACE_PRO_COLLECTION=col:engineering \
cargo run --bin nodespace-pro
```
