# #19 — SurrealDB Cloud capability validation

Reproducible experiments for the validations called out in `nodespace-sync#19`.

## Layout

```
experiments/19-cloud-validation/
├── README.md          (this file)
├── findings.md        (per-item conclusions — built up as experiments run)
├── queries/           (.surql files runnable via surreal sql)
├── transcripts/       (actual stdout from each run, dated)
└── harness/           (small Rust binaries for items needing concurrency or LIVE SELECT)
```

## Running an experiment

All experiments expect three env vars (sourced from the gitignored `.env` at the repo root):

```bash
SURREAL_ENDPOINT_URL=https://<instance>.<region>.surreal.cloud/
SURREAL_ROOT_USER=root
SURREAL_ROOT_PASSWORD='<password>'   # quote single-tickets if it contains $
```

Helper to load and connect:

```bash
PASS=$(grep '^SURREAL_ROOT_PASSWORD=' .env | cut -d= -f2- | sed "s/^'//; s/'$//")
USER=$(grep '^SURREAL_ROOT_USER=' .env | cut -d= -f2-)
URL=$(grep '^SURREAL_ENDPOINT_URL=' .env | cut -d= -f2- | sed 's|^https://|wss://|; s|/$||')

surreal sql --endpoint "$URL" --user "$USER" --pass "$PASS" --auth-level root --pretty < experiments/19-cloud-validation/queries/<file>.surql
```

## Namespace conventions

- `desktop` — tenant namespace for desktop-client data (sync targets this in production).
- `platform` — control-plane namespace (auth links, billing, etc.). Used here for the cross-namespace AUTHENTICATE test (item 2).

Both are created idempotently by the experiment scripts via `DEFINE NAMESPACE … IF NOT EXISTS`.

## Cleanup

Each script ends with explicit `REMOVE TABLE` / `REMOVE NAMESPACE` so the cloud instance is left clean after a run. If a run is interrupted, re-running the same script picks up where it left off because every `DEFINE` uses `IF NOT EXISTS`.
