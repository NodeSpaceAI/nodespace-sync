//! Cursor-based pull replay for offline catch-up (T10, epic
//! NodeSpaceAI).
//!
//! Realtime only delivers changes while the socket is connected. After the
//! daemon was offline, the steady-state subscription has a gap. This module
//! closes it: query the tenant `nodes` table for every row whose server-assigned
//! `sync_seq` is greater than the persisted cursor, in `sync_seq` order, and map
//! them into the same [`RemoteApply`] values the live path applies. The caller
//! (the reconnect flow — T9) applies them through the shared echo gate and
//! advances the cursor to the batch maximum.
//!
//! A relationship edit bumps its endpoint node's `sync_seq` via a T1 trigger, so
//! a node cursor alone catches access/visibility changes — there is no separate
//! relationship cursor (per the spec).

use anyhow::{bail, Context, Result};

use crate::pull::supabase::{RemoteApply, SupabaseNode};

/// A replay request the cloud answered with a non-success status. Displays exactly as
/// the plain error did; carries the status and the `Retry-After` the cloud sent so a
/// caller can wait as long as it asked (see [`cloud_retry_after`]).
#[derive(Debug)]
pub struct ReplayHttpError {
    pub status: u16,
    pub retry_after: Option<std::time::Duration>,
    message: String,
}

impl std::fmt::Display for ReplayHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ReplayHttpError {}

/// Longest `Retry-After` taken seriously: a larger one is a misconfigured or hostile
/// intermediary.
const MAX_RETRY_AFTER_SECS: u64 = 300;

/// A `Retry-After` header as a wait: delta-seconds only (what the cloud sends), clamped
/// to `[1 s, 5 min]`; an HTTP-date or garbage is ignored.
pub fn parse_retry_after(raw: &str) -> Option<std::time::Duration> {
    let secs: u64 = raw.trim().parse().ok()?;
    Some(std::time::Duration::from_secs(
        secs.clamp(1, MAX_RETRY_AFTER_SECS),
    ))
}

fn http_error(
    what: &str,
    status: u16,
    headers: &reqwest::header::HeaderMap,
    body: &str,
) -> anyhow::Error {
    let retry_after = headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_retry_after);
    let message = if missing_author_columns(status, body) {
        format!("{MISSING_AUTHOR_COLUMNS} ({what}: HTTP {status}: {body})")
    } else {
        format!("{what}: HTTP {status}: {body}")
    };
    anyhow::Error::new(ReplayHttpError {
        status,
        retry_after,
        message,
    })
}

/// What a pull says when the workspace has not had cloud migration 49 applied: the node
/// rows are read with their authors ([`NODE_SELECT`]), which that migration adds, so every
/// read of them is refused until the owner applies it.
pub const MISSING_AUTHOR_COLUMNS: &str = "this workspace needs cloud migration 49 (the authors of comments): its nodes have no created_by_person / modified_by_person columns yet, so this device cannot pull until the workspace owner applies it";

/// Whether a refused read says a column [`NODE_SELECT`] names for the authors does not exist.
fn missing_author_columns(status: u16, body: &str) -> bool {
    status == 400
        && (body.contains("created_by_person") || body.contains("modified_by_person"))
        && body.contains("does not exist")
}

/// The `Retry-After` a failed replay carries, if the cloud sent one.
pub fn cloud_retry_after(err: &anyhow::Error) -> Option<std::time::Duration> {
    err.chain()
        .find_map(|e| e.downcast_ref::<ReplayHttpError>())
        .and_then(|e| e.retry_after)
}

/// Explicit column projection for the node replay — only the columns
/// [`SupabaseNode`] actually deserializes. Replaces a blanket `select=*`, which
/// also streamed `deleted_at` (unused by the apply path) on every row of every
/// replay, including the from-0 gained-collection re-pull. `title` is deliberately
/// absent: it is local-only and not a cloud `nodes` column (a `select=title` would
/// 400). Keep this in lockstep with the `nodes` table columns and `SupabaseNode`.
pub const NODE_SELECT: &str =
    "id,node_type,content,properties,lifecycle_status,version,created_at,modified_at,sync_seq,is_deleted,created_by_person,modified_by_person";

/// Explicit column projection for the relationship replay — only the columns
/// [`crate::pull::supabase::SupabaseRelationship`] deserializes. `select=*` also
/// streamed the unused `version` and `created_at`.
pub const REL_SELECT: &str = "id,in_node,out_node,relationship_type,properties,sync_seq,created_at";

/// PostgREST query params selecting the half-open `sync_seq` window `(lo, hi]`,
/// projected to `select` (the caller passes [`NODE_SELECT`] / [`REL_SELECT`]),
/// ordered by `sync_seq` ascending so the caller advances the cursor monotonically.
///
/// The two `sync_seq` filters are AND-combined by PostgREST, so the **range**
/// predicate on the indexed `sync_seq` column bounds the rows the server fetches
/// from the index — and therefore the number of per-row RLS reachability checks it
/// runs — to at most one window's worth, *before* RLS is evaluated. This is the
/// difference from a plain `sync_seq > lo … LIMIT n` page: `LIMIT` counts rows that
/// *pass* RLS, so on a big tenant with a heavy recursive RLS check a single page
/// can walk (and RLS-check) far more than `n` rows to collect `n` visible ones and
/// blow `statement_timeout`. A bounded range window cannot.
pub fn window_query(lo: u64, hi: u64, select: &str) -> Vec<(String, String)> {
    vec![
        ("sync_seq".to_string(), format!("gt.{lo}")),
        ("sync_seq".to_string(), format!("lte.{hi}")),
        ("order".to_string(), "sync_seq.asc".to_string()),
        ("select".to_string(), select.to_string()),
    ]
}

/// Highest `sync_seq` across a batch. Negatives are ignored so a corrupt row can't
/// rewind the cursor; an empty / all-negative batch yields `None`.
pub fn max_cursor(nodes: &[SupabaseNode]) -> Option<u64> {
    nodes
        .iter()
        .filter(|n| n.sync_seq >= 0)
        .map(|n| n.sync_seq as u64)
        .max()
}

/// Width of each `sync_seq` keyset window. Caps the candidate rows — and thus the
/// per-row RLS checks — a single replay statement scans, keeping each page's RLS
/// scan under the server `statement_timeout` on a large tenant. A full offline gap
/// is caught up as `ceil((max_seq - cursor) / WINDOW)` sequential windows. The exact
/// value trades window round-trips against per-statement RLS cost and is tuned
/// against the live large-tenant `sync_seq` distribution + `statement_timeout`.
const WINDOW: u64 = 1000;

/// How far below the cursor a node or relationship replay starts reading again, in `sync_seq`
/// values, until that part of the table has settled (see [`OverlapState`]).
///
/// `sync_seq` is taken from a sequence when a row is written, not when its transaction
/// commits, so a row can become visible after a row with a higher number. A cursor that sits
/// at the highest number seen would never return it. Reading `(cursor - OVERLAP, …]` again
/// lets such a row arrive once its transaction has committed; the caller skips the rows it
/// already holds (a node by comparing versions, `reconnect::without_held_overlap`; an edge by
/// its id and endpoints, `reconnect::without_held_edge_overlap`). One window is
/// far longer than any single transaction is open at the write rates a tenant sees, and the
/// extra read is one window request on a replay that is otherwise already caught up.
pub const OVERLAP: u64 = WINDOW;

/// How long after this device knew a cursor every row below it that will ever commit has
/// committed, in seconds of the cloud's clock.
///
/// A row that commits late took its number before the cursor's top row was written, so its
/// transaction was open before this device could know the cursor. A read of the overlap that
/// starts at least this long after this device knew the cursor returns every row below the
/// cursor that will ever exist, and no later replay reads below it again.
///
/// This is a limit, assumed and not enforced here: no transaction that writes `nodes` or
/// `relationships` may stay open longer than this after a later write is visible. Keeping
/// every cloud transaction, the migration and backfill runners included, well below it (by a
/// statement or transaction timeout) is the cloud's part. A transaction that stays open longer
/// and commits rows below a cursor a device has already settled is missed by that device's
/// catch-up: a device online when it commits receives the rows live, and a device that settled
/// before receives each of them only when that row is written again.
pub const OVERLAP_SETTLE_SECS: i64 = 600;

/// How far ahead of this device's clock the cloud's `Date` may be and still be believed, in
/// seconds. One answer from a server whose clock runs far ahead would otherwise settle an
/// overlap at once; this bounds how much earlier than [`OVERLAP_SETTLE_SECS`] a wrong clock can
/// settle it. A `Date` further ahead is ignored, as if the answer had none (nothing settles).
pub const MAX_CLOUD_CLOCK_AHEAD_SECS: i64 = 120;

/// What a device knows about the rows below one table's replay cursor that may still commit
/// late: kept with the cursor (per table, across catch-ups and restarts), handed to the
/// replay, and replaced by what the replay returns once every row it read has been applied.
///
/// Times are the cloud's clock (the `Date` of its answers), the clock the transactions run
/// on: a sleeping device, a restart or a local clock that is set wrong does not change them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OverlapState {
    /// Every row at or below this `sync_seq` has committed and was read: a replay starts
    /// here when it is above `cursor - OVERLAP`, so a device with nothing new reads no row.
    #[serde(default)]
    pub settled_through: Option<u64>,
    /// The cursor whose overlap has not settled yet, and since when this device knew it.
    #[serde(default)]
    pub waiting: Option<OverlapWait>,
}

/// A cursor whose overlap has not settled yet (see [`OverlapState::waiting`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OverlapWait {
    pub cursor: u64,
    /// The cloud's clock, Unix seconds, at or after the moment this device knew `cursor`.
    pub since: i64,
}

impl OverlapState {
    /// Where a replay from `cursor` starts reading: [`OVERLAP`] below the cursor, or the
    /// settled mark when that is higher. A mark above the cursor is not believed.
    fn start(&self, cursor: Option<u64>) -> u64 {
        let Some(cursor) = cursor else {
            return 0;
        };
        let settled = self.settled_through.filter(|s| *s <= cursor).unwrap_or(0);
        cursor.saturating_sub(OVERLAP).max(settled)
    }

    /// The state to keep once every row a replay from `cursor` read has been applied: the
    /// replay's first answer is dated `began`, its last `ended` (the cloud's clock), and it
    /// hands back `returned` as the new cursor.
    ///
    /// The overlap below the waiting cursor settles when this device knew that cursor at
    /// least [`OVERLAP_SETTLE_SECS`] before the read began, whether the cursor read from is
    /// still that one or has moved past it since (the live stream moves the node cursor
    /// between catch-ups, and a catch-up that held a row moved a cursor without keeping its
    /// overlap): the rows at or below it that will ever commit have, and this read covered
    /// those above `cursor - OVERLAP`. A waiting cursor above `cursor` is not believed. The
    /// returned cursor waits from the end of `ended` (every row read was visible by then),
    /// or from the earlier moment already kept for it.
    /// Without the cloud's dates nothing is learned and `self` is kept as it is.
    fn after(
        self,
        cursor: Option<u64>,
        returned: Option<u64>,
        began: Option<i64>,
        ended: Option<i64>,
    ) -> Self {
        let (Some(began), Some(ended)) = (began, ended) else {
            return self;
        };
        let settled_through = cursor.and_then(|c| {
            let kept = self.settled_through.filter(|s| *s <= c);
            let waited_out = self
                .waiting
                .filter(|w| w.cursor <= c && began.saturating_sub(w.since) >= OVERLAP_SETTLE_SECS)
                .map(|w| w.cursor);
            kept.max(waited_out)
        });
        // `ended` is truncated to the second the last answer was made in: every row read
        // was visible before the second after it.
        let known = ended.saturating_add(1);
        let waiting =
            returned
                .filter(|r| settled_through != Some(*r))
                .map(|r| match self.waiting {
                    // A clock that went back starts the wait again: it can only wait longer.
                    Some(w) if w.cursor == r && w.since <= known => w,
                    _ => OverlapWait {
                        cursor: r,
                        since: known,
                    },
                });
        Self {
            settled_through,
            waiting,
        }
    }
}

/// The cloud's clock in an answer's `Date` header, in Unix seconds, when it is believable
/// against this device's clock (see [`believable_cloud_time`]). A `Date` is truncated to the
/// second: the answer was made in that second.
fn cloud_time(headers: &reqwest::header::HeaderMap) -> Option<i64> {
    let raw = headers.get(reqwest::header::DATE)?.to_str().ok()?;
    let at = chrono::DateTime::parse_from_rfc2822(raw.trim()).ok()?;
    believable_cloud_time(at.timestamp(), chrono::Utc::now().timestamp())
}

/// `at`, the cloud's clock, unless it is more than [`MAX_CLOUD_CLOCK_AHEAD_SECS`] ahead of
/// `local_now`, this device's clock. A cloud clock behind this device's is believed: it can
/// only make the overlap wait longer.
fn believable_cloud_time(at: i64, local_now: i64) -> Option<i64> {
    (at <= local_now.saturating_add(MAX_CLOUD_CLOCK_AHEAD_SECS)).then_some(at)
}

/// Hard ceiling on windows per replay. `sync_seq` is sparse (a sequence value is
/// consumed per write, and `node_sync_seq` is bumped on every relationship change
/// via trigger), so the span can exceed the live-row count — but never by the
/// factor a corrupt / absurd `sync_seq` implies. This bounds the loop to a sane
/// `WINDOW * MAX_WINDOWS` span (a billion seqs) so a bad row can't turn the march
/// into an unbounded round-trip storm; hitting it fails the replay (the caller
/// falls back to live sync and retries) rather than hanging.
const MAX_WINDOWS: u64 = 1_000_000;

/// How many row ids a batch that does not decode names; the rest are only counted.
const UNDECODED_ID_SAMPLE: usize = 5;

/// Decode one replay batch. When it does not decode, the error says which rows the batch
/// held: the request (`what`, e.g. the `sync_seq` window), how many rows, a few of their ids
/// and their `sync_seq` range, and the first row that does not decode. Ids and numbers only:
/// a row's content is never put in the error.
fn decode_batch<T: serde::de::DeserializeOwned>(body: &str, what: &str) -> Result<Vec<T>> {
    let whole = match serde_json::from_str::<Vec<T>>(body) {
        Ok(rows) => return Ok(rows),
        Err(e) => e,
    };
    let Ok(rows) = serde_json::from_str::<Vec<serde_json::Value>>(body) else {
        return Err(anyhow::Error::new(whole).context(format!(
            "{what}: the body ({} bytes) is not a list of rows",
            body.len()
        )));
    };
    let id_of = |v: &serde_json::Value| {
        v.get("id")
            .and_then(|i| i.as_str())
            .unwrap_or("(no id)")
            .to_string()
    };
    let seqs: Vec<i64> = rows
        .iter()
        .filter_map(|v| v.get("sync_seq").and_then(|s| s.as_i64()))
        .collect();
    let sample: Vec<String> = rows.iter().take(UNDECODED_ID_SAMPLE).map(id_of).collect();
    let mut held = format!("{what}: {} rows, ids {sample:?}", rows.len());
    if rows.len() > UNDECODED_ID_SAMPLE {
        held.push_str(&format!(" and {} more", rows.len() - UNDECODED_ID_SAMPLE));
    }
    if let (Some(lo), Some(hi)) = (seqs.iter().min(), seqs.iter().max()) {
        held.push_str(&format!(", sync_seq {lo} to {hi}"));
    }
    let bad = rows
        .iter()
        .find_map(|v| serde_json::from_value::<T>(v.clone()).err().map(|e| (v, e)));
    Err(match bad {
        Some((row, e)) => anyhow::Error::new(e).context(format!(
            "{held}; row {} (sync_seq {}) does not decode",
            id_of(row),
            row.get("sync_seq")
                .and_then(|s| s.as_i64())
                .map_or("none".to_string(), |s| s.to_string())
        )),
        None => anyhow::Error::new(whole).context(held),
    })
}

/// The highest `sync_seq` **visible to the caller** (RLS-gated) in `url`'s table,
/// via a single-row index-ordered probe — the upper bound the windowed replay
/// climbs to. `None` when the caller can see no rows. Negative seqs are treated as
/// absent (a corrupt row can't set the bound). One cheap `ORDER BY sync_seq DESC
/// LIMIT 1` index scan (it stops at the first *visible* row; for the broad-access
/// callers that drive large cold pulls that is the very top row). Also returns the cloud's
/// clock when it answered ([`cloud_time`]), if it said.
async fn max_visible_sync_seq(
    http: &reqwest::Client,
    url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
) -> Result<(Option<u64>, Option<i64>)> {
    #[derive(serde::Deserialize)]
    struct SeqRow {
        sync_seq: i64,
    }
    let params = vec![
        ("select".to_string(), "sync_seq".to_string()),
        ("order".to_string(), "sync_seq.desc".to_string()),
        ("limit".to_string(), "1".to_string()),
    ];
    let resp = http
        .get(url)
        .query(&params)
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Accept-Profile", schema)
        .send()
        .await
        .context("replay probe max sync_seq")?;
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let body = resp.text().await.context("read replay probe body")?;
    if !(200..300).contains(&status) {
        return Err(http_error(
            "PostgREST replay probe failed",
            status,
            &headers,
            &body,
        ));
    }
    let rows: Vec<SeqRow> = serde_json::from_str(&body).context("decode replay probe")?;
    Ok((
        rows.first()
            .map(|r| r.sync_seq)
            .filter(|s| *s >= 0)
            .map(|s| s as u64),
        cloud_time(&headers),
    ))
}

/// What a cursor replay returns: the rows read, the cursor to keep once they are applied (never
/// below the one passed in), and the [`OverlapState`] to keep once they are applied.
pub type Replay = (Vec<RemoteApply>, Option<u64>, OverlapState);

/// Fetch + map the replay: every `nodes` row with `sync_seq > cursor`, RLS-gated
/// as the acting user (the JWT), in `sync_seq` order, as [`RemoteApply::NodeUpsert`]s
/// plus the max `sync_seq` actually fetched (the cursor to persist once applied), or
/// the unchanged `cursor` when nothing was fetched.
///
/// The read starts [`OVERLAP`] values below `cursor` (never below 0), so a row that committed
/// late with a number the cursor had already passed is still returned; the cursor handed back
/// is never lower than the one passed in, whatever the re-read returns. Once `overlap` says
/// the rows below the cursor have settled, the read starts at the cursor instead, so a replay
/// with nothing new reads the position only. The [`OverlapState`] handed back is the one to
/// keep once every row returned has been applied (the caller keeps `overlap` otherwise).
///
/// Caught up in bounded [`WINDOW`]-wide `sync_seq` windows from there up to the
/// caller's highest visible row, so each statement's RLS scan stays under the
/// server `statement_timeout` on a large tenant (see [`window_query`]). Rows written
/// after the initial max probe carry a higher `sync_seq` and are picked up on the
/// next replay — the same snapshot boundary a single cursor pass always had; a row
/// that commits late below the probe max is picked up by the overlap.
///
/// **Boundary — what this primitive can and cannot carry.** A *delete* it does
/// carry: a soft delete (ADR-042) leaves the row in `nodes` with `is_deleted` set
/// and bumps its `sync_seq`, so a tombstone within the window arrives as an
/// ordinary row (which is why [`NODE_SELECT`] projects `is_deleted`). What it
/// cannot carry is anything **outside** the window: a delete whose `sync_seq` the
/// cursor has already passed, and a node whose access was revoked — RLS hides the
/// row entirely, so no `sync_seq` can surface it. Removing those stale local rows
/// needs a separate full-set reconcile (the reconciliation sweep), NOT this cursor.
pub async fn replay_nodes_since(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    cursor: Option<u64>,
    overlap: OverlapState,
) -> Result<Replay> {
    let url = format!("{}/rest/v1/nodes", base_url.trim_end_matches('/'));
    // Re-read below the cursor down to what has settled: see [`OVERLAP`].
    let start = overlap.start(cursor);
    // Upper bound: the caller's highest visible row. Nothing visible / nothing above the
    // re-read start ⇒ no work, cursor unchanged: the read of the position is the read of
    // the overlap.
    let (max_seq, began) = max_visible_sync_seq(http, &url, anon_key, schema, jwt).await?;
    let Some(max_seq) = max_seq.filter(|m| *m > start) else {
        return Ok((
            Vec::new(),
            cursor,
            overlap.after(cursor, cursor, began, began),
        ));
    };
    let mut ended = began;
    let mut applies = Vec::new();
    // The cursor to return is the highest seq we ACTUALLY fetched — never the probe
    // max. A row visible to the DESC probe can be concealed (RLS depends on other
    // rows) before its window is scanned; advancing to the probe max would push the
    // cursor past that unseen row and skip it forever. Advancing only to what we saw
    // leaves it above the cursor to be re-pulled next reconnect (the pre-window
    // contract).
    let mut applied_max: Option<u64> = None;
    let mut lo = start;
    let mut windows = 0u64;
    while lo < max_seq {
        windows += 1;
        if windows > MAX_WINDOWS {
            bail!("replay nodes: window budget exhausted at sync_seq {lo} (max {max_seq})");
        }
        let hi = lo.saturating_add(WINDOW).min(max_seq);
        let resp = http
            .get(&url)
            .query(&window_query(lo, hi, NODE_SELECT))
            .header("apikey", anon_key)
            .header("Authorization", format!("Bearer {jwt}"))
            .header("Accept-Profile", schema)
            .send()
            .await
            .context("replay GET nodes")?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        ended = ended.max(cloud_time(&headers));
        let body = resp.text().await.context("read replay nodes batch body")?;
        if !(200..300).contains(&status) {
            return Err(http_error(
                "PostgREST replay failed",
                status,
                &headers,
                &body,
            ));
        }
        let nodes: Vec<SupabaseNode> = decode_batch(
            &body,
            &format!("decode replay nodes batch (sync_seq above {lo} up to {hi})"),
        )?;
        applied_max = max_cursor(&nodes).max(applied_max);
        applies.extend(nodes.into_iter().map(|node| RemoteApply::NodeUpsert {
            node: Box::new(node),
        }));
        // The whole window `(lo, hi]` was scanned, so advance past it. `hi` strictly
        // increases (WINDOW ≥ 1), so this always terminates at `max_seq`.
        lo = hi;
    }
    // Never below the cursor passed in: a re-read of rows below it must not rewind it.
    let returned = applied_max.max(cursor);
    Ok((
        applies,
        returned,
        overlap.after(cursor, returned, began, ended),
    ))
}

/// Cap the `id=in.(...)` list per request so the URL stays well under server
/// limits (a reachable subtree can be large; chunk it). 100 ids ≈ a few KB.
const ID_CHUNK: usize = 100;

/// PostgREST params selecting exactly the rows whose `id` is in `chunk`, projected
/// to [`NODE_SELECT`]. No `sync_seq` filter and no order — every id is a PK, so the
/// result is at most one row per id in any order.
fn ids_in_query(chunk: &[String]) -> Vec<(String, String)> {
    vec![
        ("id".to_string(), crate::postgrest_filter::in_filter(chunk)),
        ("select".to_string(), NODE_SELECT.to_string()),
    ]
}

/// Fetch + map a node replay SCOPED to an explicit id set, as
/// [`RemoteApply::NodeUpsert`]s (sync residual-egress follow-up).
///
/// Unlike [`replay_nodes_since`] this takes no cursor and applies no `sync_seq`
/// filter — it pulls every row for the given ids (`GET /nodes?id=in.(...)`), so the
/// gained-membership catch-up re-pulls just the newly-reachable subtree instead of
/// the entire RLS-visible set. Each id is a PK, so a chunk of N ids returns ≤ N rows
/// (no paging within a chunk). Still RLS-gated by the JWT: an id the caller can't
/// read simply returns no row, so passing a deliberate SUPERSET of ids (what the
/// reachability RPC returns) is safe. Returns the upserts; the caller does NOT
/// advance the node cursor from this (the gained branch tracks progress via the
/// known-collections set, not the cursor).
pub async fn replay_nodes_by_ids(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    ids: &[String],
) -> Result<Vec<RemoteApply>> {
    let base = base_url.trim_end_matches('/');
    let url = format!("{base}/rest/v1/nodes");
    let mut applies = Vec::new();
    for chunk in ids.chunks(ID_CHUNK) {
        if chunk.is_empty() {
            continue;
        }
        let resp = http
            .get(&url)
            .query(&ids_in_query(chunk))
            .header("apikey", anon_key)
            .header("Authorization", format!("Bearer {jwt}"))
            .header("Accept-Profile", schema)
            .send()
            .await
            .context("replay GET nodes by id")?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let body = resp
            .text()
            .await
            .context("read scoped replay nodes batch body")?;
        if !(200..300).contains(&status) {
            return Err(http_error(
                "PostgREST scoped node replay failed",
                status,
                &headers,
                &body,
            ));
        }
        let nodes: Vec<SupabaseNode> = decode_batch(
            &body,
            &format!(
                "decode scoped replay nodes batch ({} ids asked for)",
                chunk.len()
            ),
        )?;
        applies.extend(nodes.into_iter().map(|node| RemoteApply::NodeUpsert {
            node: Box::new(node),
        }));
    }
    Ok(applies)
}

/// The `relationships` rows whose `id` is in `ids`, read by id (no cursor, no `sync_seq`
/// filter), RLS-gated as the acting user: an edge the workspace no longer holds, or this
/// person may not read, returns no row. Used to check edges kept waiting on this device
/// against what the workspace holds now.
pub async fn replay_relationships_by_ids(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    ids: &[String],
) -> Result<Vec<crate::pull::supabase::SupabaseRelationship>> {
    let url = format!("{}/rest/v1/relationships", base_url.trim_end_matches('/'));
    let mut rels = Vec::new();
    for chunk in ids.chunks(ID_CHUNK) {
        if chunk.is_empty() {
            continue;
        }
        let resp = http
            .get(&url)
            .query(&[
                ("id".to_string(), crate::postgrest_filter::in_filter(chunk)),
                ("select".to_string(), REL_SELECT.to_string()),
            ])
            .header("apikey", anon_key)
            .header("Authorization", format!("Bearer {jwt}"))
            .header("Accept-Profile", schema)
            .send()
            .await
            .context("GET relationships by id")?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let body = resp.text().await.context("read relationships-by-id body")?;
        if !(200..300).contains(&status) {
            return Err(http_error(
                "PostgREST relationships by id failed",
                status,
                &headers,
                &body,
            ));
        }
        let batch: Vec<crate::pull::supabase::SupabaseRelationship> = decode_batch(
            &body,
            &format!("decode relationships by id ({} ids asked for)", chunk.len()),
        )?;
        rels.extend(batch);
    }
    Ok(rels)
}

/// Which end of an edge [`relationships_by_end`] reads by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeEnd {
    /// `in_node`: the source (a `has_child` parent, a `member_of` collection).
    In,
    /// `out_node`: the target (a `has_child` child, a `member_of` member).
    Out,
}

/// The `relationships` rows whose `in_node` (or `out_node`) is one of `ids`, of one of
/// `types` when given, RLS-gated as the acting user: an edge the person may not read
/// (one end hidden by a restriction) returns no row. No cursor and no `sync_seq` filter:
/// it reads what the workspace holds now, in chunks of the by-id read's size.
///
/// A chunk of ids can match any number of edges. Each chunk is read in pages of
/// [`crate::postgrest_filter::MAX_ROWS_FLOOR`] rows, the fewest the workspace's PostgREST
/// answers one request with, so a page with fewer rows is the end of the chunk and the
/// chunk usually takes one statement. Only a full page reads on, by key: in `id` order,
/// after the last id read (`id=gt.`), so an edge deleted between two pages cannot shift a
/// later row out of reach as an offset would. No page asks for a count (`Prefer:
/// count=exact` makes PostgREST run the whole filter again without the limit). A failed
/// page, one with more rows than asked for, or one that repeats or goes back past the last
/// id read (a server that does not page), is an error: a cut-short answer must never pass
/// for a complete one, and the read never loops. `id` is a `uuid`, written as lowercase
/// canonical text, so the text order compared here is the order the database pages in.
#[allow(clippy::too_many_arguments)]
pub async fn relationships_by_end(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    end: EdgeEnd,
    ids: &[String],
    types: Option<&[&str]>,
) -> Result<Vec<crate::pull::supabase::SupabaseRelationship>> {
    const PAGE: usize = crate::postgrest_filter::MAX_ROWS_FLOOR;
    let url = format!("{}/rest/v1/relationships", base_url.trim_end_matches('/'));
    let column = match end {
        EdgeEnd::In => "in_node",
        EdgeEnd::Out => "out_node",
    };
    let mut rels = Vec::new();
    for chunk in ids.chunks(ID_CHUNK) {
        if chunk.is_empty() {
            continue;
        }
        let mut after: Option<String> = None;
        loop {
            let mut query = vec![
                (
                    column.to_string(),
                    crate::postgrest_filter::in_filter(chunk),
                ),
                ("select".to_string(), REL_SELECT.to_string()),
                ("order".to_string(), "id.asc".to_string()),
                ("limit".to_string(), PAGE.to_string()),
            ];
            if let Some(last) = &after {
                query.push(("id".to_string(), format!("gt.{last}")));
            }
            if let Some(types) = types {
                let types: Vec<String> = types.iter().map(|t| t.to_string()).collect();
                query.push((
                    "relationship_type".to_string(),
                    crate::postgrest_filter::in_filter(&types),
                ));
            }
            let resp = http
                .get(&url)
                .query(&query)
                .header("apikey", anon_key)
                .header("Authorization", format!("Bearer {jwt}"))
                .header("Accept-Profile", schema)
                .send()
                .await
                .context("GET relationships by end")?;
            let status = resp.status().as_u16();
            let headers = resp.headers().clone();
            let body = resp
                .text()
                .await
                .context("read relationships-by-end body")?;
            if !(200..300).contains(&status) {
                return Err(http_error(
                    "PostgREST relationships by end failed",
                    status,
                    &headers,
                    &body,
                ));
            }
            let batch: Vec<crate::pull::supabase::SupabaseRelationship> = decode_batch(
                &body,
                &format!(
                    "decode relationships by {column} ({} ids asked for)",
                    chunk.len()
                ),
            )?;
            if batch.len() > PAGE {
                bail!("relationships by {column}: a page held more rows than asked for, so the read cannot be told complete");
            }
            for rel in &batch {
                if after.as_deref().is_some_and(|last| rel.id.as_str() <= last) {
                    bail!("relationships by {column}: a page repeated or went back past the last row read, so the read cannot be told complete");
                }
                after = Some(rel.id.clone());
            }
            let full = batch.len() == PAGE;
            rels.extend(batch);
            if !full {
                break;
            }
        }
    }
    Ok(rels)
}

/// Fetch + map the relationship replay: every `relationships` row with
/// `sync_seq > cursor`, RLS-gated as the acting user, in `sync_seq` order, paged
/// to completion, as [`RemoteApply::RelUpsert`]s plus the max `sync_seq`.
///
/// As for nodes ([`replay_nodes_since`]) the read starts [`OVERLAP`] values below `cursor`
/// (or at the settled mark of `overlap`), so an edge that committed late with a number the
/// cursor had already passed is returned; the cursor handed back is never lower than the one
/// passed in. An edge carries no version, so the caller drops the re-read edges it already
/// holds by id and endpoints.
///
/// **Why this exists.** The node replay above re-pulls `nodes` rows, but a
/// `NodeUpsert` only restores a node's *content* — it does NOT recreate the
/// `has_child` edge that attaches it to its parent. The edge lives in the
/// `relationships` table and is otherwise only ever delivered over the live
/// Realtime channel; if that event is dropped or races its node (and is skipped),
/// nothing ever re-pulls it and the child stays orphaned / invisible under its
/// parent in this window. This sweep closes that gap on every reconnect. The
/// caller applies the edges through the same orphan-edge buffer as the live path,
/// and `create_parent_edge` is idempotent, so re-applying an edge already present
/// is a no-op.
pub async fn replay_relationships_since(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    cursor: Option<u64>,
    overlap: OverlapState,
) -> Result<Replay> {
    let url = format!("{}/rest/v1/relationships", base_url.trim_end_matches('/'));
    // Re-read below the cursor down to what has settled: see [`OVERLAP`].
    let start = overlap.start(cursor);
    let (max_seq, began) = max_visible_sync_seq(http, &url, anon_key, schema, jwt).await?;
    let Some(max_seq) = max_seq.filter(|m| *m > start) else {
        return Ok((
            Vec::new(),
            cursor,
            overlap.after(cursor, cursor, began, began),
        ));
    };
    let mut ended = began;
    let mut applies = Vec::new();
    // Return the highest seq actually fetched, not the probe max — a relationship's
    // RLS visibility depends on OTHER rows (its endpoints' reachability / collection
    // membership), so an edge the DESC probe saw can be concealed by a concurrent
    // ancestor-edge deletion or membership revocation before its window is scanned.
    // Advancing the cursor to the probe max would push it past that unseen edge and
    // skip it forever (its own `sync_seq` never changes); advancing only to what we
    // saw re-pulls it next reconnect. This is the pre-window contract.
    let mut applied_max: Option<u64> = None;
    let mut lo = start;
    let mut windows = 0u64;
    while lo < max_seq {
        windows += 1;
        if windows > MAX_WINDOWS {
            bail!("replay relationships: window budget exhausted at sync_seq {lo} (max {max_seq})");
        }
        let hi = lo.saturating_add(WINDOW).min(max_seq);
        let resp = http
            .get(&url)
            .query(&window_query(lo, hi, REL_SELECT))
            .header("apikey", anon_key)
            .header("Authorization", format!("Bearer {jwt}"))
            .header("Accept-Profile", schema)
            .send()
            .await
            .context("replay GET relationships")?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        ended = ended.max(cloud_time(&headers));
        // A body that cannot be read to its end is a transport fault, not an empty
        // batch: say so, so it is told apart from a body that does not decode.
        let body = resp
            .text()
            .await
            .context("read replay relationships batch body")?;
        if !(200..300).contains(&status) {
            return Err(http_error(
                "PostgREST relationship replay failed",
                status,
                &headers,
                &body,
            ));
        }
        let rels: Vec<crate::pull::supabase::SupabaseRelationship> = decode_batch(
            &body,
            &format!("decode replay relationships batch (sync_seq above {lo} up to {hi})"),
        )?;
        let batch_max = rels
            .iter()
            .filter(|r| r.sync_seq >= 0)
            .map(|r| r.sync_seq as u64)
            .max();
        applied_max = batch_max.max(applied_max);
        applies.extend(
            rels.into_iter()
                .map(|rel| RemoteApply::RelUpsert { rel: Box::new(rel) }),
        );
        lo = hi;
    }
    // Never below the cursor passed in: a re-read of rows below it must not rewind it.
    let returned = applied_max.max(cursor);
    Ok((
        applies,
        returned,
        overlap.after(cursor, returned, began, ended),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn node(id: &str, version: i64, sync_seq: i64) -> SupabaseNode {
        serde_json::from_value(json!({
            "id": id, "node_type": "text", "content": "c", "properties": {},
            "version": version, "sync_seq": sync_seq
        }))
        .unwrap()
    }

    #[test]
    fn window_query_bounds_a_half_open_range() {
        // Both a lower (`gt`) and an upper (`lte`) `sync_seq` bound must be present:
        // the upper bound is what caps the candidate rows a single statement scans
        // (and thus the per-row RLS checks) so a large-tenant page can't blow
        // `statement_timeout`. PostgREST AND-combines the two `sync_seq` filters.
        assert_eq!(
            window_query(0, 1000, NODE_SELECT),
            vec![
                ("sync_seq".into(), "gt.0".into()),
                ("sync_seq".into(), "lte.1000".into()),
                ("order".into(), "sync_seq.asc".into()),
                ("select".into(), NODE_SELECT.into()),
            ]
        );
        // A later window keys off the previous window's upper bound.
        assert_eq!(
            window_query(42, 1042, REL_SELECT)[..2],
            [
                ("sync_seq".into(), "gt.42".into()),
                ("sync_seq".into(), "lte.1042".into()),
            ]
        );
    }

    #[test]
    fn windows_tile_the_full_range_without_gaps_or_overlap() {
        // Reproduce the loop's window arithmetic and assert the (lo, hi] windows
        // partition (start, max] exactly — no row can be skipped or double-applied.
        fn windows(start: u64, max: u64) -> Vec<(u64, u64)> {
            let mut out = Vec::new();
            let mut lo = start;
            while lo < max {
                let hi = lo.saturating_add(WINDOW).min(max);
                out.push((lo, hi));
                lo = hi;
            }
            out
        }
        // Exact multiple of WINDOW.
        assert_eq!(windows(0, 2000), vec![(0, 1000), (1000, 2000)]);
        // Ragged tail is clamped to `max`.
        assert_eq!(
            windows(0, 2500),
            vec![(0, 1000), (1000, 2000), (2000, 2500)]
        );
        // Already caught up ⇒ no windows (the callers short-circuit before looping).
        assert!(windows(2500, 2500).is_empty());
        // Windows are contiguous (each hi == next lo) and end exactly at max.
        let ws = windows(5, 3333);
        for pair in ws.windows(2) {
            assert_eq!(pair[0].1, pair[1].0, "windows must be contiguous");
        }
        assert_eq!(ws.last().unwrap().1, 3333);
    }

    #[test]
    fn projections_are_explicit_not_wildcard() {
        // The select must be an explicit column list, never `*` (which over-fetched
        // `deleted_at` on nodes and `version`/`created_at` on relationships).
        assert!(!NODE_SELECT.contains('*'));
        assert!(!REL_SELECT.contains('*'));
        // `content` is required (a NodeUpsert restores node text) and must stay.
        assert!(NODE_SELECT.contains("content"));
        // `title` is local-only — not a cloud column — so it must NOT be projected
        // (a `select=title` would 400).
        assert!(!NODE_SELECT.contains("title"));
        // The cursor column is needed to page/advance.
        assert!(NODE_SELECT.contains("sync_seq"));
        assert!(REL_SELECT.contains("sync_seq"));
        // `is_deleted` decides whether a replayed row is a tombstone or content,
        // and it defaults to `false` when absent — so dropping it from the
        // projection would silently turn every replayed delete into a content
        // upsert (resurrecting deleted nodes) with no decode error to catch it.
        assert!(NODE_SELECT.contains("is_deleted"));
    }

    #[test]
    fn ids_in_query_builds_in_filter_and_projection() {
        let q = ids_in_query(&["a".into(), "2026-06-08".into(), "c".into()]);
        assert_eq!(q[0], ("id".into(), r#"in.("a","2026-06-08","c")"#.into()));
        // Same explicit projection as the cursor replay — never `*`.
        assert_eq!(q[1], ("select".into(), NODE_SELECT.into()));
        assert!(!q[1].1.contains('*'));
    }

    #[test]
    fn ids_in_query_quotes_and_escapes_special_chars() {
        let q = ids_in_query(&[
            "a,b".into(),
            r#"q"uote"#.into(),
            "p(ar)en".into(),
            r"back\slash".into(),
        ]);
        assert_eq!(q[0].1, r#"in.("a,b","q\"uote","p(ar)en","back\\slash")"#);
    }

    #[test]
    fn id_chunking_bounds_the_in_list() {
        // A reachable subtree larger than one page must split into multiple requests
        // so the `id=in.(...)` URL stays bounded.
        let ids: Vec<String> = (0..250).map(|i| format!("n{i}")).collect();
        let chunks: Vec<_> = ids.chunks(ID_CHUNK).collect();
        assert_eq!(chunks.len(), 3); // 100 + 100 + 50
        assert_eq!(chunks[0].len(), ID_CHUNK);
        assert_eq!(chunks[2].len(), 50);
    }

    #[test]
    fn max_cursor_takes_highest_and_ignores_negatives() {
        assert_eq!(max_cursor(&[]), None);
        assert_eq!(
            max_cursor(&[node("a", 1, 5), node("b", 1, 9), node("c", 1, 7)]),
            Some(9)
        );
        // A corrupt negative seq must not become the cursor.
        assert_eq!(max_cursor(&[node("a", 1, 3), node("b", 1, -1)]), Some(3));
        assert_eq!(max_cursor(&[node("a", 1, -5)]), None);
    }

    #[test]
    fn relationship_decodes_sync_seq_and_text_endpoints() {
        // The relationship replay (replay_relationships_since) pages by `sync_seq`,
        // and with TEXT id columns the apply path uses in_node/out_node directly —
        // a has_child edge whose date-page parent is `2026-06-08` comes back
        // attachable to the local page with no symbolic restore (ADR-037).
        let rel: crate::pull::supabase::SupabaseRelationship = serde_json::from_value(json!({
            "id": "e1",
            "in_node": "2026-06-08",
            "out_node": "11d24570-747d-4585-8b5e-40b4e298b977",
            "relationship_type": "has_child",
            "properties": {},
            "sync_seq": 368
        }))
        .unwrap();
        assert_eq!(rel.sync_seq, 368);
        assert_eq!(rel.in_node, "2026-06-08");
        assert_eq!(rel.out_node, "11d24570-747d-4585-8b5e-40b4e298b977");
    }

    #[test]
    fn retry_after_is_delta_seconds_clamped() {
        use std::time::Duration;
        assert_eq!(parse_retry_after("30"), Some(Duration::from_secs(30)));
        assert_eq!(parse_retry_after(" 7 "), Some(Duration::from_secs(7)));
        assert_eq!(parse_retry_after("0"), Some(Duration::from_secs(1)));
        assert_eq!(parse_retry_after("999999"), Some(Duration::from_secs(300)));
        assert_eq!(parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT"), None);
        assert_eq!(parse_retry_after("soon"), None);
    }

    /// A one-shot HTTP server answering every request with `response`.
    async fn serve_always(response: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock.write_all(response.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn a_throttled_replay_carries_the_clouds_retry_after() {
        let url = serve_always(
            "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 42\r\nContent-Length: 4\r\nConnection: close\r\n\r\nslow",
        )
        .await;
        let http = reqwest::Client::new();
        let err = replay_nodes_since(
            &http,
            &url,
            "anon",
            "tenant",
            "jwt",
            Some(0),
            OverlapState::default(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            cloud_retry_after(&err),
            Some(std::time::Duration::from_secs(42))
        );
        assert!(
            err.to_string()
                .starts_with("PostgREST replay probe failed: HTTP 429: slow"),
            "{err}"
        );
    }

    /// A server that answers the max-`sync_seq` probe correctly and then promises a
    /// longer relationships body than it sends before closing the connection.
    async fn serve_truncated_relationships() -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let resp = if req.contains("limit=1") {
                        let body = r#"[{"sync_seq":5}]"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    } else {
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 500\r\nConnection: close\r\n\r\n[{\"id\":\"a\""
                            .to_string()
                    };
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn a_truncated_relationships_body_names_the_read_failure_not_a_decode_error() {
        let url = serve_truncated_relationships().await;
        let http = reqwest::Client::new();
        let err = replay_relationships_since(
            &http,
            &url,
            "anon",
            "tenant",
            "jwt",
            Some(0),
            OverlapState::default(),
        )
        .await
        .unwrap_err();
        let full = format!("{err:#}");
        assert!(
            full.contains("read replay relationships batch body"),
            "{full}"
        );
        assert!(
            !full.contains("decode replay relationships batch"),
            "{full}"
        );
    }

    /// A server answering the max-`sync_seq` probe (`limit=1`) with `probe` and every other
    /// request with `rest`, both raw HTTP responses.
    async fn serve_probe_then(probe: String, rest: String) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let (probe, rest) = (probe.clone(), rest.clone());
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let resp = if req.contains("limit=1") { probe } else { rest };
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        format!("http://{addr}")
    }

    fn ok(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    /// A 200 that promises more body than it sends.
    fn cut_off() -> String {
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 500\r\nConnection: close\r\n\r\n[{\"id\":\"a\"".to_string()
    }

    /// A body cut off mid-read is told as a read failure on every replay request, never
    /// turned into an empty body that then "does not decode".
    #[tokio::test]
    async fn a_cut_off_body_names_the_read_failure_on_every_replay_request() {
        let http = reqwest::Client::new();
        let probe_ok = ok(r#"[{"sync_seq":5}]"#);

        let url = serve_probe_then(cut_off(), cut_off()).await;
        let err = replay_nodes_since(
            &http,
            &url,
            "anon",
            "tenant",
            "jwt",
            Some(0),
            OverlapState::default(),
        )
        .await
        .unwrap_err();
        let full = format!("{err:#}");
        assert!(full.contains("read replay probe body"), "{full}");
        assert!(!full.contains("decode"), "{full}");

        let url = serve_probe_then(probe_ok.clone(), cut_off()).await;
        let err = replay_nodes_since(
            &http,
            &url,
            "anon",
            "tenant",
            "jwt",
            Some(0),
            OverlapState::default(),
        )
        .await
        .unwrap_err();
        let full = format!("{err:#}");
        assert!(full.contains("read replay nodes batch body"), "{full}");
        assert!(!full.contains("decode"), "{full}");

        let err = replay_nodes_by_ids(&http, &url, "anon", "tenant", "jwt", &["a".to_string()])
            .await
            .unwrap_err();
        let full = format!("{err:#}");
        assert!(
            full.contains("read scoped replay nodes batch body"),
            "{full}"
        );
        assert!(!full.contains("decode"), "{full}");
    }

    /// A relationships batch that does not decode names the window it was asked for, how
    /// many rows it held, their ids and `sync_seq` range, and the row that does not decode.
    #[tokio::test]
    async fn a_relationships_batch_that_does_not_decode_names_the_rows_it_held() {
        let rows = r#"[{"id":"edge-1","in_node":"p","out_node":"c1","relationship_type":"has_child","properties":{},"sync_seq":3},
                       {"id":"edge-2","in_node":"p","out_node":"c2","relationship_type":"has_child","properties":{},"sync_seq":"four"},
                       {"id":"edge-3","in_node":"p","out_node":"c3","relationship_type":"has_child","properties":{},"sync_seq":5}]"#;
        let url = serve_probe_then(ok(r#"[{"sync_seq":5}]"#), ok(rows)).await;
        let http = reqwest::Client::new();
        let err = replay_relationships_since(
            &http,
            &url,
            "anon",
            "tenant",
            "jwt",
            None,
            OverlapState::default(),
        )
        .await
        .unwrap_err();
        let full = format!("{err:#}");
        assert!(full.contains("decode replay relationships batch"), "{full}");
        assert!(full.contains("sync_seq above 0 up to 5"), "{full}");
        assert!(full.contains("3 rows"), "{full}");
        for id in ["edge-1", "edge-2", "edge-3"] {
            assert!(full.contains(id), "{full}");
        }
        assert!(full.contains("sync_seq 3 to 5"), "{full}");
        assert!(
            full.contains("row edge-2 (sync_seq none) does not decode"),
            "{full}"
        );
    }

    /// The same for a node batch, without putting any row's content in the error; and a body
    /// that is not a list of rows says so with its size.
    #[tokio::test]
    async fn a_node_batch_that_does_not_decode_names_its_rows_but_not_their_content() {
        let rows = r#"[{"id":"n-1","node_type":"text","content":"private words","properties":{},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":2,"is_deleted":false},
                       {"id":"n-2","node_type":"text","content":"more private words","properties":{},"version":"one","modified_at":"2026-01-01T00:00:00Z","sync_seq":4,"is_deleted":false}]"#;
        let url = serve_probe_then(ok(r#"[{"sync_seq":4}]"#), ok(rows)).await;
        let http = reqwest::Client::new();
        let err = replay_nodes_since(
            &http,
            &url,
            "anon",
            "tenant",
            "jwt",
            None,
            OverlapState::default(),
        )
        .await
        .unwrap_err();
        let full = format!("{err:#}");
        assert!(full.contains("decode replay nodes batch"), "{full}");
        assert!(full.contains("2 rows"), "{full}");
        assert!(full.contains("sync_seq 2 to 4"), "{full}");
        assert!(
            full.contains("row n-2 (sync_seq 4) does not decode"),
            "{full}"
        );
        assert!(!full.contains("private words"), "{full}");

        let url = serve_probe_then(ok(r#"[{"sync_seq":4}]"#), ok("<html>gateway</html>")).await;
        let err = replay_nodes_since(
            &http,
            &url,
            "anon",
            "tenant",
            "jwt",
            None,
            OverlapState::default(),
        )
        .await
        .unwrap_err();
        let full = format!("{err:#}");
        assert!(full.contains("is not a list of rows"), "{full}");
        assert!(full.contains("20 bytes"), "{full}");
    }

    #[tokio::test]
    async fn an_outage_without_retry_after_carries_none() {
        let url = serve_always(
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
        .await;
        let http = reqwest::Client::new();
        let err = replay_relationships_since(
            &http,
            &url,
            "anon",
            "tenant",
            "jwt",
            Some(0),
            OverlapState::default(),
        )
        .await
        .unwrap_err();
        assert_eq!(cloud_retry_after(&err), None);
        assert!(err.to_string().contains("HTTP 503"), "{err}");
    }

    /// A tenant's `nodes` table as the replay sees it: rows are written with a sequence number
    /// taken at write time and become visible only when their transaction commits, so the
    /// numbers visible at any moment can have a gap that a later commit fills.
    #[derive(Default)]
    struct FakeTenant {
        next: u64,
        /// `(sync_seq, id, version)` of the committed rows.
        committed: Vec<(u64, String, i64)>,
        /// `(sync_seq, id, in_node, out_node)` of the committed `has_child` edges.
        edges: Vec<(u64, String, String, String)>,
        /// Seconds the cloud's clock has moved on from [`fake_epoch`]; every answer is dated
        /// with it.
        clock: i64,
    }

    /// The cloud's clock at the start of a [`FakeTenant`]'s life, Unix seconds: a day before
    /// this machine's clock, so every date a test moves it to is believable.
    fn fake_epoch() -> i64 {
        static EPOCH: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
        *EPOCH.get_or_init(|| chrono::Utc::now().timestamp() - 86_400)
    }

    impl FakeTenant {
        /// A write takes the next sequence number; its row is not visible yet.
        fn begin(&mut self) -> u64 {
            self.next += 1;
            self.next
        }

        fn commit(&mut self, seq: u64, id: &str, version: i64) {
            self.committed.push((seq, id.to_string(), version));
        }

        fn commit_edge(&mut self, seq: u64, id: &str, parent: &str, child: &str) {
            self.edges
                .push((seq, id.to_string(), parent.to_string(), child.to_string()));
        }

        /// What the server answers for `path`: the probe (`limit=1`, highest first) or a window.
        fn answer(&self, path: &str) -> String {
            let number = |key: &str| -> Option<u64> {
                let rest = path.split(key).nth(1)?;
                rest.chars()
                    .take_while(char::is_ascii_digit)
                    .collect::<String>()
                    .parse()
                    .ok()
            };
            if path.contains("/relationships") {
                let edges: Vec<_> = if path.contains("limit=1") {
                    self.edges
                        .iter()
                        .max_by_key(|e| e.0)
                        .map(|e| json!({ "sync_seq": e.0 }))
                        .into_iter()
                        .collect()
                } else {
                    let lo = number("sync_seq=gt.").expect("a window has a lower bound");
                    let hi = number("sync_seq=lte.").expect("a window has an upper bound");
                    let mut rows: Vec<_> = self
                        .edges
                        .iter()
                        .filter(|e| e.0 > lo && e.0 <= hi)
                        .collect();
                    rows.sort_by_key(|e| e.0);
                    rows.into_iter()
                        .map(|(seq, id, parent, child)| {
                            json!({
                                "id": id, "in_node": parent, "out_node": child,
                                "relationship_type": "has_child", "properties": {},
                                "sync_seq": seq,
                            })
                        })
                        .collect()
                };
                return json!(edges).to_string();
            }
            let row = |(seq, id, version): &(u64, String, i64)| {
                json!({
                    "id": id, "node_type": "text", "content": "c", "properties": {},
                    "version": version, "sync_seq": seq, "is_deleted": false,
                })
            };
            if path.contains("limit=1") {
                let top = self.committed.iter().max_by_key(|r| r.0);
                return json!(top
                    .map(|(seq, _, _)| json!({ "sync_seq": seq }))
                    .into_iter()
                    .collect::<Vec<_>>())
                .to_string();
            }
            let lo = number("sync_seq=gt.").expect("a window has a lower bound");
            let hi = number("sync_seq=lte.").expect("a window has an upper bound");
            let mut rows: Vec<_> = self
                .committed
                .iter()
                .filter(|r| r.0 > lo && r.0 <= hi)
                .collect();
            rows.sort_by_key(|r| r.0);
            json!(rows.into_iter().map(row).collect::<Vec<_>>()).to_string()
        }
    }

    /// Serve `tenant` and return the base URL plus the path of every request, each answer
    /// dated with the tenant's clock as a cloud dates it (`Date`, to the second).
    async fn serve_tenant(
        tenant: std::sync::Arc<std::sync::Mutex<FakeTenant>>,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use crate::push::test_server;
        let script: std::sync::Arc<test_server::HeaderScript> =
            std::sync::Arc::new(move |_, path| {
                let t = tenant.lock().unwrap();
                let date = chrono::DateTime::from_timestamp(fake_epoch() + t.clock, 0)
                    .unwrap()
                    .format("%a, %d %b %Y %H:%M:%S GMT")
                    .to_string();
                (200, vec![("Date".to_string(), date)], t.answer(path))
            });
        let (base, seen, _) = test_server::spawn_recording_with_headers(script).await;
        (base, seen)
    }

    fn ids_of(applies: &[RemoteApply]) -> Vec<String> {
        applies.iter().map(|a| a.id().to_string()).collect()
    }

    /// Two transactions take sequence numbers 10 and 11 and commit in the other order. A device
    /// catches up between the commits (it sees 11, the cursor becomes 11), then loses its
    /// connection and 10 commits. The next catch-up must return the late row, and must not
    /// rewind the cursor.
    #[tokio::test]
    async fn a_row_that_commits_late_below_the_cursor_is_returned_by_the_next_replay() {
        let tenant = std::sync::Arc::new(std::sync::Mutex::new(FakeTenant::default()));
        {
            let mut t = tenant.lock().unwrap();
            for seq in 1..=9 {
                let s = t.begin();
                t.commit(s, &format!("old-{seq}"), 1);
            }
        }
        let (slow, fast) = {
            let mut t = tenant.lock().unwrap();
            (t.begin(), t.begin())
        };
        assert_eq!((slow, fast), (10, 11));
        tenant.lock().unwrap().commit(fast, "fast", 1);
        let (base, _seen) = serve_tenant(tenant.clone()).await;
        let http = reqwest::Client::new();

        // The device is caught up to 9 and reads while 10 is still in flight.
        let (applies, cursor, _) = replay_nodes_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            Some(9),
            OverlapState::default(),
        )
        .await
        .unwrap();
        assert!(ids_of(&applies).contains(&"fast".to_string()));
        assert_eq!(cursor, Some(11));

        // 10 commits after the cursor passed it.
        tenant.lock().unwrap().commit(slow, "slow", 1);
        let (applies, next, _) = replay_nodes_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            cursor,
            OverlapState::default(),
        )
        .await
        .unwrap();
        let ids = ids_of(&applies);
        assert!(
            ids.contains(&"slow".to_string()),
            "the late row arrives: {ids:?}"
        );
        assert_eq!(next, Some(11), "the cursor does not move back");
    }

    /// The same interleaving on `relationships`: an edge takes number 10 and commits after the
    /// edge that took 11 was read, so the cursor is already 11. The next catch-up returns the
    /// late edge, and the cursor does not move back.
    #[tokio::test]
    async fn an_edge_that_commits_late_below_the_cursor_is_returned_by_the_next_replay() {
        let tenant = std::sync::Arc::new(std::sync::Mutex::new(FakeTenant::default()));
        {
            let mut t = tenant.lock().unwrap();
            for seq in 1..=9 {
                let s = t.begin();
                t.commit_edge(s, &format!("old-{seq}"), "p", &format!("c{seq}"));
            }
        }
        let (slow, fast) = {
            let mut t = tenant.lock().unwrap();
            (t.begin(), t.begin())
        };
        assert_eq!((slow, fast), (10, 11));
        tenant
            .lock()
            .unwrap()
            .commit_edge(fast, "fast", "p", "c-fast");
        let (base, _seen) = serve_tenant(tenant.clone()).await;
        let http = reqwest::Client::new();

        let (applies, cursor, _) = replay_relationships_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            Some(9),
            OverlapState::default(),
        )
        .await
        .unwrap();
        assert!(ids_of(&applies).contains(&"fast".to_string()));
        assert_eq!(cursor, Some(11));

        tenant
            .lock()
            .unwrap()
            .commit_edge(slow, "slow", "p", "c-slow");
        let (applies, next, _) = replay_relationships_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            cursor,
            OverlapState::default(),
        )
        .await
        .unwrap();
        let ids = ids_of(&applies);
        assert!(
            ids.contains(&"slow".to_string()),
            "the late edge arrives: {ids:?}"
        );
        assert_eq!(next, Some(11), "the cursor does not move back");
    }

    /// With nothing newer than the cursor, the re-read still happens (the late row is below
    /// the highest visible number), and a cursor with nothing visible at all stays as it is.
    #[tokio::test]
    async fn the_overlap_is_read_when_the_device_is_otherwise_caught_up() {
        let tenant = std::sync::Arc::new(std::sync::Mutex::new(FakeTenant::default()));
        let (base, seen) = serve_tenant(tenant.clone()).await;
        let http = reqwest::Client::new();
        // Nothing visible: nothing is asked beyond the probe, and the cursor is unchanged.
        let (applies, cursor, _) = replay_nodes_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            Some(5),
            OverlapState::default(),
        )
        .await
        .unwrap();
        assert!(applies.is_empty());
        assert_eq!(cursor, Some(5));
        assert_eq!(seen.lock().unwrap().len(), 1, "only the probe");
        {
            let mut t = tenant.lock().unwrap();
            let a = t.begin();
            let b = t.begin();
            t.commit(b, "b", 1);
            t.commit(a, "a", 1);
        }
        // The cursor is already at the top: both rows lie inside the overlap.
        let (applies, cursor, _) = replay_nodes_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            Some(2),
            OverlapState::default(),
        )
        .await
        .unwrap();
        assert_eq!(ids_of(&applies), ["a", "b"]);
        assert_eq!(cursor, Some(2));
        // A cursor above everything the re-read returns is handed back as it was.
        let (applies, cursor, _) = replay_nodes_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            Some(10),
            OverlapState::default(),
        )
        .await
        .unwrap();
        assert_eq!(ids_of(&applies), ["a", "b"]);
        assert_eq!(cursor, Some(10), "the re-read never rewinds the cursor");
    }

    /// The requests a test server saw from index `from` on that read rows (not the position).
    fn row_reads(seen: &std::sync::Mutex<Vec<String>>, from: usize) -> Vec<String> {
        seen.lock().unwrap()[from..]
            .iter()
            .filter(|p| !p.contains("limit=1"))
            .cloned()
            .collect()
    }

    /// A device that is caught up re-reads the overlap below its cursor until a read began
    /// at least [`OVERLAP_SETTLE_SECS`] after it knew the cursor: by then every row below the
    /// cursor that will ever commit has. From then on a catch-up with nothing new in the
    /// cloud reads the position of each table and no row, for nodes and relationships alike,
    /// and a new row above the cursor is read without the rows below it.
    #[tokio::test]
    async fn a_replay_with_nothing_new_reads_no_row_once_the_rows_below_the_cursor_have_settled() {
        let tenant = std::sync::Arc::new(std::sync::Mutex::new(FakeTenant::default()));
        {
            let mut t = tenant.lock().unwrap();
            for seq in 1..=3 {
                let s = t.begin();
                t.commit(s, &format!("n{seq}"), 1);
                t.commit_edge(s, &format!("e{seq}"), "p", &format!("c{seq}"));
            }
        }
        let (base, seen) = serve_tenant(tenant.clone()).await;
        let http = reqwest::Client::new();
        let at = |secs: i64| tenant.lock().unwrap().clock = secs;
        let requests = || seen.lock().unwrap().len();

        // Caught up at 3: the overlap is read, and the device waits from the read's second.
        let (nodes, cursor, node_overlap) = replay_nodes_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            Some(3),
            OverlapState::default(),
        )
        .await
        .unwrap();
        let (edges, edge_cursor, edge_overlap) = replay_relationships_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            Some(3),
            OverlapState::default(),
        )
        .await
        .unwrap();
        assert_eq!((nodes.len(), edges.len()), (3, 3), "the overlap is read");
        assert_eq!((cursor, edge_cursor), (Some(3), Some(3)));
        let waiting = Some(OverlapWait {
            cursor: 3,
            since: fake_epoch() + 1,
        });
        assert_eq!(
            (node_overlap, edge_overlap),
            (
                OverlapState {
                    settled_through: None,
                    waiting
                },
                OverlapState {
                    settled_through: None,
                    waiting
                }
            )
        );

        // Too soon: read again, still waiting from the first read.
        at(OVERLAP_SETTLE_SECS);
        let (nodes, _, node_overlap) =
            replay_nodes_since(&http, &base, "anon", "t", "jwt", Some(3), node_overlap)
                .await
                .unwrap();
        assert_eq!(nodes.len(), 3, "the overlap is read again");
        assert_eq!(node_overlap.waiting, waiting);
        assert_eq!(node_overlap.settled_through, None);

        // The settle time after it knew the cursor: one more read, and the rows have settled.
        at(OVERLAP_SETTLE_SECS + 1);
        let (nodes, _, node_overlap) =
            replay_nodes_since(&http, &base, "anon", "t", "jwt", Some(3), node_overlap)
                .await
                .unwrap();
        let (edges, _, edge_overlap) =
            replay_relationships_since(&http, &base, "anon", "t", "jwt", Some(3), edge_overlap)
                .await
                .unwrap();
        assert_eq!((nodes.len(), edges.len()), (3, 3), "the settling read");
        let settled = OverlapState {
            settled_through: Some(3),
            waiting: None,
        };
        assert_eq!((node_overlap, edge_overlap), (settled, settled));

        // Nothing new, an hour later: each table's position is read, and no row.
        at(3600);
        let before = requests();
        let (nodes, cursor, node_overlap) =
            replay_nodes_since(&http, &base, "anon", "t", "jwt", Some(3), node_overlap)
                .await
                .unwrap();
        let (edges, edge_cursor, edge_overlap) =
            replay_relationships_since(&http, &base, "anon", "t", "jwt", Some(3), edge_overlap)
                .await
                .unwrap();
        assert!(nodes.is_empty() && edges.is_empty(), "no row is read");
        assert_eq!((cursor, edge_cursor), (Some(3), Some(3)));
        assert_eq!((node_overlap, edge_overlap), (settled, settled));
        assert_eq!(requests() - before, 2, "one position check per table");
        assert!(row_reads(&seen, before).is_empty());

        // A new row above the cursor is read alone: the window starts at the cursor.
        {
            let mut t = tenant.lock().unwrap();
            let s = t.begin();
            t.commit(s, "n4", 1);
        }
        let before = requests();
        let (nodes, cursor, node_overlap) =
            replay_nodes_since(&http, &base, "anon", "t", "jwt", Some(3), node_overlap)
                .await
                .unwrap();
        assert_eq!(ids_of(&nodes), ["n4"]);
        assert_eq!(cursor, Some(4));
        assert!(
            row_reads(&seen, before)
                .iter()
                .all(|p| p.contains("sync_seq=gt.3&")),
            "read from the cursor: {:?}",
            row_reads(&seen, before)
        );
        assert_eq!(node_overlap.settled_through, Some(3));
        assert_eq!(
            node_overlap.waiting,
            Some(OverlapWait {
                cursor: 4,
                since: fake_epoch() + 3601
            }),
            "the new cursor waits from the read that brought it"
        );
    }

    /// REGRESSION (re-read on every catch-up): the live stream moves the node cursor between
    /// catch-ups, so a catch-up never reads from the cursor it waited on. The rows below the
    /// cursor a catch-up returned still settle once a later read began the settle time after
    /// it, and the catch-up after that reads from there instead of re-reading the whole overlap
    /// below its (moved) cursor every time.
    #[tokio::test]
    async fn the_overlap_settles_below_a_cursor_the_live_stream_has_moved_on() {
        let tenant = std::sync::Arc::new(std::sync::Mutex::new(FakeTenant::default()));
        let commit = |n: &str| {
            let mut t = tenant.lock().unwrap();
            let s = t.begin();
            t.commit(s, n, 1);
        };
        for seq in 1..=3 {
            commit(&format!("n{seq}"));
        }
        let (base, seen) = serve_tenant(tenant.clone()).await;
        let http = reqwest::Client::new();
        let at = |secs: i64| tenant.lock().unwrap().clock = secs;
        let requests = || seen.lock().unwrap().len();

        // A catch-up at 3: the device waits on 3.
        let (_, cursor, overlap) = replay_nodes_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            Some(3),
            OverlapState::default(),
        )
        .await
        .unwrap();
        assert_eq!(cursor, Some(3));
        assert_eq!(overlap.waiting.map(|w| w.cursor), Some(3));

        // Rows 4..=6 arrive live, and the live stream moves the cursor to 6. The next
        // catch-up comes an hour later: it reads the overlap below 6, and the rows at or
        // below 3 have settled.
        for n in ["n4", "n5", "n6"] {
            commit(n);
        }
        at(3600);
        let (_, cursor, overlap) =
            replay_nodes_since(&http, &base, "anon", "t", "jwt", Some(6), overlap)
                .await
                .unwrap();
        assert_eq!(cursor, Some(6));
        assert_eq!(overlap.settled_through, Some(3), "{overlap:?}");
        assert_eq!(overlap.waiting.map(|w| w.cursor), Some(6));

        // Two more rows live (cursor 8); an hour on, the catch-up reads from the settled 3,
        // not from below the overlap of 8, and settles 6.
        for n in ["n7", "n8"] {
            commit(n);
        }
        at(7200);
        let before = requests();
        let (nodes, cursor, overlap) =
            replay_nodes_since(&http, &base, "anon", "t", "jwt", Some(8), overlap)
                .await
                .unwrap();
        assert_eq!(ids_of(&nodes), ["n4", "n5", "n6", "n7", "n8"]);
        assert_eq!(cursor, Some(8));
        assert!(
            row_reads(&seen, before)
                .iter()
                .all(|p| p.contains("sync_seq=gt.3&")),
            "read from the settled mark: {:?}",
            row_reads(&seen, before)
        );
        assert_eq!(overlap.settled_through, Some(6));
    }

    /// The late-commit guarantee holds while a device waits for the rows below its cursor to
    /// settle: a row that took its number before the cursor's top row and commits after the
    /// device read past it arrives on the next replay, however the overlap state was carried.
    #[tokio::test]
    async fn a_row_that_commits_late_while_the_overlap_waits_is_still_read() {
        let tenant = std::sync::Arc::new(std::sync::Mutex::new(FakeTenant::default()));
        {
            let mut t = tenant.lock().unwrap();
            for seq in 1..=9 {
                let s = t.begin();
                t.commit(s, &format!("old-{seq}"), 1);
                t.commit_edge(s, &format!("old-e{seq}"), "p", &format!("c{seq}"));
            }
        }
        let (slow, fast) = {
            let mut t = tenant.lock().unwrap();
            (t.begin(), t.begin())
        };
        {
            let mut t = tenant.lock().unwrap();
            t.commit(fast, "fast", 1);
            t.commit_edge(fast, "fast-e", "p", "c-fast");
        }
        let (base, _seen) = serve_tenant(tenant.clone()).await;
        let http = reqwest::Client::new();

        // The device catches up to 9 with its rows settled, and reads while 10 is in flight.
        let settled = OverlapState {
            settled_through: Some(9),
            waiting: None,
        };
        let (nodes, cursor, node_overlap) =
            replay_nodes_since(&http, &base, "anon", "t", "jwt", Some(9), settled)
                .await
                .unwrap();
        let (edges, edge_cursor, edge_overlap) =
            replay_relationships_since(&http, &base, "anon", "t", "jwt", Some(9), settled)
                .await
                .unwrap();
        assert_eq!(
            (ids_of(&nodes), ids_of(&edges)),
            (vec!["fast".to_string()], vec!["fast-e".to_string()])
        );
        assert_eq!((cursor, edge_cursor), (Some(11), Some(11)));
        assert_eq!(node_overlap.waiting.map(|w| w.cursor), Some(11));

        // 10 commits just short of the settle time after the device knew 11.
        {
            let mut t = tenant.lock().unwrap();
            t.clock = OVERLAP_SETTLE_SECS;
            t.commit(slow, "slow", 1);
            t.commit_edge(slow, "slow-e", "p", "c-slow");
        }
        let (nodes, next, node_overlap) =
            replay_nodes_since(&http, &base, "anon", "t", "jwt", cursor, node_overlap)
                .await
                .unwrap();
        let (edges, edge_next, _) =
            replay_relationships_since(&http, &base, "anon", "t", "jwt", edge_cursor, edge_overlap)
                .await
                .unwrap();
        assert!(
            ids_of(&nodes).contains(&"slow".to_string()),
            "the late row arrives"
        );
        assert!(
            ids_of(&edges).contains(&"slow-e".to_string()),
            "the late edge arrives"
        );
        assert_eq!(
            (next, edge_next),
            (Some(11), Some(11)),
            "the cursor does not move back"
        );
        assert_eq!(
            node_overlap.settled_through,
            Some(9),
            "not settled yet: the read began before the settle time had passed"
        );
        // Rows above the settled mark are what the read covered; nothing at or below it.
        assert!(!ids_of(&nodes).iter().any(|id| id.starts_with("old-")));
    }

    #[test]
    fn the_overlap_settles_only_on_a_read_that_began_the_settle_time_after_the_cursor_was_known() {
        let wait = |cursor, since| OverlapState {
            settled_through: None,
            waiting: Some(OverlapWait { cursor, since }),
        };
        let t0 = fake_epoch();
        // A first read at a cursor waits from the second after its last answer.
        assert_eq!(
            OverlapState::default().after(Some(7), Some(7), Some(t0), Some(t0)),
            wait(7, t0 + 1)
        );
        // Too soon: still waiting from the first.
        let early = t0 + 1 + OVERLAP_SETTLE_SECS - 1;
        assert_eq!(
            wait(7, t0 + 1).after(Some(7), Some(7), Some(early), Some(early)),
            wait(7, t0 + 1)
        );
        // Late enough: settled, nothing waits.
        let late = t0 + 1 + OVERLAP_SETTLE_SECS;
        assert_eq!(
            wait(7, t0 + 1).after(Some(7), Some(7), Some(late), Some(late)),
            OverlapState {
                settled_through: Some(7),
                waiting: None
            }
        );
        // Settled below a cursor that moved on: the new cursor waits from this read.
        assert_eq!(
            wait(7, t0 + 1).after(Some(7), Some(9), Some(late), Some(late + 2)),
            OverlapState {
                settled_through: Some(7),
                waiting: Some(OverlapWait {
                    cursor: 9,
                    since: late + 3
                })
            }
        );
        // A wait for a cursor above the one read from is not believed: it settles nothing.
        assert_eq!(
            wait(8, t0).after(Some(7), Some(7), Some(late), Some(late)),
            wait(7, late + 1)
        );
        // A cursor that moved past the waiting one (the live stream moved it) still settles
        // the rows below the waiting one, and the new cursor waits from this read.
        assert_eq!(
            wait(5, t0 + 1).after(Some(7), Some(9), Some(late), Some(late)),
            OverlapState {
                settled_through: Some(5),
                waiting: Some(OverlapWait {
                    cursor: 9,
                    since: late + 1
                })
            }
        );
        // ... but not before the settle time.
        assert_eq!(
            wait(5, t0 + 1)
                .after(Some(7), Some(9), Some(early), Some(early))
                .settled_through,
            None
        );
        // A mark already kept higher than the waiting cursor stays.
        assert_eq!(
            OverlapState {
                settled_through: Some(6),
                waiting: Some(OverlapWait {
                    cursor: 5,
                    since: t0 + 1
                }),
            }
            .after(Some(7), Some(7), Some(late), Some(late))
            .settled_through,
            Some(6)
        );
        // A clock that went back starts the wait again.
        assert_eq!(
            wait(7, late).after(Some(7), Some(7), Some(t0), Some(t0)),
            wait(7, t0 + 1)
        );
        // No date from the cloud: nothing is learned.
        assert_eq!(
            wait(7, t0).after(Some(7), Some(7), None, Some(late)),
            wait(7, t0)
        );
        // No cursor: nothing has settled.
        assert_eq!(
            OverlapState::default().after(None, Some(4), Some(t0), Some(t0)),
            wait(4, t0 + 1)
        );
    }

    /// One answer dated far ahead of this device's clock cannot settle an overlap: such a date
    /// is not believed, and a replay that sees it learns nothing.
    #[test]
    fn a_cloud_date_far_ahead_of_this_devices_clock_is_not_believed() {
        let now = 1_797_000_000;
        assert_eq!(believable_cloud_time(now, now), Some(now));
        assert_eq!(believable_cloud_time(now - 3600, now), Some(now - 3600));
        assert_eq!(
            believable_cloud_time(now + MAX_CLOUD_CLOCK_AHEAD_SECS, now),
            Some(now + MAX_CLOUD_CLOCK_AHEAD_SECS)
        );
        assert_eq!(
            believable_cloud_time(now + MAX_CLOUD_CLOCK_AHEAD_SECS + 1, now),
            None
        );

        // Through the header: a `Date` an hour ahead of this machine is ignored, so a wait
        // begun a moment ago does not settle on it.
        let ahead = chrono::Utc::now() + chrono::Duration::hours(1);
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::DATE,
            ahead
                .format("%a, %d %b %Y %H:%M:%S GMT")
                .to_string()
                .parse()
                .unwrap(),
        );
        assert_eq!(cloud_time(&headers), None);
        let waiting = OverlapState {
            settled_through: None,
            waiting: Some(OverlapWait {
                cursor: 7,
                since: chrono::Utc::now().timestamp(),
            }),
        };
        let began = cloud_time(&headers);
        assert_eq!(waiting.after(Some(7), Some(7), began, began), waiting);
        // A `Date` now is believed.
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::DATE,
            chrono::Utc::now()
                .format("%a, %d %b %Y %H:%M:%S GMT")
                .to_string()
                .parse()
                .unwrap(),
        );
        assert!(cloud_time(&headers).is_some());
    }

    #[test]
    fn a_replay_starts_at_the_settled_mark_only_when_it_is_above_the_overlap() {
        let settled = |s| OverlapState {
            settled_through: Some(s),
            waiting: None,
        };
        let cursor = 5 * OVERLAP;
        assert_eq!(OverlapState::default().start(None), 0);
        assert_eq!(
            OverlapState::default().start(Some(cursor)),
            cursor - OVERLAP
        );
        assert_eq!(settled(cursor).start(Some(cursor)), cursor);
        assert_eq!(settled(cursor - 5).start(Some(cursor)), cursor - 5);
        // Below the overlap, the overlap decides.
        assert_eq!(settled(10).start(Some(cursor)), cursor - OVERLAP);
        // A mark above the cursor is not believed.
        assert_eq!(settled(cursor + 1).start(Some(cursor)), cursor - OVERLAP);
    }

    /// The re-read start is `cursor - OVERLAP`, clamped at 0, and the windows still tile
    /// `(start, max]` with no gap: the first row above the start and the top row of the last
    /// window both arrive exactly once, in order; a row at the start is not read.
    #[tokio::test]
    async fn windows_from_below_the_cursor_page_without_gaps_or_duplicates() {
        let tenant = std::sync::Arc::new(std::sync::Mutex::new(FakeTenant::default()));
        let cursor = 2 * WINDOW + 1;
        // The re-read is `(start, ..]`: a row AT `start` is not read, the next one is.
        let start = cursor - OVERLAP;
        {
            let mut t = tenant.lock().unwrap();
            for seq in [
                start + 1,
                start + 2,
                2 * WINDOW,
                2 * WINDOW + 1,
                3 * WINDOW + 50,
            ] {
                t.commit(seq, &format!("n{seq}"), 1);
            }
            t.commit(start, "at-start", 1);
            t.commit(1, "oldest", 1);
        }
        let (base, seen) = serve_tenant(tenant.clone()).await;
        let http = reqwest::Client::new();
        let (applies, next, _) = replay_nodes_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            Some(cursor),
            OverlapState::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            ids_of(&applies),
            [
                format!("n{}", start + 1),
                format!("n{}", start + 2),
                format!("n{}", 2 * WINDOW),
                format!("n{}", 2 * WINDOW + 1),
                format!("n{}", 3 * WINDOW + 50),
            ]
        );
        assert_eq!(next, Some(3 * WINDOW + 50));
        // The windows asked for start at cursor - OVERLAP and are contiguous.
        let bounds: Vec<(u64, u64)> = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.contains("sync_seq=gt."))
            .map(|p| {
                let n = |key: &str| -> u64 {
                    p.split(key)
                        .nth(1)
                        .unwrap()
                        .chars()
                        .take_while(char::is_ascii_digit)
                        .collect::<String>()
                        .parse()
                        .unwrap()
                };
                (n("sync_seq=gt."), n("sync_seq=lte."))
            })
            .collect();
        assert_eq!(bounds.first().map(|b| b.0), Some(start));
        for pair in bounds.windows(2) {
            assert_eq!(pair[0].1, pair[1].0, "contiguous: {bounds:?}");
        }
        assert_eq!(bounds.last().map(|b| b.1), Some(3 * WINDOW + 50));

        // A cursor below the overlap reads from 0.
        let (applies, _, _) = replay_nodes_since(
            &http,
            &base,
            "anon",
            "t",
            "jwt",
            Some(5),
            OverlapState::default(),
        )
        .await
        .unwrap();
        assert!(ids_of(&applies).contains(&"oldest".to_string()));
    }

    /// Live replay against a seeded tenant. Insert a node, then replay from cursor
    /// 0 and assert it comes back with an advanced cursor. Ignored by default:
    ///
    /// ```bash
    /// SUPABASE_URL=… SUPABASE_ANON_KEY=… SUPABASE_TEST_SCHEMA=tenant_demo \
    /// SUPABASE_TEST_COLLECTION=<uuid> SUPABASE_OWNER_JWT=… \
    /// cargo test -p nodespace-sync pull::replay::tests::live_replay -- --ignored --nocapture
    /// ```
    #[tokio::test]
    #[ignore = "requires a live, seeded Supabase tenant + owner JWT in env"]
    async fn live_replay() {
        use crate::echo::EchoGuard;
        use crate::push::postgrest::{InsertNodeOutcome, PostgrestConfig, PostgrestWriter};
        use std::sync::Arc;

        let url = std::env::var("SUPABASE_URL").expect("SUPABASE_URL");
        let anon = std::env::var("SUPABASE_ANON_KEY").expect("SUPABASE_ANON_KEY");
        let schema = std::env::var("SUPABASE_TEST_SCHEMA").unwrap_or_else(|_| "tenant_demo".into());
        let collection =
            std::env::var("SUPABASE_TEST_COLLECTION").expect("SUPABASE_TEST_COLLECTION");
        let jwt = std::env::var("SUPABASE_OWNER_JWT").expect("SUPABASE_OWNER_JWT");

        let writer = PostgrestWriter::new(
            PostgrestConfig::new(&url, &anon, &schema),
            Arc::new(EchoGuard::new()),
        );
        let id = uuid::Uuid::new_v4().to_string();
        let node = json!({ "id": id, "node_type": "text", "content": "replay", "version": 1 });
        let o = writer
            .insert_node_with_member_of(&jwt, &node, &collection, 1)
            .await
            .unwrap();
        assert!(
            matches!(o, InsertNodeOutcome::Inserted { .. }),
            "seed insert: {o:?}"
        );

        let http = reqwest::Client::new();
        let (applies, cursor, _) = replay_nodes_since(
            &http,
            &url,
            &anon,
            &schema,
            &jwt,
            Some(0),
            OverlapState::default(),
        )
        .await
        .unwrap();
        assert!(cursor.is_some(), "cursor should advance past 0");
        assert!(
            applies.iter().any(|a| a.id() == id),
            "replay batch should contain the just-inserted node {id}"
        );
    }

    /// A workspace without migration 49 refuses every read of its nodes for the author
    /// columns: the error says so plainly, and any other refusal reads as before.
    #[test]
    fn a_workspace_without_the_author_columns_says_it_needs_migration_49() {
        let headers = reqwest::header::HeaderMap::new();
        let body = r#"{"code":"42703","details":null,"hint":null,"message":"column nodes.created_by_person does not exist"}"#;
        let err = http_error("PostgREST replay failed", 400, &headers, body);
        assert!(err.to_string().starts_with(MISSING_AUTHOR_COLUMNS), "{err}");
        let other = r#"{"code":"42703","message":"column nodes.title does not exist"}"#;
        assert_eq!(
            http_error("PostgREST replay failed", 400, &headers, other).to_string(),
            format!("PostgREST replay failed: HTTP 400: {other}")
        );
    }

    /// A page with more rows than the read asked for (a server that ignores `limit`) is
    /// refused, never taken as the end of the answer.
    #[tokio::test]
    async fn an_edge_read_by_end_refuses_a_page_with_more_rows_than_asked_for() {
        use crate::push::test_server;
        let page = crate::postgrest_filter::MAX_ROWS_FLOOR;
        let rows: Vec<serde_json::Value> = (0..=page)
            .map(|i| {
                json!({
                    "id": format!("00000000-0000-4000-8000-{i:012}"),
                    "in_node": "a", "out_node": format!("b{i}"),
                    "relationship_type": "has_child", "properties": {}, "sync_seq": 1
                })
            })
            .collect();
        let body = serde_json::Value::Array(rows).to_string();
        let script: std::sync::Arc<test_server::Script> =
            std::sync::Arc::new(move |_, _| (200, body.clone()));
        let (base, _seen) = test_server::spawn(script).await;
        let e = relationships_by_end(
            &reqwest::Client::new(),
            &base,
            "anon",
            "t",
            "jwt",
            EdgeEnd::In,
            &["a".to_string()],
            None,
        )
        .await
        .unwrap_err();
        assert!(
            format!("{e:#}").contains("more rows than asked for"),
            "{e:#}"
        );
    }
}
