//! The Sync daemon's device-local cache of the last good workspace people and roster
//! reads, kept with the time they were read.
//!
//! The cloud is the only authority on who is a member. This cache is a display and
//! comparison aid for when the cloud cannot be reached (an offline admin still needs a
//! roster to name a target) and for the replay's stale-state compare. It is never read as
//! authority: nothing here grants anything, and a cached viewer role is only a hint for
//! which controls to offer.
//!
//! # Rules
//!
//! - A snapshot is recorded only from a read that succeeded and decoded
//!   ([`record_people`], [`record_roster`]); a failed read never touches the file, so the
//!   last good snapshot (and its age) stays as it was.
//! - The two snapshots are independent: recording one keeps the other.
//! - The file is `membership-reads-{user}.{database}.json` in the Sync state root, one per
//!   user and database, versioned, written atomically with mode `0600` (it holds other
//!   people's addresses). Both ids are allow-listed (`[A-Za-z0-9_-]`, 64 bytes at most) and
//!   repeated in the body together with the tenant schema the reads were made against; a
//!   file whose ids or schema differ (another workspace bound to the same local database), or
//!   whose account differs (another person signed in on this device: the list is what ONE
//!   account may see), or that has no account (written before the field existed), is
//!   ignored and overwritten.
//! - The file is a cache, so a file that cannot be read back (invalid JSON, over the size
//!   bound, a field over its bound, a wrong id) reads as empty and is replaced by the next
//!   record. A file of a NEWER format is refused ([`CacheError::UnsupportedVersion`]) and
//!   left untouched.
//! - At most [`MAX_ROWS`] rows per snapshot. A larger read clears that snapshot (a stale
//!   smaller list would mislead) and reports [`CacheError::TooLarge`].
//! - [`discard_file`] removes the file and its stale temp files with the workspace
//!   (unbind, removal, sign-out and unbind).
//! - A process-wide lock serialises record calls, so two reads finishing together cannot
//!   lose each other's snapshot.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::private_file::{self, path_part_ok, BoundedRead};

/// The format version this code writes and reads.
pub const FORMAT_VERSION: u32 = 1;
/// Rows kept per snapshot, at most.
pub const MAX_ROWS: usize = 2000;
/// A file larger than this is not read and is replaced on the next record.
pub const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024;
/// Longest stored address.
pub const MAX_ADDRESS_LEN: usize = 320;
/// Longest stored role, status or id.
pub const MAX_FIELD_LEN: usize = 128;

static WRITE_LOCK: Mutex<()> = Mutex::new(());

/// One row of the people list (`list_people`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersonRow {
    pub email: String,
    pub role: String,
    pub status: String,
    pub claimed: bool,
    pub person_node_id: String,
}

/// One row of the tenant roster (`list_tenant_members`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterRow {
    pub person_id: String,
    pub email: String,
    pub role: String,
    pub status: String,
}

// Rows hold other people's addresses: Debug omits them.
impl std::fmt::Debug for PersonRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PersonRow")
            .field("role", &self.role)
            .field("status", &self.status)
            .field("claimed", &self.claimed)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for RosterRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RosterRow")
            .field("role", &self.role)
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

/// A snapshot and when the cloud answered it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedRead<T> {
    pub read_at: DateTime<Utc>,
    pub rows: Vec<T>,
}

/// What the cache holds.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReadCache {
    pub people: Option<CachedRead<PersonRow>>,
    pub roster: Option<CachedRead<RosterRow>>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CacheError {
    #[error("invalid cache key: {0}")]
    Invalid(String),
    #[error("the read has more than {MAX_ROWS} rows and was not cached")]
    TooLarge,
    #[error(
        "the cache file is format version {found}, newer than this daemon reads ({FORMAT_VERSION})"
    )]
    UnsupportedVersion { found: u32 },
    #[error("read cache I/O: {0}")]
    Io(String),
}

#[derive(Serialize, Deserialize)]
struct FileBody {
    version: u32,
    user_id: String,
    database_id: String,
    schema: String,
    /// The account whose reads these are (the people list is what that account may see).
    /// A file written before this field existed reads as "unknown account": empty for everyone.
    #[serde(default)]
    account: String,
    people: Option<CachedRead<PersonRow>>,
    roster: Option<CachedRead<RosterRow>>,
}

/// Path of the cache file for a user and database under `state_root`.
pub fn cache_path(state_root: &Path, user_id: &str, db_id: &str) -> Result<PathBuf, CacheError> {
    for (what, v) in [("user id", user_id), ("database id", db_id)] {
        if !path_part_ok(v) {
            return Err(CacheError::Invalid(format!(
                "{what} is not a safe file name part"
            )));
        }
    }
    Ok(state_root.join(format!("membership-reads-{user_id}.{db_id}.json")))
}

/// The tenant schema the reads were made against: non-empty, bounded, no control characters.
fn check_schema(schema: &str) -> Result<(), CacheError> {
    if schema.trim().is_empty()
        || schema.len() > MAX_FIELD_LEN
        || schema.chars().any(char::is_control)
    {
        return Err(CacheError::Invalid(
            "schema is empty, too long or has control characters".into(),
        ));
    }
    Ok(())
}

/// The account the reads belong to: non-empty, bounded, no control characters.
fn check_account(account: &str) -> Result<(), CacheError> {
    if account.trim().is_empty()
        || account.len() > MAX_FIELD_LEN
        || account.chars().any(char::is_control)
    {
        return Err(CacheError::Invalid(
            "account is empty, too long or has control characters".into(),
        ));
    }
    Ok(())
}

/// Remove the cache files of every account for database `db_id` (unbind, removal, a deleted
/// database): the cache file names end in `.{db_id}.json` and an account part never holds a
/// `.`, so only this database's files match. Returns how many files were removed.
pub fn discard_database(state_root: &Path, db_id: &str) -> Result<usize, CacheError> {
    if !path_part_ok(db_id) {
        return Err(CacheError::Invalid(
            "database id is not a safe file name part".into(),
        ));
    }
    let suffix = format!(".{db_id}.json");
    let rd = match std::fs::read_dir(state_root) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(io(&e)),
    };
    let mut removed = 0;
    for entry in rd.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let Some(account) = name
            .strip_prefix("membership-reads-")
            .and_then(|r| r.strip_suffix(&suffix))
        else {
            continue;
        };
        // A regular file with an account part that is itself safe (no `.`).
        if !path_part_ok(account) || !entry.file_type().is_ok_and(|t| t.is_file()) {
            continue;
        }
        match std::fs::remove_file(entry.path()) {
            Ok(()) => removed += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io(&e)),
        }
        private_file::sweep_temp(state_root, &temp_prefix(account, db_id)).map_err(|e| io(&e))?;
    }
    sweep_orphaned_temp(state_root, db_id)?;
    Ok(removed)
}

/// Remove the temp files of database `db_id` whose account has no main file (a first write
/// that crashed): `membership-reads-tmp-{account}.{db_id}.{random}.tmp`, regular files only.
fn sweep_orphaned_temp(state_root: &Path, db_id: &str) -> Result<(), CacheError> {
    let rd = match std::fs::read_dir(state_root) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(io(&e)),
    };
    for entry in rd.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let Some(rest) = name
            .strip_prefix("membership-reads-tmp-")
            .and_then(|r| r.strip_suffix(".tmp"))
        else {
            continue;
        };
        let parts: Vec<&str> = rest.split('.').collect();
        if parts.len() != 3 || parts[1] != db_id || !path_part_ok(parts[0]) {
            continue;
        }
        if !entry.file_type().is_ok_and(|t| t.is_file()) {
            continue;
        }
        match std::fs::remove_file(entry.path()) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io(&e)),
        }
    }
    Ok(())
}

/// Remove one account's cache file for database `db_id`, and its temp files (the account was
/// removed from the workspace: the lists hold other people's addresses). Both parts are the
/// file-name parts used by [`cache_path`]. `true` when a file was removed.
pub fn discard_account_database(
    state_root: &Path,
    account: &str,
    db_id: &str,
) -> Result<bool, CacheError> {
    let path = cache_path(state_root, account, db_id)?;
    let removed = match std::fs::remove_file(&path) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(io(&e)),
    };
    private_file::sweep_temp(state_root, &temp_prefix(account, db_id)).map_err(|e| io(&e))?;
    Ok(removed)
}

fn temp_prefix(user_id: &str, db_id: &str) -> String {
    format!("membership-reads-tmp-{user_id}.{db_id}.")
}

fn io(e: &std::io::Error) -> CacheError {
    CacheError::Io(e.to_string())
}

/// Load what the cache holds. An absent, unreadable or foreign file is an empty cache.
pub fn load(
    state_root: &Path,
    user_id: &str,
    db_id: &str,
    schema: &str,
    account: &str,
) -> Result<ReadCache, CacheError> {
    let path = cache_path(state_root, user_id, db_id)?;
    check_schema(schema)?;
    check_account(account)?;
    Ok(read_body(&path, user_id, db_id, schema, account)?
        .map(|b| ReadCache {
            people: b.people,
            roster: b.roster,
        })
        .unwrap_or_default())
}

/// Record a successful `list_people` read.
pub fn record_people(
    state_root: &Path,
    user_id: &str,
    db_id: &str,
    schema: &str,
    account: &str,
    rows: Vec<PersonRow>,
    now: DateTime<Utc>,
) -> Result<(), CacheError> {
    let rows = rows.into_iter().map(clamp_person).collect::<Vec<_>>();
    record(state_root, user_id, db_id, schema, account, |body| {
        body.people = (rows.len() <= MAX_ROWS).then_some(CachedRead { read_at: now, rows });
        body.people.is_some()
    })
}

/// Record a successful `list_tenant_members` read.
pub fn record_roster(
    state_root: &Path,
    user_id: &str,
    db_id: &str,
    schema: &str,
    account: &str,
    rows: Vec<RosterRow>,
    now: DateTime<Utc>,
) -> Result<(), CacheError> {
    let rows = rows.into_iter().map(clamp_roster).collect::<Vec<_>>();
    record(state_root, user_id, db_id, schema, account, |body| {
        body.roster = (rows.len() <= MAX_ROWS).then_some(CachedRead { read_at: now, rows });
        body.roster.is_some()
    })
}

/// Remove the cache file and its stale temp files. Absent is success.
pub fn discard_file(state_root: &Path, user_id: &str, db_id: &str) -> Result<(), CacheError> {
    let path = cache_path(state_root, user_id, db_id)?;
    match std::fs::remove_file(&path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(io(&e)),
    }
    private_file::sweep_temp(state_root, &temp_prefix(user_id, db_id)).map_err(|e| io(&e))
}

/// Read-modify-write under the process lock. `set` applies the change to the body and
/// returns whether it stored the new rows (false: the read was too large).
fn record(
    state_root: &Path,
    user_id: &str,
    db_id: &str,
    schema: &str,
    account: &str,
    set: impl FnOnce(&mut FileBody) -> bool,
) -> Result<(), CacheError> {
    let path = cache_path(state_root, user_id, db_id)?;
    check_schema(schema)?;
    check_account(account)?;
    let _guard = WRITE_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let mut body = read_body(&path, user_id, db_id, schema, account)?.unwrap_or(FileBody {
        version: FORMAT_VERSION,
        user_id: user_id.to_string(),
        database_id: db_id.to_string(),
        schema: schema.to_string(),
        account: account.to_string(),
        people: None,
        roster: None,
    });
    let stored = set(&mut body);
    let bytes = serde_json::to_vec(&body).map_err(|e| CacheError::Io(e.to_string()))?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        // Too large to read back: keep the file as it was.
        return Err(CacheError::TooLarge);
    }
    private_file::sweep_temp(state_root, &temp_prefix(user_id, db_id)).map_err(|e| io(&e))?;
    match private_file::write_atomic(
        &path,
        &bytes,
        &temp_prefix(user_id, db_id),
        private_file::sync_dir,
    ) {
        Ok(private_file::WriteOutcome::Durable) => {}
        Ok(private_file::WriteOutcome::DirectorySyncFailed) => {
            tracing::warn!("membership read cache: directory fsync failed after rename");
        }
        Err(e) => return Err(io(&e)),
    }
    if stored {
        Ok(())
    } else {
        Err(CacheError::TooLarge)
    }
}

/// The body if the file reads back and is for this user and database; `None` when it is
/// absent or unusable (a cache starts over then).
fn read_body(
    path: &Path,
    user_id: &str,
    db_id: &str,
    schema: &str,
    account: &str,
) -> Result<Option<FileBody>, CacheError> {
    let bytes = match private_file::read_bounded(path, MAX_FILE_BYTES) {
        Ok(None) | Err(BoundedRead::TooLarge) => return Ok(None),
        Ok(Some(b)) => b,
        Err(BoundedRead::Io(e)) => return Err(io(&e)),
    };
    #[derive(Deserialize)]
    struct Probe {
        version: u32,
    }
    let Ok(probe) = serde_json::from_slice::<Probe>(&bytes) else {
        return Ok(None);
    };
    if probe.version > FORMAT_VERSION {
        return Err(CacheError::UnsupportedVersion {
            found: probe.version,
        });
    }
    if probe.version != FORMAT_VERSION {
        return Ok(None);
    }
    let Ok(body) = serde_json::from_slice::<FileBody>(&bytes) else {
        return Ok(None);
    };
    if body.user_id != user_id
        || body.database_id != db_id
        || body.schema != schema
        || body.account != account
        || !body_in_bounds(&body)
    {
        return Ok(None);
    }
    Ok(Some(body))
}

fn body_in_bounds(b: &FileBody) -> bool {
    let ok = |v: &str, max: usize| v.len() <= max;
    let people = b.people.iter().flat_map(|p| p.rows.iter()).all(|r| {
        ok(&r.email, MAX_ADDRESS_LEN)
            && ok(&r.role, MAX_FIELD_LEN)
            && ok(&r.status, MAX_FIELD_LEN)
            && ok(&r.person_node_id, MAX_FIELD_LEN)
    });
    let roster = b.roster.iter().flat_map(|p| p.rows.iter()).all(|r| {
        ok(&r.email, MAX_ADDRESS_LEN)
            && ok(&r.role, MAX_FIELD_LEN)
            && ok(&r.status, MAX_FIELD_LEN)
            && ok(&r.person_id, MAX_FIELD_LEN)
    });
    b.people.as_ref().is_none_or(|p| p.rows.len() <= MAX_ROWS)
        && b.roster.as_ref().is_none_or(|p| p.rows.len() <= MAX_ROWS)
        && people
        && roster
}

fn clamp(s: String, max: usize) -> String {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

fn clamp_person(r: PersonRow) -> PersonRow {
    PersonRow {
        email: clamp(r.email, MAX_ADDRESS_LEN),
        role: clamp(r.role, MAX_FIELD_LEN),
        status: clamp(r.status, MAX_FIELD_LEN),
        claimed: r.claimed,
        person_node_id: clamp(r.person_node_id, MAX_FIELD_LEN),
    }
}

fn clamp_roster(r: RosterRow) -> RosterRow {
    RosterRow {
        person_id: clamp(r.person_id, MAX_FIELD_LEN),
        email: clamp(r.email, MAX_ADDRESS_LEN),
        role: clamp(r.role, MAX_FIELD_LEN),
        status: clamp(r.status, MAX_FIELD_LEN),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;
    use tempfile::tempdir;

    const SCHEMA: &str = "tenant_a";
    const ACCOUNT: &str = "acct-1";

    // The tests below read and write for one schema; these shadow the public functions.
    fn load(root: &Path, u: &str, d: &str) -> Result<ReadCache, CacheError> {
        super::load(root, u, d, SCHEMA, ACCOUNT)
    }
    fn record_people(
        root: &Path,
        u: &str,
        d: &str,
        rows: Vec<PersonRow>,
        now: DateTime<Utc>,
    ) -> Result<(), CacheError> {
        super::record_people(root, u, d, SCHEMA, ACCOUNT, rows, now)
    }
    fn record_roster(
        root: &Path,
        u: &str,
        d: &str,
        rows: Vec<RosterRow>,
        now: DateTime<Utc>,
    ) -> Result<(), CacheError> {
        super::record_roster(root, u, d, SCHEMA, ACCOUNT, rows, now)
    }

    fn t(day: i64) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-11-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
            + Duration::days(day)
    }

    fn person(email: &str, role: &str) -> PersonRow {
        PersonRow {
            email: email.into(),
            role: role.into(),
            status: "active".into(),
            claimed: true,
            person_node_id: format!("p-{email}"),
        }
    }

    fn member(email: &str) -> RosterRow {
        RosterRow {
            person_id: format!("p-{email}"),
            email: email.into(),
            role: "member".into(),
            status: "active".into(),
        }
    }

    fn path(dir: &Path) -> PathBuf {
        cache_path(dir, "uid-1", "db-1").unwrap()
    }

    #[test]
    fn an_empty_cache_loads_empty_and_writes_nothing() {
        let dir = tempdir().unwrap();
        assert_eq!(
            load(dir.path(), "uid-1", "db-1").unwrap(),
            ReadCache::default()
        );
        assert!(!path(dir.path()).exists());
    }

    #[test]
    fn a_recorded_snapshot_round_trips_with_its_read_time() {
        let dir = tempdir().unwrap();
        let rows = vec![person("a@x.com", "owner"), person("b@x.com", "member")];
        record_people(dir.path(), "uid-1", "db-1", rows.clone(), t(1)).unwrap();
        let c = load(dir.path(), "uid-1", "db-1").unwrap();
        assert_eq!(
            c.people,
            Some(CachedRead {
                read_at: t(1),
                rows
            })
        );
        assert_eq!(c.roster, None);
    }

    #[test]
    fn the_two_snapshots_are_independent() {
        let dir = tempdir().unwrap();
        record_people(
            dir.path(),
            "uid-1",
            "db-1",
            vec![person("a@x.com", "owner")],
            t(1),
        )
        .unwrap();
        record_roster(dir.path(), "uid-1", "db-1", vec![member("a@x.com")], t(2)).unwrap();
        let c = load(dir.path(), "uid-1", "db-1").unwrap();
        assert_eq!(c.people.unwrap().read_at, t(1));
        assert_eq!(c.roster.unwrap().read_at, t(2));
        // A new people read replaces only the people snapshot.
        record_people(
            dir.path(),
            "uid-1",
            "db-1",
            vec![person("c@x.com", "member")],
            t(3),
        )
        .unwrap();
        let c = load(dir.path(), "uid-1", "db-1").unwrap();
        assert_eq!(c.people.as_ref().unwrap().read_at, t(3));
        assert_eq!(c.people.unwrap().rows[0].email, "c@x.com");
        assert_eq!(c.roster.unwrap().read_at, t(2));
    }

    #[test]
    fn concurrent_records_do_not_lose_each_others_snapshot() {
        let dir = tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let mut handles = Vec::new();
        for n in 0..8 {
            let root = root.clone();
            handles.push(std::thread::spawn(move || {
                if n % 2 == 0 {
                    record_people(
                        &root,
                        "uid-1",
                        "db-1",
                        vec![person("a@x.com", "owner")],
                        t(n),
                    )
                    .unwrap();
                } else {
                    record_roster(&root, "uid-1", "db-1", vec![member("a@x.com")], t(n)).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let c = load(dir.path(), "uid-1", "db-1").unwrap();
        assert!(c.people.is_some() && c.roster.is_some());
    }

    #[test]
    fn each_user_and_database_has_its_own_file() {
        let dir = tempdir().unwrap();
        record_people(
            dir.path(),
            "uid-1",
            "db-1",
            vec![person("a@x.com", "owner")],
            t(1),
        )
        .unwrap();
        assert_eq!(
            load(dir.path(), "uid-2", "db-1").unwrap(),
            ReadCache::default()
        );
        assert_eq!(
            load(dir.path(), "uid-1", "db-2").unwrap(),
            ReadCache::default()
        );
    }

    #[test]
    fn a_file_for_another_user_database_or_schema_is_ignored_and_overwritten() {
        let dir = tempdir().unwrap();
        record_people(
            dir.path(),
            "uid-1",
            "db-1",
            vec![person("a@x.com", "owner")],
            t(1),
        )
        .unwrap();
        // Another user: a renamed copy.
        let dst = cache_path(dir.path(), "uid-2", "db-1").unwrap();
        std::fs::copy(path(dir.path()), &dst).unwrap();
        assert_eq!(
            load(dir.path(), "uid-2", "db-1").unwrap(),
            ReadCache::default()
        );
        record_roster(dir.path(), "uid-2", "db-1", vec![member("z@x.com")], t(2)).unwrap();
        let c = load(dir.path(), "uid-2", "db-1").unwrap();
        assert!(
            c.people.is_none(),
            "the foreign people snapshot must not carry over"
        );
        assert_eq!(c.roster.unwrap().rows.len(), 1);
        // Another database id: a renamed copy.
        let dst = cache_path(dir.path(), "uid-1", "db-2").unwrap();
        std::fs::copy(path(dir.path()), &dst).unwrap();
        assert_eq!(
            load(dir.path(), "uid-1", "db-2").unwrap(),
            ReadCache::default()
        );
        // Another workspace bound to the same database: a different schema.
        assert_eq!(
            super::load(dir.path(), "uid-1", "db-1", "tenant_b", ACCOUNT).unwrap(),
            ReadCache::default()
        );
        super::record_roster(
            dir.path(),
            "uid-1",
            "db-1",
            "tenant_b",
            ACCOUNT,
            vec![member("n@x.com")],
            t(3),
        )
        .unwrap();
        let c = super::load(dir.path(), "uid-1", "db-1", "tenant_b", ACCOUNT).unwrap();
        assert!(
            c.people.is_none(),
            "tenant_a's people must not carry into tenant_b"
        );
        assert_eq!(c.roster.unwrap().rows.len(), 1);
        // And tenant_a's snapshot is now gone (the file was replaced).
        assert_eq!(
            load(dir.path(), "uid-1", "db-1").unwrap(),
            ReadCache::default()
        );
    }

    #[test]
    fn an_unreadable_file_reads_empty_and_the_next_record_replaces_it() {
        for junk in [
            b"{not json".to_vec(),
            br#"{"version":0,"user_id":"uid-1","database_id":"db-1","schema":"tenant_a","account":"acct-1","people":null,"roster":null}"#.to_vec(),
            br#"{"version":1,"user_id":"uid-1","database_id":"db-1","schema":"tenant_a","account":"acct-1","people":"x","roster":null}"#.to_vec(),
        ] {
            let dir = tempdir().unwrap();
            std::fs::write(path(dir.path()), &junk).unwrap();
            assert_eq!(load(dir.path(), "uid-1", "db-1").unwrap(), ReadCache::default());
            record_roster(dir.path(), "uid-1", "db-1", vec![member("a@x.com")], t(1)).unwrap();
            assert!(load(dir.path(), "uid-1", "db-1").unwrap().roster.is_some());
        }
    }

    #[test]
    fn an_oversize_file_reads_empty() {
        let dir = tempdir().unwrap();
        let mut big = br#"{"version":1,"user_id":"uid-1","database_id":"db-1","schema":"tenant_a","account":"acct-1","people":null,"roster":null}"#.to_vec();
        big.resize((MAX_FILE_BYTES + 1) as usize, b' ');
        std::fs::write(path(dir.path()), &big).unwrap();
        // Replace a would-be hit: with a people snapshot inside the padding bound it would load.
        assert_eq!(
            load(dir.path(), "uid-1", "db-1").unwrap(),
            ReadCache::default()
        );
        // Exactly at the bound the same body is read.
        big.truncate(MAX_FILE_BYTES as usize);
        std::fs::write(path(dir.path()), &big).unwrap();
        assert!(
            read_body(&path(dir.path()), "uid-1", "db-1", SCHEMA, ACCOUNT)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn a_stored_field_over_its_bound_makes_the_file_unreadable() {
        let dir = tempdir().unwrap();
        record_people(
            dir.path(),
            "uid-1",
            "db-1",
            vec![person("a@x.com", "owner")],
            t(1),
        )
        .unwrap();
        let good = std::fs::read_to_string(path(dir.path())).unwrap();
        let bad = good.replace(
            "\"a@x.com\"",
            &format!("\"{}\"", "e".repeat(MAX_ADDRESS_LEN + 1)),
        );
        assert_ne!(bad, good);
        std::fs::write(path(dir.path()), bad).unwrap();
        assert_eq!(
            load(dir.path(), "uid-1", "db-1").unwrap(),
            ReadCache::default()
        );
    }

    #[test]
    fn a_newer_format_is_refused_and_left_untouched() {
        let dir = tempdir().unwrap();
        let newer = br#"{"version":2,"x":1}"#;
        std::fs::write(path(dir.path()), newer).unwrap();
        assert_eq!(
            load(dir.path(), "uid-1", "db-1").unwrap_err(),
            CacheError::UnsupportedVersion { found: 2 }
        );
        assert_eq!(
            record_people(dir.path(), "uid-1", "db-1", vec![], t(1)).unwrap_err(),
            CacheError::UnsupportedVersion { found: 2 }
        );
        assert_eq!(std::fs::read(path(dir.path())).unwrap(), newer);
    }

    #[test]
    fn a_read_with_too_many_rows_clears_that_snapshot_and_reports_it() {
        let dir = tempdir().unwrap();
        record_people(
            dir.path(),
            "uid-1",
            "db-1",
            vec![person("a@x.com", "owner")],
            t(1),
        )
        .unwrap();
        record_roster(dir.path(), "uid-1", "db-1", vec![member("a@x.com")], t(1)).unwrap();
        // Exactly at the cap is stored.
        let rows: Vec<_> = (0..MAX_ROWS)
            .map(|n| member(&format!("m{n}@x.com")))
            .collect();
        record_roster(dir.path(), "uid-1", "db-1", rows, t(2)).unwrap();
        assert_eq!(
            load(dir.path(), "uid-1", "db-1")
                .unwrap()
                .roster
                .unwrap()
                .rows
                .len(),
            MAX_ROWS
        );
        // One over: the roster snapshot is cleared, the people snapshot stays.
        let rows: Vec<_> = (0..=MAX_ROWS)
            .map(|n| member(&format!("m{n}@x.com")))
            .collect();
        assert_eq!(
            record_roster(dir.path(), "uid-1", "db-1", rows, t(3)).unwrap_err(),
            CacheError::TooLarge
        );
        let c = load(dir.path(), "uid-1", "db-1").unwrap();
        assert!(c.roster.is_none());
        assert!(c.people.is_some());
    }

    #[test]
    fn a_people_read_with_too_many_rows_clears_only_the_people_snapshot() {
        let dir = tempdir().unwrap();
        record_roster(dir.path(), "uid-1", "db-1", vec![member("a@x.com")], t(1)).unwrap();
        let rows: Vec<_> = (0..MAX_ROWS)
            .map(|n| person(&format!("m{n}@x.com"), "member"))
            .collect();
        record_people(dir.path(), "uid-1", "db-1", rows, t(2)).unwrap();
        let rows: Vec<_> = (0..=MAX_ROWS)
            .map(|n| person(&format!("m{n}@x.com"), "member"))
            .collect();
        assert_eq!(
            record_people(dir.path(), "uid-1", "db-1", rows, t(3)).unwrap_err(),
            CacheError::TooLarge
        );
        let c = load(dir.path(), "uid-1", "db-1").unwrap();
        assert!(c.people.is_none() && c.roster.is_some());
    }

    #[test]
    fn every_stored_field_has_a_bound_checked_on_read() {
        let write = |dir: &Path, people: Vec<PersonRow>, roster: Vec<RosterRow>| {
            let body = FileBody {
                version: FORMAT_VERSION,
                user_id: "uid-1".into(),
                database_id: "db-1".into(),
                schema: SCHEMA.into(),
                account: ACCOUNT.into(),
                people: Some(CachedRead {
                    read_at: t(1),
                    rows: people,
                }),
                roster: Some(CachedRead {
                    read_at: t(1),
                    rows: roster,
                }),
            };
            std::fs::write(path(dir), serde_json::to_vec(&body).unwrap()).unwrap();
        };
        let long = |n: usize| "x".repeat(n + 1);
        // The unmodified rows read back (so a failure below is about the one field).
        let dir = tempdir().unwrap();
        write(
            dir.path(),
            vec![person("a@x.com", "owner")],
            vec![member("a@x.com")],
        );
        let c = load(dir.path(), "uid-1", "db-1").unwrap();
        assert!(c.people.is_some() && c.roster.is_some());
        let mut cases: Vec<(PersonRow, RosterRow)> = Vec::new();
        for field in 0..4 {
            let mut p = person("a@x.com", "owner");
            let mut r = member("a@x.com");
            match field {
                0 => (p.email, r.email) = (long(MAX_ADDRESS_LEN), long(MAX_ADDRESS_LEN)),
                1 => (p.role, r.role) = (long(MAX_FIELD_LEN), long(MAX_FIELD_LEN)),
                2 => (p.status, r.status) = (long(MAX_FIELD_LEN), long(MAX_FIELD_LEN)),
                _ => (p.person_node_id, r.person_id) = (long(MAX_FIELD_LEN), long(MAX_FIELD_LEN)),
            }
            cases.push((p, r));
        }
        for (p, r) in cases {
            // One bad people row alone, then one bad roster row alone.
            let dir = tempdir().unwrap();
            write(dir.path(), vec![p], vec![member("a@x.com")]);
            assert_eq!(
                load(dir.path(), "uid-1", "db-1").unwrap(),
                ReadCache::default()
            );
            write(dir.path(), vec![person("a@x.com", "owner")], vec![r]);
            assert_eq!(
                load(dir.path(), "uid-1", "db-1").unwrap(),
                ReadCache::default()
            );
        }
    }

    #[test]
    fn row_fields_are_clamped_on_a_char_boundary() {
        let dir = tempdir().unwrap();
        let mut p = person("a@x.com", "owner");
        p.email = format!("{}é", "e".repeat(MAX_ADDRESS_LEN - 1));
        p.role = "r".repeat(MAX_FIELD_LEN + 10);
        record_people(dir.path(), "uid-1", "db-1", vec![p], t(1)).unwrap();
        let c = load(dir.path(), "uid-1", "db-1").unwrap();
        let row = &c.people.unwrap().rows[0];
        assert_eq!(row.email.len(), MAX_ADDRESS_LEN - 1);
        assert_eq!(row.role.len(), MAX_FIELD_LEN);
    }

    #[cfg(unix)]
    #[test]
    fn the_file_is_owner_only_and_a_loose_file_is_tightened_on_read() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempdir().unwrap();
        record_people(
            dir.path(),
            "uid-1",
            "db-1",
            vec![person("a@x.com", "owner")],
            t(1),
        )
        .unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&path(dir.path())), 0o600);
        std::fs::set_permissions(path(dir.path()), std::fs::Permissions::from_mode(0o644)).unwrap();
        load(dir.path(), "uid-1", "db-1").unwrap();
        assert_eq!(mode(&path(dir.path())), 0o600);
    }

    #[test]
    fn unsafe_keys_are_refused() {
        let dir = tempdir().unwrap();
        for (u, d) in [
            ("", "d"),
            ("u", ""),
            ("a/b", "d"),
            ("u", "a.b"),
            ("../x", "d"),
        ] {
            assert!(
                matches!(load(dir.path(), u, d), Err(CacheError::Invalid(_))),
                "{u} {d}"
            );
            assert!(record_people(dir.path(), u, d, vec![], t(0)).is_err());
        }
        for schema in ["", "  ", "t\n", &"s".repeat(MAX_FIELD_LEN + 1)] {
            assert!(matches!(
                super::load(dir.path(), "u", "d", schema, ACCOUNT),
                Err(CacheError::Invalid(_))
            ));
            assert!(
                super::record_roster(dir.path(), "u", "d", schema, ACCOUNT, vec![], t(0)).is_err()
            );
        }
    }

    #[test]
    fn discard_removes_the_file_and_only_this_stores_temp_files() {
        let dir = tempdir().unwrap();
        record_people(
            dir.path(),
            "uid-1",
            "db-1",
            vec![person("a@x.com", "owner")],
            t(1),
        )
        .unwrap();
        record_people(
            dir.path(),
            "tmp-u",
            "d",
            vec![person("b@x.com", "owner")],
            t(1),
        )
        .unwrap();
        let mine = dir.path().join("membership-reads-tmp-uid-1.db-1.abc.tmp");
        std::fs::write(&mine, b"x").unwrap();
        discard_file(dir.path(), "uid-1", "db-1").unwrap();
        assert!(!path(dir.path()).exists() && !mine.exists());
        discard_file(dir.path(), "uid-1", "db-1").unwrap();
        // User `u` shares the temp prefix of `tmp-u`'s main file: it is not touched.
        record_people(dir.path(), "u", "d", vec![person("c@x.com", "owner")], t(1)).unwrap();
        discard_file(dir.path(), "u", "d").unwrap();
        assert!(cache_path(dir.path(), "tmp-u", "d").unwrap().exists());
    }

    #[test]
    fn a_stale_temp_file_is_swept_on_the_next_record() {
        let dir = tempdir().unwrap();
        let stale = dir.path().join("membership-reads-tmp-uid-1.db-1.zzz.tmp");
        std::fs::write(&stale, b"x").unwrap();
        record_people(dir.path(), "uid-1", "db-1", vec![], t(1)).unwrap();
        assert!(!stale.exists());
    }

    #[test]
    fn debug_never_prints_an_address() {
        let shown = format!(
            "{:?} {:?}",
            person("secret@example.com", "owner"),
            member("secret@example.com")
        );
        assert!(!shown.contains("secret@example.com"), "{shown}");
    }

    #[test]
    fn another_accounts_cache_and_an_old_file_without_an_account_read_empty() {
        let dir = tempdir().unwrap();
        record_people(
            dir.path(),
            "uid-1",
            "db-1",
            vec![person("a@x.com", "owner")],
            t(1),
        )
        .unwrap();
        // Another account signed in on this device sees nothing of it, and its own record
        // replaces the file.
        assert_eq!(
            super::load(dir.path(), "uid-1", "db-1", SCHEMA, "acct-2").unwrap(),
            ReadCache::default()
        );
        super::record_roster(
            dir.path(),
            "uid-1",
            "db-1",
            SCHEMA,
            "acct-2",
            vec![member("z@x.com")],
            t(2),
        )
        .unwrap();
        assert!(
            load(dir.path(), "uid-1", "db-1").unwrap().roster.is_none(),
            "the first account's file is gone"
        );
        assert!(super::load(dir.path(), "uid-1", "db-1", SCHEMA, "acct-2")
            .unwrap()
            .roster
            .is_some());
        // A file from before the account was recorded is "unknown account": empty for everyone.
        std::fs::write(
            path(dir.path()),
            br#"{"version":1,"user_id":"uid-1","database_id":"db-1","schema":"tenant_a","people":{"read_at":"2026-11-01T00:00:00Z","rows":[]},"roster":null}"#,
        )
        .unwrap();
        for acct in ["acct-1", "acct-2"] {
            assert_eq!(
                super::load(dir.path(), "uid-1", "db-1", SCHEMA, acct).unwrap(),
                ReadCache::default()
            );
        }
        // No account, no cache.
        for bad in ["", "  ", "a\nb"] {
            assert!(matches!(
                super::load(dir.path(), "uid-1", "db-1", SCHEMA, bad),
                Err(CacheError::Invalid(_))
            ));
        }
    }

    #[test]
    fn the_random_part_of_a_temp_file_name_never_contains_a_dot() {
        // The orphan sweep reads `{account}.{db}.{random}` as exactly three dot-separated parts.
        let dir = tempdir().unwrap();
        for _ in 0..500 {
            let f = tempfile::Builder::new()
                .prefix(&temp_prefix("acct", "db-1"))
                .suffix(".tmp")
                .tempfile_in(dir.path())
                .unwrap();
            let name = f.path().file_name().unwrap().to_string_lossy().into_owned();
            let rest = name
                .strip_prefix("membership-reads-tmp-")
                .and_then(|r| r.strip_suffix(".tmp"))
                .unwrap();
            assert_eq!(rest.split('.').count(), 3, "{name}");
        }
    }

    #[test]
    fn a_crashed_first_write_leaves_no_temp_file_behind_a_database_discard() {
        let dir = tempdir().unwrap();
        // An account whose first write crashed: a temp file and no main file.
        let orphan = dir
            .path()
            .join("membership-reads-tmp-ghost.db-1.abc123.tmp");
        let other_db = dir
            .path()
            .join("membership-reads-tmp-ghost.db-2.abc123.tmp");
        let not_ours = dir
            .path()
            .join("membership-reads-tmp-ghost.db-1.abc123.keep");
        // A name with more parts is not a temp file of this cache.
        let longer = dir.path().join("membership-reads-tmp-ghost.db-1.a.b.tmp");
        for f in [&orphan, &other_db, &not_ours, &longer] {
            std::fs::write(f, b"x").unwrap();
        }
        let dir_named_like_temp = dir.path().join("membership-reads-tmp-d.db-1.zz.tmp");
        std::fs::create_dir(&dir_named_like_temp).unwrap();
        assert_eq!(discard_database(dir.path(), "db-1").unwrap(), 0);
        assert!(!orphan.exists(), "the orphaned temp file is swept");
        assert!(other_db.exists() && not_ours.exists() && longer.exists());
        assert!(
            dir_named_like_temp.is_dir(),
            "only regular files are removed"
        );
    }

    #[test]
    fn discarding_one_accounts_database_removes_its_file_and_temp_files_and_no_other() {
        let dir = tempdir().unwrap();
        let rec = |u: &str, d: &str| {
            super::record_people(dir.path(), u, d, SCHEMA, "a", vec![], t(1)).unwrap()
        };
        rec("acct-1", "db-1");
        rec("acct-2", "db-1");
        rec("acct-1", "db-2");
        let stale = dir.path().join("membership-reads-tmp-acct-1.db-1.zz.tmp");
        std::fs::write(&stale, b"x").unwrap();
        assert!(discard_account_database(dir.path(), "acct-1", "db-1").unwrap());
        assert!(!cache_path(dir.path(), "acct-1", "db-1").unwrap().exists());
        assert!(!stale.exists());
        assert!(cache_path(dir.path(), "acct-2", "db-1").unwrap().exists());
        assert!(cache_path(dir.path(), "acct-1", "db-2").unwrap().exists());
        assert!(!discard_account_database(dir.path(), "acct-1", "db-1").unwrap());
        assert!(discard_account_database(dir.path(), "a.b", "db-1").is_err());
    }

    #[test]
    fn discarding_a_database_removes_every_accounts_cache_for_it_and_no_other() {
        let dir = tempdir().unwrap();
        let rec = |u: &str, d: &str| {
            super::record_people(
                dir.path(),
                u,
                d,
                SCHEMA,
                "acct-1",
                vec![person("a@x.com", "owner")],
                t(1),
            )
            .unwrap()
        };
        rec("acct-1", "db-1");
        rec("acct-2", "db-1");
        rec("tmp-acct", "db-1");
        rec("acct-1", "db-2");
        rec("acct-1", "db-1x");
        let stale = dir.path().join("membership-reads-tmp-acct-1.db-1.zz.tmp");
        std::fs::write(&stale, b"x").unwrap();
        assert_eq!(discard_database(dir.path(), "db-1").unwrap(), 3);
        for (u, d, gone) in [
            ("acct-1", "db-1", true),
            ("acct-2", "db-1", true),
            ("tmp-acct", "db-1", true),
            ("acct-1", "db-2", false),
            ("acct-1", "db-1x", false),
        ] {
            assert_eq!(
                !cache_path(dir.path(), u, d).unwrap().exists(),
                gone,
                "{u} {d}"
            );
        }
        assert!(!stale.exists(), "its stale temp file goes too");
        assert_eq!(discard_database(dir.path(), "db-1").unwrap(), 0);
        assert!(discard_database(dir.path(), "a.b").is_err());
        assert_eq!(
            discard_database(&dir.path().join("nope"), "db-1").unwrap(),
            0
        );
    }
}
