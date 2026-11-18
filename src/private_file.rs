//! Small helpers shared by the Sync daemon's device-local private files (the membership
//! intent queue and the membership read cache): an allow-listed file name part, an atomic
//! owner-only write, a bounded read that tightens the mode, and a sweep of stale temp
//! files. Nothing here knows about any one file format.

use std::io::{Read, Write};
use std::path::Path;

/// Longest user or database id in a file name.
pub const MAX_PATH_PART_LEN: usize = 64;

/// A user or database id fit for a file name: `[A-Za-z0-9_-]`, 1 to
/// [`MAX_PATH_PART_LEN`] bytes. No `.`, so a `.` between two parts cannot occur inside
/// either.
pub(crate) fn path_part_ok(v: &str) -> bool {
    !v.is_empty()
        && v.len() <= MAX_PATH_PART_LEN
        && v.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// A file-name part for an id that may not be a safe one (a local user name with a dot or a
/// slash, an identifier from outside). A safe id is used as it is; any other becomes `x`
/// followed by 32 hex digits of its SHA-256, so it is always safe and two different ids never
/// share a name in practice.
pub fn safe_key(id: &str) -> String {
    use sha2::{Digest, Sha256};
    if path_part_ok(id) {
        return id.to_string();
    }
    let digest = Sha256::digest(id.as_bytes());
    let hex: String = digest.iter().take(16).map(|b| format!("{b:02x}")).collect();
    format!("x{hex}")
}

/// What a successful write achieved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteOutcome {
    /// Renamed into place and the directory entry flushed.
    Durable,
    /// Renamed into place, but flushing the directory failed. The new file is what a
    /// reader sees now; only its survival of a power loss right now is in doubt.
    DirectorySyncFailed,
}

#[cfg(unix)]
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::File::open(dir).and_then(|f| f.sync_all())
}

#[cfg(not(unix))]
pub(crate) fn sync_dir(_dir: &Path) -> std::io::Result<()> {
    Ok(())
}

/// Write `data` to `path` atomically: a temp file in the same directory named
/// `{tmp_prefix}*.tmp` (mode 0600), fsync, rename over the target, then `sync_directory`
/// on the directory. A failure before the rename is an error and changes nothing; a failure
/// of the directory sync alone is [`WriteOutcome::DirectorySyncFailed`].
pub(crate) fn write_atomic(
    path: &Path,
    data: &[u8],
    tmp_prefix: &str,
    sync_directory: impl FnOnce(&Path) -> std::io::Result<()>,
) -> std::io::Result<WriteOutcome> {
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "no parent directory")
    })?;
    let mut tmp = tempfile::Builder::new()
        .prefix(tmp_prefix)
        .suffix(".tmp")
        .tempfile_in(parent)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tmp.as_file()
            .set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    tmp.write_all(data)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(match sync_directory(parent) {
        Ok(()) => WriteOutcome::Durable,
        Err(_) => WriteOutcome::DirectorySyncFailed,
    })
}

/// Why a bounded read did not return the bytes.
#[derive(Debug)]
pub(crate) enum BoundedRead {
    /// The file is larger than the bound.
    TooLarge,
    Io(std::io::Error),
}

/// Read a file of at most `max` bytes from the open handle (no separate size check that
/// could race the read) and tighten it to `0600` on unix. `Ok(None)` when absent.
pub(crate) fn read_bounded(path: &Path, max: u64) -> Result<Option<Vec<u8>>, BoundedRead> {
    let file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(BoundedRead::Io(e)),
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let meta = file.metadata().map_err(BoundedRead::Io)?;
        if meta.permissions().mode() & 0o777 != 0o600 {
            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .map_err(BoundedRead::Io)?;
        }
    }
    let mut bytes = Vec::new();
    file.take(max + 1)
        .read_to_end(&mut bytes)
        .map_err(BoundedRead::Io)?;
    if bytes.len() as u64 > max {
        return Err(BoundedRead::TooLarge);
    }
    Ok(Some(bytes))
}

/// Remove stale temp files `{prefix}*.tmp` in `dir` (a crash between create and rename
/// leaves one).
///
/// The prefix alone is not enough: another store's MAIN file can begin with it (a user
/// whose id starts with `tmp-`). The write always ends a temp file in `.tmp`, and main and
/// `.corrupt` names never do. Only regular files are removed (not a directory, not a
/// symlink), so a stray entry cannot make a caller fail or redirect the delete.
pub(crate) fn sweep_temp(dir: &Path, prefix: &str) -> std::io::Result<()> {
    let rd = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in rd.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !(name.starts_with(prefix) && name.ends_with(".tmp")) {
            continue;
        }
        if !entry.file_type().is_ok_and(|t| t.is_file()) {
            continue;
        }
        match std::fs::remove_file(entry.path()) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn a_bounded_read_accepts_exactly_the_bound_and_refuses_one_more() {
        let dir = tempdir().unwrap();
        let p = dir.path().join("f");
        std::fs::write(&p, vec![b'a'; 10]).unwrap();
        assert_eq!(read_bounded(&p, 10).unwrap().unwrap().len(), 10);
        std::fs::write(&p, vec![b'a'; 11]).unwrap();
        assert!(matches!(read_bounded(&p, 10), Err(BoundedRead::TooLarge)));
        assert!(read_bounded(&dir.path().join("absent"), 10)
            .unwrap()
            .is_none());
    }

    #[test]
    fn path_parts_are_an_allow_list() {
        assert!(path_part_ok("AZaz09_-"));
        assert!(path_part_ok(&"a".repeat(MAX_PATH_PART_LEN)));
        for bad in [
            "",
            "a.b",
            "a b",
            "é",
            "a/b",
            &"a".repeat(MAX_PATH_PART_LEN + 1),
        ] {
            assert!(!path_part_ok(bad), "{bad:?}");
        }
    }

    #[test]
    fn a_safe_id_is_kept_and_an_unsafe_one_becomes_a_safe_distinct_name() {
        assert_eq!(safe_key("uid-1_A"), "uid-1_A");
        let a = safe_key("bob.smith");
        let b = safe_key("bob/smith");
        assert!(path_part_ok(&a) && path_part_ok(&b));
        assert_ne!(a, b);
        assert_eq!(a, safe_key("bob.smith"), "stable");
        assert_eq!(a.len(), 33);
        assert!(path_part_ok(&safe_key("")) && path_part_ok(&safe_key(&"é".repeat(200))));
        // A name made of an unsafe id never collides with a safe id of the same text.
        assert_ne!(
            safe_key("x00000000000000000000000000000000"),
            safe_key("x0.0")
        );
    }
}
