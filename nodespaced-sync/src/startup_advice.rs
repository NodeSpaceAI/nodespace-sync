//! What the daemon tells a person who started it by hand.
//!
//! The installed daemon takes its Sync configuration only from the LaunchAgent's
//! environment, so one started from a terminal (as the CLI's connection error
//! advises) serves local notes without Sync. And when it refuses a database another
//! version created it exits 0 with the reason only in the log. In both cases the
//! daemon keeps its behavior; this module only says, plainly and where the person
//! is looking (stderr when it is a terminal, and the log), what happened and the
//! exact next step.

use std::io::{IsTerminal, Write};
use std::path::Path;

use anyhow::Result;
use nodespace_core::db::schema::SchemaMismatch;
use nodespace_daemon::incompatible_database;
use tracing::error;

/// Restarts the installed background service with its Sync configuration.
pub(crate) const RESTART_SERVICE: &str = "launchctl kickstart -k gui/$(id -u)/app.nodespace.daemon";

/// The short hint in the app's Sync status: no command, because the status is shown whatever
/// started the service.
pub(crate) const STATUS_HINT: &str = "Quit and open NodeSpace to start its Sync service.";

/// The advice that follows "Sync is unavailable": where the configuration comes from and how to
/// start the installed service. Printed on a terminal, where a person who started the daemon by hand is looking.
pub(crate) fn unconfigured_advice() -> String {
    format!(
        "The Sync settings come only from the installed NodeSpace service, so a daemon started by hand \
         (for example with `nodespaced`) has none. Start the installed service with `{RESTART_SERVICE}` \
         in a terminal, or quit and open NodeSpace."
    )
}

/// Tells the person, on stderr when it is a terminal, that Sync is unavailable and how to start
/// the installed service. Nothing else changes: databases keep working as local.
pub(crate) fn report_sync_unavailable(reason: &str) {
    write_if_terminal(
        &mut std::io::stderr(),
        std::io::stderr().is_terminal(),
        &sync_unavailable_message(reason),
    );
}

fn sync_unavailable_message(reason: &str) -> String {
    format!(
        "nodespaced: Sync is unavailable: {reason}.\n{}\n",
        unconfigured_advice()
    )
}

/// `'...'` for a POSIX shell, with embedded single quotes closed, escaped and reopened.
fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

/// The one command that moves a refused database and its SQLite sidecars aside under one name (sidecars first, as the app does; -n never overwrites),
/// as the app's own reset does (`<name>.incompatible-<stamp>`, `-wal` and `-shm` alongside).
pub(crate) fn move_aside_command(database: &str, stamp: &str) -> String {
    let db = shell_quote(database);
    let backup = shell_quote(&format!("{database}.incompatible-{stamp}"));
    format!("for s in -wal -shm ''; do [ -e {db}\"$s\" ] && mv -n {db}\"$s\" {backup}\"$s\"; done")
}

/// What a person who started the daemon by hand reads when it refuses a database another
/// version of NodeSpace created. `database` is `None` when the marker could not be read.
pub(crate) fn incompatible_database_advice(
    reason: &str,
    database: Option<&str>,
    stamp: &str,
) -> String {
    let step = match database {
        Some(db) => format!(
            "To start fresh, keep the old file and move it aside:\n  {}",
            move_aside_command(db, stamp)
        ),
        None => "To start fresh, move the database file named in ~/.nodespace/incompatible-database.json aside \
                 (rename it and its -wal and -shm files)."
            .to_string(),
    };
    format!(
        "nodespaced: cannot open its database, so it is stopping: {reason}\n\
         NodeSpace does not migrate databases.\n{step}\n\
         Then start the installed service: {RESTART_SERVICE}  (or open NodeSpace).\n"
    )
}

/// The database path the daemon recorded when it refused, from the marker.
fn marker_database_path() -> Option<String> {
    let marker = incompatible_database::marker_path().ok()?;
    database_path_in(&marker)
}

fn database_path_in(marker: &Path) -> Option<String> {
    let record: serde_json::Value = serde_json::from_slice(&std::fs::read(marker).ok()?).ok()?;
    record.get("databasePath")?.as_str().map(str::to_owned)
}

/// Core's clean stop for a refused database, preceded by saying why and how to move the database
/// aside: in the log, and on stderr when it is a terminal. The exit status is core's (0).
pub(crate) fn stop_cleanly_on_incompatible_database(result: Result<()>) -> Result<()> {
    if let Err(e) = &result {
        if let Some(mismatch) = SchemaMismatch::find_in(e) {
            let stamp = chrono::Local::now().format("%Y%m%d-%H%M%S").to_string();
            let advice = incompatible_database_advice(
                &mismatch.to_string(),
                marker_database_path().as_deref(),
                &stamp,
            );
            error!(advice = %advice.trim_end(), "the daemon refused an incompatible database");
            write_if_terminal(
                &mut std::io::stderr(),
                std::io::stderr().is_terminal(),
                &advice,
            );
        }
    }
    incompatible_database::stop_cleanly_on_incompatible_database(result)
}

/// Writes `text` to `out` only when `out` is a terminal (a service's log file already has the
/// same words from the logger).
fn write_if_terminal(out: &mut impl Write, is_terminal: bool, text: &str) {
    if is_terminal {
        let _ = out.write_all(text.as_bytes());
        let _ = out.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_unconfigured_advice_names_the_service_restart_and_opening_the_app() {
        let a = unconfigured_advice();
        assert!(
            a.contains("launchctl kickstart -k gui/$(id -u)/app.nodespace.daemon"),
            "{a}"
        );
        assert!(a.contains("open NodeSpace"), "{a}");
        assert!(a.contains("started by hand"), "{a}");
    }

    #[test]
    fn the_terminal_message_gives_the_reason_then_the_advice() {
        let m = sync_unavailable_message("NODESPACED_SYNC_SUPABASE_URL is not set");
        assert!(
            m.starts_with(
                "nodespaced: Sync is unavailable: NODESPACED_SYNC_SUPABASE_URL is not set."
            ),
            "{m}"
        );
        assert!(
            m.contains("launchctl kickstart -k gui/$(id -u)/app.nodespace.daemon"),
            "{m}"
        );
        assert!(m.ends_with('\n'));
    }

    #[test]
    fn the_advice_is_written_only_to_a_terminal() {
        let mut out = Vec::new();
        write_if_terminal(&mut out, false, "text");
        assert!(out.is_empty());
        write_if_terminal(&mut out, true, "text");
        assert_eq!(out, b"text");
    }

    #[test]
    fn the_move_aside_command_covers_the_database_and_its_sidecars_under_one_name() {
        let c = move_aside_command(
            "/Users/me/.nodespace/database/nodespace.db",
            "20261012-101500",
        );
        assert_eq!(
            c,
            "for s in -wal -shm ''; do [ -e '/Users/me/.nodespace/database/nodespace.db'\"$s\" ] && \
             mv -n '/Users/me/.nodespace/database/nodespace.db'\"$s\" \
             '/Users/me/.nodespace/database/nodespace.db.incompatible-20261012-101500'\"$s\"; done"
        );
    }

    #[test]
    fn a_path_with_a_quote_or_a_space_stays_one_shell_word() {
        let c = move_aside_command("/Users/o'neil/My Notes/n.db", "s");
        assert!(c.contains(r#"'/Users/o'\''neil/My Notes/n.db'"#), "{c}");
    }

    #[test]
    fn the_refusal_advice_gives_the_reason_the_exact_step_and_how_to_restart() {
        let a = incompatible_database_advice(
            "created by a different version",
            Some("/h/.nodespace/database/nodespace.db"),
            "S",
        );
        assert!(a.contains("created by a different version"), "{a}");
        assert!(a.contains("nodespace.db.incompatible-S"), "{a}");
        assert!(
            a.contains("launchctl kickstart -k gui/$(id -u)/app.nodespace.daemon"),
            "{a}"
        );
        assert!(a.contains("open NodeSpace"), "{a}");
    }

    #[test]
    fn without_a_readable_marker_the_advice_points_at_it_instead_of_a_path() {
        let a = incompatible_database_advice("r", None, "S");
        assert!(a.contains("incompatible-database.json"), "{a}");
        assert!(!a.contains("for s in"), "{a}");
    }

    #[test]
    fn the_database_path_comes_from_the_marker_and_a_bad_marker_gives_none() {
        let dir = std::env::temp_dir().join(format!("startup-advice-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let good = dir.join("good.json");
        std::fs::write(
            &good,
            r#"{"databasePath":"/x/n.db","detail":"d","detectedAt":"t"}"#,
        )
        .unwrap();
        assert_eq!(database_path_in(&good).as_deref(), Some("/x/n.db"));
        let bad = dir.join("bad.json");
        std::fs::write(&bad, "not json").unwrap();
        assert_eq!(database_path_in(&bad), None);
        assert_eq!(database_path_in(&dir.join("absent.json")), None);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_failure_that_is_not_a_refusal_passes_through_unchanged() {
        let r = stop_cleanly_on_incompatible_database(Err(anyhow::anyhow!("socket in use")));
        assert!(r.is_err());
        assert!(stop_cleanly_on_incompatible_database(Ok(())).is_ok());
    }

    #[test]
    fn a_refused_database_still_stops_cleanly() {
        let mismatch = SchemaMismatch {
            level: None,
            missing_tables: vec!["x".into()],
            unexpected_tables: vec![],
            tables: vec![],
            core_types: vec![],
        };
        let r = stop_cleanly_on_incompatible_database(Err(
            anyhow::Error::new(mismatch).context("open default")
        ));
        assert!(r.is_ok());
    }
}
