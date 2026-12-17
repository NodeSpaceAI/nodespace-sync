//! `nodespace-update-helper`: installs a checked update after the app has quit, and writes the
//! outcome for the app's next start. The app starts it with every path named on the command line
//! (see `nodespace_sync_update::helper_args`) and its output sent to the update log.

use std::process::ExitCode;

use nodespace_sync_update::apply::{apply, Outcome};
use nodespace_sync_update::helper_args::HelperArgs;
use nodespace_sync_update::system::MacSystem;
use nodespace_sync_update::tools::Tools;
use nodespace_sync_update::verify::check_stage_location;

fn main() -> ExitCode {
    let args = match HelperArgs::parse(std::env::args_os().skip(1)) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("nodespace-update-helper: {e}");
            return ExitCode::from(2);
        }
    };
    // The package and the app to install are taken only from the person's own updates folder.
    let Some(home) = std::env::var_os("HOME").map(std::path::PathBuf::from) else {
        eprintln!("nodespace-update-helper: HOME is not set");
        return ExitCode::from(2);
    };
    if let Err(e) = check_stage_location(&args.stage, &home) {
        eprintln!("nodespace-update-helper: {e}");
        return ExitCode::from(2);
    }
    // SAFETY: getuid has no preconditions.
    let uid = unsafe { libc::getuid() };
    let system = MacSystem {
        tools: Tools::system(),
        domain: format!("gui/{uid}"),
        label: args.label.clone(),
        plist: args.plist.clone(),
        socket: args.socket.clone(),
        team: args.team.clone(),
        install_step: std::path::Path::new("/").join(nodespace_sync_update::system::INSTALL_STEP),
        trusted_uid: 0,
    };
    eprintln!(
        "nodespace-update-helper: installing {} by {:?}, then {:?}",
        args.version, args.route, args.after
    );
    let outcome = apply(&args.plan(), &system);
    eprintln!("nodespace-update-helper: {outcome:?}");
    if let Err(e) = write_result(&args.result, &outcome) {
        eprintln!("nodespace-update-helper: could not write the result: {e}");
    }
    if matches!(outcome, Outcome::Installed { .. }) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Write the outcome as JSON, through a temporary file renamed into place.
fn write_result(path: &std::path::Path, outcome: &Outcome) -> std::io::Result<()> {
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_vec(outcome)?)?;
    std::fs::rename(tmp, path)
}
