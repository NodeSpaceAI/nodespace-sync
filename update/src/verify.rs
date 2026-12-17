//! What a downloaded package must be before anything is installed from it.
//!
//! In order: `pkgutil --check-signature` reports the package signed for distribution by a
//! Developer ID Installer certificate of the team compiled into the app, and notarized by Apple's
//! notary service; the package unpacks with `pkgutil --expand-full`, which writes the payload and
//! runs none of its scripts; the unpacked app satisfies the code requirement "Apple anchor, the
//! Sync app's identifier, a leaf certificate of the team" (`codesign --verify --deep --strict
//! -R`), and Gatekeeper accepts it as notarized Developer ID code of the team (`spctl --assess
//! --type exec`); and its Info.plist declares the Sync product, the version the Worker offered,
//! newer than the running one, built on a core no older than the running one. The SHA-256 was
//! checked by the download.
//!
//! Then the route: the bundle swap may install the package only when everything it carries
//! outside `Applications/NodeSpace.app` (the LaunchAgent, the daemon's launcher, the links in
//! /usr/local/bin, the uninstaller, the root step of the installer route, the install stamp) is
//! already on this Mac exactly as the package has it, and the package's install stamp (its
//! scripts, and every entry outside the app with its mode, owner and content) is the one this
//! Mac's release installed ([`stamp_differs`]); otherwise only the installer can install it.

use std::path::{Path, PathBuf};

use crate::offer::Offer;
use crate::tools::{run, Tools};
use crate::version::Version;
use crate::{BUNDLE_ID, PRODUCT};

/// The app bundle's path inside a payload (and inside the system root).
pub const APP_IN_PAYLOAD: &str = "Applications/NodeSpace.app";

/// What the running app knows that a package is checked against.
#[derive(Debug, Clone)]
pub struct Policy {
    /// The Apple Developer team that signs releases, compiled into the app.
    pub team_id: String,
    pub running_version: Version,
    pub running_core: Version,
}

/// Why a package is not installed.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    #[error("this build has no Developer ID team to check updates against")]
    NoTeam,
    #[error("the package is not signed by the team's Developer ID Installer certificate: {0}")]
    PackageSignature(String),
    #[error("Gatekeeper does not accept the package as notarized: {0}")]
    NotNotarized(String),
    #[error("the package could not be unpacked: {0}")]
    Unpack(String),
    #[error("the app in the package is not signed by the team as {BUNDLE_ID}: {0}")]
    AppSignature(String),
    #[error("the app's Info.plist could not be read: {0}")]
    InfoPlist(String),
    #[error("the package is not the Sync app: {0}")]
    NotSync(String),
    #[error("the package is version {found}, the Worker offered {offered}")]
    OtherVersion { found: String, offered: String },
    #[error("the package's version {found} is not newer than the running {running}")]
    NotNewer { found: String, running: String },
    #[error("the package is built on core {found}, older than the running core {running}")]
    OlderCore { found: String, running: String },
    #[error("the package is version {found}, not newer than the installed app's {installed}")]
    NotNewerThanInstalled { found: String, installed: String },
    #[error("the staged update is not safely inside the updates folder: {0}")]
    StagedPath(String),
}

/// A team identifier: ten upper-case letters or digits.
pub fn team_id_valid(team: &str) -> bool {
    team.len() == 10
        && team
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

/// The line `pkgutil --check-signature` prints for a package Apple's notary service accepted.
pub const NOTARIZED_LINE: &str = "Notarization: trusted by the Apple notary service";

/// `pkgutil --check-signature`: signed for distribution, notarized, and the leaf certificate a
/// Developer ID Installer certificate of `team`. (Gatekeeper's `spctl --assess --type install`
/// is not used: on current macOS it rejects a notarized package it would install.)
pub fn check_package_signature(tools: &Tools, pkg: &Path, team: &str) -> Result<(), Refused> {
    let ran = run(
        &tools.pkgutil,
        [std::ffi::OsStr::new("--check-signature"), pkg.as_os_str()],
    );
    let text = ran.text();
    if !ran.ok {
        return Err(Refused::PackageSignature("pkgutil refused it".into()));
    }
    let has_line = |want: &str| text.lines().any(|l| l.trim() == want);
    if !has_line("Status: signed by a developer certificate issued by Apple for distribution") {
        return Err(Refused::PackageSignature(
            "not signed for distribution".into(),
        ));
    }
    if !has_line(NOTARIZED_LINE) {
        return Err(Refused::NotNotarized(
            "pkgutil does not report the package as notarized".into(),
        ));
    }
    let leaf = text
        .lines()
        .skip_while(|l| !l.trim_start().starts_with("Certificate Chain:"))
        .find_map(|l| l.trim().strip_prefix("1. "))
        .unwrap_or("");
    if !leaf.starts_with("Developer ID Installer: ") || !leaf.ends_with(&format!("({team})")) {
        return Err(Refused::PackageSignature(format!(
            "signed by '{leaf}', not the team's Developer ID Installer"
        )));
    }
    Ok(())
}

/// `spctl --assess --type exec -vv` on the unpacked app: accepted, as notarized Developer ID code
/// of `team`.
pub fn check_app_notarized(tools: &Tools, app: &Path, team: &str) -> Result<(), Refused> {
    let ran = run(
        &tools.spctl,
        [
            std::ffi::OsStr::new("--assess"),
            std::ffi::OsStr::new("--type"),
            std::ffi::OsStr::new("exec"),
            std::ffi::OsStr::new("-vv"),
            app.as_os_str(),
        ],
    );
    let text = ran.text();
    // The verdict is the first line spctl prints: `<path>: accepted`.
    let accepted = text
        .lines()
        .find(|l| !l.trim().is_empty())
        .is_some_and(|l| l.trim_end().ends_with(": accepted"));
    if !ran.ok || !accepted {
        return Err(Refused::NotNotarized("Gatekeeper rejected the app".into()));
    }
    let field = |name: &str| {
        text.lines()
            .find_map(|l| l.trim().strip_prefix(name))
            .unwrap_or("")
            .to_string()
    };
    let source = field("source=");
    if source != "Notarized Developer ID" {
        return Err(Refused::NotNotarized(format!("source '{source}'")));
    }
    let origin = field("origin=");
    if !origin.starts_with("Developer ID Application: ") || !origin.ends_with(&format!("({team})"))
    {
        return Err(Refused::NotNotarized(format!("origin '{origin}'")));
    }
    Ok(())
}

/// Unpack `pkg` into `dest` (replaced if there) with `pkgutil --expand-full`, which runs no
/// script, and return the one component's payload root.
pub fn expand(tools: &Tools, pkg: &Path, dest: &Path) -> Result<PathBuf, Refused> {
    if dest.exists() || dest.is_symlink() {
        std::fs::remove_dir_all(dest).map_err(|e| Refused::Unpack(e.to_string()))?;
    }
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent).map_err(|e| Refused::Unpack(e.to_string()))?;
    }
    let ran = run(
        &tools.pkgutil,
        [
            std::ffi::OsStr::new("--expand-full"),
            pkg.as_os_str(),
            dest.as_os_str(),
        ],
    );
    if !ran.ok {
        return Err(Refused::Unpack(ran.stderr.trim().to_string()));
    }
    let entries = std::fs::read_dir(dest).map_err(|e| Refused::Unpack(e.to_string()))?;
    let payloads: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|e| e.path().join("Payload"))
        .filter(|p| p.is_dir() && !p.is_symlink())
        .collect();
    match payloads.as_slice() {
        [one] => Ok(one.clone()),
        _ => Err(Refused::Unpack(format!(
            "expected one component payload, found {}",
            payloads.len()
        ))),
    }
}

/// The code requirement a release satisfies: Apple-anchored, the Sync app's identifier, and a
/// leaf certificate of `team`.
pub fn requirement(team: &str) -> String {
    format!(
        "anchor apple generic and identifier \"{BUNDLE_ID}\" and certificate leaf[subject.OU] = \"{team}\""
    )
}

/// `codesign --verify --deep --strict -R=<requirement>`: the bundle verifies and is signed by
/// `team` as [`BUNDLE_ID`]. `team` must be valid ([`team_id_valid`]), so it cannot change the
/// requirement's meaning.
pub fn check_app_signature(tools: &Tools, app: &Path, team: &str) -> Result<(), Refused> {
    if !team_id_valid(team) {
        return Err(Refused::NoTeam);
    }
    let verify = run(
        &tools.codesign,
        [
            std::ffi::OsString::from("--verify"),
            "--deep".into(),
            "--strict".into(),
            format!("-R={}", requirement(team)).into(),
            app.as_os_str().to_owned(),
        ],
    );
    if !verify.ok {
        let why = verify
            .stderr
            .trim()
            .lines()
            .last()
            .unwrap_or("")
            .to_string();
        return Err(Refused::AppSignature(why));
    }
    Ok(())
}

/// The Info.plist keys an update is judged by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BundleFacts {
    pub identifier: String,
    pub version: String,
    pub product: String,
    pub core_version: String,
}

/// Read `app`'s Info.plist through `plutil` (binary or XML alike).
pub fn bundle_facts(tools: &Tools, app: &Path) -> Result<BundleFacts, Refused> {
    let plist = app.join("Contents/Info.plist");
    let ran = run(
        &tools.plutil,
        [
            std::ffi::OsStr::new("-convert"),
            std::ffi::OsStr::new("json"),
            std::ffi::OsStr::new("-o"),
            std::ffi::OsStr::new("-"),
            plist.as_os_str(),
        ],
    );
    if !ran.ok {
        return Err(Refused::InfoPlist(ran.stderr.trim().to_string()));
    }
    let json: serde_json::Value =
        serde_json::from_str(&ran.stdout).map_err(|e| Refused::InfoPlist(e.to_string()))?;
    let key = |k: &str| {
        json.get(k)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string()
    };
    Ok(BundleFacts {
        identifier: key("CFBundleIdentifier"),
        version: key("CFBundleShortVersionString"),
        product: key("NodeSpaceProduct"),
        core_version: key("NodeSpaceCoreVersion"),
    })
}

/// The offered release is newer than the app installed on this Mac, whatever version the running
/// process is: a daemon or app left running from before a swap reports an older version than
/// the bundle on disk, and judging by it alone would offer the installed release again (a loop)
/// or an older one (a downgrade). `installed` is the version the installed bundle's Info.plist
/// declares; a bundle that cannot be read or has no release version is not a reason to refuse
/// (installing over it repairs it).
pub fn check_newer_than_installed(
    offered: &Version,
    installed: Option<&str>,
) -> Result<(), Refused> {
    match installed.and_then(Version::parse) {
        Some(on_disk) if offered <= &on_disk => Err(Refused::NotNewerThanInstalled {
            found: offered.to_string(),
            installed: on_disk.to_string(),
        }),
        _ => Ok(()),
    }
}

/// The staged update is this person's own and nothing in it leads elsewhere: the update's folder
/// is a real folder (not a link) owned by the user running this, the package is a regular file
/// with one name, owned by that user, opened without following a link and judged from the open
/// file, and the package and the unpacked app both resolve to places inside the update's
/// folder (a link in the middle of the path would not).
pub fn check_staged_paths(stage: &Path, pkg: &Path, new_app: &Path) -> Result<(), Refused> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let bad = |why: &str| Refused::StagedPath(why.to_string());
    // SAFETY: geteuid has no preconditions.
    let me = unsafe { libc::geteuid() };
    let folder = std::fs::symlink_metadata(stage).map_err(|_| bad("the folder is missing"))?;
    // `symlink_metadata` describes a link as a link, so a link is not a folder here.
    if !folder.is_dir() || folder.uid() != me {
        return Err(bad(
            "the update's folder is not the person's own real folder",
        ));
    }
    let real_stage = stage
        .canonicalize()
        .map_err(|_| bad("the folder cannot be resolved"))?;
    let inside = |path: &Path| {
        path.canonicalize()
            .is_ok_and(|real| real != real_stage && real.starts_with(&real_stage))
    };
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(pkg)
        .map_err(|_| bad("the package cannot be opened as a plain file"))?;
    let opened = file
        .metadata()
        .map_err(|_| bad("the package cannot be read"))?;
    if !opened.is_file() || opened.uid() != me || opened.nlink() != 1 {
        return Err(bad("the package is not the person's own plain file"));
    }
    if !inside(pkg) {
        return Err(bad("the package is outside the update's folder"));
    }
    let app = std::fs::symlink_metadata(new_app).map_err(|_| bad("the unpacked app is missing"))?;
    if !app.is_dir() || !inside(new_app) {
        return Err(bad(
            "the unpacked app is not a real folder inside the update's folder",
        ));
    }
    Ok(())
}

/// The update's folder is a direct child of the person's updates folder (`home`'s
/// `.nodespace/updates`), judged by where each really is, so a link anywhere in either path
/// cannot move it.
pub fn check_stage_location(stage: &Path, home: &Path) -> Result<(), Refused> {
    let bad = |why: &str| Refused::StagedPath(why.to_string());
    let updates = home
        .join(".nodespace/updates")
        .canonicalize()
        .map_err(|_| bad("the person's updates folder cannot be resolved"))?;
    let parent = stage
        .canonicalize()
        .ok()
        .and_then(|real| real.parent().map(Path::to_path_buf));
    if parent.as_deref() == Some(updates.as_path()) {
        Ok(())
    } else {
        Err(bad(
            "the update's folder is not in the person's updates folder",
        ))
    }
}

/// The version the installed `app`'s Info.plist declares, when it can be read.
pub fn installed_version(tools: &Tools, app: &Path) -> Option<String> {
    bundle_facts(tools, app).ok().map(|f| f.version)
}

/// The unpacked app is the Sync app at the offered version, newer than the running one, on a
/// core no older than the running one.
pub fn check_versions(
    offered: &Version,
    policy: &Policy,
    facts: &BundleFacts,
) -> Result<(), Refused> {
    if facts.identifier != BUNDLE_ID || facts.product != PRODUCT {
        return Err(Refused::NotSync(format!(
            "{} declares product '{}'",
            facts.identifier, facts.product
        )));
    }
    let found = Version::parse(&facts.version).ok_or_else(|| Refused::OtherVersion {
        found: facts.version.clone(),
        offered: offered.to_string(),
    })?;
    if &found != offered {
        return Err(Refused::OtherVersion {
            found: found.to_string(),
            offered: offered.to_string(),
        });
    }
    if found <= policy.running_version {
        return Err(Refused::NotNewer {
            found: found.to_string(),
            running: policy.running_version.to_string(),
        });
    }
    let core = Version::parse(&facts.core_version).ok_or_else(|| Refused::OlderCore {
        found: facts.core_version.clone(),
        running: policy.running_core.to_string(),
    })?;
    if core < policy.running_core {
        return Err(Refused::OlderCore {
            found: core.to_string(),
            running: policy.running_core.to_string(),
        });
    }
    Ok(())
}

/// The paths outside the app bundle where the payload differs from what `system_root` holds (a
/// symlink with another target, a file with other bytes, anything missing, another app). Empty
/// means a bundle swap installs everything the package would.
pub fn outside_bundle_matches(payload: &Path, system_root: &Path) -> Vec<String> {
    let mut differ = Vec::new();
    walk(payload, payload, system_root, &mut differ);
    differ
}

fn walk(dir: &Path, payload: &Path, system_root: &Path, differ: &mut Vec<String>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        differ.push(dir.display().to_string());
        return;
    };
    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        let Ok(rel) = path.strip_prefix(payload) else {
            continue;
        };
        // pkgbuild's record of a build machine's extended attributes, not a file it installs.
        if rel == Path::new(APP_IN_PAYLOAD) || entry.file_name().to_string_lossy().starts_with("._")
        {
            continue;
        }
        let installed = system_root.join(rel);
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            differ.push(rel.display().to_string());
            continue;
        };
        let same = if meta.file_type().is_symlink() {
            std::fs::read_link(&path).ok().is_some()
                && std::fs::read_link(&path).ok() == std::fs::read_link(&installed).ok()
        } else if meta.is_dir() {
            if rel == Path::new("Applications") {
                walk(&path, payload, system_root, differ);
                continue;
            }
            let is_dir = std::fs::symlink_metadata(&installed).is_ok_and(|m| m.is_dir());
            if is_dir {
                walk(&path, payload, system_root, differ);
                continue;
            }
            false
        } else {
            let installed_is_file =
                std::fs::symlink_metadata(&installed).is_ok_and(|m| m.is_file());
            installed_is_file && std::fs::read(&path).ok() == std::fs::read(&installed).ok()
        };
        if !same {
            differ.push(rel.display().to_string());
        }
    }
}

/// Where the package records everything it installs outside the bundle (its install scripts,
/// and each payload entry outside the app with its mode, owner and content): the build writes
/// it into the payload, so the installed one is the stamp of the release this Mac ran.
pub const INSTALL_STAMP: &str = "Library/Application Support/NodeSpace/install-stamp";

/// Why a swap cannot install the package as far as the install stamp tells, or None: the
/// package's stamp is the one installed here, and it describes the package (its install scripts
/// and every payload entry outside the app, by content). A swap runs no install script and
/// writes nothing outside the bundle, so any difference, a Mac with no stamp (installed before
/// there was one), or a stamp that does not describe its package takes the installer.
pub fn stamp_differs(payload: &Path, scripts: &Path, system_root: &Path) -> Option<String> {
    let Ok(stamp) = std::fs::read_to_string(payload.join(INSTALL_STAMP)) else {
        return Some("the package has no install stamp".into());
    };
    if let Err(why) = stamp_describes(&stamp, payload, scripts) {
        return Some(format!(
            "the package's install stamp does not describe it: {why}"
        ));
    }
    match std::fs::read_to_string(system_root.join(INSTALL_STAMP)) {
        Ok(installed) if installed == stamp => None,
        Ok(_) => Some("install stamp".into()),
        Err(_) => Some("install stamp (none on this Mac)".into()),
    }
}

/// Whether `stamp` lists exactly the package's install scripts (by SHA-256) and exactly the
/// payload's entries outside the app (each with its content); modes and owners are not in an
/// unpacked payload and are taken as stamped.
fn stamp_describes(stamp: &str, payload: &Path, scripts: &Path) -> Result<(), String> {
    use std::collections::BTreeSet;
    let mut stamped_scripts = BTreeSet::new();
    let mut stamped_entries = BTreeSet::new();
    for line in stamp.lines() {
        let fields: Vec<&str> = line.split('\t').collect();
        match fields.as_slice() {
            ["script", name, sha] => {
                stamped_scripts.insert(format!("{name}\t{sha}"));
            }
            ["entry", path, _mode, _uid, _gid, content] => {
                let at = payload.join(path);
                let meta = std::fs::symlink_metadata(&at)
                    .map_err(|_| format!("{path} is not in the payload"))?;
                let same = if *content == "dir" {
                    meta.is_dir()
                } else if let Some(target) = content.strip_prefix("link:") {
                    meta.file_type().is_symlink()
                        && std::fs::read_link(&at).ok().as_deref() == Some(Path::new(target))
                } else if let Some(sha) = content.strip_prefix("sha256:") {
                    meta.is_file() && crate::download::sha256_of(&at).ok().as_deref() == Some(sha)
                } else {
                    false
                };
                if !same {
                    return Err(format!("{path} is not as stamped"));
                }
                stamped_entries.insert(path.to_string());
            }
            _ => return Err("a line is not a stamp line".into()),
        }
    }
    let mut found_scripts = BTreeSet::new();
    for entry in std::fs::read_dir(scripts)
        .map_err(|_| "no install scripts".to_string())?
        .filter_map(Result::ok)
    {
        if entry.file_type().is_ok_and(|t| t.is_file()) {
            let sha = crate::download::sha256_of(&entry.path()).map_err(|e| e.to_string())?;
            found_scripts.insert(format!("{}\t{sha}", entry.file_name().to_string_lossy()));
        }
    }
    if found_scripts != stamped_scripts {
        return Err("the install scripts are not as stamped".into());
    }
    let mut found_entries = BTreeSet::new();
    outside_entries(payload, payload, &mut found_entries);
    if found_entries != stamped_entries {
        return Err("the payload's entries outside the app are not the stamped ones".into());
    }
    Ok(())
}

/// Every payload path outside the app, relative (the stamp itself and pkgbuild's
/// extended-attribute records left out).
fn outside_entries(dir: &Path, payload: &Path, out: &mut std::collections::BTreeSet<String>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        let Ok(rel) = path.strip_prefix(payload) else {
            continue;
        };
        if rel == Path::new(APP_IN_PAYLOAD)
            || rel == Path::new(INSTALL_STAMP)
            || entry.file_name().to_string_lossy().starts_with("._")
        {
            continue;
        }
        out.insert(rel.to_string_lossy().into_owned());
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            outside_entries(&path, payload, out);
        }
    }
}

/// How a checked package is installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Route {
    /// Swap the bundle: nothing outside it changes.
    Swap,
    /// Run the installer: the release changes something outside the bundle, or its install
    /// scripts differ from the ones this Mac's release ran.
    Installer,
}

/// A package that passed every check.
#[derive(Debug, Clone)]
pub struct Checked {
    pub pkg: PathBuf,
    /// The unpacked app, ready to be swapped in.
    pub app: PathBuf,
    pub version: Version,
    pub route: Route,
    /// Why the installer is needed, when it is (the paths outside the bundle that differ, and
    /// "install stamp ..." when the install stamps differ or do not describe the package).
    pub outside: Vec<String>,
}

/// Every check, in order, on the downloaded `pkg`; unpacks into `work/expanded`. `system_root`
/// is `/` (a test passes a fake root).
pub fn check_update(
    tools: &Tools,
    pkg: &Path,
    offer: &Offer,
    policy: &Policy,
    work: &Path,
    system_root: &Path,
) -> Result<Checked, Refused> {
    if !team_id_valid(&policy.team_id) {
        return Err(Refused::NoTeam);
    }
    check_package_signature(tools, pkg, &policy.team_id)?;
    let payload = expand(tools, pkg, &work.join("expanded"))?;
    let app = payload.join(APP_IN_PAYLOAD);
    if !app.is_dir() || app.is_symlink() {
        return Err(Refused::Unpack(format!(
            "no {APP_IN_PAYLOAD} in the payload"
        )));
    }
    check_app_signature(tools, &app, &policy.team_id)?;
    check_app_notarized(tools, &app, &policy.team_id)?;
    let facts = bundle_facts(tools, &app)?;
    check_versions(&offer.version, policy, &facts)?;
    let mut outside = outside_bundle_matches(&payload, system_root);
    if let Some(why) = stamp_differs(&payload, &payload.with_file_name("Scripts"), system_root) {
        outside.push(why);
    }
    let route = if outside.is_empty() {
        Route::Swap
    } else {
        Route::Installer
    };
    Ok(Checked {
        pkg: pkg.to_path_buf(),
        app,
        version: offer.version.clone(),
        route,
        outside,
    })
}

/// Check again, just before it is installed, the app a staged update unpacked: its signature (the
/// team, the identifier) and that it is the staged version.
pub fn recheck_app(
    tools: &Tools,
    app: &Path,
    team: &str,
    version: &Version,
) -> Result<(), Refused> {
    check_app_signature(tools, app, team)?;
    let facts = bundle_facts(tools, app)?;
    match Version::parse(&facts.version) {
        Some(found) if &found == version && facts.identifier == BUNDLE_ID => Ok(()),
        _ => Err(Refused::OtherVersion {
            found: facts.version,
            offered: version.to_string(),
        }),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    pub const TEAM: &str = "ABCDE12345";

    pub fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let p = dir.join(name);
        std::fs::write(&p, format!("#!/bin/bash\n{body}\n")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    }

    pub fn info_plist(app: &Path, version: &str, core: &str, product: &str, id: &str) {
        std::fs::create_dir_all(app.join("Contents/MacOS")).unwrap();
        std::fs::write(
            app.join("Contents/Info.plist"),
            format!(
                r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict><key>CFBundleIdentifier</key><string>{id}</string><key>CFBundleShortVersionString</key><string>{version}</string><key>NodeSpaceProduct</key><string>{product}</string><key>NodeSpaceCoreVersion</key><string>{core}</string></dict></plist>"#
            ),
        )
        .unwrap();
    }

    const PKG_SIGNED: &str = r#"Package "NodeSpace-Sync.pkg":
   Status: signed by a developer certificate issued by Apple for distribution
   Notarization: trusted by the Apple notary service
   Signed with a trusted timestamp on: 2026-12-15 10:00:00 +0000
   Certificate Chain:
    1. Developer ID Installer: NodeSpace (ABCDE12345)
       Expires: 2031-01-01 00:00:00 +0000
    2. Developer ID Certification Authority
    3. Apple Root CA"#;

    /// A world where every check passes; each field can be overridden by a test.
    pub struct World {
        pub dir: tempfile::TempDir,
        pub pkgutil_check: String,
        /// What `spctl --assess --type exec -vv` says about the unpacked app.
        pub spctl: String,
        /// The package's postinstall differs from the one this Mac's release ran.
        pub scripts_changed: bool,
        pub codesign_team: String,
        pub codesign_id: String,
        pub codesign_verify_ok: bool,
        pub version: String,
        pub core: String,
        pub product: String,
        pub extra_payload: Option<(String, String)>,
    }

    impl World {
        pub fn new() -> Self {
            Self {
                dir: tempfile::tempdir().unwrap(),
                pkgutil_check: PKG_SIGNED.into(),
                spctl: "/x/NodeSpace.app: accepted\nsource=Notarized Developer ID\norigin=Developer ID Application: NodeSpace (ABCDE12345)".into(),
                scripts_changed: false,
                codesign_team: TEAM.into(),
                codesign_id: BUNDLE_ID.into(),
                codesign_verify_ok: true,
                version: "0.1.21".into(),
                core: "0.3.20".into(),
                product: "sync".into(),
                extra_payload: None,
            }
        }

        /// The installed system: the LaunchAgent and the links a current install has.
        pub fn root(&self) -> PathBuf {
            let root = self.dir.path().join("root");
            if !root.exists() {
                std::fs::create_dir_all(root.join("usr/local/bin")).unwrap();
                std::fs::create_dir_all(root.join("Library/LaunchAgents")).unwrap();
                std::fs::write(
                    root.join("Library/LaunchAgents/app.nodespace.daemon.plist"),
                    "plist v1",
                )
                .unwrap();
                // The daemon's launcher (the same file in every release) and the CLI's link.
                std::fs::write(root.join("usr/local/bin/nodespaced"), "launcher v1").unwrap();
                symlink(
                    "../../../Applications/NodeSpace.app/Contents/MacOS/nodespace",
                    root.join("usr/local/bin/nodespace"),
                )
                .unwrap();
                let stamp = root.join(INSTALL_STAMP);
                std::fs::create_dir_all(stamp.parent().unwrap()).unwrap();
                std::fs::write(&stamp, installed_stamp()).unwrap();
            }
            root
        }

        /// The tools: fakes for pkgutil, spctl and codesign; the real plutil reads the fake plist.
        pub fn tools(&self) -> Tools {
            let bin = self.dir.path().join("bin");
            std::fs::create_dir_all(&bin).unwrap();
            // The template payload --expand-full copies: a component with the app, the plist
            // the launcher and the CLI link, like the real package.
            let template = self
                .dir
                .path()
                .join("template/NodeSpace-Sync-component.pkg/Payload");
            if !template.exists() {
                let app = template.join(APP_IN_PAYLOAD);
                info_plist(&app, &self.version, &self.core, &self.product, BUNDLE_ID);
                std::fs::write(app.join("Contents/MacOS/nodespaced"), "new daemon").unwrap();
                std::fs::create_dir_all(template.join("usr/local/bin")).unwrap();
                std::fs::create_dir_all(template.join("Library/LaunchAgents")).unwrap();
                std::fs::write(
                    template.join("Library/LaunchAgents/app.nodespace.daemon.plist"),
                    "plist v1",
                )
                .unwrap();
                // The daemon's launcher (the same file in every release) and the CLI's link.
                std::fs::write(template.join("usr/local/bin/nodespaced"), "launcher v1").unwrap();
                symlink(
                    "../../../Applications/NodeSpace.app/Contents/MacOS/nodespace",
                    template.join("usr/local/bin/nodespace"),
                )
                .unwrap();
                let scripts = template.with_file_name("Scripts");
                std::fs::create_dir_all(&scripts).unwrap();
                std::fs::write(scripts.join("preinstall"), "pre v1").unwrap();
                let post = if self.scripts_changed {
                    "post v2"
                } else {
                    "post v1"
                };
                std::fs::write(scripts.join("postinstall"), post).unwrap();
                if let Some((rel, text)) = &self.extra_payload {
                    let p = template.join(rel);
                    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
                    std::fs::write(p, text).unwrap();
                }
                let stamp = template.join(INSTALL_STAMP);
                std::fs::create_dir_all(stamp.parent().unwrap()).unwrap();
                std::fs::write(&stamp, make_stamp(&template, &scripts)).unwrap();
                std::fs::create_dir_all(self.dir.path().join("template/Resources")).unwrap();
            }
            let template_root = self.dir.path().join("template");
            let ran_scripts = self.dir.path().join("scripts-ran");
            Tools {
                pkgutil: script(
                    &bin,
                    "pkgutil",
                    &format!(
                        "case \"$1\" in\n  --check-signature) cat <<'EOF'\n{}\nEOF\n  ;;\n  --expand-full) cp -R \"{}\" \"$3\";;\n  *) touch \"{}\"; exit 1;;\nesac",
                        self.pkgutil_check,
                        template_root.display(),
                        ran_scripts.display()
                    ),
                ),
                spctl: script(&bin, "spctl", &format!("[ \"$3\" = exec ] || exit 9\ncat >&2 <<'EOF'\n{}\nEOF\ncase \"{}\" in *accepted*) exit 0;; *) exit 3;; esac", self.spctl, self.spctl)),
                // Satisfies exactly the requirement of its identifier and team.
                codesign: script(
                    &bin,
                    "codesign",
                    &format!(
                        "[ \"$1 $2 $3\" = '--verify --deep --strict' ] || exit 9\n[ {} = 0 ] || {{ echo 'invalid signature' >&2; exit 1; }}\n[ \"$4\" = '-R=anchor apple generic and identifier \"{}\" and certificate leaf[subject.OU] = \"{}\"' ] || {{ echo 'test-requirement: code failed to satisfy specified code requirement(s)' >&2; exit 3; }}",
                        if self.codesign_verify_ok { 0 } else { 1 },
                        self.codesign_id,
                        self.codesign_team
                    ),
                ),
                plutil: "/usr/bin/plutil".into(),
                launchctl: "/usr/bin/false".into(),
                open: "/usr/bin/false".into(),
                osascript: "/usr/bin/false".into(),
            }
        }

        pub fn pkg(&self) -> PathBuf {
            let p = self.dir.path().join("NodeSpace-Sync.pkg");
            std::fs::write(&p, "package bytes").unwrap();
            p
        }

        pub fn check(&self) -> Result<Checked, Refused> {
            let offer = Offer {
                version: Version::parse("0.1.21").unwrap(),
                url: "https://example.com/x".into(),
                sha256: "0".repeat(64),
            };
            check_update(
                &self.tools(),
                &self.pkg(),
                &offer,
                &policy(),
                &self.dir.path().join("work"),
                &self.root(),
            )
        }
    }

    /// The install stamp the build writes for `payload` and its `scripts` (modes as the files
    /// have them, root's owner and group), in its format: tab-separated, sorted.
    pub fn make_stamp(payload: &Path, scripts: &Path) -> String {
        use std::os::unix::fs::PermissionsExt;
        let mut lines = Vec::new();
        for entry in std::fs::read_dir(scripts).unwrap().filter_map(Result::ok) {
            let sha = crate::download::sha256_of(&entry.path()).unwrap();
            lines.push(format!(
                "script\t{}\t{sha}",
                entry.file_name().to_string_lossy()
            ));
        }
        let mut paths = std::collections::BTreeSet::new();
        outside_entries(payload, payload, &mut paths);
        for rel in paths {
            let at = payload.join(&rel);
            let meta = std::fs::symlink_metadata(&at).unwrap();
            let (kind, content) = if meta.file_type().is_symlink() {
                (
                    "12",
                    format!("link:{}", std::fs::read_link(&at).unwrap().display()),
                )
            } else if meta.is_dir() {
                ("4", "dir".to_string())
            } else {
                (
                    "10",
                    format!("sha256:{}", crate::download::sha256_of(&at).unwrap()),
                )
            };
            let mode = format!("{kind}{:04o}", meta.permissions().mode() & 0o7777);
            lines.push(format!("entry\t{rel}\t{mode}\t0\t0\t{content}"));
        }
        lines.sort();
        lines.iter().map(|l| format!("{l}\n")).collect()
    }

    /// The install stamp of the release installed on the World's Mac: the default package's.
    fn installed_stamp() -> String {
        let w = World::new();
        w.tools();
        let template = w
            .dir
            .path()
            .join("template/NodeSpace-Sync-component.pkg/Payload");
        make_stamp(&template, &template.with_file_name("Scripts"))
    }

    pub fn policy() -> Policy {
        Policy {
            team_id: TEAM.into(),
            running_version: Version::parse("0.1.20").unwrap(),
            running_core: Version::parse("0.3.20").unwrap(),
        }
    }

    #[test]
    fn a_signed_notarized_newer_sync_package_is_checked_for_a_swap() {
        let w = World::new();
        let checked = w.check().unwrap();
        assert_eq!(checked.route, Route::Swap);
        assert!(checked.app.ends_with("Payload/Applications/NodeSpace.app"));
        assert_eq!(
            std::fs::read_to_string(checked.app.join("Contents/MacOS/nodespaced")).unwrap(),
            "new daemon"
        );
        assert!(!w.dir.path().join("scripts-ran").exists());
    }

    #[test]
    fn no_team_refuses_every_package() {
        let w = World::new();
        let offer = Offer {
            version: Version::parse("0.1.21").unwrap(),
            url: "https://x/y".into(),
            sha256: "0".repeat(64),
        };
        for team in ["", "abcde12345", "ABCDE1234"] {
            let p = Policy {
                team_id: team.into(),
                ..policy()
            };
            assert_eq!(
                check_update(&w.tools(), &w.pkg(), &offer, &p, w.dir.path(), &w.root())
                    .unwrap_err(),
                Refused::NoTeam
            );
        }
    }

    #[test]
    fn another_team_or_an_unsigned_package_is_refused() {
        let mut w = World::new();
        w.pkgutil_check = PKG_SIGNED.replace("ABCDE12345", "ZZZZZ99999");
        assert!(matches!(w.check(), Err(Refused::PackageSignature(_))));
        let mut w = World::new();
        w.pkgutil_check = PKG_SIGNED.replace("Developer ID Installer", "Developer ID Application");
        assert!(matches!(w.check(), Err(Refused::PackageSignature(_))));
        let mut w = World::new();
        w.pkgutil_check = "Package \"x.pkg\":\n   Status: no signature".into();
        assert!(matches!(w.check(), Err(Refused::PackageSignature(_))));
    }

    #[test]
    fn a_package_or_an_app_that_is_not_notarized_is_refused() {
        let mut w = World::new();
        w.pkgutil_check =
            PKG_SIGNED.replace("   Notarization: trusted by the Apple notary service\n", "");
        assert!(matches!(w.check(), Err(Refused::NotNotarized(_))));
        let mut w = World::new();
        w.spctl = "/x/NodeSpace.app: accepted\nsource=Developer ID\norigin=Developer ID Application: NodeSpace (ABCDE12345)".into();
        assert!(matches!(w.check(), Err(Refused::NotNotarized(_))));
        let mut w = World::new();
        w.spctl = "/x/NodeSpace.app: rejected\nsource=Notarized Developer ID\norigin=Developer ID Application: NodeSpace (ABCDE12345)".into();
        assert!(matches!(w.check(), Err(Refused::NotNotarized(_))));
        let mut w = World::new();
        w.spctl = "/x/NodeSpace.app: accepted\nsource=Notarized Developer ID\norigin=Developer ID Application: Other (ZZZZZ99999)".into();
        assert!(matches!(w.check(), Err(Refused::NotNotarized(_))));
        let mut w = World::new();
        w.spctl = "/x/NodeSpace.app: accepted\nsource=Notarized Developer ID\norigin=Developer ID Installer: NodeSpace (ABCDE12345)".into();
        assert!(matches!(w.check(), Err(Refused::NotNotarized(_))));
    }

    #[test]
    fn a_rejected_verdict_is_refused_whatever_the_exit_status_and_the_other_lines() {
        let w = World::new();
        let tools = Tools {
            spctl: script(
                w.dir.path(),
                "spctl-rejected",
                "printf '/x/NodeSpace.app: rejected\\nsource=Notarized Developer ID\\norigin=Developer ID Application: NodeSpace (ABCDE12345)\\n' >&2",
            ),
            ..w.tools()
        };
        assert!(matches!(
            check_app_notarized(&tools, Path::new("/x/NodeSpace.app"), TEAM),
            Err(Refused::NotNotarized(_))
        ));
    }

    /// What the tools print for the released 0.1.19 package (team F4M5J7YNLS) on macOS 27.
    #[test]
    fn the_real_release_output_passes_the_checks() {
        let dir = tempfile::tempdir().unwrap();
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/fixtures/0.1.19");
        let tools = Tools {
            pkgutil: script(
                dir.path(),
                "pkgutil",
                &format!("cat '{}'", fixtures.join("pkgutil.txt").display()),
            ),
            spctl: script(
                dir.path(),
                "spctl",
                &format!("cat '{}' >&2", fixtures.join("spctl-exec.txt").display()),
            ),
            ..Tools::system()
        };
        let team = "F4M5J7YNLS";
        check_package_signature(&tools, Path::new("/x.pkg"), team).unwrap();
        check_app_notarized(&tools, Path::new("/x/NodeSpace.app"), team).unwrap();
        assert!(check_package_signature(&tools, Path::new("/x.pkg"), TEAM).is_err());
        assert!(check_app_notarized(&tools, Path::new("/x/NodeSpace.app"), TEAM).is_err());
    }

    #[test]
    fn the_code_requirement_names_the_identifier_and_the_team() {
        assert_eq!(
            requirement("F4M5J7YNLS"),
            r#"anchor apple generic and identifier "com.nodespace.desktop" and certificate leaf[subject.OU] = "F4M5J7YNLS""#
        );
        let w = World::new();
        assert_eq!(
            check_app_signature(&w.tools(), Path::new("/x"), "bad\" or true"),
            Err(Refused::NoTeam)
        );
    }

    #[test]
    fn an_app_signed_by_another_team_or_as_another_app_is_refused() {
        let mut w = World::new();
        w.codesign_team = "ZZZZZ99999".into();
        assert!(matches!(w.check(), Err(Refused::AppSignature(_))));
        let mut w = World::new();
        w.codesign_id = "com.example.other".into();
        assert!(matches!(w.check(), Err(Refused::AppSignature(_))));
        let mut w = World::new();
        w.codesign_verify_ok = false;
        assert!(matches!(w.check(), Err(Refused::AppSignature(_))));
    }

    #[test]
    fn a_version_that_is_not_newer_or_not_the_offered_one_is_refused() {
        let mut w = World::new();
        w.version = "0.1.20".into();
        // The offer says 0.1.21; the package carries 0.1.20.
        assert!(matches!(w.check(), Err(Refused::OtherVersion { .. })));
        let facts = |v: &str, core: &str| BundleFacts {
            identifier: BUNDLE_ID.into(),
            version: v.into(),
            product: "sync".into(),
            core_version: core.into(),
        };
        let v = |s: &str| Version::parse(s).unwrap();
        assert!(matches!(
            check_versions(&v("0.1.20"), &policy(), &facts("0.1.20", "0.3.20")),
            Err(Refused::NotNewer { .. })
        ));
        assert!(matches!(
            check_versions(&v("0.1.19"), &policy(), &facts("0.1.19", "0.3.20")),
            Err(Refused::NotNewer { .. })
        ));
        assert!(check_versions(&v("0.1.21"), &policy(), &facts("0.1.21", "0.3.20")).is_ok());
    }

    #[test]
    fn a_package_on_an_older_core_or_another_product_is_refused() {
        let mut w = World::new();
        w.core = "0.3.19".into();
        assert!(matches!(w.check(), Err(Refused::OlderCore { .. })));
        let mut w = World::new();
        w.product = "community".into();
        assert!(matches!(w.check(), Err(Refused::NotSync(_))));
    }

    #[test]
    fn a_release_that_changes_files_outside_the_bundle_or_its_scripts_takes_the_installer() {
        const STAMP_FILE: &str = "Library/Application Support/NodeSpace/install-stamp";
        let mut w = World::new();
        w.extra_payload = Some((
            "Library/LaunchAgents/app.nodespace.daemon.plist".into(),
            "plist v2".into(),
        ));
        let checked = w.check().unwrap();
        assert_eq!(checked.route, Route::Installer);
        assert!(checked
            .outside
            .contains(&"Library/LaunchAgents/app.nodespace.daemon.plist".to_string()));
        assert!(checked.outside.contains(&"install stamp".to_string()));
        let mut w = World::new();
        w.extra_payload = Some(("usr/local/bin/new-tool".into(), "x".into()));
        let checked = w.check().unwrap();
        assert!(checked
            .outside
            .contains(&"usr/local/bin/new-tool".to_string()));
        assert!(checked.outside.contains(&"install stamp".to_string()));
        // Only the install scripts changed: the stamp says so.
        let mut w = World::new();
        w.scripts_changed = true;
        let checked = w.check().unwrap();
        assert_eq!(checked.route, Route::Installer);
        assert_eq!(
            checked.outside,
            vec![STAMP_FILE.to_string(), "install stamp".to_string()]
        );
        // A Mac whose release wrote no stamp (installed before there was one).
        let w = World::new();
        std::fs::remove_file(w.root().join(INSTALL_STAMP)).unwrap();
        let checked = w.check().unwrap();
        assert_eq!(checked.route, Route::Installer);
        assert!(checked
            .outside
            .contains(&"install stamp (none on this Mac)".to_string()));
    }

    #[test]
    fn a_change_only_the_stamp_records_still_takes_the_installer() {
        // A mode or owner change outside the bundle leaves the unpacked files the same; only the
        // stamp (from the bill of materials) shows it.
        let w = World::new();
        w.tools();
        let template = w
            .dir
            .path()
            .join("template/NodeSpace-Sync-component.pkg/Payload");
        let stamp = template.join(INSTALL_STAMP);
        let text = std::fs::read_to_string(&stamp).unwrap().replace(
            "entry\tusr/local/bin/nodespaced\t100644\t0\t0",
            "entry\tusr/local/bin/nodespaced\t100755\t0\t0",
        );
        assert_ne!(text, std::fs::read_to_string(&stamp).unwrap());
        std::fs::write(&stamp, &text).unwrap();
        let checked = w.check().unwrap();
        assert_eq!(checked.route, Route::Installer);
        assert!(checked.outside.contains(&"install stamp".to_string()));
    }

    #[test]
    fn a_stamp_that_does_not_describe_its_package_takes_the_installer() {
        let payload_of = |w: &World| {
            w.tools();
            w.dir
                .path()
                .join("template/NodeSpace-Sync-component.pkg/Payload")
        };
        type Change = Box<dyn Fn(&Path)>;
        let cases: Vec<Change> = vec![
            // A file's content, a link's target, a missing entry, an extra one, a script.
            Box::new(|p| {
                std::fs::write(p.join("usr/local/bin/nodespaced"), "launcher v9").unwrap()
            }),
            Box::new(|p| {
                std::fs::remove_file(p.join("usr/local/bin/nodespace")).unwrap();
                symlink("/elsewhere", p.join("usr/local/bin/nodespace")).unwrap();
            }),
            Box::new(|p| std::fs::remove_file(p.join("usr/local/bin/nodespaced")).unwrap()),
            Box::new(|p| std::fs::write(p.join("usr/local/bin/unstamped"), "x").unwrap()),
            Box::new(|p| {
                std::fs::write(p.with_file_name("Scripts").join("postinstall"), "post v9").unwrap()
            }),
            Box::new(|p| std::fs::write(p.join(INSTALL_STAMP), "garbage\n").unwrap()),
            Box::new(|p| std::fs::remove_file(p.join(INSTALL_STAMP)).unwrap()),
        ];
        for (i, change) in cases.iter().enumerate() {
            let w = World::new();
            let payload = payload_of(&w);
            change(&payload);
            let checked = w.check().unwrap();
            assert_eq!(checked.route, Route::Installer, "case {i}");
            assert!(
                checked.outside.iter().any(|o| o
                    .starts_with("the package's install stamp does not describe it")
                    || o == "the package has no install stamp"),
                "case {i}: {:?}",
                checked.outside
            );
        }
        // Untouched, it describes its package and matches this Mac's.
        let w = World::new();
        assert_eq!(w.check().unwrap().route, Route::Swap);
    }

    #[test]
    fn pkgbuilds_extended_attribute_records_are_not_payload_entries() {
        let w = World::new();
        let payload = payload_of_world(&w);
        std::fs::write(payload.join("usr/local/bin/._nodespaced"), "xattrs").unwrap();
        assert_eq!(w.check().unwrap().route, Route::Swap);
    }

    fn payload_of_world(w: &World) -> PathBuf {
        w.tools();
        w.dir
            .path()
            .join("template/NodeSpace-Sync-component.pkg/Payload")
    }

    #[test]
    fn a_staged_app_is_checked_again_before_it_is_installed() {
        let w = World::new();
        let app = w.check().unwrap().app;
        let v = |s: &str| Version::parse(s).unwrap();
        recheck_app(&w.tools(), &app, TEAM, &v("0.1.21")).unwrap();
        assert!(matches!(
            recheck_app(&w.tools(), &app, TEAM, &v("0.1.22")),
            Err(Refused::OtherVersion { .. })
        ));
        assert!(matches!(
            recheck_app(&w.tools(), &app, "ZZZZZ99999", &v("0.1.21")),
            Err(Refused::AppSignature(_))
        ));
    }

    #[test]
    fn a_changed_link_or_another_app_outside_the_bundle_takes_the_installer() {
        let w = World::new();
        let root = w.root();
        // A launcher of another release, and a CLI that is a copy instead of the link.
        std::fs::write(root.join("usr/local/bin/nodespaced"), "launcher v0").unwrap();
        std::fs::remove_file(root.join("usr/local/bin/nodespace")).unwrap();
        std::fs::write(root.join("usr/local/bin/nodespace"), "a copy, not a link").unwrap();
        let mut outside = w.check().unwrap().outside;
        outside.sort();
        assert_eq!(
            outside,
            vec![
                "usr/local/bin/nodespace".to_string(),
                "usr/local/bin/nodespaced".to_string()
            ]
        );
        let mut w = World::new();
        w.extra_payload = Some(("Applications/Other.app/x".into(), "x".into()));
        let mut outside = w.check().unwrap().outside;
        outside.sort();
        assert_eq!(
            outside,
            vec![
                "Applications/Other.app".to_string(),
                "Library/Application Support/NodeSpace/install-stamp".to_string(),
                "install stamp".to_string()
            ]
        );
    }

    #[test]
    fn signature_output_is_read_strictly() {
        // A leaf that merely mentions the team elsewhere is not the team's certificate.
        let w = World::new();
        let tools = Tools {
            pkgutil: script(
                w.dir.path(),
                "pk",
                &format!(
                    "cat <<'EOF'\n{}\nEOF",
                    PKG_SIGNED.replace("NodeSpace (ABCDE12345)", "Other (ZZZZZ99999) ABCDE12345")
                ),
            ),
            ..w.tools()
        };
        assert!(check_package_signature(&tools, Path::new("/x.pkg"), TEAM).is_err());
    }

    #[test]
    fn a_release_not_newer_than_the_installed_bundle_is_refused_whatever_runs() {
        let v = |s: &str| Version::parse(s).unwrap();
        // The same release as the bundle on disk (a stale process still reports an older one).
        assert!(matches!(
            check_newer_than_installed(&v("0.1.21"), Some("0.1.21")),
            Err(Refused::NotNewerThanInstalled { .. })
        ));
        // A downgrade.
        assert!(matches!(
            check_newer_than_installed(&v("0.1.20"), Some("0.1.22")),
            Err(Refused::NotNewerThanInstalled { .. })
        ));
        assert!(matches!(
            check_newer_than_installed(&v("0.1"), Some("0.1.0")),
            Err(Refused::NotNewerThanInstalled { .. })
        ));
        assert_eq!(
            check_newer_than_installed(&v("0.1.22"), Some("0.1.21")),
            Ok(())
        );
        // A bundle that cannot be read, or declares no release version, is installed over.
        for unreadable in [None, Some(""), Some("banana"), Some("0.1.21-rc1")] {
            assert_eq!(check_newer_than_installed(&v("0.1.21"), unreadable), Ok(()));
        }
    }

    /// A staged update as the app lays it out: `<home>/.nodespace/updates/0.1.21/...`.
    struct Staged {
        _dir: tempfile::TempDir,
        home: PathBuf,
        stage: PathBuf,
        pkg: PathBuf,
        app: PathBuf,
    }

    fn staged() -> Staged {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().canonicalize().unwrap().join("home");
        let stage = home.join(".nodespace/updates/0.1.21");
        let app = stage.join("expanded/c.pkg/Payload/Applications/NodeSpace.app");
        std::fs::create_dir_all(app.join("Contents")).unwrap();
        let pkg = stage.join("NodeSpace-Sync.pkg");
        std::fs::write(&pkg, "pkg").unwrap();
        Staged {
            _dir: dir,
            home,
            stage,
            pkg,
            app,
        }
    }

    #[test]
    fn a_staged_update_inside_the_persons_updates_folder_passes() {
        let s = staged();
        assert_eq!(check_staged_paths(&s.stage, &s.pkg, &s.app), Ok(()));
        assert_eq!(check_stage_location(&s.stage, &s.home), Ok(()));
    }

    #[test]
    fn a_link_anywhere_in_a_staged_update_is_refused() {
        let outside = tempfile::tempdir().unwrap();
        let refused = |s: &Staged| {
            assert!(
                matches!(
                    check_staged_paths(&s.stage, &s.pkg, &s.app),
                    Err(Refused::StagedPath(_))
                ),
                "{:?}",
                check_staged_paths(&s.stage, &s.pkg, &s.app)
            )
        };
        // The package is a link to a file elsewhere.
        let s = staged();
        let real = outside.path().join("real.pkg");
        std::fs::write(&real, "pkg").unwrap();
        std::fs::remove_file(&s.pkg).unwrap();
        symlink(&real, &s.pkg).unwrap();
        refused(&s);
        // The unpacked app is a link to a bundle elsewhere.
        let s = staged();
        let real_app = outside.path().join("NodeSpace.app");
        std::fs::create_dir_all(real_app.join("Contents")).unwrap();
        std::fs::remove_dir_all(&s.app).unwrap();
        symlink(&real_app, &s.app).unwrap();
        refused(&s);
        // A folder in the middle of the app's path is a link that leaves the update's folder.
        let s = staged();
        let moved = outside.path().join("Payload");
        std::fs::rename(s.stage.join("expanded/c.pkg/Payload"), &moved).unwrap();
        symlink(&moved, s.stage.join("expanded/c.pkg/Payload")).unwrap();
        refused(&s);
        // The "unpacked app" is a plain file.
        let s = staged();
        std::fs::remove_dir_all(&s.app).unwrap();
        std::fs::write(&s.app, "not a bundle").unwrap();
        refused(&s);
        // The update's own folder is a link to a folder elsewhere.
        let s = staged();
        let elsewhere = outside.path().join("0.1.21");
        std::fs::rename(&s.stage, &elsewhere).unwrap();
        symlink(&elsewhere, &s.stage).unwrap();
        assert!(matches!(
            check_staged_paths(&s.stage, &s.pkg, &s.app),
            Err(Refused::StagedPath(_))
        ));
        assert!(matches!(
            check_stage_location(&s.stage, &s.home),
            Err(Refused::StagedPath(_))
        ));
        // The package is reached through a link to a folder elsewhere (its own name is plain).
        let s = staged();
        let dir = outside.path().join("pkgdir");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("NodeSpace-Sync.pkg"), "pkg").unwrap();
        symlink(&dir, s.stage.join("pkgdir")).unwrap();
        assert!(matches!(
            check_staged_paths(&s.stage, &s.stage.join("pkgdir/NodeSpace-Sync.pkg"), &s.app),
            Err(Refused::StagedPath(_))
        ));
        // A package with a second name (a hard link to a file the person does not control).
        let s = staged();
        std::fs::hard_link(&s.pkg, outside.path().join("other.pkg")).unwrap();
        refused(&s);
    }

    #[test]
    fn an_update_folder_outside_the_updates_folder_is_refused() {
        let s = staged();
        let other = s.home.join("Downloads/0.1.21");
        std::fs::create_dir_all(&other).unwrap();
        assert!(matches!(
            check_stage_location(&other, &s.home),
            Err(Refused::StagedPath(_))
        ));
        // Deeper than a direct child of the updates folder.
        let deeper = s.stage.join("expanded");
        assert!(matches!(
            check_stage_location(&deeper, &s.home),
            Err(Refused::StagedPath(_))
        ));
        // Another person's home.
        let elsewhere = tempfile::tempdir().unwrap();
        assert!(matches!(
            check_stage_location(&s.stage, elsewhere.path()),
            Err(Refused::StagedPath(_))
        ));
    }
}
