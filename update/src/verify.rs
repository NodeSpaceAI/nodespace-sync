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
//! /usr/local/bin, the uninstaller, the stamp of its install scripts) is already on this Mac
//! exactly as the package has it, and its install scripts are the ones this Mac's release ran
//! (the stamp; [`same_scripts`]); otherwise only the installer can install it.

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
        if rel == Path::new(APP_IN_PAYLOAD) {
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

/// Where the installer records the SHA-256 of the install scripts it ran (written by the package,
/// outside the bundle).
pub const SCRIPTS_STAMP: &str = "Library/Application Support/NodeSpace/install-scripts.sha256";

/// The stamp of a package's install scripts, as the build writes it: `<sha256>  <name>` for each
/// file in the component's `Scripts` directory, by name.
pub fn scripts_stamp(scripts: &Path) -> Result<String, Refused> {
    let mut names: Vec<String> = std::fs::read_dir(scripts)
        .map_err(|e| Refused::Unpack(format!("no install scripts: {e}")))?
        .filter_map(Result::ok)
        .filter(|e| e.file_type().is_ok_and(|t| t.is_file()))
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    let mut out = String::new();
    for name in names {
        let sha = crate::download::sha256_of(&scripts.join(&name))
            .map_err(|e| Refused::Unpack(e.to_string()))?;
        out.push_str(&format!("{sha}  {name}\n"));
    }
    Ok(out)
}

/// Whether the install scripts of the release on this Mac (its stamp under `system_root`) are the
/// package's. A swap runs no script, so a release whose scripts changed (or a Mac with no stamp)
/// takes the installer.
pub fn same_scripts(scripts: &Path, system_root: &Path) -> bool {
    let installed = std::fs::read_to_string(system_root.join(SCRIPTS_STAMP));
    matches!((scripts_stamp(scripts), installed), (Ok(a), Ok(b)) if a == b)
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
    /// "install scripts" when those differ).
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
    let scripts = payload.with_file_name("Scripts");
    if !same_scripts(&scripts, system_root) {
        outside.push("install scripts".into());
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
                let stamp = root.join(SCRIPTS_STAMP);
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
                let stamp = template.join(SCRIPTS_STAMP);
                std::fs::create_dir_all(stamp.parent().unwrap()).unwrap();
                std::fs::write(&stamp, installed_stamp()).unwrap();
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

    /// The stamp of the scripts "pre v1" and "post v1".
    fn installed_stamp() -> String {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("preinstall"), "pre v1").unwrap();
        std::fs::write(dir.path().join("postinstall"), "post v1").unwrap();
        scripts_stamp(dir.path()).unwrap()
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
        let mut w = World::new();
        w.extra_payload = Some((
            "Library/LaunchAgents/app.nodespace.daemon.plist".into(),
            "plist v2".into(),
        ));
        let checked = w.check().unwrap();
        assert_eq!(checked.route, Route::Installer);
        assert_eq!(
            checked.outside,
            vec!["Library/LaunchAgents/app.nodespace.daemon.plist".to_string()]
        );
        let mut w = World::new();
        w.extra_payload = Some(("usr/local/bin/new-tool".into(), "x".into()));
        assert_eq!(
            w.check().unwrap().outside,
            vec!["usr/local/bin/new-tool".to_string()]
        );
        let mut w = World::new();
        w.scripts_changed = true;
        let checked = w.check().unwrap();
        assert_eq!(checked.route, Route::Installer);
        assert_eq!(checked.outside, vec!["install scripts".to_string()]);
        // A Mac whose release wrote no stamp (installed before there was one).
        let w = World::new();
        std::fs::remove_file(w.root().join(SCRIPTS_STAMP)).unwrap();
        let checked = w.check().unwrap();
        assert_eq!(checked.route, Route::Installer);
        assert!(checked.outside.contains(&"install scripts".to_string()));
    }

    #[test]
    fn the_scripts_stamp_is_what_shasum_writes() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("preinstall"), "pre v1").unwrap();
        std::fs::write(dir.path().join("postinstall"), "post v1").unwrap();
        let ours = scripts_stamp(dir.path()).unwrap();
        let theirs = std::process::Command::new("/usr/bin/shasum")
            .args(["-a", "256", "postinstall", "preinstall"])
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert_eq!(ours, String::from_utf8(theirs.stdout).unwrap());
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
        assert_eq!(
            w.check().unwrap().outside,
            vec!["Applications/Other.app".to_string()]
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
}
