//! What a downloaded package must be before anything is installed from it.
//!
//! In order: the installer signature is a Developer ID Installer certificate of the team compiled
//! into the app, issued by Apple for distribution (`pkgutil --check-signature`); Gatekeeper reads
//! the package as notarized (`spctl --assess --type install`, source "Notarized Developer ID");
//! the package unpacks with `pkgutil --expand-full`, which writes the payload and runs none of
//! its scripts; the unpacked app's code signature verifies, deep and strict, with the team and
//! the bundle identifier (`codesign`); and its Info.plist declares the Sync product, the version
//! the Worker offered, newer than the running one, built on a core no older than the running
//! one. The SHA-256 was checked by the download.
//!
//! Then [`outside_bundle_matches`] decides whether the bundle swap may install it: everything
//! the package carries outside `Applications/NodeSpace.app` (the LaunchAgent and the symlinks
//! in /usr/local/bin) must already be on this Mac exactly as the package has it; otherwise only
//! the installer can install it.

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

/// `pkgutil --check-signature`: signed for distribution, the leaf certificate a Developer ID
/// Installer certificate of `team`.
pub fn check_package_signature(tools: &Tools, pkg: &Path, team: &str) -> Result<(), Refused> {
    let ran = run(
        &tools.pkgutil,
        [std::ffi::OsStr::new("--check-signature"), pkg.as_os_str()],
    );
    let text = ran.text();
    if !ran.ok {
        return Err(Refused::PackageSignature("pkgutil refused it".into()));
    }
    if !text.contains("Status: signed by a developer certificate issued by Apple for distribution")
    {
        return Err(Refused::PackageSignature(
            "not signed for distribution".into(),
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

/// `spctl --assess --type install`: accepted, as a notarized Developer ID package of `team`.
pub fn check_notarized(tools: &Tools, pkg: &Path, team: &str) -> Result<(), Refused> {
    let ran = run(
        &tools.spctl,
        [
            std::ffi::OsStr::new("--assess"),
            std::ffi::OsStr::new("--type"),
            std::ffi::OsStr::new("install"),
            std::ffi::OsStr::new("-vv"),
            pkg.as_os_str(),
        ],
    );
    let text = ran.text();
    if !ran.ok {
        return Err(Refused::NotNotarized("rejected".into()));
    }
    let source = text
        .lines()
        .find_map(|l| l.trim().strip_prefix("source="))
        .unwrap_or("");
    if source != "Notarized Developer ID" {
        return Err(Refused::NotNotarized(format!("source '{source}'")));
    }
    let origin = text
        .lines()
        .find_map(|l| l.trim().strip_prefix("origin="))
        .unwrap_or("");
    if !origin.ends_with(&format!("({team})")) {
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

/// `codesign`: the bundle verifies (deep, strict) and is signed by `team` as [`BUNDLE_ID`].
pub fn check_app_signature(tools: &Tools, app: &Path, team: &str) -> Result<(), Refused> {
    let verify = run(
        &tools.codesign,
        [
            std::ffi::OsStr::new("--verify"),
            std::ffi::OsStr::new("--deep"),
            std::ffi::OsStr::new("--strict"),
            app.as_os_str(),
        ],
    );
    if !verify.ok {
        return Err(Refused::AppSignature(verify.stderr.trim().to_string()));
    }
    let shown = run(
        &tools.codesign,
        [
            std::ffi::OsStr::new("-dv"),
            std::ffi::OsStr::new("--verbose=2"),
            app.as_os_str(),
        ],
    );
    let text = shown.text();
    let field = |name: &str| {
        text.lines()
            .find_map(|l| l.trim().strip_prefix(name))
            .map(str::to_string)
    };
    if !shown.ok || field("Identifier=").as_deref() != Some(BUNDLE_ID) {
        return Err(Refused::AppSignature(format!(
            "identifier {:?}",
            field("Identifier=")
        )));
    }
    if field("TeamIdentifier=").as_deref() != Some(team) {
        return Err(Refused::AppSignature(format!(
            "team {:?}",
            field("TeamIdentifier=")
        )));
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

/// How a checked package is installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Route {
    /// Swap the bundle: nothing outside it changes.
    Swap,
    /// Run the installer: the release is flagged, or it changes something outside the bundle.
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
    /// Why the installer is needed, when it is (the paths outside the bundle that differ).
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
    check_notarized(tools, pkg, &policy.team_id)?;
    let payload = expand(tools, pkg, &work.join("expanded"))?;
    let app = payload.join(APP_IN_PAYLOAD);
    if !app.is_dir() || app.is_symlink() {
        return Err(Refused::Unpack(format!(
            "no {APP_IN_PAYLOAD} in the payload"
        )));
    }
    check_app_signature(tools, &app, &policy.team_id)?;
    let facts = bundle_facts(tools, &app)?;
    check_versions(&offer.version, policy, &facts)?;
    let outside = outside_bundle_matches(&payload, system_root);
    let route = if offer.full_installer || !outside.is_empty() {
        Route::Installer
    } else {
        Route::Swap
    };
    Ok(Checked {
        pkg: pkg.to_path_buf(),
        app,
        version: offer.version.clone(),
        route,
        outside,
    })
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
        pub spctl: String,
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
                spctl: "NodeSpace-Sync.pkg: accepted\nsource=Notarized Developer ID\norigin=Developer ID Installer: NodeSpace (ABCDE12345)".into(),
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
                spctl: script(&bin, "spctl", &format!("cat >&2 <<'EOF'\n{}\nEOF\ncase \"{}\" in *accepted*) exit 0;; *) exit 3;; esac", self.spctl, self.spctl)),
                codesign: script(
                    &bin,
                    "codesign",
                    &format!(
                        "case \"$1\" in\n  --verify) exit {};;\n  -dv) printf 'Executable=x\\nIdentifier={}\\nTeamIdentifier={}\\n' >&2;;\nesac",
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

        pub fn check(&self, full_installer: bool) -> Result<Checked, Refused> {
            let offer = Offer {
                version: Version::parse("0.1.21").unwrap(),
                url: "https://example.com/x".into(),
                sha256: "0".repeat(64),
                full_installer,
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
        let checked = w.check(false).unwrap();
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
            full_installer: false,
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
        assert!(matches!(w.check(false), Err(Refused::PackageSignature(_))));
        let mut w = World::new();
        w.pkgutil_check = PKG_SIGNED.replace("Developer ID Installer", "Developer ID Application");
        assert!(matches!(w.check(false), Err(Refused::PackageSignature(_))));
        let mut w = World::new();
        w.pkgutil_check = "Package \"x.pkg\":\n   Status: no signature".into();
        assert!(matches!(w.check(false), Err(Refused::PackageSignature(_))));
    }

    #[test]
    fn a_package_that_is_not_notarized_is_refused() {
        let mut w = World::new();
        w.spctl = "x.pkg: accepted\nsource=Developer ID\norigin=Developer ID Installer: NodeSpace (ABCDE12345)".into();
        assert!(matches!(w.check(false), Err(Refused::NotNotarized(_))));
        let mut w = World::new();
        w.spctl = "x.pkg: rejected\nsource=Unnotarized Developer ID".into();
        assert!(matches!(w.check(false), Err(Refused::NotNotarized(_))));
        let mut w = World::new();
        w.spctl = "x.pkg: accepted\nsource=Notarized Developer ID\norigin=Developer ID Installer: Other (ZZZZZ99999)".into();
        assert!(matches!(w.check(false), Err(Refused::NotNotarized(_))));
    }

    #[test]
    fn an_app_signed_by_another_team_or_as_another_app_is_refused() {
        let mut w = World::new();
        w.codesign_team = "ZZZZZ99999".into();
        assert!(matches!(w.check(false), Err(Refused::AppSignature(_))));
        let mut w = World::new();
        w.codesign_id = "com.example.other".into();
        assert!(matches!(w.check(false), Err(Refused::AppSignature(_))));
        let mut w = World::new();
        w.codesign_verify_ok = false;
        assert!(matches!(w.check(false), Err(Refused::AppSignature(_))));
    }

    #[test]
    fn a_version_that_is_not_newer_or_not_the_offered_one_is_refused() {
        let mut w = World::new();
        w.version = "0.1.20".into();
        // The offer says 0.1.21; the package carries 0.1.20.
        assert!(matches!(w.check(false), Err(Refused::OtherVersion { .. })));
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
        assert!(matches!(w.check(false), Err(Refused::OlderCore { .. })));
        let mut w = World::new();
        w.product = "community".into();
        assert!(matches!(w.check(false), Err(Refused::NotSync(_))));
    }

    #[test]
    fn a_flagged_release_or_one_that_changes_files_outside_the_bundle_takes_the_installer() {
        let w = World::new();
        assert_eq!(w.check(true).unwrap().route, Route::Installer);
        let mut w = World::new();
        w.extra_payload = Some((
            "Library/LaunchAgents/app.nodespace.daemon.plist".into(),
            "plist v2".into(),
        ));
        let checked = w.check(false).unwrap();
        assert_eq!(checked.route, Route::Installer);
        assert_eq!(
            checked.outside,
            vec!["Library/LaunchAgents/app.nodespace.daemon.plist".to_string()]
        );
        let mut w = World::new();
        w.extra_payload = Some(("usr/local/bin/new-tool".into(), "x".into()));
        assert_eq!(
            w.check(false).unwrap().outside,
            vec!["usr/local/bin/new-tool".to_string()]
        );
    }

    #[test]
    fn a_changed_link_or_another_app_outside_the_bundle_takes_the_installer() {
        let w = World::new();
        let root = w.root();
        // A launcher of another release, and a CLI that is a copy instead of the link.
        std::fs::write(root.join("usr/local/bin/nodespaced"), "launcher v0").unwrap();
        std::fs::remove_file(root.join("usr/local/bin/nodespace")).unwrap();
        std::fs::write(root.join("usr/local/bin/nodespace"), "a copy, not a link").unwrap();
        let mut outside = w.check(false).unwrap().outside;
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
            w.check(false).unwrap().outside,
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
