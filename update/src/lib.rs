//! NodeSpace Sync installs its own updates.
//!
//! The Worker's `GET /sync/latest-version` answers the latest version and, once the release is
//! published with a checksum, the package's download URL (pinned to the release tag) and its
//! SHA-256 ([`offer`]). The app then:
//!
//! 1. downloads the package to `~/.nodespace/updates/<version>/`, resuming a partial download
//!    ([`download`]);
//! 2. refuses it unless its SHA-256 is the Worker's, its installer signature is the team's
//!    Developer ID, Gatekeeper reads it as notarized, and the version inside is newer than the
//!    running one and built on a core no older than the running one ([`verify`]);
//! 3. unpacks it with `pkgutil --expand-full`, which runs none of the package's scripts, and
//!    checks the unpacked app's code signature (team and bundle identifier) and its Info.plist
//!    ([`verify`]);
//! 4. decides how to install it: by swapping the app bundle's contents, with no administrator
//!    password, when the installed app belongs to the person and the package changes nothing
//!    outside the bundle; otherwise with the installer behind the macOS password prompt
//!    ([`apply::route_for`]); [`prepare::prepare`] runs steps 1 to 4;
//! 5. asks the daemon to finish the push in progress and stop syncing (the daemon's
//!    `PrepareForUpdate`), quits, and leaves the install to the helper
//!    (`nodespace-update-helper`), a separate process that outlives the app: it waits for the app
//!    to exit, stops the daemon, swaps the bundle (keeping the old one), starts the daemon, checks
//!    it answers, relaunches the app, and puts the old bundle back if any step fails ([`apply`]).
//!
//! Every outside program (pkgutil, spctl, codesign, plutil, launchctl, open, osascript) is named
//! by [`tools::Tools`], so the tests drive the whole flow against fake programs and fake bundles.

pub mod apply;
pub mod download;
pub mod helper_args;
pub mod offer;
pub mod prepare;
pub mod system;
pub mod tools;
pub mod verify;
pub mod version;

/// The bundle identifier the Sync app shares with core's app.
pub const BUNDLE_ID: &str = "com.nodespace.desktop";

/// The product the Sync app declares in its Info.plist (`NodeSpaceProduct`).
pub const PRODUCT: &str = "sync";

/// The file name of the package in the update's directory.
pub const PACKAGE_FILE: &str = "NodeSpace-Sync.pkg";
