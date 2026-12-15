//! NodeSpace Sync installs its own updates.
//!
//! Core's update check finds the release (the Worker's `GET /sync/latest-version`: the version,
//! the package's download URL pinned to the release tag, and its SHA-256) and hands it over as an
//! [`offer::Offer`]. Then:
//!
//! 1. **stage** ([`prepare::stage`]): download the package to `~/.nodespace/updates/<version>/`,
//!    resuming a partial download, reporting progress, stopping on cancel with the partial file
//!    kept ([`download`]); refuse it unless its SHA-256 is the Worker's and `pkgutil` reports it
//!    signed by the team's Developer ID Installer certificate and notarized; unpack it with
//!    `pkgutil --expand-full`, which runs none of its scripts; refuse the unpacked app unless it
//!    satisfies the team's code requirement, Gatekeeper accepts it as notarized, and its
//!    Info.plist is the Sync app at the offered version, newer than the running one, on a core no
//!    older ([`verify`]); and record the result in `staged.json`. Older update directories go,
//!    all but the newest other one.
//! 2. **apply** (the app is about to quit): [`prepare::load`] reads the record back and checks
//!    the package's SHA-256 and the unpacked app's signature and version again; the route is the
//!    bundle swap, with no administrator password, when the installed app belongs to the person
//!    and the package changes nothing the swap cannot reproduce (its install stamp is the one
//!    installed here), otherwise the installer behind the macOS password prompt
//!    ([`apply::route_for`]), which runs only the root-owned step the package installed
//!    ([`system::INSTALL_STEP`], checked by [`system::check_trusted`]) under an empty environment. The app starts the helper
//!    (`nodespace-update-helper`) with the [`helper_args::HelperArgs`] and quits. The helper waits
//!    for the app to exit and installs ([`apply`]); how it ends depends on why the app quit
//!    ([`apply::After`]). A quit because the Mac logs out or shuts down starts no helper: the
//!    staged update stays and is installed later.
//! 3. **recover** (the app's next start): [`apply::recover`] finishes or undoes a swap whose
//!    helper died in the middle, and leaves alone one whose helper still holds its
//!    [`apply::InstallLock`].
//!
//! The app never stops or restarts the daemon; only the helper does, after the app has exited.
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
