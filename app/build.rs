use std::env;
use std::path::PathBuf;

/// The sidecars this workspace itself builds, without the `binaries/` prefix or the platform
/// triple. Only the Sync daemon: core's CLI and the skill installer come from core's release
/// (scripts/fetch-core-artifacts.ts), so there is no workspace build output to compare with.
const EXTERNAL_BIN_NAMES: &[&str] = &["nodespaced"];

// MIRRORS core's `sync_external_bin_staging` and the order of its `main` in
// packages/desktop-app/src-tauri/build.rs (registered in canary/mirrors.json: the whole file). Core's copy
// is private to its app crate, so the loop is repeated here with this app's sidecar list;
// the reconciliation itself is core's exported `nodespace_app_build::sync_stale_sidecar`.
// Without it `tauri_build::build()` overwrites a fresh `target/<profile>/nodespaced` with a
// stale `binaries/nodespaced-<triple>`.
fn sync_external_bin_staging() {
    let target_triple = env::var("TARGET").expect("cargo always sets TARGET for build scripts");
    let target_os = env::var("CARGO_CFG_TARGET_OS").expect("cargo always sets CARGO_CFG_TARGET_OS");
    let exe_suffix = if target_os == "windows" { ".exe" } else { "" };

    // OUT_DIR is `target/<profile>/build/<pkg>-<hash>/out`; three parents up is
    // `target/<profile>`, where `cargo build --bin <name>` puts its output.
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("cargo always sets OUT_DIR"));
    let target_dir = out_dir
        .parent()
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())
        .expect("OUT_DIR is always at least three directories below target/<profile>")
        .to_path_buf();

    for bin in EXTERNAL_BIN_NAMES {
        let target_bin = target_dir.join(format!("{bin}{exe_suffix}"));
        let sidecar_bin =
            PathBuf::from("binaries").join(format!("{bin}-{target_triple}{exe_suffix}"));

        match nodespace_app_build::sync_stale_sidecar(&target_bin, &sidecar_bin) {
            Ok(true) => println!(
                "cargo:warning=refreshed stale sidecar staging file {} from {}",
                sidecar_bin.display(),
                target_bin.display()
            ),
            Ok(false) => {}
            // Best-effort, as in core: fall back to tauri-build's own copy.
            Err(err) => println!(
                "cargo:warning=could not reconcile sidecar staging for {bin}: {err} \
                 (continuing; tauri-build's own externalBin copy is unaffected)"
            ),
        }
    }
}

fn main() {
    // Both run before tauri_build::build(), whose unconditional sidecar copy the first guards
    // against. A debug build leaves whatever is not staged out of its bundle (ADR-082
    // section 4.6); a release build stays strict.
    sync_external_bin_staging();
    nodespace_app_build::drop_unstaged_bundle_entries();
    tauri_build::build()
}
