fn main() {
    // Before tauri_build::build(): a debug build leaves whatever sidecar or
    // resource is not staged out of its bundle (ADR-082 section 4.6).
    nodespace_app_build::drop_unstaged_bundle_entries();
    tauri_build::build()
}
