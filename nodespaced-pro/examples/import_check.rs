//! #207 smoke test: call the daemon's ImportService (previously Unimplemented in
//! the Pro daemon) and import a SUBSET of a docs directory, streaming progress.
//!
//! Usage: import_check <grpc_addr> <docs_dir> [percent]
//!   e.g. import_check http://[::1]:50071 /Users/me/nodespace/docs 15
//!
//! Exits 0 only if the import streams to completion (step 9) with ≥1 file
//! successfully imported — i.e. ImportService is wired and working.

use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use nodespace_daemon::nodespace::{ImportMarkdownFilesRequest, ImportOptions};
use nodespace_daemon::ImportServiceClient;

fn collect_markdown(dir: &str) -> Vec<PathBuf> {
    fn walk(dir: &std::path::Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    // Skip noise dirs that aren't real docs content.
                    let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
                    if matches!(
                        name,
                        "node_modules" | ".git" | "archived" | "benchmark-results"
                    ) {
                        continue;
                    }
                    walk(&p, out);
                } else if p.extension().and_then(|s| s.to_str()) == Some("md") {
                    out.push(p);
                }
            }
        }
    }
    let mut out = Vec::new();
    walk(std::path::Path::new(dir), &mut out);
    out.sort();
    out
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let addr = args
        .get(1)
        .cloned()
        .unwrap_or_else(|| "http://[::1]:50071".into());
    let docs_dir = args.get(2).cloned().unwrap_or_else(|| {
        format!(
            "{}/nodespace/docs",
            std::env::var("HOME").unwrap_or_default()
        )
    });
    let percent: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(15);

    let all = collect_markdown(&docs_dir);
    if all.is_empty() {
        bail!("no .md files under {docs_dir}");
    }
    // Deterministic ~`percent`% subset: take every Nth file.
    let step = (100 / percent.max(1)).max(1);
    let subset: Vec<String> = all
        .iter()
        .step_by(step)
        .map(|p| p.to_string_lossy().to_string())
        .collect();
    println!(
        "▶ importing {} of {} .md files (~{}%) from {docs_dir}",
        subset.len(),
        all.len(),
        percent
    );

    let mut client = ImportServiceClient::connect(addr.clone())
        .await
        .with_context(|| format!("connect ImportService at {addr}"))?;
    println!("✓ connected to daemon ImportService at {addr}");

    let req = ImportMarkdownFilesRequest {
        file_paths: subset.clone(),
        options: Some(ImportOptions {
            collection: String::new(),
            use_filename_as_title: false,
            auto_collection_routing: true,
            exclude_patterns: vec![],
            base_directory: docs_dir.clone(),
            // Skip already-imported documents rather than replacing their
            // subtrees: this check only probes that the import RPC responds, so
            // it has no reason to rewrite a graph it may be sharing.
            replace: false,
            // Walk filters — inert here (this check hands the daemon an explicit,
            // already-collected file list), so they carry their default-on values.
            include_agent_files: false,
            include_hidden: false,
            no_recursion: false,
        }),
    };

    let mut stream = client
        .import_markdown_files(req)
        .await
        .context("ImportMarkdownFiles RPC failed (Unimplemented ⇒ #207 not fixed)")?
        .into_inner();

    let mut last_step = 0;
    let mut total_nodes = 0u32;
    let mut ok_files = 0usize;
    let mut failed = 0usize;
    while let Some(ev) = stream.message().await.context("import stream error")? {
        if ev.step != last_step {
            last_step = ev.step;
            println!("  step {} [{}] {}", ev.step, ev.step_name, ev.message);
        }
        if ev.step == 9 {
            for r in &ev.results {
                if r.success {
                    ok_files += 1;
                    total_nodes += r.nodes_created;
                } else {
                    failed += 1;
                    eprintln!("    ✗ {}: {}", r.file_path, r.error);
                }
            }
        }
    }

    println!(
        "✓ import complete: {ok_files} files OK, {failed} failed, {total_nodes} nodes created"
    );
    if ok_files == 0 {
        bail!("no files imported successfully");
    }
    Ok(())
}
