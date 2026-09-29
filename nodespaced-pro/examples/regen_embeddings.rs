//! Trigger embedding (re)generation for a list of node ids via the daemon's
//! EmbeddingsService. Sync-PULLED nodes get no "stale embedding marker" (those are
//! created only on local node-create/import), so a pull-only daemon never
//! backfills their embeddings. This calls `RegenerateEmbedding(node_id)` for each
//! id — which queues the node's root for embedding — so the processor generates +
//! pushes the missing vectors.
//!
//! Usage: regen_embeddings <grpc_addr> <node_ids_file>   (one id per line)

use anyhow::{Context, Result};
use nodespace_daemon::nodespace::RegenerateEmbeddingRequest;
use nodespace_daemon::EmbeddingsServiceClient;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let addr = args
        .get(1)
        .cloned()
        .unwrap_or_else(|| "http://[::1]:50071".into());
    let ids_file = args
        .get(2)
        .context("usage: regen_embeddings <grpc_addr> <node_ids_file>")?;

    let ids: Vec<String> = std::fs::read_to_string(ids_file)
        .with_context(|| format!("read {ids_file}"))?
        .lines()
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect();
    println!("▶ {} node ids to (re)generate", ids.len());

    let mut client = EmbeddingsServiceClient::connect(addr.clone())
        .await
        .with_context(|| format!("connect EmbeddingsService at {addr}"))?;
    println!("✓ connected to daemon EmbeddingsService at {addr}");

    let (mut ok, mut notfound, mut err) = (0usize, 0usize, 0usize);
    for (i, id) in ids.iter().enumerate() {
        match client
            .regenerate_embedding(RegenerateEmbeddingRequest {
                node_id: id.clone(),
            })
            .await
        {
            Ok(_) => ok += 1,
            Err(s) if s.code() == tonic::Code::NotFound => notfound += 1,
            Err(s) => {
                err += 1;
                if err <= 5 {
                    eprintln!("  ✗ {id}: {}", s.message());
                }
            }
        }
        if (i + 1) % 500 == 0 {
            println!(
                "  queued {}/{} (ok={ok} notfound={notfound} err={err})",
                i + 1,
                ids.len()
            );
        }
    }
    println!("✓ done queuing: ok={ok} notfound={notfound} err={err}");
    Ok(())
}
