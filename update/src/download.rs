//! Downloading the package to the update's directory, resuming a partial download.
//!
//! The bytes go to `<dir>/NodeSpace-Sync.pkg.partial`. A download that stops (the Mac sleeps,
//! the network drops, the app quits) leaves the partial file, and the next attempt asks for the
//! rest with a `Range` request; a server that answers the whole file instead starts it over. The
//! finished file is renamed to `NodeSpace-Sync.pkg` only once its SHA-256 is the one the Worker
//! named; a file whose checksum differs is deleted.

use std::io::Read;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::offer::{url_allowed, Offer};
use crate::PACKAGE_FILE;

/// The largest package accepted (the release package with its embedding model is a few hundred
/// MB): a server that keeps sending fills no disk.
pub const MAX_PACKAGE_BYTES: u64 = 2 * 1024 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum DownloadError {
    #[error("the download URL is not allowed")]
    UrlRefused,
    #[error("the download failed: {0}")]
    Http(String),
    #[error("the server answered {0}")]
    Status(u16),
    #[error("the package is larger than {MAX_PACKAGE_BYTES} bytes")]
    TooLarge,
    #[error("the package's SHA-256 is not the published one")]
    ChecksumMismatch,
    #[error("could not write the package: {0}")]
    Io(#[from] std::io::Error),
}

/// Where the partial and the finished package live in `dir`.
pub fn paths(dir: &Path) -> (PathBuf, PathBuf) {
    (
        dir.join(format!("{PACKAGE_FILE}.partial")),
        dir.join(PACKAGE_FILE),
    )
}

/// The SHA-256 of a file, lower-case hex.
pub fn sha256_of(path: &Path) -> std::io::Result<String> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

/// Download `offer`'s package into `dir` (created if missing) and return the finished file. A
/// finished file already there with the right checksum is returned without a request.
pub async fn download(
    client: &reqwest::Client,
    offer: &Offer,
    dir: &Path,
    allow_loopback_http: bool,
) -> Result<PathBuf, DownloadError> {
    if !url_allowed(&offer.url, allow_loopback_http) {
        return Err(DownloadError::UrlRefused);
    }
    tokio::fs::create_dir_all(dir).await?;
    let (partial, finished) = paths(dir);
    if finished.exists() {
        if sha256_of(&finished)? == offer.sha256 {
            return Ok(finished);
        }
        tokio::fs::remove_file(&finished).await?;
    }
    // At most two requests: a resume the server cannot serve (416) starts over once.
    for _ in 0..2 {
        match fetch(client, &offer.url, &partial).await {
            Err(DownloadError::Status(416)) => tokio::fs::remove_file(&partial).await?,
            other => {
                other?;
                break;
            }
        }
    }
    if !partial.exists() {
        return Err(DownloadError::Status(416));
    }
    if sha256_of(&partial)? != offer.sha256 {
        tokio::fs::remove_file(&partial).await?;
        return Err(DownloadError::ChecksumMismatch);
    }
    tokio::fs::rename(&partial, &finished).await?;
    Ok(finished)
}

/// One request: the rest of `partial` when it has bytes, the whole file otherwise.
async fn fetch(client: &reqwest::Client, url: &str, partial: &Path) -> Result<(), DownloadError> {
    let have = tokio::fs::metadata(partial).await.map_or(0, |m| m.len());
    let mut request = client.get(url);
    if have > 0 {
        request = request.header(reqwest::header::RANGE, format!("bytes={have}-"));
    }
    let mut response = request
        .send()
        .await
        .map_err(|e| DownloadError::Http(e.to_string()))?;
    let status = response.status().as_u16();
    let append = match status {
        206 if have > 0 && content_range_start(&response) == Some(have) => true,
        // The whole file: the server ignored the range, or there was nothing to resume.
        200 => false,
        other => return Err(DownloadError::Status(other)),
    };
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .append(append)
        .truncate(!append)
        .open(partial)
        .await?;
    let mut size = if append { have } else { 0 };
    loop {
        let chunk = match response.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(e) => {
                // Keep what arrived, on disk, for the next attempt to resume from.
                file.flush().await?;
                file.sync_all().await?;
                return Err(DownloadError::Http(e.to_string()));
            }
        };
        size += chunk.len() as u64;
        if size > MAX_PACKAGE_BYTES {
            drop(file);
            tokio::fs::remove_file(partial).await?;
            return Err(DownloadError::TooLarge);
        }
        file.write_all(&chunk).await?;
    }
    file.flush().await?;
    file.sync_all().await?;
    Ok(())
}

/// The first byte of a `Content-Range: bytes <start>-<end>/<total>` answer.
fn content_range_start(response: &reqwest::Response) -> Option<u64> {
    let value = response
        .headers()
        .get(reqwest::header::CONTENT_RANGE)?
        .to_str()
        .ok()?;
    let range = value.strip_prefix("bytes ")?;
    range.split('-').next()?.trim().parse().ok()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::version::Version;
    use std::sync::{Arc, Mutex};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    /// How the scripted server answers a request.
    #[derive(Clone, Copy, PartialEq)]
    pub(crate) enum Serve {
        /// Honour a Range request with 206.
        Ranges,
        /// Always send the whole file with 200.
        IgnoreRanges,
        /// Send only the first `n` bytes of a full answer, then close (a dropped connection).
        CutAfter(usize),
        /// Answer 416 to a Range request.
        RefuseRanges,
        /// Answer 404.
        Missing,
    }

    /// A one-file HTTP server on 127.0.0.1; records each request's Range header.
    pub(crate) async fn server(
        file: Vec<u8>,
        serve: Vec<Serve>,
    ) -> (String, Arc<Mutex<Vec<Option<String>>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            for mode in serve {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let mut req = Vec::new();
                let mut buf = [0u8; 1024];
                while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = sock.read(&mut buf).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    req.extend_from_slice(&buf[..n]);
                }
                let text = String::from_utf8_lossy(&req).to_string();
                let range = text
                    .lines()
                    .find(|l| l.to_ascii_lowercase().starts_with("range:"))
                    .map(|l| l[6..].trim().to_string());
                log.lock().unwrap().push(range.clone());
                let start = range
                    .as_deref()
                    .and_then(|r| r.strip_prefix("bytes="))
                    .and_then(|r| r.trim_end_matches('-').parse::<usize>().ok());
                let (head, body): (String, Vec<u8>) = match (mode, start) {
                    (Serve::Missing, _) => ("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n".into(), vec![]),
                    (Serve::RefuseRanges, Some(_)) => (
                        "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\n".into(),
                        vec![],
                    ),
                    (Serve::Ranges, Some(s)) => (
                        format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {s}-{}/{}\r\nContent-Length: {}\r\n",
                            file.len() - 1,
                            file.len(),
                            file.len() - s
                        ),
                        file[s..].to_vec(),
                    ),
                    (Serve::CutAfter(n), _) => (
                        format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n", file.len()),
                        file[..n].to_vec(),
                    ),
                    _ => (
                        format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n", file.len()),
                        file.clone(),
                    ),
                };
                let _ = sock
                    .write_all(format!("{head}Connection: close\r\n\r\n").as_bytes())
                    .await;
                let _ = sock.write_all(&body).await;
                let _ = sock.shutdown().await;
            }
        });
        (
            format!(
                "http://127.0.0.1:{}/v0.1.21/NodeSpace-Sync.pkg",
                addr.port()
            ),
            seen,
        )
    }

    fn package() -> Vec<u8> {
        (0..200_000u32).map(|i| (i % 251) as u8).collect()
    }

    fn offer(url: &str, bytes: &[u8]) -> Offer {
        let mut h = Sha256::new();
        h.update(bytes);
        Offer {
            version: Version::parse("0.1.21").unwrap(),
            url: url.to_string(),
            sha256: h.finalize().iter().map(|b| format!("{b:02x}")).collect(),
            full_installer: false,
        }
    }

    #[tokio::test]
    async fn downloads_checks_and_names_the_package() {
        let pkg = package();
        let (url, seen) = server(pkg.clone(), vec![Serve::Ranges]).await;
        let dir = tempfile::tempdir().unwrap();
        let got = download(
            &reqwest::Client::new(),
            &offer(&url, &pkg),
            dir.path(),
            true,
        )
        .await
        .unwrap();
        assert_eq!(got, dir.path().join("NodeSpace-Sync.pkg"));
        assert_eq!(std::fs::read(&got).unwrap(), pkg);
        assert!(!paths(dir.path()).0.exists(), "no partial file is left");
        assert_eq!(*seen.lock().unwrap(), vec![None]);
    }

    #[tokio::test]
    async fn a_dropped_download_resumes_where_it_stopped() {
        let pkg = package();
        let (url, seen) = server(pkg.clone(), vec![Serve::CutAfter(70_000), Serve::Ranges]).await;
        let dir = tempfile::tempdir().unwrap();
        let o = offer(&url, &pkg);
        let client = reqwest::Client::new();
        assert!(download(&client, &o, dir.path(), true).await.is_err());
        assert_eq!(
            std::fs::metadata(paths(dir.path()).0).unwrap().len(),
            70_000
        );
        let got = download(&client, &o, dir.path(), true).await.unwrap();
        assert_eq!(std::fs::read(got).unwrap(), pkg);
        assert_eq!(
            *seen.lock().unwrap(),
            vec![None, Some("bytes=70000-".to_string())]
        );
    }

    #[tokio::test]
    async fn a_server_that_ignores_the_range_starts_the_file_over() {
        let pkg = package();
        let (url, _) = server(pkg.clone(), vec![Serve::IgnoreRanges]).await;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(paths(dir.path()).0, b"stale bytes of another attempt").unwrap();
        let got = download(
            &reqwest::Client::new(),
            &offer(&url, &pkg),
            dir.path(),
            true,
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(got).unwrap(), pkg);
    }

    #[tokio::test]
    async fn a_refused_range_starts_over_once() {
        let pkg = package();
        let (url, seen) = server(pkg.clone(), vec![Serve::RefuseRanges, Serve::Ranges]).await;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(paths(dir.path()).0, vec![0u8; 300_000]).unwrap();
        let got = download(
            &reqwest::Client::new(),
            &offer(&url, &pkg),
            dir.path(),
            true,
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(got).unwrap(), pkg);
        assert_eq!(
            *seen.lock().unwrap(),
            vec![Some("bytes=300000-".to_string()), None]
        );
    }

    #[tokio::test]
    async fn a_package_with_another_checksum_is_refused_and_deleted() {
        let pkg = package();
        let (url, _) = server(pkg.clone(), vec![Serve::Ranges]).await;
        let dir = tempfile::tempdir().unwrap();
        let mut o = offer(&url, &pkg);
        o.sha256 = "0".repeat(64);
        let err = download(&reqwest::Client::new(), &o, dir.path(), true)
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::ChecksumMismatch), "{err}");
        let (partial, finished) = paths(dir.path());
        assert!(!partial.exists() && !finished.exists());
    }

    #[tokio::test]
    async fn a_finished_package_with_the_right_checksum_is_not_downloaded_again() {
        let pkg = package();
        let (url, seen) = server(pkg.clone(), vec![]).await;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(paths(dir.path()).1, &pkg).unwrap();
        download(
            &reqwest::Client::new(),
            &offer(&url, &pkg),
            dir.path(),
            true,
        )
        .await
        .unwrap();
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_finished_package_with_another_checksum_is_downloaded_again() {
        let pkg = package();
        let (url, seen) = server(pkg.clone(), vec![Serve::Ranges]).await;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(paths(dir.path()).1, b"an older download").unwrap();
        let done = download(
            &reqwest::Client::new(),
            &offer(&url, &pkg),
            dir.path(),
            true,
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(done).unwrap(), pkg);
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn an_error_answer_and_a_plain_http_url_are_refused() {
        let pkg = package();
        let (url, _) = server(pkg.clone(), vec![Serve::Missing]).await;
        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let err = download(&client, &offer(&url, &pkg), dir.path(), true)
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::Status(404)), "{err}");
        let err = download(&client, &offer(&url, &pkg), dir.path(), false)
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::UrlRefused), "{err}");
    }
}
