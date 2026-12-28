//! Downloading the package to the update's directory, resuming a partial download.
//!
//! The bytes go to `<dir>/NodeSpace-Sync.pkg.partial`. A download that stops (the Mac sleeps,
//! the network drops, the app quits, the caller cancels) leaves the partial file, and the next
//! attempt asks for the rest with a `Range` request; a server that answers the whole file
//! instead starts it over. The finished file is renamed to `NodeSpace-Sync.pkg` only once its
//! SHA-256 is the one the Worker named; a file whose checksum differs is deleted. A redirect is
//! followed only to another allowed URL (https), so the bytes never travel in the clear.

use std::io::Read;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

use crate::offer::{url_allowed, Offer};
use crate::PACKAGE_FILE;

/// The largest package accepted (the release package with its embedding model is a few hundred
/// MB): a server that keeps sending fills no disk.
pub const MAX_PACKAGE_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// How many redirects are followed.
const MAX_REDIRECTS: usize = 5;

/// Told how far the download is: bytes on disk so far, and the whole size when the server
/// said it.
pub type Progress<'a> = &'a (dyn Fn(u64, Option<u64>) + Send + Sync);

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
    #[error("the download was stopped; it resumes next time")]
    Cancelled,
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

/// The client: rustls, and redirects followed only to an allowed URL.
fn client(allow_loopback_http: bool) -> Result<reqwest::Client, DownloadError> {
    let policy = reqwest::redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() >= MAX_REDIRECTS {
            attempt.error("too many redirects")
        } else if url_allowed(attempt.url().as_str(), allow_loopback_http) {
            attempt.follow()
        } else {
            attempt.error("a redirect to a URL that is not https")
        }
    });
    // No compressed transfer: the package is checksummed and resumed by byte range, so its bytes
    // must arrive as sent and its length must be known up front.
    reqwest::Client::builder()
        .no_gzip()
        .no_brotli()
        .redirect(policy)
        .build()
        .map_err(|e| DownloadError::Http(e.to_string()))
}

/// Download `offer`'s package into `dir` (created if missing) and return the finished file. A
/// finished file already there with the right checksum is returned without a request.
pub async fn download(
    offer: &Offer,
    dir: &Path,
    allow_loopback_http: bool,
    progress: Progress<'_>,
    cancel: &CancellationToken,
) -> Result<PathBuf, DownloadError> {
    if !url_allowed(&offer.url, allow_loopback_http) {
        return Err(DownloadError::UrlRefused);
    }
    tokio::fs::create_dir_all(dir).await?;
    // Only its owner may write here: the root step installs a package only from a directory its
    // owner owns and nobody else can write to.
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).await?;
    }
    let (partial, finished) = paths(dir);
    if finished.exists() {
        if sha256_of(&finished)? == offer.sha256 {
            return Ok(finished);
        }
        tokio::fs::remove_file(&finished).await?;
    }
    let client = client(allow_loopback_http)?;
    // At most two requests: a resume the server cannot serve (416) starts over once.
    for _ in 0..2 {
        match fetch(&client, &offer.url, &partial, progress, cancel).await {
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

/// One request: the rest of `partial` when it has bytes, the whole file otherwise. A 206 must
/// start where the partial file ends.
async fn fetch(
    client: &reqwest::Client,
    url: &str,
    partial: &Path,
    progress: Progress<'_>,
    cancel: &CancellationToken,
) -> Result<(), DownloadError> {
    let have = tokio::fs::metadata(partial).await.map_or(0, |m| m.len());
    let mut request = client.get(url);
    if have > 0 {
        request = request.header(reqwest::header::RANGE, format!("bytes={have}-"));
    }
    let mut response = tokio::select! {
        biased;
        () = cancel.cancelled() => return Err(DownloadError::Cancelled),
        sent = request.send() => sent.map_err(|e| DownloadError::Http(e.to_string()))?,
    };
    let status = response.status().as_u16();
    let append = match status {
        206 if have > 0 && content_range_start(&response) == Some(have) => true,
        // The whole file: the server ignored the range, or there was nothing to resume.
        200 => false,
        other => return Err(DownloadError::Status(other)),
    };
    let total = response
        .content_length()
        .map(|rest| if append { rest + have } else { rest });
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .append(append)
        .truncate(!append)
        .open(partial)
        .await?;
    let mut size = if append { have } else { 0 };
    progress(size, total);
    loop {
        let next = tokio::select! {
            biased;
            () = cancel.cancelled() => None,
            chunk = response.chunk() => Some(chunk),
        };
        let chunk = match next {
            Some(Ok(Some(chunk))) => chunk,
            Some(Ok(None)) => break,
            stopped => {
                // Keep what arrived, on disk, for the next attempt to resume from.
                file.flush().await?;
                file.sync_all().await?;
                return Err(match stopped {
                    Some(Err(e)) => DownloadError::Http(e.to_string()),
                    _ => DownloadError::Cancelled,
                });
            }
        };
        size += chunk.len() as u64;
        if size > MAX_PACKAGE_BYTES {
            drop(file);
            tokio::fs::remove_file(partial).await?;
            return Err(DownloadError::TooLarge);
        }
        file.write_all(&chunk).await?;
        progress(size, total);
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

    /// The package download asks for the bytes as they are: no Accept-Encoding, even when
    /// another crate in the same build turns reply decompression on.
    #[tokio::test]
    async fn the_download_client_does_not_ask_for_compressed_replies() {
        use tokio::io::AsyncWriteExt;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let head = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let n = sock.read(&mut buf).await.unwrap();
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await;
            String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase()
        });
        let c = client(true).unwrap();
        let resp = c.get(format!("http://{addr}")).send().await.unwrap();
        assert_eq!(resp.content_length(), Some(2));
        let head = head.await.unwrap();
        assert!(!head.contains("accept-encoding"), "{head}");
    }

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
        /// Answer a Range request with 206 from byte 0 (a Content-Range that does not start
        /// where the partial file ends).
        WrongStart,
        /// Answer 302 to the given URL.
        RedirectTo(&'static str),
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
                    (Serve::RedirectTo(to), _) => (
                        format!("HTTP/1.1 302 Found\r\nLocation: {to}\r\nContent-Length: 0\r\n"),
                        vec![],
                    ),
                    (Serve::WrongStart, Some(_)) => (
                        format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-{}/{}\r\nContent-Length: {}\r\n",
                            file.len() - 1,
                            file.len(),
                            file.len()
                        ),
                        file.clone(),
                    ),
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
        }
    }

    /// `download` with no progress report and no cancellation.
    pub(crate) async fn get(
        offer: &Offer,
        dir: &Path,
        allow: bool,
    ) -> Result<PathBuf, DownloadError> {
        download(offer, dir, allow, &|_, _| {}, &CancellationToken::new()).await
    }

    #[tokio::test]
    async fn the_download_directory_is_its_owners_alone() {
        use std::os::unix::fs::PermissionsExt;
        let pkg = package();
        let (url, _) = server(pkg.clone(), vec![Serve::Ranges]).await;
        let parent = tempfile::tempdir().unwrap();
        let dir = parent.path().join("0.1.20");
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o775)).unwrap();
        get(&offer(&url, &pkg), &dir, true).await.unwrap();
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o7777;
        assert_eq!(mode, 0o700);
    }

    #[tokio::test]
    async fn downloads_checks_and_names_the_package() {
        let pkg = package();
        let (url, seen) = server(pkg.clone(), vec![Serve::Ranges]).await;
        let dir = tempfile::tempdir().unwrap();
        let got = get(&offer(&url, &pkg), dir.path(), true).await.unwrap();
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
        assert!(get(&o, dir.path(), true).await.is_err());
        assert_eq!(
            std::fs::metadata(paths(dir.path()).0).unwrap().len(),
            70_000
        );
        let got = get(&o, dir.path(), true).await.unwrap();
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
        let got = get(&offer(&url, &pkg), dir.path(), true).await.unwrap();
        assert_eq!(std::fs::read(got).unwrap(), pkg);
    }

    #[tokio::test]
    async fn a_refused_range_starts_over_once() {
        let pkg = package();
        let (url, seen) = server(pkg.clone(), vec![Serve::RefuseRanges, Serve::Ranges]).await;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(paths(dir.path()).0, vec![0u8; 300_000]).unwrap();
        let got = get(&offer(&url, &pkg), dir.path(), true).await.unwrap();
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
        let err = get(&o, dir.path(), true).await.unwrap_err();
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
        get(&offer(&url, &pkg), dir.path(), true).await.unwrap();
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_finished_package_with_another_checksum_is_downloaded_again() {
        let pkg = package();
        let (url, seen) = server(pkg.clone(), vec![Serve::Ranges]).await;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(paths(dir.path()).1, b"an older download").unwrap();
        let done = get(&offer(&url, &pkg), dir.path(), true).await.unwrap();
        assert_eq!(std::fs::read(done).unwrap(), pkg);
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn an_error_answer_and_a_plain_http_url_are_refused() {
        let pkg = package();
        let (url, _) = server(pkg.clone(), vec![Serve::Missing]).await;
        let dir = tempfile::tempdir().unwrap();
        let err = get(&offer(&url, &pkg), dir.path(), true).await.unwrap_err();
        assert!(matches!(err, DownloadError::Status(404)), "{err}");
        let err = get(&offer(&url, &pkg), dir.path(), false)
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::UrlRefused), "{err}");
    }

    #[tokio::test]
    async fn a_206_that_does_not_start_where_the_partial_ends_is_refused_and_the_partial_kept() {
        let pkg = package();
        let (url, _) = server(pkg.clone(), vec![Serve::WrongStart]).await;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(paths(dir.path()).0, &pkg[..1000]).unwrap();
        let err = get(&offer(&url, &pkg), dir.path(), true).await.unwrap_err();
        assert!(matches!(err, DownloadError::Status(206)), "{err}");
        assert_eq!(std::fs::read(paths(dir.path()).0).unwrap(), &pkg[..1000]);
    }

    #[tokio::test]
    async fn a_redirect_to_plain_http_is_not_followed() {
        let pkg = package();
        let (target, seen_target) = server(pkg.clone(), vec![Serve::Ranges]).await;
        let elsewhere: &'static str =
            Box::leak(target.replace("127.0.0.1", "localhost").into_boxed_str());
        let (url, _) = server(pkg.clone(), vec![Serve::RedirectTo(elsewhere)]).await;
        let dir = tempfile::tempdir().unwrap();
        // Loopback http is allowed for the offer itself, and only for 127.0.0.1: the redirect
        // goes to http://localhost, which is neither https nor that.
        let err = get(&offer(&url, &pkg), dir.path(), true).await.unwrap_err();
        assert!(matches!(err, DownloadError::Http(_)), "{err}");
        assert!(seen_target.lock().unwrap().is_empty());
        // A redirect to an allowed URL is followed.
        let (url, _) = server(
            pkg.clone(),
            vec![Serve::RedirectTo(Box::leak(target.into_boxed_str()))],
        )
        .await;
        let got = get(&offer(&url, &pkg), dir.path(), true).await.unwrap();
        assert_eq!(std::fs::read(got).unwrap(), pkg);
    }

    #[tokio::test]
    async fn progress_is_reported_and_a_cancel_keeps_what_arrived() {
        let pkg = package();
        let (url, _) = server(pkg.clone(), vec![Serve::Ranges]).await;
        let dir = tempfile::tempdir().unwrap();
        let seen = std::sync::Mutex::new(Vec::new());
        let report = |done: u64, total: Option<u64>| seen.lock().unwrap().push((done, total));
        download(
            &offer(&url, &pkg),
            dir.path(),
            true,
            &report,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        let seen = seen.into_inner().unwrap();
        assert_eq!(
            seen.last(),
            Some(&(pkg.len() as u64, Some(pkg.len() as u64)))
        );
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(paths(dir.path()).0, &pkg[..500]).unwrap();
        let err = download(&offer(&url, &pkg), dir.path(), true, &|_, _| {}, &cancelled)
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::Cancelled), "{err}");
        assert_eq!(std::fs::metadata(paths(dir.path()).0).unwrap().len(), 500);
    }
}
