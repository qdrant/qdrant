use std::io::Read;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use cancel::CancellationToken;
use collection::shards::shard_holder::recovery_guard::RecoveryProgressHandle;
use common::tar_unpack::tar_unpack_reader;
use futures::{StreamExt as _, TryStreamExt as _};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::time::{Instant, Sleep};
use tokio_util::io::StreamReader;
use url::Url;

use crate::StorageError;
use crate::content_manager::errors::error_with_causes;

/// Timeout for stream reads - if no data is received within this duration, the download fails.
const STREAM_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// Timeout for receiving response headers. A server that accepts the connection but never
/// responds (e.g. a handler blocked on a lock) would otherwise stall the download forever,
/// as `STREAM_READ_TIMEOUT` only covers the response body.
const RESPONSE_TIMEOUT: Duration = STREAM_READ_TIMEOUT;

/// Read buffer between the HTTP body and the tar unpacker, so the unpacker
/// doesn't block on the async runtime for every small read.
const STREAM_READ_BUFFER_SIZE: usize = 4 * 1024 * 1024;

/// An async reader wrapper that times out if no data is received within a specified duration.
///
/// This implements an inactivity timeout - the timeout resets each time data is successfully read.
/// If the underlying reader returns `Pending` for too long without making progress, the read
/// will fail with `io::ErrorKind::TimedOut`.
struct TimeoutReader<R> {
    inner: Pin<Box<R>>,
    sleep: Pin<Box<Sleep>>,
    timeout: Duration,
}

impl<R> TimeoutReader<R> {
    fn new(inner: R, timeout: Duration) -> Self {
        Self {
            inner: Box::pin(inner),
            sleep: Box::pin(tokio::time::sleep(timeout)),
            timeout,
        }
    }
}

impl<R: AsyncRead> AsyncRead for TimeoutReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        // Safe to get &mut self because TimeoutReader is Unpin
        // (all fields are Unpin: Pin<Box<_>> is Unpin, Duration is Unpin)
        let this = &mut *self;
        let filled_before = buf.filled().len();

        // First, try to read from the inner reader
        match this.inner.as_mut().poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                // If we read some data, reset the timeout
                if buf.filled().len() > filled_before {
                    this.sleep.as_mut().reset(Instant::now() + this.timeout);
                }
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => {
                // Inner is not ready, check if timeout has expired
                // This also registers the sleep's waker so we wake up on timeout
                if this.sleep.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "stream read timeout: no data received within timeout period",
                    )));
                }
                Poll::Pending
            }
        }
    }
}

/// A sync Read wrapper that checks a cancellation token before each read.
struct CancellableReader<R> {
    inner: R,
    cancel: CancellationToken,
}

impl<R> CancellableReader<R> {
    fn new(inner: R, cancel: CancellationToken) -> Self {
        Self { inner, cancel }
    }
}

impl<R: Read> Read for CancellableReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.cancel.is_cancelled() {
            return Err(std::io::Error::other("download cancelled"));
        }
        self.inner.read(buf)
    }
}

/// A sync Read wrapper that remembers why a read failed.
///
/// `tar` reports a failed read as a failure to unpack a file, or to read the next one.
/// So a lost connection would look like a problem with the disk or the archive.
struct ErrorRecordingReader<R> {
    inner: R,
    /// Failed read, with all its causes
    error: Option<String>,
}

impl<R> ErrorRecordingReader<R> {
    fn new(inner: R) -> Self {
        Self { inner, error: None }
    }
}

impl<R: Read> Read for ErrorRecordingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.inner.read(buf).inspect_err(|err| {
            self.error = Some(error_with_causes(err));
        })
    }
}

/// A sync Read wrapper that counts the data and computes its SHA-256 hash as it's read.
struct HashingReader<R> {
    inner: R,
    hasher: Option<Sha256>,
    bytes: u64,
}

impl<R> HashingReader<R> {
    fn new(inner: R, compute_hash: bool) -> Self {
        Self {
            inner,
            hasher: compute_hash.then(Sha256::new),
            bytes: 0,
        }
    }

    fn finalize(self) -> UnpackedTar {
        let Self {
            inner: _,
            hasher,
            bytes,
        } = self;

        let hash = hasher.map(|h| {
            let hash = h.finalize();
            hash.iter().map(|b| format!("{b:02x}")).collect()
        });

        UnpackedTar { hash, bytes }
    }
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if let Some(ref mut hasher) = self.hasher {
            hasher.update(&buf[..n]);
        }
        self.bytes += n as u64;
        Ok(n)
    }
}

/// A tar file that was unpacked while it was downloaded, see [`unpack_tar_response`]
#[derive(Debug)]
pub struct UnpackedTar {
    /// SHA-256 hash of the tar file as a hex string, if it was requested
    pub hash: Option<String>,
    /// Size of the tar file
    pub bytes: u64,
}

/// Download and unpack a tar file in streaming fashion without saving to disk first.
///
/// This function streams the HTTP response directly into the tar extractor,
/// avoiding the need to store the entire tar file on disk before extraction.
///
/// # Cancel safety
///
/// This function is cancel safe. If cancelled, the cancellation token will be triggered
/// and the download will be interrupted at the next read operation.
///
/// # Arguments
///
/// * `client` - The reqwest HTTP client to use for the download
/// * `url` - The URL to download the tar file from
/// * `target_dir` - The directory to extract the tar contents into
/// * `compute_checksum` - If true, compute and return the SHA-256 hash of the downloaded data
/// * `recovery_progress` - If set, count the downloaded bytes into this recovery progress
///
/// # Returns
///
/// Returns `Ok(Some(hash))` if `compute_checksum` is true, `Ok(None)` otherwise.
/// Returns a `StorageError` if the download or extraction fails.
pub async fn download_and_unpack_tar(
    client: &reqwest::Client,
    url: &Url,
    target_dir: &Path,
    compute_checksum: bool,
    recovery_progress: Option<RecoveryProgressHandle>,
) -> Result<Option<String>, StorageError> {
    download_and_unpack_tar_with_response_timeout(
        client,
        url,
        target_dir,
        compute_checksum,
        recovery_progress,
        RESPONSE_TIMEOUT,
    )
    .await
}

async fn download_and_unpack_tar_with_response_timeout(
    client: &reqwest::Client,
    url: &Url,
    target_dir: &Path,
    compute_checksum: bool,
    recovery_progress: Option<RecoveryProgressHandle>,
    response_timeout: Duration,
) -> Result<Option<String>, StorageError> {
    log::debug!(
        "Streaming tar download from {url} to {}",
        target_dir.display()
    );

    let response = send_request(client.get(url.clone()), url, response_timeout).await?;

    if !response.status().is_success() {
        return Err(StorageError::bad_input(format!(
            "Failed to download tar from {url}: status - {}",
            response.status()
        )));
    }

    let UnpackedTar { hash, bytes: _ } = unpack_tar_response(
        response,
        target_dir,
        compute_checksum,
        recovery_progress,
        STREAM_READ_TIMEOUT,
    )
    .await?;

    log::debug!(
        "Successfully unpacked tar from {url} to {}",
        target_dir.display()
    );

    Ok(hash)
}

/// Send a request, and fail if the server doesn't start to respond within `timeout`.
pub async fn send_request(
    request: reqwest::RequestBuilder,
    url: &Url,
    timeout: Duration,
) -> Result<reqwest::Response, StorageError> {
    let response = tokio::time::timeout(timeout, request.send())
        .await
        .map_err(|_| {
            StorageError::timeout(timeout, format!("waiting for response from {url}"))
        })??;

    Ok(response)
}

/// Unpack a tar file from the response body while it's downloaded, without saving it to disk first.
///
/// Fails if no data is received for `read_timeout`.
///
/// # Cancel safety
///
/// This function is cancel safe, see [`download_and_unpack_tar`].
pub async fn unpack_tar_response(
    response: reqwest::Response,
    target_dir: &Path,
    compute_checksum: bool,
    recovery_progress: Option<RecoveryProgressHandle>,
    read_timeout: Duration,
) -> Result<UnpackedTar, StorageError> {
    let target_dir = target_dir.to_path_buf();

    let stream = response
        .bytes_stream()
        .inspect_ok(move |bytes| {
            if let Some(recovery_progress) = &recovery_progress {
                recovery_progress.lock().add_bytes(bytes.len());
            }
        })
        .map_err(std::io::Error::other)
        .peekable();

    let mut stream = Box::pin(stream);

    // Wait for the first data before starting the blocking task. The server may need minutes to
    // create a snapshot, and API handlers run on runtimes with only a few blocking threads.
    // If the server fails, the task gets the error when it reads the stream.
    let _ = tokio::time::timeout(read_timeout, stream.as_mut().peek())
        .await
        .map_err(|_| StorageError::timeout(read_timeout, "waiting for the first snapshot data"))?;

    // Use spawn_cancel_on_drop to ensure the blocking task is cancelled when the future is dropped
    cancel::blocking::spawn_cancel_on_drop(move |cancel| {
        // The stream ends if the task is cancelled.
        // Otherwise, a read that waits for data would keep the thread and the connection
        // until the timeout.
        let stream = stream.take_until(cancel.clone().cancelled_owned());

        // Convert the stream into an AsyncRead
        let stream_reader = StreamReader::new(stream);

        // Wrap with timeout to detect stalled downloads
        let async_reader = TimeoutReader::new(stream_reader, read_timeout);

        // SyncIoBridge converts an AsyncRead into a sync Read
        // It must be used within a tokio runtime context (spawn_blocking provides this)
        let sync_reader = tokio_util::io::SyncIoBridge::new(async_reader);
        let sync_reader = std::io::BufReader::with_capacity(STREAM_READ_BUFFER_SIZE, sync_reader);

        // Wrap the reader with cancellation support.
        //
        // Ending the stream (stream.take_until(...) above) looks like the end of the file.
        // CancellableReader fails with an explicit error instead, and skips buffered data
        // that might still be in BufReader.
        let cancellable_reader = CancellableReader::new(sync_reader, cancel);

        // Wrap the reader to report failed reads
        let mut error_reader = ErrorRecordingReader::new(cancellable_reader);

        // Wrap the reader with optional hashing
        let hashing_reader = HashingReader::new(&mut error_reader, compute_checksum);

        let result = tar_unpack_reader(hashing_reader, &target_dir).and_then(|mut reader| {
            // Drain any remaining bytes to ensure the full stream is hashed and counted,
            // and that the download fails if the connection breaks before its end.
            // Tar files have trailing padding that Archive doesn't read.
            std::io::copy(&mut reader, &mut std::io::sink())?;
            Ok(reader.finalize())
        });

        result.map_err(|err| {
            let description = match error_reader.error {
                Some(read_error) => format!("Failed to download tar archive: {read_error}"),
                None => format!("Failed to unpack tar archive: {}", error_with_causes(&err)),
            };

            StorageError::service_error(description)
        })
    })
    .await
    .map_err(|e| StorageError::service_error(format!("Download task failed: {e}")))?
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use collection::shards::transfer::RecoveryStage;
    use common::ambient;
    use futures::FutureExt as _;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    #[tokio::test]
    async fn test_download_and_unpack_tar() {
        let _scope = ambient::async_test_guard();
        let mut server = mockito::Server::new_async().await;
        server
            .mock("GET", "/test-shard.snapshot")
            .with_body(include_bytes!("./test-shard.snapshot"))
            .create();
        let url = Url::parse(&format!("{}/test-shard.snapshot", server.url())).unwrap();

        let client = reqwest::Client::new();
        let temp_dir = tempfile::tempdir().unwrap();

        let hash = download_and_unpack_tar(&client, &url, temp_dir.path(), true, None)
            .await
            .unwrap();

        let hash = hash.expect("Hash should be computed");

        // Verify the expected hash
        assert_eq!(
            hash,
            "5d94eac5c1ede3994a28bc406120046c37370d5d45b489a0d2252531b4e3e1f2",
        );

        // Verify content was extracted
        let entries: Vec<_> = fs_err::read_dir(temp_dir.path())
            .unwrap()
            .map(|res| res.unwrap().file_name().to_string_lossy().to_string())
            .collect();

        assert!(entries.contains(&"wal".to_string()));
    }

    #[tokio::test]
    async fn test_download_and_unpack_tar_reports_transfer_in_comment() {
        let _scope = ambient::async_test_guard();
        let mut server = mockito::Server::new_async().await;
        server
            .mock("GET", "/test-shard.snapshot")
            .with_body(include_bytes!("./test-shard.snapshot"))
            .create();
        let url = Url::parse(&format!("{}/test-shard.snapshot", server.url())).unwrap();

        let client = reqwest::Client::new();
        let temp_dir = tempfile::tempdir().unwrap();

        let recovery_progress = RecoveryProgressHandle::default();
        recovery_progress
            .lock()
            .set_stage(RecoveryStage::Downloading);

        download_and_unpack_tar(
            &client,
            &url,
            temp_dir.path(),
            true,
            Some(recovery_progress.clone()),
        )
        .await
        .unwrap();

        // Comment must include the bytes transferred and the transfer rate, both human formatted
        let comment = recovery_progress.lock().format_comment().unwrap();
        let (stage, transfer) = comment.split_once(" | ").unwrap();
        assert!(stage.starts_with("downloading ("), "{comment}");
        let (bytes, rate) = transfer.split_once(", ").unwrap();
        // The snapshot is 10240 bytes
        assert_eq!(bytes, "10.00 KiB transferred", "{comment}");
        let (value, unit) = rate.strip_suffix("/s").unwrap().split_once(' ').unwrap();
        assert!(value.parse::<f64>().unwrap() > 0.0, "{comment}");
        assert!(["B", "KiB", "MiB", "GiB"].contains(&unit), "{comment}");
    }

    #[tokio::test]
    async fn test_download_and_unpack_tar_times_out_without_response() {
        // Accept connections, but never respond
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _server = tokio::spawn(async move {
            let mut connections = Vec::new();
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                connections.push(socket);
            }
        });

        let url = Url::parse(&format!("http://{addr}/test-shard.snapshot")).unwrap();
        let temp_dir = tempfile::tempdir().unwrap();
        // Short timeout only for this test; happy-path tests use the production value.
        let response_timeout = Duration::from_millis(100);

        let result = tokio::time::timeout(
            Duration::from_secs(10),
            download_and_unpack_tar_with_response_timeout(
                &reqwest::Client::new(),
                &url,
                temp_dir.path(),
                false,
                None,
                response_timeout,
            ),
        )
        .await
        .expect("download must time out on its own");

        assert!(
            matches!(result, Err(StorageError::Timeout { .. })),
            "{result:?}",
        );
    }

    /// Serve a response that stops after `sent` bytes.
    ///
    /// Returns the response, and a future that completes when the client closes the connection.
    async fn stalled_response(sent: usize) -> (reqwest::Response, impl Future<Output = ()>) {
        let snapshot = include_bytes!("./test-shard.snapshot");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                snapshot.len()
            );
            socket.write_all(headers.as_bytes()).await.unwrap();
            socket.write_all(&snapshot[..sent]).await.unwrap();

            // Reads the request, then waits until the connection is closed
            let mut buf = [0u8; 1024];
            while matches!(socket.read(&mut buf).await, Ok(1..)) {}
        });

        let response = reqwest::get(url).await.unwrap();
        (response, server.map(|result| result.unwrap()))
    }

    #[tokio::test]
    async fn test_unpack_tar_response_reports_read_timeout() {
        let _scope = ambient::async_test_guard();

        // Before the first data, and in the middle of a file
        for (sent, expected) in [
            (0, "waiting for the first snapshot data"),
            (3000, "Failed to download tar archive: stream read timeout"),
        ] {
            let (response, _closed) = stalled_response(sent).await;
            let temp_dir = tempfile::tempdir().unwrap();

            let timeout = Duration::from_millis(100);
            let err = unpack_tar_response(response, temp_dir.path(), false, None, timeout)
                .await
                .unwrap_err()
                .to_string();

            assert!(err.contains(expected), "{err}");
        }
    }

    #[tokio::test]
    async fn test_cancelled_unpack_tar_response_closes_connection() {
        let _scope = ambient::async_test_guard();
        let (response, closed) = stalled_response(3000).await;
        let temp_dir = tempfile::tempdir().unwrap();

        let unpack = unpack_tar_response(
            response,
            temp_dir.path(),
            false,
            None,
            Duration::from_secs(300),
        );
        tokio::time::timeout(Duration::from_millis(200), unpack)
            .await
            .expect_err("the response never ends");

        tokio::time::timeout(Duration::from_secs(10), closed)
            .await
            .expect("cancelled download must close the connection");
    }

    #[tokio::test]
    async fn test_async_cancellation() {
        let _scope = ambient::async_test_guard();
        let is_finished: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
        let is_finished_clone = is_finished.clone();

        let stream = futures::stream::iter(0..100).then(|_| async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Ok::<std::io::Cursor<Vec<u8>>, std::io::Error>(std::io::Cursor::new(vec![1u8]))
        });
        let stream_reader = StreamReader::new(stream);

        let async_reader = TimeoutReader::new(stream_reader, STREAM_READ_TIMEOUT);

        // Use spawn_cancel_on_drop to ensure the blocking task is canceled when the future is dropped
        let handler = async {
            cancel::blocking::spawn_cancel_on_drop(move |cancel| {
                // SyncIoBridge converts an AsyncRead into a sync Read
                // It must be used within a tokio runtime context (spawn_blocking provides this)
                let sync_reader = tokio_util::io::SyncIoBridge::new(async_reader);

                // Wrap the reader with cancellation support
                let mut cancellable_reader = CancellableReader::new(sync_reader, cancel);

                let mut buf = [0u8; 8192];

                loop {
                    let res = cancellable_reader.read(&mut buf);
                    if res.is_err() {
                        break;
                    }
                }

                is_finished.store(true, std::sync::atomic::Ordering::SeqCst);
            })
            .await
        };

        tokio::select! {
            _ = handler => {
                // Task finished on its own, which is unexpected in this test

            }
             _ = tokio::time::sleep(Duration::from_millis(50)) => {
                // Timeout waiting for task to finish, which means cancellation likely failed
                eprintln!("Cancelled");
            }
        }

        // Check that the task was stopped.
        tokio::time::timeout(Duration::from_millis(100), async {
            while !is_finished_clone.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("Task was not cancelled properly");
    }
}
