use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::net::TcpStream;
use std::net::ToSocketAddrs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use crate::client::ClientContext;
use crate::message::server::MessageFactory;
use crate::trace;
use crate::types::{Download, DownloadStatus};
use crate::utils::md5::md5;
use crate::utils::path::{PART_SUFFIX, expand_tilde, safe_name};

/// Read in 64 KiB slices: an eighth of the syscalls of the 8 KiB reads before,
/// and what a fast peer fills per read. slskd reads 256 KiB, Nicotine+ ~50 KiB.
const READ_BUFFER_SIZE: usize = 64 * 1024;
const CANCEL_POLL: Duration = Duration::from_secs(1);
const STALL_DEADLINE: Duration = Duration::from_secs(30);
/// How long a transfer waits for another to let go of the same `.part`. One
/// told to stop does so within [`CANCEL_POLL`].
const PART_PATIENCE: Duration = Duration::from_secs(5);
/// How much of a file's name its `.part` keeps.
const PART_NAME_BYTES: usize = 200;
/// Bytes between progress reports. Counting bytes rather than reads keeps
/// the report volume flat however big a read is, and gives a slow peer's
/// rate a window wide enough to mean something.
const PROGRESS_INTERVAL_BYTES: usize = 128 * 1024;

#[derive(Debug)]
pub enum DownloadError {
    ConnectionFailed(io::Error),
    InvalidAddress(String),
    HandshakeFailed(io::Error),
    StreamReadError(io::Error),
    StreamWriteError(io::Error),
    TokenNotFound(u32),
    DownloadInfoMissing(u32),
    FileWriteError(io::Error),
    PathResolutionError(String),
    LockPoisoned,
    Cancelled,
    /// The download was given up elsewhere, or its session ended, while this
    /// transfer was still running. Its `.part` stays.
    Ended,
    /// The `.part` is held by another transfer that is not letting go.
    PartInUse,
    IncompleteDownload {
        received: u64,
        expected: u64,
    },
}

impl std::fmt::Display for DownloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ConnectionFailed(e) => write!(f, "Connection failed: {e}"),
            Self::InvalidAddress(addr) => {
                write!(f, "Invalid address: {addr}")
            }
            Self::HandshakeFailed(e) => write!(f, "Handshake failed: {e}"),
            Self::StreamReadError(e) => write!(f, "Stream read error: {e}"),
            Self::StreamWriteError(e) => write!(f, "Stream write error: {e}"),
            Self::TokenNotFound(token) => {
                write!(f, "Token not found: {token}")
            }
            Self::DownloadInfoMissing(token) => {
                write!(f, "Download info missing for token: {token}")
            }
            Self::FileWriteError(e) => write!(f, "File write error: {e}"),
            Self::PathResolutionError(msg) => {
                write!(f, "Path resolution error: {msg}")
            }
            Self::LockPoisoned => write!(f, "Lock poisoned"),
            Self::Cancelled => write!(f, "Download cancelled"),
            Self::Ended => write!(f, "Download already ended"),
            Self::PartInUse => {
                write!(f, "Another download is writing this file")
            }
            Self::IncompleteDownload { received, expected } => write!(
                f,
                "Incomplete download: received {received} of {expected} bytes"
            ),
        }
    }
}

impl std::error::Error for DownloadError {}

/// Where the bytes of `filename` from `username` collect until it is whole:
/// beside where it will end up, named after it and after whose it is.
///
/// Two people's copies of one track share a name and seldom their bytes, so
/// a transfer that went on from the other's would come out the right length
/// and the wrong file.
#[must_use]
pub fn part_file(directory: &Path, username: &str, filename: &str) -> PathBuf {
    let name = safe_name(filename);
    // Room for what is added, within the 255 bytes a name may have.
    let mut kept = name.len().min(PART_NAME_BYTES);
    while !name.is_char_boundary(kept) {
        kept -= 1;
    }
    let whose = md5(&format!("{username}\n{filename}"));
    directory.join(format!("{}.{}{PART_SUFFIX}", &name[..kept], &whose[..8]))
}

pub fn part_path_of(download: &Download) -> Option<PathBuf> {
    let final_path = resolve_download_path(download).ok()?;
    let directory = Path::new(&final_path).parent()?;
    Some(part_file(directory, &download.username, &download.filename))
}

/// Whether two files hold the same bytes. Unreadable is different.
fn same_bytes(one: &Path, other: &Path) -> io::Result<bool> {
    let (mut one, mut other) = (File::open(one)?, File::open(other)?);
    if one.metadata()?.len() != other.metadata()?.len() {
        return Ok(false);
    }
    let mut left = vec![0u8; READ_BUFFER_SIZE];
    let mut right = vec![0u8; READ_BUFFER_SIZE];
    loop {
        let read = one.read(&mut left)?;
        if read == 0 {
            return Ok(true);
        }
        other.read_exact(&mut right[..read])?;
        if left[..read] != right[..read] {
            return Ok(false);
        }
    }
}

/// `path`, or if something is there already, the first of `name (1).ext`,
/// `name (2).ext` and so on that is not.
fn free_name(path: &Path) -> PathBuf {
    let stem = path.file_stem().unwrap_or_default().to_string_lossy();
    let ending = path
        .extension()
        .map(|ext| format!(".{}", ext.to_string_lossy()))
        .unwrap_or_default();
    std::iter::once(path.to_path_buf())
        .chain(
            (1..=u32::MAX)
                .map(|n| path.with_file_name(format!("{stem} ({n}){ending}"))),
        )
        .find(|candidate| !candidate.exists())
        .unwrap_or_else(|| path.to_path_buf())
}

/// What to call the file at `from` when it is moved to `to`: that, unless a
/// different file has the name already, which is left alone and the next free
/// name given instead.
#[must_use]
pub fn settled_name(from: &Path, to: &Path) -> PathBuf {
    if same_bytes(from, to).unwrap_or(false) {
        to.to_path_buf()
    } else {
        free_name(to)
    }
}

/// Where a download's bytes end up: its configured directory (falling back
/// to the parent if it names a file) joined with the remote basename.
///
/// A directory that does not exist yet stays the target — `PartFile::open`
/// creates it. Treating it as "not a directory" and dodging to the parent
/// made a daemon whose folder was never created download into `~/Downloads`
/// while reporting `~/Downloads/Soulseek`.
fn resolve_download_path(download: &Download) -> Result<String, DownloadError> {
    let mut expanded_path = expand_tilde(&download.download_directory);

    if expanded_path.is_file() {
        expanded_path = expanded_path
            .parent()
            .ok_or_else(|| {
                DownloadError::PathResolutionError(format!(
                    "Cannot resolve parent directory for: {}",
                    expanded_path.display()
                ))
            })?
            .to_path_buf();
    }

    let final_path = expanded_path.join(safe_name(&download.filename));

    final_path
        .to_str()
        .ok_or_else(|| {
            DownloadError::PathResolutionError(format!(
                "Path contains invalid UTF-8: {}",
                final_path.display()
            ))
        })
        .map(String::from)
}

/// The `.part` file a transfer streams into, so an interrupted transfer leaves
/// behind what it managed to fetch and the next attempt can pick up from there.
struct PartFile {
    file: File,
    path: PathBuf,
    final_path: PathBuf,
    written: u64,
    expected: u64,
}

impl PartFile {
    fn open(download: &Download) -> Result<Self, DownloadError> {
        let final_path = PathBuf::from(resolve_download_path(download)?);
        let path = part_file(
            final_path.parent().unwrap_or_else(|| Path::new("")),
            &download.username,
            &download.filename,
        );

        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .map_err(DownloadError::FileWriteError)?;
        }

        // A preview stops at its cap.
        let expected = download
            .preview_bytes
            .map_or(download.size, |cap| cap.min(download.size));

        // A `.part` at or beyond the advertised size is restarted: the peer
        // may have replaced the file since, and a length alone cannot prove
        // that these are the bytes it has now.
        // A preview is small enough to always start over.
        let mut file = Self::open_alone(&path)?;
        let on_disk = file
            .metadata()
            .map_err(DownloadError::FileWriteError)?
            .len();
        let written = if download.preview_bytes.is_some() || on_disk >= expected
        {
            0
        } else {
            on_disk
        };

        file.set_len(written)
            .and_then(|()| file.seek(SeekFrom::Start(written)))
            .map_err(DownloadError::FileWriteError)?;

        Ok(Self {
            file,
            path,
            final_path,
            written,
            expected,
        })
    }

    /// Open the `.part` with nobody else writing it.
    ///
    /// The file may still be in the hands of a transfer that was told to stop
    /// a moment ago, from a session since replaced; two at once would leave a
    /// file of the right length and the wrong bytes. A file system without
    /// locks is written without one, as before.
    fn open_alone(path: &Path) -> Result<File, DownloadError> {
        let deadline = Instant::now() + PART_PATIENCE;
        loop {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path)
                .map_err(DownloadError::FileWriteError)?;
            match file.try_lock() {
                // The one before may have finished in between, and renamed
                // the file this handle is on to its final name.
                Ok(()) if path.exists() => return Ok(file),
                Ok(()) => continue,
                Err(TryLockError::Error(_)) => return Ok(file),
                Err(TryLockError::WouldBlock) => {}
            }
            if Instant::now() >= deadline {
                return Err(DownloadError::PartInUse);
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// Peers can coalesce trailing bytes into the last chunk, so overshoot past
    /// the expected size is dropped rather than written.
    fn write(&mut self, data: &[u8]) -> Result<(), DownloadError> {
        let remaining = self.expected - self.written;
        let write_len = remaining.min(data.len() as u64) as usize;
        let data = &data[..write_len];
        self.file
            .write_all(data)
            .map_err(DownloadError::FileWriteError)?;
        self.written += data.len() as u64;
        Ok(())
    }

    const fn is_complete(&self) -> bool {
        self.written >= self.expected
    }

    fn discard(self) {
        drop(self.file);
        let _ = fs::remove_file(self.path);
    }

    /// Whether the file is already here, under its own name, byte for byte.
    fn is_here(&self) -> bool {
        self.is_complete()
            && same_bytes(&self.path, &self.final_path).unwrap_or(false)
    }

    /// Give the file its name, and return it. Another file that has the name
    /// already is not replaced: this one takes the next that is free, unless
    /// `here` says the other is the same file.
    ///
    /// A short transfer is a failure, and the `.part` stays put so the next
    /// attempt can resume it.
    fn finish(self, here: bool) -> Result<PathBuf, DownloadError> {
        if !self.is_complete() {
            return Err(DownloadError::IncompleteDownload {
                received: self.written,
                expected: self.expected,
            });
        }
        drop(self.file);
        let to = if here {
            self.final_path
        } else {
            free_name(&self.final_path)
        };
        fs::rename(&self.path, &to).map_err(DownloadError::FileWriteError)?;
        Ok(to)
    }
}

pub struct DownloadPeer {
    username: String,
    host: String,
    port: u32,
    #[allow(dead_code)]
    own_username: String,
    token: u32,
    no_pierce: bool,
}

impl DownloadPeer {
    #[must_use]
    pub const fn new(
        username: String,
        host: String,
        port: u32,
        token: u32,
        no_pierce: bool,
        own_username: String,
    ) -> Self {
        Self {
            username,
            host,
            port,
            own_username,
            token,
            no_pierce,
        }
    }

    fn establish_connection(&self) -> Result<TcpStream, DownloadError> {
        let socket_address = format!("{}:{}", self.host, self.port)
            .to_socket_addrs()
            .map_err(DownloadError::ConnectionFailed)?
            .next()
            .ok_or_else(|| {
                DownloadError::InvalidAddress(format!(
                    "{}:{}",
                    self.host, self.port
                ))
            })?;

        let stream = TcpStream::connect_timeout(
            &socket_address,
            Duration::from_secs(20),
        )
        .map_err(DownloadError::ConnectionFailed)?;

        Self::apply_transfer_deadlines(&stream)?;

        Ok(stream)
    }

    /// Bound every stall on a transfer socket. This must cover streams the
    /// listener accepted as well as ones we dialled: an accepted F connection
    /// used to arrive here with no read timeout at all, so a peer that sent a
    /// token and went silent parked the transfer thread — holding the socket
    /// and the open `.part` file — for the rest of the session.
    fn apply_transfer_deadlines(
        stream: &TcpStream,
    ) -> Result<(), DownloadError> {
        stream
            .set_read_timeout(Some(STALL_DEADLINE))
            .map_err(DownloadError::ConnectionFailed)?;
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .map_err(DownloadError::ConnectionFailed)?;
        stream
            .set_nodelay(true)
            .map_err(DownloadError::ConnectionFailed)?;
        Ok(())
    }

    fn perform_handshake(
        &self,
        stream: &mut TcpStream,
    ) -> Result<(), DownloadError> {
        trace!(
            "[download_peer:{}] performing handshake no_pierce: {}",
            self.username, self.no_pierce
        );

        if !self.no_pierce {
            let message =
                MessageFactory::build_pierce_firewall_message(self.token);
            stream
                .write_all(&message.get_buffer())
                .map_err(DownloadError::HandshakeFailed)?;
            trace!(
                "[download_peer:{}] sending pierce firewall message token: {}: {:?}",
                self.username,
                self.token,
                &message.get_buffer()
            );
            stream.flush().map_err(DownloadError::HandshakeFailed)?;
        }
        Ok(())
    }

    /// Soulseek's START_DOWNLOAD is an 8-byte little-endian offset, so anything
    /// already in the `.part` file is skipped by asking the peer to start past it.
    fn start_transfer(
        download: Download,
        stream: &mut TcpStream,
        client_context: &Arc<RwLock<ClientContext>>,
    ) -> Result<(Download, PartFile), DownloadError> {
        Self::wait_while_paused(client_context, &download)?;
        let part = PartFile::open(&download)?;
        stream
            .write_all(&part.written.to_le_bytes())
            .map_err(DownloadError::StreamWriteError)?;
        Self::report_progress(client_context, &download, part.written, 0.0);
        Ok((download, part))
    }

    fn read_download_stream(
        &self,
        stream: &mut TcpStream,
        client_context: &Arc<RwLock<ClientContext>>,
        download: Option<Download>,
        matched_download: &mut Option<Download>,
    ) -> Result<(Download, PathBuf), DownloadError> {
        let mut read_buffer = vec![0u8; READ_BUFFER_SIZE];
        let mut bytes_since_last_update = 0usize;
        let mut last_update_time = Instant::now();

        trace!(
            "[download_peer:{}] Starting to read data from peer",
            self.username
        );

        let (download, mut part) = match download {
            Some(download) => {
                Self::start_transfer(download, stream, client_context)?
            }
            None if !self.no_pierce => {
                let mut token = [0u8; 4];
                stream
                    .read_exact(&mut token)
                    .map_err(DownloadError::StreamReadError)?;
                let token = u32::from_le_bytes(token);
                trace!(
                    "[download_peer:{}] got token: {} from data chunk",
                    self.username, token
                );
                let download = client_context
                    .write()
                    .map_err(|_| DownloadError::LockPoisoned)?
                    .downloads
                    .claim_for_peer(token, &self.username)
                    .ok_or(DownloadError::TokenNotFound(token))?;
                *matched_download = Some(download.clone());
                Self::start_transfer(download, stream, client_context)?
            }
            None => {
                return Err(DownloadError::DownloadInfoMissing(self.token));
            }
        };
        stream
            .set_read_timeout(Some(CANCEL_POLL))
            .map_err(DownloadError::ConnectionFailed)?;
        let speed_limit = client_context
            .read()
            .map_err(|_| DownloadError::LockPoisoned)?
            .download_speed_limit
            .clone();
        let mut last_data = Instant::now();

        loop {
            match Self::wait_while_paused(client_context, &download) {
                Ok(true) => last_data = Instant::now(),
                Ok(false) => {}
                Err(error) => {
                    if matches!(error, DownloadError::Cancelled) {
                        part.discard();
                    }
                    return Err(error);
                }
            }

            // A zero-byte transfer needs no payload bytes. There is no offset
            // acknowledgement in Soulseek's transfer protocol, so the uploader
            // waits for us to close and we must finalize without another read.
            if part.is_complete() {
                break;
            }

            let allowance = speed_limit.take(READ_BUFFER_SIZE);
            let read = stream.read(&mut read_buffer[..allowance]);
            speed_limit.give_back(allowance - read.as_ref().map_or(0, |&n| n));
            match read {
                Ok(0) => {
                    trace!(
                        "[download_peer:{}] connection closed by peer",
                        self.username
                    );
                    break;
                }
                Ok(bytes_read) => {
                    last_data = Instant::now();
                    part.write(&read_buffer[..bytes_read])?;
                    bytes_since_last_update += bytes_read;

                    if bytes_since_last_update >= PROGRESS_INTERVAL_BYTES {
                        let elapsed = last_update_time.elapsed().as_secs_f64();
                        let speed = if elapsed > 0.0 {
                            bytes_since_last_update as f64 / elapsed
                        } else {
                            0.0
                        };
                        Self::report_progress(
                            client_context,
                            &download,
                            part.written,
                            speed,
                        );
                        bytes_since_last_update = 0;
                        last_update_time = Instant::now();
                    }

                    if part.is_complete() {
                        break;
                    }
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) && last_data.elapsed() < STALL_DEADLINE => {}
                Err(e) => {
                    return Err(DownloadError::StreamReadError(e));
                }
            }
        }

        trace!(
            "[download_peer:{}] finished reading data from peer",
            self.username
        );

        let final_path =
            Self::finish_transfer(client_context, &download, part)?;
        Ok((download, final_path))
    }

    fn report_progress(
        client_context: &Arc<RwLock<ClientContext>>,
        download: &Download,
        bytes_downloaded: u64,
        speed_bytes_per_sec: f64,
    ) {
        Self::send_download_status(
            client_context,
            download,
            DownloadStatus::InProgress {
                bytes_downloaded,
                total_bytes: download.size,
                speed_bytes_per_sec,
            },
        );
    }

    pub(crate) fn send_download_status(
        client_context: &Arc<RwLock<ClientContext>>,
        download: &Download,
        status: DownloadStatus,
    ) {
        let applied = client_context.write().is_ok_and(|mut context| {
            context
                .downloads
                .update_status(download.token, status.clone())
        });
        if applied {
            let _ = download.sender.send(status);
        }
    }

    /// Promote a complete partial and publish `Completed` as one operation with
    /// respect to cancellation. Holding the store write lock across the rename
    /// gives both possible races deterministic outcomes: cancellation marks the
    /// row first and discards the partial, or completion lands first and a later
    /// cancellation is refused.
    fn finish_transfer(
        client_context: &Arc<RwLock<ClientContext>>,
        download: &Download,
        part: PartFile,
    ) -> Result<PathBuf, DownloadError> {
        // Read before the lock is taken: it can be a long file.
        let here = part.is_here();
        loop {
            let mut context = client_context
                .write()
                .map_err(|_| DownloadError::LockPoisoned)?;
            let status = context
                .get_download_by_token(download.token)
                .map(|download| download.status.clone())
                .ok_or(DownloadError::TokenNotFound(download.token))?;

            if matches!(status, DownloadStatus::Cancelled) {
                drop(context);
                part.discard();
                return Err(DownloadError::Cancelled);
            }
            if status.is_terminal() {
                return Err(DownloadError::Ended);
            }
            if matches!(status, DownloadStatus::Paused { .. }) {
                drop(context);
                if let Err(error) =
                    Self::wait_while_paused(client_context, download)
                {
                    if matches!(error, DownloadError::Cancelled) {
                        part.discard();
                    }
                    return Err(error);
                }
                continue;
            }

            let final_path = part.finish(here)?;
            if !context
                .downloads
                .finished(download.token, final_path.clone())
            {
                return Err(DownloadError::TokenNotFound(download.token));
            }
            drop(context);
            let _ = download.sender.send(DownloadStatus::Completed);
            return Ok(final_path);
        }
    }

    fn wait_while_paused(
        client_context: &Arc<RwLock<ClientContext>>,
        download: &Download,
    ) -> Result<bool, DownloadError> {
        let mut waited = false;
        loop {
            let status = client_context
                .read()
                .map_err(|_| DownloadError::LockPoisoned)?
                .get_download_by_token(download.token)
                .map(|download| download.status.clone())
                .ok_or(DownloadError::TokenNotFound(download.token))?;

            if matches!(status, DownloadStatus::Cancelled) {
                return Err(DownloadError::Cancelled);
            }
            if status.is_terminal() {
                return Err(DownloadError::Ended);
            }
            if !matches!(status, DownloadStatus::Paused { .. }) {
                return Ok(waited);
            }

            waited = true;
            thread::sleep(Duration::from_millis(200));
        }
    }

    pub fn download_file(
        self,
        client_context: Arc<RwLock<ClientContext>>,
        download: Option<Download>,
        stream: Option<TcpStream>,
    ) -> Result<(Download, PathBuf), DownloadError> {
        let mut matched_download = download.clone();
        let result: Result<_, DownloadError> = (|| {
            trace!(
                "[download_peer:{}] download_file: download is present?: {:?}, stream is present?: {:?}, no_pierce: {}",
                self.username,
                download.is_some(),
                stream.is_some(),
                self.no_pierce
            );

            let mut stream = match stream {
                Some(s) => {
                    Self::apply_transfer_deadlines(&s)?;
                    s
                }
                None => self.establish_connection()?,
            };

            trace!("[download_peer:{}] connected", self.username);

            self.perform_handshake(&mut stream)?;
            trace!("[download_peer:{}] handshake completed", self.username);

            let (download, final_path) = self.read_download_stream(
                &mut stream,
                &client_context,
                download,
                &mut matched_download,
            )?;

            trace!(
                "[download_peer:{}] download completed successfully: {} bytes, saved to: {}",
                self.username,
                download.size,
                final_path.display()
            );

            Ok((download, final_path))
        })();
        if let Err(error) = &result
            && !matches!(error, DownloadError::Cancelled)
            && let Some(download) = matched_download
        {
            Self::send_download_status(
                &client_context,
                &download,
                DownloadStatus::Failed(Some(error.to_string())),
            );
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::{DownloadError, DownloadPeer, PartFile};
    use crate::client::ClientContext;
    use crate::types::{Download, DownloadMetadata, DownloadStatus};
    use std::sync::{Arc, RwLock, mpsc};

    fn scratch_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir()
            .join(format!("soulseek-part-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_preview_stops_at_its_cap_and_counts_as_complete() {
        let dir = scratch_dir("preview");
        let mut download = download_into(&dir, 1_000_000);
        download.preview_bytes = Some(16);

        let mut part = PartFile::open(&download).unwrap();
        part.write(&[7u8; 64]).unwrap();

        assert!(part.is_complete(), "the cap is the whole of a preview");
        let path = part.finish(false).unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            16,
            "no more than the cap is written"
        );
    }

    #[test]
    fn a_preview_starts_over_whatever_is_on_disk() {
        let dir = scratch_dir("preview-resume");
        let mut download = download_into(&dir, 1_000_000);
        download.preview_bytes = Some(32);

        std::fs::write(part_in(&dir), [1u8; 32]).unwrap();
        let again = PartFile::open(&download).unwrap();
        assert_eq!(again.written, 0);
    }

    #[test]
    fn a_cap_larger_than_the_file_is_just_the_file() {
        let dir = scratch_dir("preview-big");
        let mut download = download_into(&dir, 10);
        download.preview_bytes = Some(9_000);

        let mut part = PartFile::open(&download).unwrap();
        part.write(&[3u8; 10]).unwrap();
        assert!(part.is_complete());
    }

    fn part_in(dir: &std::path::Path) -> std::path::PathBuf {
        super::part_file(dir, "peer", "file.bin")
    }

    fn download_into(dir: &std::path::Path, size: u64) -> Download {
        Download {
            username: "peer".to_string(),
            filename: "file.bin".to_string(),
            token: 1,
            peer_token: None,
            size,
            download_directory: dir.display().to_string(),
            status: DownloadStatus::Queued,
            sender: mpsc::channel().0,
            queue_position: None,
            metadata: DownloadMetadata::default(),
            preview_bytes: None,
        }
    }

    #[test]
    fn a_discarded_part_file_is_removed_from_disk() {
        let dir = scratch_dir("discard");
        let mut part = PartFile::open(&download_into(&dir, 8)).unwrap();
        part.write(b"data").unwrap();
        let path = part_in(&dir);
        assert!(path.exists());

        part.discard();

        assert!(!path.exists());
        assert!(!dir.join("file.bin").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_pause_is_reported_so_the_stall_budget_restarts() {
        let dir = scratch_dir("paused");
        let mut download = download_into(&dir, 8);
        download.status = DownloadStatus::Paused {
            bytes_downloaded: 0,
            total_bytes: 8,
        };
        let context = Arc::new(RwLock::new(ClientContext::new()));
        context.write().unwrap().add_download(download.clone());
        let resumer = {
            let context = context.clone();
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(300));
                assert!(
                    context
                        .write()
                        .unwrap()
                        .downloads
                        .resume_by_file("peer", "file.bin")
                );
            })
        };

        assert!(matches!(
            DownloadPeer::wait_while_paused(&context, &download),
            Ok(true)
        ));
        assert!(matches!(
            DownloadPeer::wait_while_paused(&context, &download),
            Ok(false)
        ));
        let _ = resumer.join();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_part_is_written_by_one_transfer_at_a_time() {
        let dir = scratch_dir("one-writer");
        let mut first = PartFile::open(&download_into(&dir, 8)).unwrap();
        first.write(b"0123").unwrap();

        // Let go of partway, the next goes on from there.
        let waiting = {
            let download = download_into(&dir, 8);
            std::thread::spawn(move || PartFile::open(&download))
        };
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(!waiting.is_finished(), "it waits for the file");
        drop(first);
        let mut second = waiting.join().unwrap().unwrap();
        assert_eq!(second.written, 4);

        // Finished meanwhile, the next starts a file of its own rather than
        // going on in the one that was just renamed.
        second.write(b"4567").unwrap();
        let waiting = {
            let download = download_into(&dir, 8);
            std::thread::spawn(move || PartFile::open(&download))
        };
        std::thread::sleep(std::time::Duration::from_millis(200));
        second.finish(false).unwrap();
        let third = waiting.join().unwrap().unwrap();
        assert_eq!(third.written, 0);
        assert_eq!(std::fs::read(dir.join("file.bin")).unwrap(), b"01234567");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_cancelled_download_stops_the_transfer_loop() {
        let dir = scratch_dir("cancelled");
        let mut download = download_into(&dir, 8);
        download.status = DownloadStatus::Cancelled;
        let context = Arc::new(RwLock::new(ClientContext::new()));
        context.write().unwrap().add_download(download.clone());

        assert!(matches!(
            DownloadPeer::wait_while_paused(&context, &download),
            Err(DownloadError::Cancelled)
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_status_after_cancel_is_not_relayed_on_the_channel() {
        let dir = scratch_dir("relay");
        let (tx, rx) = mpsc::channel();
        let mut download = download_into(&dir, 8);
        download.sender = tx;
        download.status = DownloadStatus::Cancelled;
        let context = Arc::new(RwLock::new(ClientContext::new()));
        context.write().unwrap().add_download(download.clone());

        DownloadPeer::send_download_status(
            &context,
            &download,
            DownloadStatus::InProgress {
                bytes_downloaded: 4,
                total_bytes: 8,
                speed_bytes_per_sec: 1.0,
            },
        );

        assert!(rx.try_recv().is_err(), "a cancelled row hears nothing more");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_pierced_short_transfer_reports_failure() {
        let dir = scratch_dir("pierced-short-transfer");
        let (sender, receiver) = mpsc::channel();
        let mut download = download_into(&dir, 10);
        download.sender = sender;
        let context = Arc::new(RwLock::new(ClientContext::new()));
        context.write().unwrap().add_download(download.clone());

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client_stream =
            std::net::TcpStream::connect(listener.local_addr().unwrap())
                .unwrap();
        let (mut uploader, _) = listener.accept().unwrap();
        uploader
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
        let peer = DownloadPeer::new(
            download.username.clone(),
            "127.0.0.1".into(),
            0,
            99,
            false,
            "me".into(),
        );
        let worker_context = context.clone();
        let worker = std::thread::spawn(move || {
            peer.download_file(worker_context, None, Some(client_stream))
        });

        // Drain the framed PierceFirewall request before sending the raw token.
        let mut frame_len = [0u8; 4];
        std::io::Read::read_exact(&mut uploader, &mut frame_len).unwrap();
        let mut frame = vec![0; u32::from_le_bytes(frame_len) as usize];
        std::io::Read::read_exact(&mut uploader, &mut frame).unwrap();

        std::io::Write::write_all(&mut uploader, &download.token.to_le_bytes())
            .unwrap();

        let mut offset = [0u8; 8];
        std::io::Read::read_exact(&mut uploader, &mut offset).unwrap();
        assert_eq!(u64::from_le_bytes(offset), 0);
        std::io::Write::write_all(&mut uploader, b"0123").unwrap();
        std::net::TcpStream::shutdown(&uploader, std::net::Shutdown::Write)
            .unwrap();
        drop(uploader);

        assert!(matches!(
            worker.join().unwrap(),
            Err(DownloadError::IncompleteDownload {
                received: 4,
                expected: 10
            })
        ));
        assert!(matches!(
            receiver.recv_timeout(std::time::Duration::from_secs(2)),
            Ok(DownloadStatus::InProgress { .. })
        ));
        assert!(matches!(
            receiver.recv_timeout(std::time::Duration::from_secs(2)),
            Ok(DownloadStatus::Failed(_))
        ));
        assert!(matches!(
            context
                .read()
                .unwrap()
                .get_download_by_token(download.token)
                .unwrap()
                .status,
            DownloadStatus::Failed(_)
        ));
        assert_eq!(std::fs::read(part_in(&dir)).unwrap(), b"0123");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_pierced_token_cannot_claim_another_peers_download() {
        let dir = scratch_dir("token-peer-mismatch");
        let mut download = download_into(&dir, 10);
        download.username = "victim".into();
        let context = Arc::new(RwLock::new(ClientContext::new()));
        context.write().unwrap().add_download(download.clone());

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client_stream =
            std::net::TcpStream::connect(listener.local_addr().unwrap())
                .unwrap();
        let (mut attacker, _) = listener.accept().unwrap();
        let peer = DownloadPeer::new(
            "attacker".into(),
            "127.0.0.1".into(),
            0,
            100,
            false,
            "me".into(),
        );
        let worker_context = context.clone();
        let worker = std::thread::spawn(move || {
            peer.download_file(worker_context, None, Some(client_stream))
        });

        let mut frame_len = [0u8; 4];
        std::io::Read::read_exact(&mut attacker, &mut frame_len).unwrap();
        let mut frame = vec![0; u32::from_le_bytes(frame_len) as usize];
        std::io::Read::read_exact(&mut attacker, &mut frame).unwrap();
        std::io::Write::write_all(&mut attacker, &download.token.to_le_bytes())
            .unwrap();

        assert!(matches!(
            worker.join().unwrap(),
            Err(DownloadError::TokenNotFound(1))
        ));
        assert!(!part_in(&dir).exists());
        assert!(matches!(
            context
                .read()
                .unwrap()
                .get_download_by_token(download.token)
                .unwrap()
                .status,
            DownloadStatus::Queued
        ));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn start_transfer_refuses_a_cancelled_download() {
        let dir = scratch_dir("refuse");
        let mut download = download_into(&dir, 8);
        download.status = DownloadStatus::Cancelled;
        let context = Arc::new(RwLock::new(ClientContext::new()));
        context.write().unwrap().add_download(download.clone());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut stream =
            std::net::TcpStream::connect(listener.local_addr().unwrap())
                .unwrap();
        let _peer = listener.accept().unwrap();

        let outcome =
            DownloadPeer::start_transfer(download, &mut stream, &context);

        assert!(matches!(outcome, Err(DownloadError::Cancelled)));
        assert!(!part_in(&dir).exists(), "no .part is opened");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_directory_that_does_not_exist_yet_is_created_not_dodged() {
        let dir = scratch_dir("fresh").join("Soulseek");

        let mut part = PartFile::open(&download_into(&dir, 4)).unwrap();
        part.write(b"data").unwrap();
        let final_path = part.finish(false).unwrap();

        assert_eq!(
            std::path::Path::new(&final_path).parent(),
            Some(dir.as_path()),
            "the bytes belong in the configured directory, not its parent"
        );
        assert_eq!(std::fs::read(&final_path).unwrap(), b"data");
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    #[test]
    fn a_partial_file_sets_the_resume_offset() {
        let dir = scratch_dir("resume");
        std::fs::write(part_in(&dir), b"0123").unwrap();

        let mut part = PartFile::open(&download_into(&dir, 10)).unwrap();
        assert_eq!(part.written, 4, "resume from what is already on disk");

        part.write(b"456789").unwrap();
        let final_path = part.finish(false).unwrap();

        assert_eq!(std::fs::read(&final_path).unwrap(), b"0123456789");
        assert!(
            !part_in(&dir).exists(),
            "the .part is renamed, not left behind"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn an_unidentified_exact_size_partial_restarts_from_zero() {
        // With no persisted transfer identity, length alone cannot distinguish
        // a final write awaiting rename from unrelated same-sized content.
        let dir = scratch_dir("complete");
        std::fs::write(part_in(&dir), b"0123456789").unwrap();

        let mut part = PartFile::open(&download_into(&dir, 10)).unwrap();
        assert_eq!(part.written, 0);
        assert!(!part.is_complete());

        part.write(b"abcdefghij").unwrap();
        let final_path = part.finish(false).unwrap();
        assert_eq!(std::fs::read(final_path).unwrap(), b"abcdefghij");
        assert!(!part_in(&dir).exists());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn cancellation_while_a_complete_transfer_is_paused_discards_its_part() {
        let dir = scratch_dir("cancel-paused-finish");
        let mut download = download_into(&dir, 10);
        let mut part = PartFile::open(&download).unwrap();
        part.write(b"0123456789").unwrap();
        download.status = DownloadStatus::Paused {
            bytes_downloaded: 10,
            total_bytes: 10,
        };
        let context = Arc::new(RwLock::new(ClientContext::new()));
        context.write().unwrap().add_download(download.clone());
        let worker_context = context.clone();
        let worker_download = download.clone();

        let worker = std::thread::spawn(move || {
            DownloadPeer::finish_transfer(
                &worker_context,
                &worker_download,
                part,
            )
        });

        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            context
                .write()
                .unwrap()
                .downloads
                .cancel_by_file(&download.username, &download.filename)
                .is_some()
        );

        assert!(matches!(
            worker.join().unwrap(),
            Err(DownloadError::Cancelled)
        ));
        assert!(!part_in(&dir).exists());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn an_oversized_partial_file_restarts_from_zero() {
        // Left over from a different transfer — not a valid resume point.
        let dir = scratch_dir("stale");
        std::fs::write(part_in(&dir), vec![9u8; 40]).unwrap();

        let mut part = PartFile::open(&download_into(&dir, 10)).unwrap();
        assert_eq!(part.written, 0);

        part.write(&(0..10).collect::<Vec<u8>>()).unwrap();
        let final_path = part.finish(false).unwrap();
        assert_eq!(
            std::fs::read(final_path).unwrap(),
            (0..10).collect::<Vec<u8>>()
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_truncated_transfer_fails_and_keeps_the_partial_file() {
        let dir = scratch_dir("truncated");
        let mut part = PartFile::open(&download_into(&dir, 10)).unwrap();
        part.write(b"01234").unwrap();

        assert!(matches!(
            part.finish(false),
            Err(DownloadError::IncompleteDownload {
                received: 5,
                expected: 10
            })
        ));
        assert_eq!(
            std::fs::read(part_in(&dir)).unwrap(),
            b"01234",
            "the partial stays on disk for the next attempt"
        );
        assert!(!dir.join("file.bin").exists());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn overshoot_past_the_expected_size_is_dropped() {
        let dir = scratch_dir("overshoot");
        let mut part = PartFile::open(&download_into(&dir, 10)).unwrap();
        part.write(&(0..12).collect::<Vec<u8>>()).unwrap();

        assert!(part.is_complete());
        assert_eq!(
            std::fs::read(part.finish(false).unwrap()).unwrap(),
            (0..10).collect::<Vec<u8>>()
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    // Streams the listener accepted arrive with no deadlines; without these a
    // peer that sends a token and goes silent parks the transfer thread —
    // socket and open .part file included — for the rest of the session.
    #[test]
    fn supplied_streams_get_transfer_deadlines() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let stream =
            std::net::TcpStream::connect(listener.local_addr().unwrap())
                .unwrap();

        DownloadPeer::apply_transfer_deadlines(&stream).unwrap();

        let secs = std::time::Duration::from_secs;
        assert_eq!(stream.read_timeout().unwrap(), Some(secs(30)));
        assert_eq!(stream.write_timeout().unwrap(), Some(secs(5)));
    }

    #[test]
    fn test_establish_connection_invalid_address() {
        let download_peer = DownloadPeer::new(
            "user".to_string(),
            "invalid-host".to_string(),
            9999,
            123,
            false,
            "own_user".to_string(),
        );
        let result = download_peer.establish_connection();
        assert!(result.is_err());
    }

    #[test]
    fn a_name_is_the_last_part_of_either_kind_of_path() {
        assert_eq!(super::safe_name("/path/to/file.mp3"), "file.mp3");
        assert_eq!(super::safe_name("C:\\path\\to\\file.mp3"), "file.mp3");
        assert_eq!(
            super::safe_name(
                "@@bhfrv\\Soulseek Downloads\\complete\\Beatport Top Deep House (2021)\\michel test file.mp3"
            ),
            "michel test file.mp3"
        );
        assert_eq!(super::safe_name("file.mp3"), "file.mp3");
    }
}
