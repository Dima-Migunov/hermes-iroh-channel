//! blobsd: read-only iroh-blobs sidecar shared logic.
//!
//! Everything here is pure/sync so it can be unit tested without a live
//! endpoint. The async wiring lives in `main.rs`.

use std::collections::BTreeSet;
use std::fmt;
use std::fs;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use iroh::Endpoint;
use iroh_blobs::api::proto::BlobStatus;
use iroh_blobs::api::remote::GetProgressItem;
use iroh_blobs::get::GetError;
use iroh_blobs::store::fs::FsStore;
use iroh_blobs::ticket::BlobTicket;
use iroh_blobs::{BlobFormat, Hash, HashAndFormat};
use n0_future::StreamExt;

/// iroh-blobs ALPN this build serves (e.g. `/iroh-bytes/4`).
pub fn blobs_alpn() -> String {
    String::from_utf8_lossy(iroh_blobs::ALPN).into_owned()
}

/// Sidecar version reported on the control channel.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Length-prefixed JSON frames are capped to refuse absurd allocations.
pub const MAX_CONTROL_BYTES: usize = 256 * 1024;

/// `node.key`/`files.key` payload length.
pub const SECRET_KEY_BYTES: usize = 32;

/// Socket permission: owner read/write only.
pub const SOCKET_MODE: u32 = 0o600;

/// Maximum inbound ticket string length accepted by the control socket.
pub const MAX_TICKET_BYTES: usize = 4096;

/// Absolute per-blob cap for inbound receives (matches the channel's 25 MiB
/// declared attachment total / 10 MiB per-file bounds with headroom).
pub const MAX_INBOUND_BLOB_BYTES: u64 = 25 * 1024 * 1024;

/// Concurrent inbound fetches allowed before new requests receive `busy`.
pub const INBOUND_MAX_CONCURRENT: usize = 2;

/// Default per-request inbound fetch timeout.
pub const DEFAULT_INBOUND_TIMEOUT_MS: u64 = 120_000;

/// Maximum per-request inbound fetch timeout.
pub const MAX_INBOUND_TIMEOUT_MS: u64 = 120_000;

// ---------------------------------------------------------------------------
// Key handling
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub enum KeyError {
    Io(io::Error),
    Entropy,
    Symlink,
    NotRegular,
    WrongOwner,
    TooPermissive,
    WrongLength(usize),
}

impl From<io::Error> for KeyError {
    fn from(error: io::Error) -> Self {
        KeyError::Io(error)
    }
}

impl fmt::Display for KeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KeyError::Io(e) => write!(f, "io error: {e}"),
            KeyError::Entropy => write!(f, "no secure entropy source available"),
            KeyError::Symlink => write!(f, "key file is a symbolic link"),
            KeyError::NotRegular => write!(f, "key file is not a regular file"),
            KeyError::WrongOwner => write!(f, "key file is not owned by the current user"),
            KeyError::TooPermissive => {
                write!(f, "key file must not grant group or other permissions (require 0600)")
            }
            KeyError::WrongLength(n) => {
                write!(f, "expected a {SECRET_KEY_BYTES}-byte key, found {n} bytes")
            }
        }
    }
}

impl std::error::Error for KeyError {}

#[cfg(target_os = "linux")]
const O_NOFOLLOW: i32 = 0o400000;
#[cfg(target_os = "linux")]
const O_NONBLOCK: i32 = 0o4000;

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
const O_NOFOLLOW: i32 = 0x0100;
#[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
const O_NONBLOCK: i32 = 0x0004;

#[cfg(unix)]
fn read_key_file(path: &Path) -> Result<[u8; SECRET_KEY_BYTES], KeyError> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

    // O_NONBLOCK keeps a FIFO or device at the key path from blocking the
    // open; fstat below then rejects anything that is not a regular file.
    let mut file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(O_NOFOLLOW | O_NONBLOCK)
        .open(path)
        .map_err(|error| match error.raw_os_error() {
            // ELOOP: the path is a symlink; O_NOFOLLOW refused to follow it.
            #[cfg(target_os = "linux")]
            Some(40) => KeyError::Symlink,
            #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
            Some(62) => KeyError::Symlink,
            _ => KeyError::Io(error),
        })?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(KeyError::NotRegular);
    }
    if meta.uid() != current_uid() {
        return Err(KeyError::WrongOwner);
    }
    if meta.mode() & 0o077 != 0 {
        return Err(KeyError::TooPermissive);
    }
    read_exact_key(&mut file)
}

#[cfg(not(unix))]
fn read_key_file(path: &Path) -> Result<[u8; SECRET_KEY_BYTES], KeyError> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        return Err(KeyError::Symlink);
    }
    if !meta.is_file() {
        return Err(KeyError::NotRegular);
    }
    let mut file = fs::File::open(path)?;
    read_exact_key(&mut file)
}

fn read_exact_key(file: &mut fs::File) -> Result<[u8; SECRET_KEY_BYTES], KeyError> {
    use std::io::Read;
    let mut raw = Vec::with_capacity(SECRET_KEY_BYTES + 1);
    file.take(SECRET_KEY_BYTES as u64 + 1)
        .read_to_end(&mut raw)
        .map_err(KeyError::Io)?;
    if raw.len() != SECRET_KEY_BYTES {
        return Err(KeyError::WrongLength(raw.len()));
    }
    let mut key = [0u8; SECRET_KEY_BYTES];
    key.copy_from_slice(&raw);
    Ok(key)
}

#[cfg(unix)]
fn current_uid() -> u32 {
    // Avoid a libc dependency for one symbol.
    extern "C" {
        fn getuid() -> u32;
    }
    // SAFETY: getuid has no preconditions.
    unsafe { getuid() }
}

/// Load a 32-byte secret key, or create it once with 0600 permissions.
///
/// A present-but-unusable key is an error; it is never regenerated silently.
pub fn load_or_create_key(path: &Path) -> Result<[u8; SECRET_KEY_BYTES], KeyError> {
    if path.exists() || path.is_symlink() {
        return read_key_file(path);
    }
    let key = rand_bytes()?;
    write_key_atomic(path, &key)?;
    Ok(key)
}

fn rand_bytes() -> Result<[u8; SECRET_KEY_BYTES], KeyError> {
    rand_bytes_from(Path::new("/dev/urandom"))
}

fn rand_bytes_from(source: &Path) -> Result<[u8; SECRET_KEY_BYTES], KeyError> {
    use std::io::Read;
    let mut key = [0u8; SECRET_KEY_BYTES];
    let mut file = fs::File::open(source).map_err(|_| KeyError::Entropy)?;
    file.read_exact(&mut key).map_err(|_| KeyError::Entropy)?;
    Ok(key)
}

fn key_temp_path(path: &Path) -> PathBuf {
    let name = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("files.key");
    path.with_file_name(format!(".{name}.{}.tmp", std::process::id()))
}

fn write_key_atomic(path: &Path, key: &[u8; SECRET_KEY_BYTES]) -> Result<(), KeyError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = key_temp_path(path);
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    // O_EXCL via create_new refuses a pre-existing file or symlink at the
    // temporary name, so the write can never follow one.
    let mut file = options.open(&tmp)?;
    if let Err(error) = write_key_file(&mut file, key) {
        drop(file);
        let _ = fs::remove_file(&tmp);
        return Err(error);
    }
    drop(file);
    if let Err(error) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(KeyError::Io(error));
    }
    sync_parent(path);
    Ok(())
}

fn write_key_file(
    file: &mut fs::File,
    key: &[u8; SECRET_KEY_BYTES],
) -> Result<(), KeyError> {
    use std::io::Write;
    file.write_all(key)?;
    file.flush()?;
    file.sync_all()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if file.metadata()?.mode() & 0o777 != 0o600 {
            return Err(KeyError::TooPermissive);
        }
    }
    Ok(())
}

fn sync_parent(path: &Path) {
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        if let Ok(directory) = fs::File::open(parent) {
            let _ = directory.sync_all();
        }
    }
}

// ---------------------------------------------------------------------------
// Path confinement
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq)]
pub enum PathError {
    Absolute,
    Traversal,
    OutsideRoot,
    SymlinkEscape,
    NotRegular,
    NotFound,
    Io(String),
}

impl fmt::Display for PathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PathError::Absolute => write!(f, "absolute paths are not allowed"),
            PathError::Traversal => write!(f, "`..` components are not allowed"),
            PathError::OutsideRoot => write!(f, "path resolves outside the served root"),
            PathError::SymlinkEscape => write!(f, "symlink escapes the served root"),
            PathError::NotRegular => write!(f, "not a regular file"),
            PathError::NotFound => write!(f, "not found"),
            PathError::Io(m) => write!(f, "io error: {m}"),
        }
    }
}

impl std::error::Error for PathError {}

/// Lexical checks independent of the filesystem.
pub fn check_relative(relpath: &str) -> Result<(), PathError> {
    if relpath.is_empty() {
        return Err(PathError::NotFound);
    }
    let p = Path::new(relpath);
    if p.is_absolute() {
        return Err(PathError::Absolute);
    }
    // Reject Windows-style absolute forms too (drive letters, UNC).
    let bytes = relpath.as_bytes();
    if bytes.len() >= 2 && bytes[1] == b':' && bytes[0].is_ascii_alphabetic() {
        return Err(PathError::Absolute);
    }
    if relpath.starts_with('\\') || relpath.starts_with("//") {
        return Err(PathError::Absolute);
    }
    for comp in p.components() {
        match comp {
            Component::ParentDir => return Err(PathError::Traversal),
            Component::RootDir | Component::Prefix(_) => return Err(PathError::Absolute),
            _ => {}
        }
    }
    // `..` hidden inside a segment after a backslash separator (Windows-style).
    for seg in relpath.split(['/', '\\']) {
        if seg == ".." {
            return Err(PathError::Traversal);
        }
    }
    Ok(())
}

/// Resolve `relpath` under `root`, rejecting traversal, symlink escapes, and
/// non-regular files. `root` itself must already be canonical.
pub fn resolve_under_root(root: &Path, relpath: &str) -> Result<PathBuf, PathError> {
    check_relative(relpath)?;
    let candidate = root.join(relpath);
    let canonical = candidate.canonicalize().map_err(|e| match e.kind() {
        io::ErrorKind::NotFound => PathError::NotFound,
        _ => PathError::Io(e.to_string()),
    })?;
    if !canonical.starts_with(root) {
        // Escaped via symlink (lexical `..` already rejected above).
        return Err(PathError::SymlinkEscape);
    }
    let meta = fs::symlink_metadata(&canonical).map_err(|e| PathError::Io(e.to_string()))?;
    if meta.file_type().is_symlink() {
        return Err(PathError::SymlinkEscape);
    }
    if !meta.is_file() {
        return Err(PathError::NotRegular);
    }
    Ok(canonical)
}

/// Canonicalize the served root once.
pub fn canonical_root(root: &Path) -> Result<PathBuf, PathError> {
    let canonical = root.canonicalize().map_err(|e| PathError::Io(e.to_string()))?;
    if !canonical.is_dir() {
        return Err(PathError::NotRegular);
    }
    Ok(canonical)
}

// ---------------------------------------------------------------------------
// Inbound scratch isolation
// ---------------------------------------------------------------------------

/// Stable error codes for the inbound `receive` operation. No ticket value is
/// ever included in an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiveError {
    InvalidTicket,
    NodeMismatch,
    SizeMismatch,
    HashMismatch,
    TooLarge,
    Timeout,
    Busy,
    UnsafeScratch,
    FetchFailed,
    Io,
}

impl ReceiveError {
    pub fn code(self) -> &'static str {
        match self {
            ReceiveError::InvalidTicket => "invalid_ticket",
            ReceiveError::NodeMismatch => "node_mismatch",
            ReceiveError::SizeMismatch => "size_mismatch",
            ReceiveError::HashMismatch => "hash_mismatch",
            ReceiveError::TooLarge => "too_large",
            ReceiveError::Timeout => "timeout",
            ReceiveError::Busy => "busy",
            ReceiveError::UnsafeScratch => "unsafe_scratch",
            ReceiveError::FetchFailed => "fetch_failed",
            ReceiveError::Io => "io_error",
        }
    }
}

impl fmt::Display for ReceiveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for ReceiveError {}

#[cfg(unix)]
fn check_private_scratch_meta(meta: &fs::Metadata, path: &Path) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;
    if meta.uid() != current_uid() {
        return Err(format!(
            "scratch directory {} is not owned by the current user",
            path.display()
        ));
    }
    if meta.mode() & 0o077 != 0 || meta.mode() & 0o700 != 0o700 {
        return Err(format!(
            "scratch directory {} must be owner-only (0700); run chmod 700 {}",
            path.display(),
            path.display()
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_private_scratch_meta(_meta: &fs::Metadata, _path: &Path) -> Result<(), String> {
    Ok(())
}

/// Ensure `path` is a real (not symlinked), owner-only 0700 directory,
/// creating it with 0700 when absent, and return its canonical path.
pub fn ensure_private_scratch_dir(path: &Path) -> Result<PathBuf, String> {
    if path.as_os_str().is_empty() {
        return Err("empty scratch directory".to_string());
    }
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "scratch directory {} is a symbolic link",
                    path.display()
                ));
            }
            if !meta.is_dir() {
                return Err(format!(
                    "scratch path {} is not a directory",
                    path.display()
                ));
            }
            check_private_scratch_meta(&meta, path)?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                let mut builder = fs::DirBuilder::new();
                builder.recursive(true).mode(0o700);
                builder.create(path).map_err(|error| {
                    format!("cannot create scratch directory {}: {error}", path.display())
                })?;
            }
            #[cfg(not(unix))]
            {
                fs::create_dir_all(path).map_err(|error| {
                    format!("cannot create scratch directory {}: {error}", path.display())
                })?;
            }
            let meta = fs::symlink_metadata(path).map_err(|error| {
                format!("cannot inspect scratch directory {}: {error}", path.display())
            })?;
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(format!(
                    "scratch path {} is not a private directory",
                    path.display()
                ));
            }
            check_private_scratch_meta(&meta, path)?;
        }
        Err(error) => {
            return Err(format!(
                "cannot inspect scratch directory {}: {error}",
                path.display()
            ));
        }
    }
    fs::canonicalize(path).map_err(|error| {
        format!(
            "cannot resolve scratch directory {}: {error}",
            path.display()
        )
    })
}

/// Remove every entry below `path` without following symlinks.
pub fn clear_directory(path: &Path) -> Result<(), String> {
    let entries = fs::read_dir(path)
        .map_err(|error| format!("cannot read scratch directory {}: {error}", path.display()))?;
    for entry in entries {
        let entry = entry.map_err(|error| {
            format!("cannot inspect scratch directory {}: {error}", path.display())
        })?;
        let entry_path = entry.path();
        let meta = fs::symlink_metadata(&entry_path).map_err(|error| {
            format!("cannot inspect scratch entry {}: {error}", entry_path.display())
        })?;
        if meta.is_dir() && !meta.file_type().is_symlink() {
            clear_directory(&entry_path)?;
            fs::remove_dir(&entry_path).map_err(|error| {
                format!("cannot remove scratch directory {}: {error}", entry_path.display())
            })?;
        } else {
            fs::remove_file(&entry_path).map_err(|error| {
                format!("cannot remove scratch file {}: {error}", entry_path.display())
            })?;
        }
    }
    Ok(())
}

/// Prepare a private inbound scratch directory outside the served root and
/// remove stale contents from a previous run.
pub fn prepare_inbound_dir(path: &Path, root: &Path, label: &str) -> Result<PathBuf, String> {
    let canonical_root = fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let absolute = std::path::absolute(path)
        .map_err(|error| format!("cannot resolve {label} path {}: {error}", path.display()))?;
    if absolute == canonical_root || absolute.starts_with(&canonical_root) {
        return Err(format!(
            "{label} {} must be outside the served root",
            path.display()
        ));
    }
    let canonical = ensure_private_scratch_dir(path)?;
    if canonical == canonical_root || canonical.starts_with(&canonical_root) {
        return Err(format!(
            "{label} {} must be outside the served root",
            path.display()
        ));
    }
    clear_directory(&canonical)?;
    Ok(canonical)
}

struct ScratchFile {
    path: PathBuf,
    armed: bool,
}

impl ScratchFile {
    fn keep(mut self) -> PathBuf {
        self.armed = false;
        self.path.clone()
    }
}

impl Drop for ScratchFile {
    fn drop(&mut self) {
        if self.armed {
            if let Ok(meta) = fs::symlink_metadata(&self.path) {
                if meta.file_type().is_symlink() || meta.is_file() {
                    let _ = fs::remove_file(&self.path);
                }
            }
        }
    }
}

fn create_scratch_file(inbox: &Path) -> Result<(fs::File, ScratchFile), ReceiveError> {
    let directory =
        ensure_private_scratch_dir(inbox).map_err(|_| ReceiveError::UnsafeScratch)?;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    for attempt in 0..32u32 {
        let name = format!(
            ".inbound-{}-{nanos}-{attempt}",
            std::process::id()
        );
        let path = directory.join(name);
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(&path) {
            Ok(file) => {
                let meta = file.metadata().map_err(|_| ReceiveError::UnsafeScratch)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if meta.uid() != current_uid() || meta.mode() & 0o777 != 0o600 {
                        drop(file);
                        let _ = fs::remove_file(&path);
                        return Err(ReceiveError::UnsafeScratch);
                    }
                }
                return Ok((file, ScratchFile { path, armed: true }));
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(_) => return Err(ReceiveError::UnsafeScratch),
        }
    }
    Err(ReceiveError::UnsafeScratch)
}

async fn write_blob_to_scratch(
    store: &FsStore,
    hash: Hash,
    inbox: &Path,
    expected_size: u64,
    max_bytes: u64,
) -> Result<(PathBuf, u64), ReceiveError> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut reader = store.blobs().reader(hash);
    let mut buffer = [0u8; 64 * 1024];
    let mut content = Vec::with_capacity(expected_size.min(max_bytes) as usize);
    let mut total = 0u64;
    loop {
        let read = reader
            .read(&mut buffer)
            .await
            .map_err(|_| ReceiveError::FetchFailed)?;
        if read == 0 {
            break;
        }
        total += read as u64;
        if total > max_bytes {
            return Err(ReceiveError::SizeMismatch);
        }
        content.extend_from_slice(&buffer[..read]);
    }
    if total != expected_size {
        return Err(ReceiveError::SizeMismatch);
    }
    if Hash::new(&content) != hash {
        return Err(ReceiveError::HashMismatch);
    }
    let (std_file, guard) = create_scratch_file(inbox)?;
    let mut file = tokio::fs::File::from_std(std_file);
    file.write_all(&content)
        .await
        .map_err(|_| ReceiveError::Io)?;
    file.flush().await.map_err(|_| ReceiveError::Io)?;
    drop(file);
    Ok((guard.keep(), total))
}

/// Validate a receive request before any network dial. No ticket value is
/// echoed in the error.
pub fn validate_receive_ticket(
    ticket_str: &str,
    expected_node_id: &str,
    expected_size: u64,
    max_bytes: u64,
) -> Result<BlobTicket, ReceiveError> {
    if expected_size == 0
        || max_bytes == 0
        || expected_size > max_bytes
        || expected_size > MAX_INBOUND_BLOB_BYTES
        || max_bytes > MAX_INBOUND_BLOB_BYTES
    {
        return Err(ReceiveError::TooLarge);
    }
    if ticket_str.is_empty()
        || ticket_str.len() > MAX_TICKET_BYTES
        || !ticket_str.bytes().all(|b| (0x21..=0x7e).contains(&b))
    {
        return Err(ReceiveError::InvalidTicket);
    }
    let ticket: BlobTicket = ticket_str.parse().map_err(|_| ReceiveError::InvalidTicket)?;
    if ticket.format() != BlobFormat::Raw {
        return Err(ReceiveError::InvalidTicket);
    }
    let expected = expected_node_id.trim().to_ascii_lowercase();
    if expected.len() != 64 || !expected.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ReceiveError::NodeMismatch);
    }
    let ticket_node = ticket.addr().id.to_string().to_ascii_lowercase();
    if ticket_node != expected {
        return Err(ReceiveError::NodeMismatch);
    }
    Ok(ticket)
}

fn classify_get_error(error: &GetError) -> ReceiveError {
    if let GetError::Decode { source, .. } = error {
        if matches!(
            source,
            iroh_blobs::get::fsm::DecodeError::ParentHashMismatch { .. }
                | iroh_blobs::get::fsm::DecodeError::LeafHashMismatch { .. }
        ) {
            return ReceiveError::HashMismatch;
        }
    }
    ReceiveError::FetchFailed
}

struct ConnectionGuard {
    connection: iroh::endpoint::Connection,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.connection.close(0u32.into(), b"receive complete");
    }
}

struct StoreDirGuard {
    path: PathBuf,
}

impl Drop for StoreDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn create_request_store_dir(base: &Path) -> Result<(PathBuf, StoreDirGuard), ReceiveError> {
    let directory =
        ensure_private_scratch_dir(base).map_err(|_| ReceiveError::UnsafeScratch)?;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    for attempt in 0..32u32 {
        let path = directory.join(format!(
            ".inbound-store-{}-{nanos}-{attempt}",
            std::process::id()
        ));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&path) {
            Ok(()) => return Ok((path.clone(), StoreDirGuard { path })),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(_) => return Err(ReceiveError::UnsafeScratch),
        }
    }
    Err(ReceiveError::UnsafeScratch)
}

/// Remove one scratch file after a failed control response write, verifying
/// it is still a regular file directly inside the private inbox.
pub fn remove_scratch_path(inbox: &Path, path: &Path) -> bool {
    let Ok(inbox) = ensure_private_scratch_dir(inbox) else {
        return false;
    };
    let Ok(candidate) = fs::canonicalize(path) else {
        return false;
    };
    if candidate.parent() != Some(inbox.as_path()) {
        return false;
    }
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.uid() != current_uid() || meta.mode() & 0o077 != 0 {
            return false;
        }
    }
    fs::remove_file(path).is_ok()
}

/// Fetches inbound attachments from authenticated client nodes into a private
/// scratch inbox through a dedicated inbound blob store.
#[derive(Clone)]
pub struct InboundReceiver {
    endpoint: Endpoint,
    store_dir: PathBuf,
    inbox: PathBuf,
    limiter: Arc<tokio::sync::Semaphore>,
}

impl InboundReceiver {
    pub fn new(endpoint: Endpoint, store_dir: PathBuf, inbox: PathBuf) -> Self {
        Self::with_concurrency(endpoint, store_dir, inbox, INBOUND_MAX_CONCURRENT)
    }

    pub fn with_concurrency(
        endpoint: Endpoint,
        store_dir: PathBuf,
        inbox: PathBuf,
        max_concurrent: usize,
    ) -> Self {
        Self {
            endpoint,
            store_dir,
            inbox,
            limiter: Arc::new(tokio::sync::Semaphore::new(max_concurrent.max(1))),
        }
    }

    pub fn try_acquire_permit(&self) -> Result<tokio::sync::OwnedSemaphorePermit, ReceiveError> {
        self.limiter
            .clone()
            .try_acquire_owned()
            .map_err(|_| ReceiveError::Busy)
    }

    pub async fn receive(
        &self,
        ticket_str: &str,
        expected_node_id: &str,
        expected_size: u64,
        max_bytes: u64,
        timeout_ms: Option<u64>,
    ) -> Result<control::ReceiveResponse, ReceiveError> {
        let ticket =
            validate_receive_ticket(ticket_str, expected_node_id, expected_size, max_bytes)?;
        let _permit = self.try_acquire_permit()?;
        ensure_private_scratch_dir(&self.inbox).map_err(|_| ReceiveError::UnsafeScratch)?;
        let (request_store_dir, _store_guard) = create_request_store_dir(&self.store_dir)?;
        let store = FsStore::load(&request_store_dir)
            .await
            .map_err(|_| ReceiveError::UnsafeScratch)?;
        let timeout = Duration::from_millis(
            timeout_ms
                .unwrap_or(DEFAULT_INBOUND_TIMEOUT_MS)
                .clamp(1, MAX_INBOUND_TIMEOUT_MS),
        );
        let outcome = tokio::time::timeout(
            timeout,
            self.receive_inner(&store, &ticket, expected_size, max_bytes),
        )
        .await;
        let _ = store.shutdown().await;
        drop(store);
        match outcome {
            Ok(result) => result,
            Err(_) => Err(ReceiveError::Timeout),
        }
    }

    async fn receive_inner(
        &self,
        store: &FsStore,
        ticket: &BlobTicket,
        expected_size: u64,
        max_bytes: u64,
    ) -> Result<control::ReceiveResponse, ReceiveError> {
        let connection = self
            .endpoint
            .connect(ticket.addr().clone(), iroh_blobs::ALPN)
            .await
            .map_err(|_| ReceiveError::FetchFailed)?;
        let _connection_guard = ConnectionGuard {
            connection: connection.clone(),
        };
        let hash = ticket.hash();
        let progress = store.remote().fetch(connection, HashAndFormat::raw(hash));
        let mut stream = progress.stream();
        let mut completed = false;
        while let Some(item) = stream.next().await {
            match item {
                GetProgressItem::Progress(bytes) => {
                    if bytes > max_bytes {
                        return Err(ReceiveError::SizeMismatch);
                    }
                }
                GetProgressItem::Done(_stats) => {
                    completed = true;
                    break;
                }
                GetProgressItem::Error(error) => {
                    return Err(classify_get_error(&error));
                }
            }
        }
        if !completed {
            return Err(ReceiveError::FetchFailed);
        }
        let status = store
            .blobs()
            .status(hash)
            .await
            .map_err(|_| ReceiveError::FetchFailed)?;
        let size = match status {
            BlobStatus::Complete { size } => size,
            _ => return Err(ReceiveError::FetchFailed),
        };
        if size != expected_size || size > max_bytes {
            return Err(ReceiveError::SizeMismatch);
        }
        let (path, written) =
            write_blob_to_scratch(store, hash, &self.inbox, expected_size, max_bytes).await?;
        Ok(control::ReceiveResponse {
            ok: true,
            path: path.to_string_lossy().into_owned(),
            size: written,
        })
    }
}

// ---------------------------------------------------------------------------
// Allowlist (mirrors transport.Allowlist semantics)
// ---------------------------------------------------------------------------

pub const ALLOWLIST_ENV: &str = "HERMES_IROH_ALLOWLIST";
const ALLOWLIST_MAX_BYTES: usize = 1024 * 1024;

fn valid_node_id(entry: &str) -> Option<String> {
    let v = entry.trim().to_ascii_lowercase();
    if v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(v)
    } else {
        None
    }
}

#[cfg(unix)]
type FileStamp = (std::time::SystemTime, u64, i64, i64, u32);
#[cfg(not(unix))]
type FileStamp = (std::time::SystemTime, u64);

/// Fail-closed allowlist: JSON `{"allowed_node_ids":[...]}` + env union,
/// re-read when the file's identity changes.
pub struct Allowlist {
    path: Option<PathBuf>,
    env_reader: Box<dyn Fn() -> String + Send + Sync>,
    file_entries: BTreeSet<String>,
    stamp: Option<FileStamp>,
    loaded: bool,
}

impl Allowlist {
    pub fn new(path: Option<PathBuf>) -> Self {
        Self::with_env(path, Box::new(|| std::env::var(ALLOWLIST_ENV).unwrap_or_default()))
    }

    pub fn with_env(path: Option<PathBuf>, env_reader: Box<dyn Fn() -> String + Send + Sync>) -> Self {
        Allowlist { path, env_reader, file_entries: BTreeSet::new(), stamp: None, loaded: false }
    }

    fn file_stamp(&self) -> Option<FileStamp> {
        let path = self.path.as_ref()?;
        let meta = fs::symlink_metadata(path).ok()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            // ctime and mode change on chmod even when mtime/size do not.
            Some((
                meta.modified().ok()?,
                meta.len(),
                meta.ctime(),
                meta.ctime_nsec(),
                meta.mode(),
            ))
        }
        #[cfg(not(unix))]
        {
            Some((meta.modified().ok()?, meta.len()))
        }
    }

    fn reload_if_changed(&mut self) {
        let stamp = self.file_stamp();
        if self.loaded && stamp == self.stamp {
            return;
        }
        self.loaded = true;
        self.stamp = stamp;
        self.file_entries.clear();
        let Some(path) = self.path.clone() else { return };
        let Some(stamp) = stamp else { return };
        let _ = stamp;
        let Ok(raw) = read_limited(&path, ALLOWLIST_MAX_BYTES) else { return };
        let Ok(text) = std::str::from_utf8(&raw) else { return };
        let Ok(json) = serde_json::from_str::<serde_json::Value>(text) else { return };
        let Some(list) = json.get("allowed_node_ids").and_then(|v| v.as_array()) else { return };
        for entry in list {
            if let Some(s) = entry.as_str() {
                if let Some(id) = valid_node_id(s) {
                    self.file_entries.insert(id);
                }
            }
        }
    }

    fn env_entries(&self) -> BTreeSet<String> {
        let raw = (self.env_reader)();
        raw.split(|c: char| c == ',' || c.is_whitespace())
            .filter(|s| !s.is_empty())
            .filter_map(valid_node_id)
            .collect::<BTreeSet<_>>()
    }

    pub fn entries(&mut self) -> BTreeSet<String> {
        self.reload_if_changed();
        let mut all = self.file_entries.clone();
        all.extend(self.env_entries());
        all
    }

    pub fn check(&mut self, node_id: &str) -> bool {
        let id = node_id.trim().to_ascii_lowercase();
        self.entries().contains(&id)
    }
}

impl fmt::Debug for Allowlist {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Allowlist").field("path", &self.path).finish_non_exhaustive()
    }
}

fn read_limited(path: &Path, max: usize) -> io::Result<Vec<u8>> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "unsafe file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.uid() != current_uid() || meta.mode() & 0o022 != 0 {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "unsafe permissions"));
        }
    }
    let mut f = fs::File::open(path)?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 65536];
    loop {
        use std::io::Read;
        let n = f.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > max {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "too large"));
        }
    }
    Ok(buf)
}

// ---------------------------------------------------------------------------
// Loopback-only control socket
// ---------------------------------------------------------------------------

/// Reject any control address that is not loopback.
///
/// Unix-domain socket paths are inherently local; TCP forms must be loopback.
pub fn ensure_loopback(addr: &str) -> Result<(), String> {
    let trimmed = addr.trim();
    // Unix socket path forms are always local.
    if trimmed.starts_with('/') || trimmed.starts_with("./") || trimmed.starts_with('~') {
        return Ok(());
    }
    if let Some(rest) = trimmed.strip_prefix("tcp://") {
        return check_loopback_tcp(rest);
    }
    if let Some(rest) = trimmed.strip_prefix("unix://") {
        let _ = rest;
        return Ok(());
    }
    // Bare `host:port` form.
    if trimmed.contains(':') {
        return check_loopback_tcp(trimmed);
    }
    Ok(())
}

fn check_loopback_tcp(addr: &str) -> Result<(), String> {
    let resolved: Vec<SocketAddr> = addr
        .to_socket_addrs()
        .map_err(|e| format!("cannot resolve control address {addr}: {e}"))?
        .collect();
    if resolved.is_empty() {
        return Err(format!("cannot resolve control address {addr}"));
    }
    if resolved.iter().all(|a| a.ip().is_loopback()) {
        Ok(())
    } else {
        Err(format!("refusing non-loopback control address {addr}"))
    }
}

/// Ensure the control socket's parent is private.
///
/// A missing directory is created with mode 0700. An existing directory is
/// never chmodded: it must be owned by the current user and must not be
/// group- or world-writable, or startup is refused.
pub fn ensure_socket_parent(path: &Path) -> Result<(), String> {
    if path.as_os_str().is_empty() {
        return Ok(());
    }
    match fs::metadata(path) {
        Ok(meta) => {
            if !meta.is_dir() {
                return Err(format!(
                    "socket directory {} is not a directory",
                    path.display()
                ));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if meta.uid() != current_uid() {
                    return Err(format!(
                        "socket directory {} is not owned by the current user",
                        path.display()
                    ));
                }
                if meta.mode() & 0o022 != 0 {
                    return Err(format!(
                        "socket directory {} must not be group- or world-writable; \
                         run chmod 700 {}",
                        path.display(),
                        path.display()
                    ));
                }
            }
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::{DirBuilderExt, MetadataExt};
                let mut builder = fs::DirBuilder::new();
                builder.recursive(true).mode(0o700);
                builder.create(path).map_err(|error| {
                    format!(
                        "cannot create socket directory {}: {error}",
                        path.display()
                    )
                })?;
                let meta = fs::metadata(path).map_err(|error| {
                    format!(
                        "cannot inspect socket directory {}: {error}",
                        path.display()
                    )
                })?;
                if meta.uid() != current_uid() || meta.mode() & 0o022 != 0 {
                    return Err(format!(
                        "socket directory {} is not private; run chmod 700 {}",
                        path.display(),
                        path.display()
                    ));
                }
            }
            #[cfg(not(unix))]
            {
                fs::create_dir_all(path).map_err(|error| {
                    format!(
                        "cannot create socket directory {}: {error}",
                        path.display()
                    )
                })?;
            }
            Ok(())
        }
        Err(error) => Err(format!(
            "cannot inspect socket directory {}: {error}",
            path.display()
        )),
    }
}

// ---------------------------------------------------------------------------
// Control protocol messages
// ---------------------------------------------------------------------------

pub mod control {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    pub enum Request {
        Ping,
        Ticket { relpath: String },
        Receive {
            ticket: String,
            expected_node_id: String,
            expected_size: u64,
            max_bytes: u64,
            #[serde(default)]
            timeout_ms: Option<u64>,
        },
    }

    #[derive(Debug, Serialize)]
    pub struct PingResponse {
        pub ok: bool,
        pub version: String,
        pub alpn: String,
        pub node_id: String,
        pub root: String,
        pub inbox: String,
    }

    #[derive(Debug, Serialize)]
    pub struct TicketResponse {
        pub ok: bool,
        pub relpath: String,
        pub path: String,
        pub size: u64,
        pub ticket: String,
    }

    #[derive(Debug, Serialize)]
    pub struct ReceiveResponse {
        pub ok: bool,
        pub path: String,
        pub size: u64,
    }

    #[derive(Debug, Serialize)]
    pub struct ErrorResponse {
        pub ok: bool,
        pub error: String,
    }

    pub fn error(msg: impl Into<String>) -> ErrorResponse {
        ErrorResponse { ok: false, error: msg.into() }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn tmpdir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "blobsd-test-{}-{}",
            name,
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn key_created_once_and_stable() {
        let dir = tmpdir("key");
        let path = dir.join("files.key");
        let a = load_or_create_key(&path).unwrap();
        let b = load_or_create_key(&path).unwrap();
        assert_eq!(a, b);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn key_wrong_length_is_error_not_regen() {
        let dir = tmpdir("keylen");
        let path = dir.join("files.key");
        let mut f = fs::File::create(&path).unwrap();
        f.write_all(b"short").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert!(matches!(load_or_create_key(&path), Err(KeyError::WrongLength(5))));
    }

    #[cfg(unix)]
    #[test]
    fn key_fifo_is_rejected_without_blocking() {
        use std::sync::mpsc;
        let dir = tmpdir("keyfifo");
        let path = dir.join("files.key");
        let created = std::process::Command::new("mkfifo").arg(&path).status();
        if created.map(|status| !status.success()).unwrap_or(true) {
            return;
        }
        let (sender, receiver) = mpsc::channel();
        let probe = path.clone();
        std::thread::spawn(move || {
            let _ = sender.send(load_or_create_key(&probe));
        });

        match receiver.recv_timeout(std::time::Duration::from_secs(2)) {
            Ok(Err(KeyError::NotRegular)) => {}
            Ok(other) => panic!("unexpected FIFO result: {:?}", other.map(|_| ())),
            Err(_) => panic!("key open blocked on a FIFO"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn key_creation_refuses_precreated_temp_path() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tmpdir("keytmp");
        let path = dir.join("files.key");
        let target = dir.join("target");
        fs::write(&target, b"keep").unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).unwrap();
        let temp = key_temp_path(&path);
        std::os::unix::fs::symlink(&target, &temp).unwrap();

        assert!(write_key_atomic(&path, &[9u8; 32]).is_err());
        assert_eq!(fs::read(&target).unwrap(), b"keep".to_vec());
        assert!(!path.exists());
        assert!(fs::symlink_metadata(&temp).unwrap().file_type().is_symlink());
    }

    #[test]
    fn unreadable_entropy_fails_closed() {
        let dir = tmpdir("entropy");
        assert!(matches!(
            rand_bytes_from(&dir),
            Err(KeyError::Entropy)
        ));
    }

    #[cfg(unix)]
    #[test]
    fn key_temp_is_removed_when_rename_fails() {
        let dir = tmpdir("keyrename");
        let path = dir.join("files.key");
        fs::create_dir(&path).unwrap();

        assert!(write_key_atomic(&path, &[3u8; 32]).is_err());
        assert!(!key_temp_path(&path).exists());
    }

    #[cfg(unix)]
    #[test]
    fn socket_parent_requires_private_directory() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tmpdir("sockparent");

        let private = dir.join("private");
        fs::create_dir(&private).unwrap();
        fs::set_permissions(&private, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(ensure_socket_parent(&private).is_ok());

        let shared = dir.join("shared");
        fs::create_dir(&shared).unwrap();
        fs::set_permissions(&shared, fs::Permissions::from_mode(0o775)).unwrap();
        assert!(ensure_socket_parent(&shared).is_err());
        assert_eq!(
            fs::metadata(&shared).unwrap().permissions().mode() & 0o777,
            0o775
        );

        let missing = dir.join("missing");
        assert!(ensure_socket_parent(&missing).is_ok());
        assert_eq!(
            fs::metadata(&missing).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }

    #[cfg(unix)]
    #[test]
    fn key_rejects_group_writable_and_symlink() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tmpdir("keyperm");
        let path = dir.join("files.key");
        fs::write(&path, [7u8; 32]).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(load_or_create_key(&path), Err(KeyError::TooPermissive)));
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let link = dir.join("link.key");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(matches!(load_or_create_key(&link), Err(KeyError::Symlink)));
    }

    #[test]
    fn rejects_traversal_and_absolute() {
        assert_eq!(check_relative("../etc"), Err(PathError::Traversal));
        assert_eq!(check_relative("a/../b"), Err(PathError::Traversal));
        assert_eq!(check_relative("a/.."), Err(PathError::Traversal));
        assert_eq!(check_relative(".."), Err(PathError::Traversal));
        assert_eq!(check_relative("/etc/passwd"), Err(PathError::Absolute));
        assert_eq!(check_relative("C:\\x"), Err(PathError::Absolute));
        assert!(check_relative("a/b/c").is_ok());
    }

    #[test]
    fn resolves_regular_file_under_root_only() {
        let dir = tmpdir("resolve");
        let root = canonical_root(&dir).unwrap();
        fs::create_dir_all(root.join("sub")).unwrap();
        fs::write(root.join("sub/file.txt"), b"hi").unwrap();
        let got = resolve_under_root(&root, "sub/file.txt").unwrap();
        assert_eq!(got, root.join("sub/file.txt"));
        assert_eq!(resolve_under_root(&root, "sub").unwrap_err(), PathError::NotRegular);
        assert_eq!(resolve_under_root(&root, "missing").unwrap_err(), PathError::NotFound);
        assert_eq!(resolve_under_root(&root, "../x").unwrap_err(), PathError::Traversal);
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlink_escape() {
        let dir = tmpdir("symlink");
        let root = canonical_root(&dir.join("root").tap_mkdir()).unwrap();
        let outside = dir.join("outside.txt");
        fs::write(&outside, b"secret").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("link.txt")).unwrap();
        assert_eq!(resolve_under_root(&root, "link.txt").unwrap_err(), PathError::SymlinkEscape);
    }

    trait TapMkdir {
        fn tap_mkdir(&self) -> &Self;
    }
    impl TapMkdir for PathBuf {
        fn tap_mkdir(&self) -> &Self {
            fs::create_dir_all(self).unwrap();
            self
        }
    }

    #[test]
    fn allowlist_fail_closed_and_env_union() {
        let dir = tmpdir("allow");
        let id = "a".repeat(64);
        // absent file + unset env => deny
        let mut al = Allowlist::with_env(Some(dir.join("nope.json")), Box::new(String::new));
        assert!(!al.check(&id));
        // unparseable => deny
        let path = dir.join("allowlist.json");
        fs::write(&path, b"not json").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let mut al = Allowlist::with_env(Some(path.clone()), Box::new(String::new));
        assert!(!al.check(&id));
        // valid file => allow
        fs::write(&path, format!("{{\"allowed_node_ids\":[\"{id}\"]}}")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let mut al = Allowlist::with_env(Some(path), Box::new(String::new));
        assert!(al.check(&id.to_uppercase()));
        // env union
        let mut al = Allowlist::with_env(Some(dir.join("nope.json")), Box::new(move || id.clone()));
        assert!(al.check(&"a".repeat(64)));
    }

    #[test]
    fn allowlist_rereads_on_change() {
        let dir = tmpdir("allowreload");
        let path = dir.join("allowlist.json");
        let id = "b".repeat(64);
        fs::write(&path, b"{\"allowed_node_ids\":[]}").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let mut al = Allowlist::with_env(Some(path.clone()), Box::new(String::new));
        assert!(!al.check(&id));
        // force size change
        fs::write(&path, format!("{{\"allowed_node_ids\":[\"{id}\"],\"x\":1}}")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert!(al.check(&id));
    }

    #[cfg(unix)]
    #[test]
    fn allowlist_reloads_after_permission_fix() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tmpdir("allowfix");
        let path = dir.join("allowlist.json");
        let id = "c".repeat(64);
        fs::write(&path, format!("{{\"allowed_node_ids\":[\"{id}\"]}}")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o664)).unwrap();
        let mut al = Allowlist::with_env(Some(path.clone()), Box::new(String::new));
        assert!(!al.check(&id));

        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(al.check(&id));
    }

    #[test]
    fn refuses_non_loopback_bind() {
        assert!(ensure_loopback("127.0.0.1:8080").is_ok());
        assert!(ensure_loopback("[::1]:8080").is_ok());
        assert!(ensure_loopback("tcp://127.0.0.1:9").is_ok());
        assert!(ensure_loopback("/run/blobsd.sock").is_ok());
        assert!(ensure_loopback("0.0.0.0:8080").is_err());
        assert!(ensure_loopback("192.168.1.1:8080").is_err());
        assert!(ensure_loopback("tcp://0.0.0.0:8080").is_err());
    }

    #[test]
    fn control_request_parsing() {
        let ping: control::Request = serde_json::from_str("{\"type\":\"ping\"}").unwrap();
        assert!(matches!(ping, control::Request::Ping));
        let t: control::Request = serde_json::from_str("{\"type\":\"ticket\",\"relpath\":\"a/b\"}").unwrap();
        match t {
            control::Request::Ticket { relpath } => assert_eq!(relpath, "a/b"),
            _ => panic!("wrong variant"),
        }
        let receive: control::Request = serde_json::from_str(
            "{\"type\":\"receive\",\"ticket\":\"abc\",\"expected_node_id\":\"aa\",\"expected_size\":3,\"max_bytes\":4}",
        )
        .unwrap();
        match receive {
            control::Request::Receive {
                ticket,
                expected_node_id,
                expected_size,
                max_bytes,
                timeout_ms,
            } => {
                assert_eq!(ticket, "abc");
                assert_eq!(expected_node_id, "aa");
                assert_eq!(expected_size, 3);
                assert_eq!(max_bytes, 4);
                assert_eq!(timeout_ms, None);
            }
            _ => panic!("wrong variant"),
        }
        assert!(serde_json::from_str::<control::Request>("{\"type\":\"wat\"}").is_err());
    }

    #[test]
    fn blobs_alpn_nonempty() {
        assert!(blobs_alpn().starts_with('/'));
    }

    #[cfg(unix)]
    #[test]
    fn private_scratch_dir_permissions_and_insecure_locations() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tmpdir("scratch-perm");
        let root = canonical_root(&dir.join("root").tap_mkdir()).unwrap();
        let inbox = prepare_inbound_dir(&dir.join("inbox"), &root, "inbox").unwrap();
        assert_eq!(
            fs::metadata(&inbox).unwrap().permissions().mode() & 0o777,
            0o700
        );

        let shared = dir.join("shared");
        fs::create_dir(&shared).unwrap();
        fs::set_permissions(&shared, fs::Permissions::from_mode(0o775)).unwrap();
        assert!(prepare_inbound_dir(&shared, &root, "inbox").is_err());
        assert_eq!(
            fs::metadata(&shared).unwrap().permissions().mode() & 0o777,
            0o775
        );

        let target = dir.join("real-inbox");
        fs::create_dir(&target).unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o700)).unwrap();
        let link = dir.join("linked-inbox");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(prepare_inbound_dir(&link, &root, "inbox").is_err());

        let inside = root.join("inbox");
        assert!(prepare_inbound_dir(&inside, &root, "inbox").is_err());
        assert!(!inside.exists());
    }

    #[cfg(unix)]
    #[test]
    fn startup_cleanup_removes_stale_inbox_and_store_entries() {
        let dir = tmpdir("scratch-clean");
        let root = canonical_root(&dir.join("root").tap_mkdir()).unwrap();
        let inbox = dir.join("inbox");
        let inbound_store = dir.join("inbound-store");
        {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = fs::DirBuilder::new();
            builder.mode(0o700);
            builder.create(&inbox).unwrap();
            builder.create(&inbound_store).unwrap();
        }
        fs::write(inbox.join("stale.part"), b"partial").unwrap();
        fs::write(inbound_store.join("stale-data"), b"partial").unwrap();
        std::os::unix::fs::symlink(dir.join("outside"), inbox.join("link")).unwrap();
        fs::create_dir(inbox.join("sub")).unwrap();
        fs::write(inbox.join("sub/old"), b"old").unwrap();

        let cleaned_inbox = prepare_inbound_dir(&inbox, &root, "inbox").unwrap();
        let cleaned_store =
            prepare_inbound_dir(&inbound_store, &root, "inbound store").unwrap();
        assert_eq!(fs::read_dir(&cleaned_inbox).unwrap().count(), 0);
        assert_eq!(fs::read_dir(&cleaned_store).unwrap().count(), 0);
        assert!(fs::symlink_metadata(dir.join("outside")).is_err());
    }

    #[test]
    fn scratch_guard_removes_file_on_drop() {
        let dir = tmpdir("scratch-guard");
        let root = canonical_root(&dir.join("root").tap_mkdir()).unwrap();
        let inbox = prepare_inbound_dir(&dir.join("inbox"), &root, "inbox").unwrap();
        let (file, guard) = create_scratch_file(&inbox).unwrap();
        let path = guard.path.clone();
        drop(file);
        assert!(path.exists());
        drop(guard);
        assert!(!path.exists());
    }

    async fn provider_with_ticket(
        seed: u8,
        data: Vec<u8>,
    ) -> (Endpoint, iroh::protocol::Router, BlobTicket) {
        use iroh::endpoint::presets;
        use iroh::protocol::Router;
        use iroh_blobs::store::mem::MemStore;
        use iroh_blobs::BlobsProtocol;
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(iroh::SecretKey::from_bytes(&[seed; 32]))
            .bind()
            .await
            .unwrap();
        let store = MemStore::new();
        let tag = store.blobs().add_slice(&data).await.unwrap();
        let ticket = BlobTicket::new(endpoint.addr(), tag.hash, tag.format);
        let router = Router::builder(endpoint.clone())
            .accept(iroh_blobs::ALPN, BlobsProtocol::new(&store, None))
            .spawn();
        (endpoint, router, ticket)
    }

    async fn make_receiver(
        seed: u8,
        dir: &Path,
        max_concurrent: usize,
    ) -> (Endpoint, InboundReceiver, PathBuf, PathBuf) {
        use iroh::endpoint::presets;
        let root = canonical_root(&dir.join("root").tap_mkdir()).unwrap();
        let inbox = prepare_inbound_dir(&dir.join("inbox"), &root, "inbox").unwrap();
        let store_dir =
            prepare_inbound_dir(&dir.join("inbound-store"), &root, "inbound store").unwrap();
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(iroh::SecretKey::from_bytes(&[seed; 32]))
            .bind()
            .await
            .unwrap();
        let receiver = InboundReceiver::with_concurrency(
            endpoint.clone(),
            store_dir.clone(),
            inbox.clone(),
            max_concurrent,
        );
        (endpoint, receiver, inbox, store_dir)
    }

    #[tokio::test]
    async fn receive_fetches_verifies_and_exports_owner_only_scratch() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tmpdir("receive-valid");
        let data = b"hello inbound".to_vec();
        let (provider, router, ticket) =
            provider_with_ticket(10, data.clone()).await;
        let (endpoint, receiver, inbox, store_dir) = make_receiver(11, &dir, 2).await;
        let expected_node = provider.id().to_string().to_ascii_lowercase();

        let response = receiver
            .receive(
                &ticket.to_string(),
                &expected_node,
                data.len() as u64,
                1024,
                Some(10_000),
            )
            .await
            .unwrap();

        let path = PathBuf::from(&response.path);
        assert_eq!(response.size, data.len() as u64);
        assert_eq!(fs::read(&path).unwrap(), data);
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            fs::metadata(&inbox).unwrap().permissions().mode() & 0o777,
            0o700
        );
        let root = canonical_root(&dir.join("root")).unwrap();
        assert!(resolve_under_root(&root, "../inbox/.inbound").is_err());

        fs::remove_file(&path).unwrap();
        assert_eq!(fs::read_dir(&store_dir).unwrap().count(), 0);
        endpoint.close().await;
        router.shutdown().await.unwrap();
        provider.close().await;
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn receive_refuses_foreign_ticket_node_without_writing() {
        let dir = tmpdir("receive-foreign");
        let data = b"foreign".to_vec();
        let (provider, router, ticket) =
            provider_with_ticket(20, data.clone()).await;
        let (endpoint, receiver, inbox, _store_dir) = make_receiver(21, &dir, 2).await;
        let foreign = "b".repeat(64);

        let error = receiver
            .receive(
                &ticket.to_string(),
                &foreign,
                data.len() as u64,
                1024,
                Some(10_000),
            )
            .await
            .unwrap_err();
        assert_eq!(error, ReceiveError::NodeMismatch);
        assert_eq!(fs::read_dir(&inbox).unwrap().count(), 0);

        let error = receiver
            .receive("not a ticket!", &foreign, 1, 2, Some(10_000))
            .await
            .unwrap_err();
        assert_eq!(error, ReceiveError::InvalidTicket);

        endpoint.close().await;
        router.shutdown().await.unwrap();
        provider.close().await;
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn receive_refuses_size_and_hash_mismatch_and_cleans_scratch() {
        let dir = tmpdir("receive-mismatch");
        let data = b"payload".to_vec();
        let (provider, router, ticket) =
            provider_with_ticket(30, data.clone()).await;
        let (endpoint, receiver, inbox, store_dir) = make_receiver(31, &dir, 2).await;
        let expected_node = provider.id().to_string().to_ascii_lowercase();

        let error = receiver
            .receive(
                &ticket.to_string(),
                &expected_node,
                (data.len() + 1) as u64,
                1024,
                Some(10_000),
            )
            .await
            .unwrap_err();
        assert_eq!(error, ReceiveError::SizeMismatch);
        assert_eq!(fs::read_dir(&inbox).unwrap().count(), 0);

        // A ticket for a different hash is not served and leaves no scratch.
        let wrong_ticket = BlobTicket::new(
            provider.addr(),
            iroh_blobs::Hash::new(b"other content"),
            BlobFormat::Raw,
        );
        let error = receiver
            .receive(
                &wrong_ticket.to_string(),
                &expected_node,
                data.len() as u64,
                1024,
                Some(10_000),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, ReceiveError::HashMismatch | ReceiveError::FetchFailed),
            "unexpected error: {error:?}"
        );
        assert_eq!(fs::read_dir(&inbox).unwrap().count(), 0);
        assert_eq!(fs::read_dir(&store_dir).unwrap().count(), 0);

        endpoint.close().await;
        router.shutdown().await.unwrap();
        provider.close().await;
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn receive_times_out_without_leaving_scratch() {
        let dir = tmpdir("receive-timeout");
        let data = vec![7u8; 512 * 1024];
        let (provider, router, ticket) =
            provider_with_ticket(40, data.clone()).await;
        let (endpoint, receiver, inbox, _store_dir) = make_receiver(41, &dir, 2).await;
        let expected_node = provider.id().to_string().to_ascii_lowercase();

        let error = receiver
            .receive(
                &ticket.to_string(),
                &expected_node,
                data.len() as u64,
                data.len() as u64,
                Some(1),
            )
            .await
            .unwrap_err();
        assert_eq!(error, ReceiveError::Timeout);
        assert_eq!(fs::read_dir(&inbox).unwrap().count(), 0);

        endpoint.close().await;
        router.shutdown().await.unwrap();
        provider.close().await;
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn receive_concurrency_bound_refuses_excess_requests() {
        let dir = tmpdir("receive-busy");
        let data = b"busy".to_vec();
        let (provider, router, ticket) =
            provider_with_ticket(50, data.clone()).await;
        let (endpoint, receiver, inbox, _store_dir) = make_receiver(51, &dir, 1).await;
        let expected_node = provider.id().to_string().to_ascii_lowercase();

        let permit = receiver.try_acquire_permit().unwrap();
        let error = receiver
            .receive(
                &ticket.to_string(),
                &expected_node,
                data.len() as u64,
                1024,
                Some(10_000),
            )
            .await
            .unwrap_err();
        assert_eq!(error, ReceiveError::Busy);
        assert_eq!(fs::read_dir(&inbox).unwrap().count(), 0);
        drop(permit);
        assert!(receiver.try_acquire_permit().is_ok());

        endpoint.close().await;
        router.shutdown().await.unwrap();
        provider.close().await;
        let _ = fs::remove_dir_all(&dir);
    }
}


// ---------------------------------------------------------------------------
// Allowlist-gating protocol wrapper
// ---------------------------------------------------------------------------

/// Wraps `iroh_blobs::BlobsProtocol`, closing non-allowlisted connections
/// without exchanging any blob data.
#[derive(Clone)]
pub struct AllowlistBlobs {
    inner: iroh_blobs::BlobsProtocol,
    allowlist: std::sync::Arc<std::sync::Mutex<Allowlist>>,
}

impl AllowlistBlobs {
    pub fn new(inner: iroh_blobs::BlobsProtocol, allowlist: std::sync::Arc<std::sync::Mutex<Allowlist>>) -> Self {
        Self { inner, allowlist }
    }
}

impl fmt::Debug for AllowlistBlobs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AllowlistBlobs").finish_non_exhaustive()
    }
}

impl iroh::protocol::ProtocolHandler for AllowlistBlobs {
    async fn accept(&self, connection: iroh::endpoint::Connection) -> Result<(), iroh::protocol::AcceptError> {
        let remote = connection.remote_id().to_string().to_ascii_lowercase();
        let allowed = self.allowlist.lock().map(|mut a| a.check(&remote)).unwrap_or(false);
        if !allowed {
            connection.close(1u32.into(), b"unauthorized");
            return Ok(());
        }
        self.inner.accept(connection).await
    }
}
