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
    }

    #[derive(Debug, Serialize)]
    pub struct PingResponse {
        pub ok: bool,
        pub version: String,
        pub alpn: String,
        pub node_id: String,
        pub root: String,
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
        assert!(serde_json::from_str::<control::Request>("{\"type\":\"wat\"}").is_err());
    }

    #[test]
    fn blobs_alpn_nonempty() {
        assert!(blobs_alpn().starts_with('/'));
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
