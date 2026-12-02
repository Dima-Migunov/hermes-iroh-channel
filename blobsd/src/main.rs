//! blobsd: read-only iroh-blobs sidecar for hermes-iroh-channel.
//!
//! - own Iroh endpoint identity (`files.key`, same rules as `node.key`)
//! - serves only regular files under a configured read-only root
//! - enforces the channel allowlist on every blobs connection
//! - loopback-only control socket: length-prefixed JSON `ping` / `ticket`

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{bail, Context, Result};
use iroh::{endpoint::presets, protocol::Router, Endpoint, SecretKey};
use iroh_blobs::{
    api::{blobs::AddPathOptions, proto::ImportMode},
    store::fs::FsStore,
    ticket::BlobTicket,
    BlobFormat, BlobsProtocol,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use blobsd::{
    blobs_alpn, canonical_root, control, ensure_loopback, load_or_create_key, resolve_under_root,
    Allowlist, AllowlistBlobs, PathError, SOCKET_MODE, VERSION,
};

const USAGE: &str = "\
blobsd - read-only iroh-blobs sidecar

USAGE:
    blobsd --root <DIR> [OPTIONS]

REQUIRED:
    --root <DIR>            Served read-only root directory

OPTIONS:
    --key <PATH>            files.key path [default: <root-parent>/files.key]
    --socket <PATH>         Loopback control socket [default: <key-dir>/blobsd.sock]
    --store <DIR>           Blob store dir [default: <key-dir>/blobsd-store]
    --allowlist <PATH>      Channel allowlist.json [default: <key-dir>/allowlist.json]
    --help                  Print this help

CONTROL (loopback, length-prefixed JSON: 4-byte BE length + UTF-8 JSON):
    {\"type\":\"ping\"}                          -> self-description
    {\"type\":\"ticket\",\"relpath\":\"a/b\"}   -> size + opaque blob ticket

ALPN served: see ping.allowpn (iroh-blobs). Allowlist env: HERMES_IROH_ALLOWLIST.
";

struct Config {
    root: PathBuf,
    key_path: PathBuf,
    socket_path: PathBuf,
    store_dir: PathBuf,
    allowlist_path: Option<PathBuf>,
}

fn parse_args() -> Result<Config> {
    let mut root: Option<PathBuf> = None;
    let mut key_path: Option<PathBuf> = None;
    let mut socket_path: Option<PathBuf> = None;
    let mut store_dir: Option<PathBuf> = None;
    let mut allowlist_path: Option<PathBuf> = None;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print!("{USAGE}");
                std::process::exit(0);
            }
            "--root" => root = Some(PathBuf::from(args.next().context("--root needs a value")?)),
            "--key" => key_path = Some(PathBuf::from(args.next().context("--key needs a value")?)),
            "--socket" => socket_path = Some(PathBuf::from(args.next().context("--socket needs a value")?)),
            "--store" => store_dir = Some(PathBuf::from(args.next().context("--store needs a value")?)),
            "--allowlist" => allowlist_path = Some(PathBuf::from(args.next().context("--allowlist needs a value")?)),
            other => bail!("unknown argument: {other}\n\n{USAGE}"),
        }
    }

    let root = root.context("--root is required\n\n".to_string() + USAGE)?;
    let root = canonical_root(&root).context("served root")?;

    // Default state location: alongside the plugin state, NOT inside the served root.
    let state_dir = key_path
        .as_ref()
        .and_then(|p| p.parent().map(|p| p.to_path_buf()))
        .unwrap_or_else(|| root.parent().map(|p| p.to_path_buf()).unwrap_or_else(|| PathBuf::from(".")));

    let key_path = key_path.unwrap_or_else(|| state_dir.join("files.key"));
    let socket_path = socket_path.unwrap_or_else(|| state_dir.join("blobsd.sock"));
    let store_dir = store_dir.unwrap_or_else(|| state_dir.join("blobsd-store"));
    let allowlist_path = allowlist_path.or_else(|| Some(state_dir.join("allowlist.json")));

    Ok(Config { root, key_path, socket_path, store_dir, allowlist_path })
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber_init();
    let cfg = parse_args()?;

    // Key: created once, never regenerated, strict permissions.
    let secret_bytes = load_or_create_key(&cfg.key_path)
        .with_context(|| format!("loading key {}", cfg.key_path.display()))?;
    let secret = SecretKey::from_bytes(&secret_bytes);
    let node_id = secret.public().to_string().to_ascii_lowercase();

    std::fs::create_dir_all(&cfg.store_dir).ok();
    let store = FsStore::load(&cfg.store_dir).await.context("opening blob store")?;

    let allowlist = Arc::new(Mutex::new(Allowlist::new(cfg.allowlist_path.clone())));

    let endpoint = Endpoint::builder(presets::N0)
        .secret_key(secret)
        .bind()
        .await
        .context("binding iroh endpoint")?;

    let blobs = BlobsProtocol::new(&store, None);
    let gated = AllowlistBlobs::new(blobs, allowlist.clone());
    let router = Router::builder(endpoint.clone()).accept(iroh_blobs::ALPN, gated).spawn();

    // Control socket: loopback only.
    let socket_path = cfg.socket_path.clone();
    ensure_loopback(&socket_path.to_string_lossy()).map_err(|e| anyhow::anyhow!(e))?;
    if let Some(parent) = socket_path.parent() {
        std::fs::create_dir_all(parent).ok();
        restrict_dir(parent);
    }
    if socket_path.exists() {
        // Refuse to clobber anything that is not our stale socket.
        let meta = std::fs::symlink_metadata(&socket_path)?;
        if meta.file_type().is_symlink() || !is_socket(&meta) {
            bail!("control socket path {} exists and is not a socket", socket_path.display());
        }
        std::fs::remove_file(&socket_path).ok();
    }

    let listener = bind_control(&socket_path).await?;
    restrict_socket(&socket_path);

    let ctx = ControlCtx {
        node_id,
        root: cfg.root.clone(),
        store: store.clone(),
        endpoint: endpoint.clone(),
    };

    let root_display = cfg.root.to_string_lossy().into_owned();
    eprintln!("blobsd ready node_id={} root={} socket={}", ctx.node_id, root_display, socket_path.display());

    let accept = async {
        loop {
            match listener.accept().await {
                Ok((stream, _addr)) => {
                    let ctx = ctx.clone();
                    tokio::spawn(handle_control(stream, ctx));
                }
                Err(_) => continue,
            }
        }
    };

    tokio::select! {
        _ = accept => {}
        _ = tokio::signal::ctrl_c() => {}
    }

    router.shutdown().await?;
    Ok(())
}

#[derive(Clone)]
struct ControlCtx {
    node_id: String,
    root: PathBuf,
    store: FsStore,
    endpoint: Endpoint,
}

#[cfg(unix)]
type ControlStream = tokio::net::UnixStream;
#[cfg(unix)]
type ControlListener = tokio::net::UnixListener;

#[cfg(unix)]
async fn bind_control(path: &Path) -> Result<ControlListener> {
    Ok(ControlListener::bind(path)?)
}

#[cfg(not(unix))]
compile_error!("blobsd control socket currently requires a Unix-like platform");

async fn handle_control(mut stream: ControlStream, ctx: ControlCtx) {
    loop {
        // 4-byte big-endian length prefix.
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).await.is_err() {
            return;
        }
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 || len > blobsd::MAX_CONTROL_BYTES {
            let _ = write_msg(&mut stream, &control::error("invalid frame length")).await;
            return;
        }
        let mut buf = vec![0u8; len];
        if stream.read_exact(&mut buf).await.is_err() {
            return;
        }
        let response = process_request(&buf, &ctx).await;
        if write_msg(&mut stream, &response).await.is_err() {
            return;
        }
    }
}

async fn write_msg<T: serde::Serialize>(stream: &mut ControlStream, msg: &T) -> Result<()> {
    let payload = serde_json::to_vec(msg)?;
    let len = (payload.len() as u32).to_be_bytes();
    stream.write_all(&len).await?;
    stream.write_all(&payload).await?;
    stream.flush().await?;
    Ok(())
}

async fn process_request(raw: &[u8], ctx: &ControlCtx) -> serde_json::Value {
    let req: control::Request = match serde_json::from_slice(raw) {
        Ok(r) => r,
        Err(_) => return serde_json::to_value(control::error("invalid request")).unwrap(),
    };
    match req {
        control::Request::Ping => serde_json::to_value(control::PingResponse {
            ok: true,
            version: VERSION.to_string(),
            alpn: blobs_alpn(),
            node_id: ctx.node_id.clone(),
            root: ctx.root.to_string_lossy().into_owned(),
        })
        .unwrap(),
        control::Request::Ticket { relpath } => match issue_ticket(ctx, &relpath).await {
            Ok(resp) => serde_json::to_value(resp).unwrap(),
            Err(e) => serde_json::to_value(control::error(e)).unwrap(),
        },
    }
}

async fn issue_ticket(ctx: &ControlCtx, relpath: &str) -> Result<control::TicketResponse, String> {
    let path = resolve_under_root(&ctx.root, relpath).map_err(|e| match e {
        PathError::Traversal => "traversal rejected".to_string(),
        PathError::Absolute => "absolute path rejected".to_string(),
        PathError::OutsideRoot | PathError::SymlinkEscape => "outside root".to_string(),
        PathError::NotRegular => "not a regular file".to_string(),
        PathError::NotFound => "not found".to_string(),
        PathError::Io(_) => "io error".to_string(),
    })?;

    let size = std::fs::metadata(&path).map_err(|_| "io error".to_string())?.len();

    let tag = ctx
        .store
        .blobs()
        .add_path_with_opts(AddPathOptions {
            path: path.clone(),
            mode: ImportMode::TryReference,
            format: BlobFormat::Raw,
        })
        .await
        .map_err(|_| "failed to import".to_string())?;

    let node_id: iroh::EndpointId = ctx.endpoint.id();
    let ticket = BlobTicket::new(node_id.into(), tag.hash, tag.format).to_string();

    Ok(control::TicketResponse {
        ok: true,
        relpath: relpath.to_string(),
        path: path.to_string_lossy().into_owned(),
        size,
        ticket,
    })
}

#[cfg(unix)]
fn is_socket(meta: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::FileTypeExt;
    meta.file_type().is_socket()
}

#[cfg(unix)]
fn restrict_dir(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
}

#[cfg(unix)]
fn restrict_socket(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(SOCKET_MODE));
}

#[cfg(not(unix))]
fn restrict_dir(_path: &Path) {}
#[cfg(not(unix))]
fn restrict_socket(_path: &Path) {}

fn tracing_subscriber_init() {
    // Keep logs on stderr; never log tickets. We don't log secrets anywhere.
}
