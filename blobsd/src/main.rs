//! blobsd: read-only iroh-blobs sidecar for hermes-iroh-channel.
//!
//! - own Iroh endpoint identity (`files.key`, same rules as `node.key`)
//! - serves only regular files under a configured read-only root
//! - enforces the channel allowlist on every blobs connection
//! - loopback-only control socket: length-prefixed JSON `ping` / `ticket` / `receive`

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
    blobs_alpn, canonical_root, control, ensure_loopback, ensure_socket_parent,
    load_or_create_key, prepare_inbound_dir, resolve_under_root, Allowlist, AllowlistBlobs,
    InboundReceiver, PathError, SOCKET_MODE, VERSION,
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
    --inbox <DIR>           Private inbound scratch inbox [default: <key-dir>/blobsd-inbox]
    --inbound-store <DIR>   Private inbound blob store [default: <key-dir>/blobsd-inbound-store]
    --allowlist <PATH>      Channel allowlist.json [default: <key-dir>/allowlist.json]
    --help                  Print this help

CONTROL (loopback, length-prefixed JSON: 4-byte BE length + UTF-8 JSON):
    {\"type\":\"ping\"}                          -> self-description
    {\"type\":\"ticket\",\"relpath\":\"a/b\"}   -> size + opaque blob ticket
    {\"type\":\"receive\",\"ticket\":\"...\",    -> fetch inbound blob into scratch inbox
     \"expected_node_id\":\"<64-hex>\",\"expected_size\":N,\"max_bytes\":N}

ALPN served: see ping.alpn (iroh-blobs). Allowlist env: HERMES_IROH_ALLOWLIST.
";

struct Config {
    root: PathBuf,
    key_path: PathBuf,
    socket_path: PathBuf,
    store_dir: PathBuf,
    inbox_dir: PathBuf,
    inbound_store_dir: PathBuf,
    allowlist_path: Option<PathBuf>,
}

fn parse_args() -> Result<Config> {
    let mut root: Option<PathBuf> = None;
    let mut key_path: Option<PathBuf> = None;
    let mut socket_path: Option<PathBuf> = None;
    let mut store_dir: Option<PathBuf> = None;
    let mut inbox_dir: Option<PathBuf> = None;
    let mut inbound_store_dir: Option<PathBuf> = None;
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
            "--inbox" => inbox_dir = Some(PathBuf::from(args.next().context("--inbox needs a value")?)),
            "--inbound-store" => inbound_store_dir = Some(PathBuf::from(args.next().context("--inbound-store needs a value")?)),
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
    let inbox_dir = inbox_dir.unwrap_or_else(|| state_dir.join("blobsd-inbox"));
    let inbound_store_dir =
        inbound_store_dir.unwrap_or_else(|| state_dir.join("blobsd-inbound-store"));
    let allowlist_path = allowlist_path.or_else(|| Some(state_dir.join("allowlist.json")));

    Ok(Config {
        root,
        key_path,
        socket_path,
        store_dir,
        inbox_dir,
        inbound_store_dir,
        allowlist_path,
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber_init();
    let cfg = parse_args()?;

    // Key: created once, never regenerated, strict permissions.
    let secret_bytes = load_or_create_key(&cfg.key_path)
        .with_context(|| "loading files key")?;
    let secret = SecretKey::from_bytes(&secret_bytes);
    let node_id = secret.public().to_string().to_ascii_lowercase();

    std::fs::create_dir_all(&cfg.store_dir).ok();
    let store = FsStore::load(&cfg.store_dir).await.context("opening blob store")?;

    // Inbound scratch lives outside the served root and is cleared on startup.
    let inbox_dir = prepare_inbound_dir(&cfg.inbox_dir, &cfg.root, "inbound inbox")
        .map_err(|e| anyhow::anyhow!(e))?;
    let inbound_store_dir =
        prepare_inbound_dir(&cfg.inbound_store_dir, &cfg.root, "inbound store")
            .map_err(|e| anyhow::anyhow!(e))?;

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
        ensure_socket_parent(parent).map_err(|e| anyhow::anyhow!(e))?;
    }
    if socket_path.exists() {
        // Refuse to clobber anything that is not our stale socket.
        let meta = std::fs::symlink_metadata(&socket_path)?;
        if meta.file_type().is_symlink() || !is_socket(&meta) {
            bail!("control socket path exists and is not a socket");
        }
        std::fs::remove_file(&socket_path).ok();
    }

    let listener = bind_control(&socket_path).await?;
    restrict_socket(&socket_path)?;

    let receiver = Arc::new(InboundReceiver::new(
        endpoint.clone(),
        inbound_store_dir,
        inbox_dir.clone(),
    ));
    let ctx = ControlCtx {
        node_id,
        root: cfg.root.clone(),
        inbox: inbox_dir.to_string_lossy().into_owned(),
        store: store.clone(),
        endpoint: endpoint.clone(),
        receiver,
    };

    eprintln!("blobsd ready node_id={}", ctx.node_id);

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
    inbox: String,
    store: FsStore,
    endpoint: Endpoint,
    receiver: Arc<InboundReceiver>,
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

async fn read_exact_buffered(
    stream: &mut ControlStream,
    prefetched: &mut Vec<u8>,
    buf: &mut [u8],
) -> std::io::Result<()> {
    let mut offset = 0;
    while offset < buf.len() && !prefetched.is_empty() {
        let count = (buf.len() - offset).min(prefetched.len());
        buf[offset..offset + count].copy_from_slice(&prefetched[..count]);
        prefetched.drain(..count);
        offset += count;
    }
    if offset < buf.len() {
        stream.read_exact(&mut buf[offset..]).await?;
    }
    Ok(())
}

async fn handle_control(mut stream: ControlStream, ctx: ControlCtx) {
    let mut prefetched: Vec<u8> = Vec::new();
    loop {
        // 4-byte big-endian length prefix.
        let mut len_buf = [0u8; 4];
        if read_exact_buffered(&mut stream, &mut prefetched, &mut len_buf)
            .await
            .is_err()
        {
            return;
        }
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 || len > blobsd::MAX_CONTROL_BYTES {
            let _ = write_msg(&mut stream, &control::error("invalid frame length")).await;
            return;
        }
        let mut buf = vec![0u8; len];
        if read_exact_buffered(&mut stream, &mut prefetched, &mut buf)
            .await
            .is_err()
        {
            return;
        }
        let response = {
            let mut fut = Box::pin(process_request(&buf, &ctx));
            let mut probe_buf = [0u8; 1];
            loop {
                tokio::select! {
                    biased;
                    response = &mut fut => break response,
                    ready = stream.readable() => {
                        if ready.is_err() {
                            return;
                        }
                        match stream.try_read(&mut probe_buf) {
                            // Peer disconnected: dropping `fut` aborts the fetch
                            // and removes any scratch file via its drop guard.
                            Ok(0) => return,
                            Ok(count) => {
                                // Pipelined data is not a disconnect; keep it for
                                // the next request and wait for the reply.
                                prefetched.extend_from_slice(&probe_buf[..count]);
                                break fut.await;
                            }
                            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                            Err(_) => return,
                        }
                    }
                }
            }
        };
        if write_msg(&mut stream, &response).await.is_err() {
            // The requester vanished before receiving the scratch path; remove
            // the exported file instead of leaving it in the inbox.
            if response.get("ok") == Some(&serde_json::Value::Bool(true)) {
                if let Some(path) = response.get("path").and_then(|v| v.as_str()) {
                    blobsd::remove_scratch_path(Path::new(&ctx.inbox), Path::new(path));
                }
            }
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
            inbox: ctx.inbox.clone(),
        })
        .unwrap(),
        control::Request::Ticket { relpath } => match issue_ticket(ctx, &relpath).await {
            Ok(resp) => serde_json::to_value(resp).unwrap(),
            Err(e) => serde_json::to_value(control::error(e)).unwrap(),
        },
        control::Request::Receive {
            ticket,
            expected_node_id,
            expected_size,
            max_bytes,
            timeout_ms,
        } => match ctx
            .receiver
            .receive(
                &ticket,
                &expected_node_id,
                expected_size,
                max_bytes,
                timeout_ms,
            )
            .await
        {
            Ok(resp) => serde_json::to_value(resp).unwrap(),
            Err(error) => serde_json::to_value(control::error(error.code())).unwrap(),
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
fn restrict_socket(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(SOCKET_MODE))
        .with_context(|| format!("cannot restrict control socket {}", path.display()))
}

fn tracing_subscriber_init() {
    // Keep logs on stderr; never log tickets. We don't log secrets anywhere.
}
