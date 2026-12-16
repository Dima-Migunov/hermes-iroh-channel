//! End-to-end loopback test for the sidecar control `receive` path.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use iroh::{endpoint::presets, protocol::Router, Endpoint, SecretKey};
use iroh_blobs::store::mem::MemStore;
use iroh_blobs::ticket::BlobTicket;
use iroh_blobs::BlobsProtocol;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "blobsd-inbound-{name}-{}-{nanos}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    dir
}

async fn send_request(
    stream: &mut UnixStream,
    request: &serde_json::Value,
) -> serde_json::Value {
    let payload = serde_json::to_vec(request).unwrap();
    stream
        .write_all(&(payload.len() as u32).to_be_bytes())
        .await
        .unwrap();
    stream.write_all(&payload).await.unwrap();
    stream.flush().await.unwrap();
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).await.unwrap();
    let length = u32::from_be_bytes(header) as usize;
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

async fn wait_for_socket(socket: &Path) {
    for _ in 0..100 {
        if UnixStream::connect(socket).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("blobsd control socket was not ready");
}

async fn provider(data: Vec<u8>) -> (Endpoint, Router, BlobTicket) {
    let endpoint = Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::from_bytes(&[9u8; 32]))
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

#[tokio::test]
async fn control_ping_and_receive_work_over_loopback_socket() {
    let dir = temp_dir("control");
    let root = dir.join("served");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("served.txt"), b"served").unwrap();
    let key = dir.join("files.key");
    let socket = dir.join("blobsd.sock");
    let store = dir.join("store");
    let inbox = dir.join("inbox");
    let inbound_store = dir.join("inbound-store");
    let allowlist = dir.join("allowlist.json");

    let data = b"hello inbound over control".to_vec();
    let (provider_endpoint, provider_router, ticket) = provider(data.clone()).await;
    let expected_node = provider_endpoint.id().to_string().to_ascii_lowercase();

    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_blobsd"))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--key",
            key.to_str().unwrap(),
            "--socket",
            socket.to_str().unwrap(),
            "--store",
            store.to_str().unwrap(),
            "--inbox",
            inbox.to_str().unwrap(),
            "--inbound-store",
            inbound_store.to_str().unwrap(),
            "--allowlist",
            allowlist.to_str().unwrap(),
        ])
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    wait_for_socket(&socket).await;
    let mut stream = UnixStream::connect(&socket).await.unwrap();

    let ping = send_request(&mut stream, &serde_json::json!({"type": "ping"})).await;
    assert_eq!(ping["ok"], true);
    assert_eq!(ping["alpn"], blobsd::blobs_alpn());
    let inbox_canonical = std::fs::canonicalize(&inbox).unwrap();
    assert_eq!(ping["inbox"], inbox_canonical.to_string_lossy().as_ref());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let socket_mode = std::fs::metadata(&socket).unwrap().permissions().mode() & 0o777;
        assert_eq!(socket_mode, 0o600);
        let inbox_mode = std::fs::metadata(&inbox).unwrap().permissions().mode() & 0o777;
        assert_eq!(inbox_mode, 0o700);
    }

    let foreign = "f".repeat(64);
    let refused = send_request(
        &mut stream,
        &serde_json::json!({
            "type": "receive",
            "ticket": ticket.to_string(),
            "expected_node_id": foreign,
            "expected_size": data.len(),
            "max_bytes": data.len(),
            "timeout_ms": 5000,
        }),
    )
    .await;
    assert_eq!(refused["ok"], false);
    assert_eq!(refused["error"], "node_mismatch");
    assert_eq!(std::fs::read_dir(&inbox).unwrap().count(), 0);

    let response = send_request(
        &mut stream,
        &serde_json::json!({
            "type": "receive",
            "ticket": ticket.to_string(),
            "expected_node_id": expected_node,
            "expected_size": data.len(),
            "max_bytes": data.len(),
            "timeout_ms": 10_000,
        }),
    )
    .await;
    assert_eq!(response["ok"], true, "receive failed: {response}");
    let path = PathBuf::from(response["path"].as_str().unwrap());
    assert_eq!(response["size"], data.len() as u64);
    assert!(path.starts_with(&inbox_canonical));
    assert_eq!(std::fs::read(&path).unwrap(), data);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    // The plugin owns deleting the scratch file after reading it.
    std::fs::remove_file(&path).unwrap();

    let unknown = send_request(&mut stream, &serde_json::json!({"type": "wat"})).await;
    assert_eq!(unknown["ok"], false);

    let _ = child.kill().await;
    let _ = child.wait().await;
    let _ = provider_router.shutdown().await;
    provider_endpoint.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}
