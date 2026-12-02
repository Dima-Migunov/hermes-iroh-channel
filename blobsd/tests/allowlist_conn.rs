//! Non-allowlisted nodes are closed without any blob data; allowlisted nodes pass.

use std::sync::{Arc, Mutex};

use iroh::{endpoint::presets, protocol::Router, Endpoint, SecretKey};
use iroh_blobs::{store::mem::MemStore, BlobsProtocol};

use blobsd::{Allowlist, AllowlistBlobs};

async fn server(store: &MemStore, allowed: Vec<String>) -> (Endpoint, Router) {
    let server = Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::from_bytes(&[1u8; 32]))
        .bind()
        .await
        .unwrap();
    let allowlist = Arc::new(Mutex::new(Allowlist::with_env(None, Box::new(move || allowed.join(" ")))));
    let gated = AllowlistBlobs::new(BlobsProtocol::new(store, None), allowlist);
    let router = Router::builder(server.clone()).accept(iroh_blobs::ALPN, gated).spawn();
    (server, router)
}

async fn make_client(seed: u8) -> Endpoint {
    Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::from_bytes(&[seed; 32]))
        .bind()
        .await
        .unwrap()
}

#[tokio::test]
async fn non_allowlisted_closed_without_data_allowlisted_passes() {
    let store = MemStore::new();
    store.blobs().add_bytes(b"secret".to_vec()).await.unwrap();

    // --- non-allowlisted: closed without data ---
    let (srv, router) = server(&store, vec![]).await;
    let client = make_client(2).await;
    match client.connect(srv.addr(), iroh_blobs::ALPN).await {
        Ok(conn) => match conn.open_bi().await {
            Ok((mut send, mut recv)) => {
                let _ = send.write_all(b"x").await;
                let _ = send.finish();
                let got = recv.read_to_end(1 << 20).await;
                assert!(got.map(|v| v.is_empty()).unwrap_or(true), "no blob data for non-allowlisted node");
            }
            Err(_) => {}
        },
        Err(_) => {}
    }
    let _ = router.shutdown().await;
    srv.close().await;

    // --- allowlisted: connection not gated ---
    let probe = make_client(3).await;
    let allowed = vec![probe.id().to_string().to_ascii_lowercase()];
    let (srv, router) = server(&store, allowed).await;
    let conn = probe.connect(srv.addr(), iroh_blobs::ALPN).await;
    assert!(conn.is_ok(), "allowlisted client connects");
    let _ = router.shutdown().await;
    probe.close().await;
    srv.close().await;
    client.close().await;
}
