# blobsd — read-only iroh-blobs sidecar

Standalone Iroh endpoint serving a configured read-only root over the standard
iroh-blobs ALPN, enforcing the hermes-iroh-channel allowlist on every
connection, plus a loopback-only control socket. Python `iroh` has no blobs
protocol; this crate supplies it out-of-process. See the change
`openspec/` `outbound-file-delivery` and `../README.md`.

## Build

```bash
cargo build --release --manifest-path blobsd/Cargo.toml   # blobsd/
# release profile: opt-level 3, lto=thin, codegen-units=1, strip=true
```

Release binaries per platform are published by `.github/workflows/blobsd-release.yml`
(tag `blobsd-v*`). `blobsd --help` prints usage.

## Run

```bash
blobsd --root /path/to/files \
  --key ~/.hermes/plugins/iroh-channel/files.key \
  --socket ~/.hermes/plugins/iroh-channel/blobsd.sock \
  --store ~/.hermes/plugins/iroh-channel/blobsd-store \
  --allowlist ~/.hermes/plugins/iroh-channel/allowlist.json
```

- `--root` (required): served read-only root; only regular files under it are
  served; realpath + symlink confinement.
- `--key`: `files.key`, 32-byte secret, created once, never regenerated; regular
  file, owner-only `0600`, no symlink (same rules as `node.key`). **Add the
  sidecar's node id (and the app's node id) to `allowlist.json`.** Losing the
  key changes the node id.
- `--socket`: loopback-only control socket, owner-only `0600`. Unix-domain
  socket. systemd example: `systemd/blobsd.service`.
- `--allowlist`: shared channel allowlist; fail-closed (absent/empty/unparseable
  + unset `HERMES_IROH_ALLOWLIST` ⇒ no client accepted); re-read on
  mtime/size change; `HERMES_IROH_ALLOWLIST` env is unioned.

## Control protocol (loopback, length-prefixed JSON)

4-byte big-endian length + UTF-8 JSON. `ping` →
`{ok, version, alpn, node_id, root}`; `ticket {relpath}` →
`{ok, relpath, path, size, ticket}` (error otherwise). `ticket` is a bearer
credential; never log it. Blobs ALPN served: see `ping.alpn`
(`/iroh-bytes/4` for iroh-blobs 0.105).

## Install with the plugin

Place the `blobsd` binary alongside the plugin, run it (or the systemd unit),
set `files_dir` to the served root and `blobsd_socket` to the control socket,
allowlist its node id, then `serve_files` + `blobs-out` activate. The plugin
fails closed when `files_dir` is unset or the sidecar is unreachable.
