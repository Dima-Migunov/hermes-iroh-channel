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
to the plugin's own `v<plugin version>` release: `blobsd-linux-x86_64`,
`blobsd-linux-aarch64`, `blobsd-macos-x86_64`, `blobsd-macos-arm64`, and
`SHA256SUMS.txt`. `blobsd --help` prints usage.

## Managed install (default)

Set only `files_dir` in the plugin config. When no sidecar answers on
`blobsd_socket`, the plugin downloads the matching asset from the plugin
release, verifies `SHA256SUMS.txt`, installs it owner-only under the plugin
state directory, starts it with the arguments below, pins its node id in
`blobsd.trust`, and restarts it on crash. An external sidecar is never
touched. `HERMES_IROH_BLOBSD_BIN=/path/to/blobsd` overrides the download for
air-gapped hosts (still supervised); `HERMES_IROH_BLOBSD_RELEASE_BASE`
overrides the release URL.

Linux assets require glibc ≥ 2.35 (ubuntu-22.04 build); macOS assets are
unsigned. Windows servers fail closed.

## Run (external hardened mode)

Run the sidecar yourself with the systemd unit as an example:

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
- `--inbox`: private owner-only (`0700`) inbound scratch inbox outside the
  served root; defaults to `<state>/blobsd-inbox`. Stale files are removed on
  startup and it is never reachable through outbound `ticket` resolution.
- `--inbound-store`: private owner-only (`0700`) inbound blob store outside the
  served root; defaults to `<state>/blobsd-inbound-store`. Cleared on startup.
- `--allowlist`: shared channel allowlist; fail-closed (absent/empty/unparseable
  + unset `HERMES_IROH_ALLOWLIST` ⇒ no client accepted); re-read on
  mtime/size change; `HERMES_IROH_ALLOWLIST` env is unioned.

## Control protocol (loopback, length-prefixed JSON)

4-byte big-endian length + UTF-8 JSON. `ping` →
`{ok, version, alpn, node_id, root, inbox}`; `ticket {relpath}` →
`{ok, relpath, path, size, ticket}`; `receive {ticket, expected_node_id,
expected_size, max_bytes, timeout_ms?}` → `{ok, path, size}` or
`{ok:false, error}`. `receive` verifies the ticket is a raw blob for the
expected authenticated client node, fetches it over iroh-blobs into the
inbound store with a progress cap, timeout, and concurrency bound, verifies
hash and declared size, exports a unique owner-only (`0600`) scratch file into
`inbox`, and aborts/removes partial data on cancellation or error. Errors use
stable codes and never echo a ticket. `ticket` is a bearer credential; never log
it. Blobs ALPN served: see `ping.alpn` (`/iroh-bytes/4` for iroh-blobs 0.105).

## Install with the plugin

### Managed (default)

Set `files_dir` to the served root and restart the gateway. The plugin installs
and supervises the matching binary; no manual key or allowlist entry for the
sidecar is needed. `/iroh_info` reports `files: ready (managed, ...)`.

### External

Place the `blobsd` binary alongside the plugin, run it (or the systemd unit),
set `files_dir` to the served root and `blobsd_socket` to the control socket,
and allowlist its node id. The plugin uses it as-is and never manages it. The
plugin fails closed when `files_dir` is unset or the sidecar is unreachable.
