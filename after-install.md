## Iroh Channel — Next Steps

✅ Plugin installed. Access is **denied by default**: no client can connect until
its node id is allowed.

### 1. Enable the plugin and the platform

The plugin name is `iroh-channel`; the platform it registers is `iroh`. The
supported terminal path is the helper:

```bash
scripts/enable.sh
```

It enables the plugin, sets `gateway.platforms.iroh.enabled=true`, verifies the
result with `hermes plugins list`, and prints the restart command for the
detected host. Re-running it is safe, and it never runs `pip install`.

Manual equivalent:

```bash
hermes plugins enable iroh-channel
hermes config set gateway.platforms.iroh.enabled true
```

Do **not** run `hermes gateway restart` from this session. The agent runs inside
the gateway process, so Hermes refuses with `gateway_lifecycle_block`; that
refusal is expected, not an installation failure.

#### Terminal helper

`scripts/enable.sh` is the supported terminal path. It does not restart the
gateway by default. `--restart` performs the restart and is only for a human
running the helper from a normal shell outside the gateway — restarting from
inside kills the agent session that invoked it. `scripts/enable.sh --help`
shows the options.

### 2. Stop here: a human or host restarts the gateway

Platform plugins load only when the gateway starts, and the agent cannot restart
the process that hosts it. Hand this one action to a human or to the host:

| Host | Restart path |
| --- | --- |
| Local Hermes Desktop | Quit and reopen the app, or use its restart control |
| Web host with controls | Use the host panel's restart or stop/start control |
| CLI or systemd | From a shell outside the gateway: `systemctl --user restart hermes-gateway.service` (fallback `hermes gateway restart`) |
| Remote Desktop client | The client cannot restart a gateway on another host; the host operator or host panel must do it |

There is no terminal-free command the plugin can supply for a remote gateway.
Ask the host operator.

### 3. Check `/iroh_info`

```text
/iroh_info
```

```text
node id: 3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29
ticket: endpointabc123...
endpoint: running
alpn: iroh-channel/3
relay: default
allowlist entries: 0
state dir: /home/you/.hermes/plugins/iroh-channel
```

`endpoint: running` confirms the restart took effect. While it says
`endpoint: not running`, `ticket: unavailable` and one `hint:` line name the
next step: install the SDK, fix an unreadable key, or enable the platform and
restart from outside the gateway.

### 4. Send the ticket to the client

Send the **ticket** to the client application. The **node id** is the value you
authorize in the next step, not the dial string.

### 5. Authorize the client

```text
/iroh_allow <client_node_id>
```

```text
allowlisted: 3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29
```

The entry is persisted to `allowlist.json` and applies to the next connection
without a restart. To revoke access, run:

```text
/iroh_revoke <client_node_id>
```

```text
revoked: 3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29
```

Removal applies to the node's next stream without a restart. If the id is also
set through `HERMES_IROH_ALLOWLIST`, the command reports
`still authorized: <normalized-id> (HERMES_IROH_ALLOWLIST)` instead; unset the
variable to remove that source. For scripted setups, set the id up front
instead:

```bash
hermes config set HERMES_IROH_ALLOWLIST "<64-hex-node-id>"
```

### Client protocol notes

- `session_id` is optional and defaults to `default`. A non-blank value must
  match `^(?!.*\.\.)[A-Za-z0-9_.-]{1,128}$`; spaces, `/`, `..`, control
  characters, Unicode, and values longer than 128 characters are rejected with
  `invalid_prompt`.
- Per-client defaults: 2 concurrent prompts, 30 prompts per 60-second window, and
  a 4 MiB response cap per turn. Exceeding them yields `too_many_streams`,
  `rate_limited`, or `response_too_large`. Tune them with
  `HERMES_IROH_MAX_STREAMS_PER_NODE`, `HERMES_IROH_MAX_PROMPTS_PER_MINUTE`, and
  `HERMES_IROH_MAX_RESPONSE_BYTES`.
- Removing a node id from the allowlist takes effect for that node's next stream;
  an in-flight turn may finish.

### File permissions

The node key and state directory must be owned by the current user. At startup
the plugin automatically tightens group/other permissions on its owned state
paths (state directory, node key, allowlist, and the managed `blobsd` tree), so
the standard Hermes install/update flow needs no manual `chmod`. A symlinked or
foreign-owned path is still refused.

If identity must survive a plugin reinstall, move state outside the plugin:

```bash
hermes config set HERMES_IROH_STATE_DIR "$HOME/.hermes/iroh-channel"
```

Move `node.key`, `allowlist.json`, and `blobsd/` into that directory before
restarting; the plugin creates or tightens the directory and files on startup.

### Dependency check

The plugin loads without the Python SDK, but the platform stays unavailable and
starts no endpoint. `hermes plugins enable` is what prepares `iroh>=1.2,<2` and
`hermes-channel-common>=0.5` from `pyproject.toml`; the shared package resolves
from the plugin's `[tool.uv.sources]` git source, with no separate shared plugin
install or pinned SHA. It asks for consent before installing into the managed
environment. Verify with:

```bash
python3 -c "import iroh, hermes_channel_common; print(iroh.__version__)"
```

If that fails, re-run `hermes plugins enable iroh-channel`, accept the dependency
prompt, and restart the gateway outside it. Do not `pip install iroh` into the
environment by hand: a manual install is not part of the managed dependency set
and is not retained when Hermes rebuilds that environment.

### Interactive blocks

Protocol-4 clients (`hermes-iroh-app` 0.25.0 paired with `iroh-channel` 5.9.0)
receive generated-UI tools when `ctx.register_tool` is available and a valid
generated `ui_contract/` is packaged. Interactive blocks are available only
when registration succeeds. Three tools are registered in the `iroh`
toolset: `present` (display-only, returns immediately), `prompt_user`
(async, waits for one correlated `answer` and returns it in the same turn), and
`render_spec` (async, waits for one `spec_validation` and returns issues and
feedback in the same turn so the model can repair the spec). UI tool calls do
not require progress-line matching; ordinary tool progress still correlates
through the existing progress-line rules. `prompt_user` and `render_spec` do not
end the turn; a prompt beginning with `⟨answer⟩` is forwarded unchanged and
never resolves a pending UI call. An immediate answer on a stream whose turn is
still busy may be rejected as `session_busy`.

When registration is unavailable or fails — including an older context without a
callable `register_tool`, a rejected registration, or missing/incompatible
generated contract artifacts — the platform still registers but interactive
blocks are unavailable. Its hint omits the UI tools, so chat falls back to
plain text.

When `prompt_user` is available, Hermes' built-in `clarify` calls are rendered
as the same interactive `prompt_user` UI and answered in the same turn. The
channel implements Hermes' native `send_clarify` card: question text, choices,
multi-select, free text ("Other"), Skip, and Cancel travel through
`prompt_user` frames, and the selected answer resolves the clarify result. The
built-in `clarify` tool is not shadowed and no `tools.override` opt-in is
needed. If no active Iroh stream can render the card, the gateway falls back to
its ordinary text clarify prompt.

### Keep the node identity across reinstalls

Nothing needs configuring: `node.key` and `allowlist.json` live in the installed
plugin directory, so the plugin uses whichever `HERMES_HOME` and profile it was
installed into. `hermes plugins update` preserves the key.

`hermes plugins remove` deletes the plugin directory, which takes the key with it
— a reinstall then creates a new node id and every client must be authorized
again. Only if the identity must survive a reinstall, move the state out:

```bash
hermes config set HERMES_IROH_STATE_DIR "$HOME/.hermes/iroh-channel"
```

Move the existing `node.key` there first, or the plugin will create a new one.
The key is created once and never regenerated; a malformed key makes startup fail
instead of silently changing the identity.

---

### Troubleshooting

| Issue | Solution |
|-------|----------|
| `gateway_lifecycle_block` when restarting | Expected: the agent is inside the gateway. Do not retry from the session; use the human or host restart step above |
| `endpoint: not running`, `ticket: unavailable` | The platform flag is off or the gateway has not restarted. Run `scripts/enable.sh`, then restart outside the gateway |
| `hint:` says the SDK is not importable | The `iroh` package is missing: `hermes plugins enable iroh-channel`, accept the dependency prompt, and restart |
| Client connects, then is immediately closed | Its node id is not allowlisted: run `/iroh_allow <node_id>` and reconnect |
| Clients on another network cannot connect | Relaying is disabled (`HERMES_IROH_RELAY=disabled`) and no direct address is reachable |
| `relay: invalid configuration` | `HERMES_IROH_RELAY` needs `disabled`/`off`/`none` or absolute http(s) URLs with a host and no userinfo |
| Startup fails naming the key mode | The key is a symlink or not owned by the current user; replace it with a regular owned file |
| Startup fails naming the state directory | The directory is a symlink or not owned by the current user; fix ownership or point `HERMES_IROH_STATE_DIR` at a private directory |
| Client gets `invalid_prompt` on a valid-looking prompt | `session_id` must match `^(?!.*\.\.)[A-Za-z0-9_.-]{1,128}$` |
| Client gets `rate_limited` | The per-node prompt rate was exceeded; wait for the 60-second window or raise `HERMES_IROH_MAX_PROMPTS_PER_MINUTE` |
| Client gets `response_too_large` | The reply exceeded the per-turn cap; raise `HERMES_IROH_MAX_RESPONSE_BYTES` |

---

### Optional: outbound file delivery (`iroh_serve_files` + `blobs-out`)

Disabled by default and fail-closed. The normal setup is one setting:

1. Set `files_dir` to a readable directory (platform
   `gateway.platforms.iroh.files_dir`, or env `HERMES_IROH_FILES_DIR`).
   `iroh_serve_files` / `blobs-out` only reads this folder, but the
   `managed-files` channel feature can also create, overwrite, and delete files
   under it when a client opts in.
   Optionally set `blobsd_socket` (default
   `~/.hermes/plugins/iroh-channel/blobsd.sock`; env
   `HERMES_IROH_BLOBSD_SOCKET`).
2. Restart the gateway. On Linux/macOS the plugin downloads the matching
   `blobsd` binary from its own `v<plugin version>` release, verifies
   `SHA256SUMS.txt`, installs it owner-only under the plugin state directory,
   starts it, and pins its node id. No manual sidecar, key, or allowlist entry
   for the sidecar is needed. `iroh_serve_files` is registered as soon as the root
   is readable; calls return a retryable error while the sidecar downloads or
   starts. `blobs-out` is advertised only when it is ready; the same readiness
   probe also advertises `blobs-in` and the sidecar node id (`blobs_node_id`)
   so opted-in clients can send large inbound attachments over iroh-blobs.
   Inbound scratch bytes live in a private owner-only inbox/store outside the
   served root and are deleted after reading, on failure, or at sidecar start.

Caps: 10 paths/call, caption ≤2000, max file 256 GiB
(`HERMES_IROH_SERVE_FILES_MAX_FILE_BYTES`), 2 concurrent downloads/node
(client-enforced). Supported raster image offers also carry an optional bounded
`preview` (base64 JPEG thumbnail) in `file_ref` so clients can show the image
before download; if preview generation fails or the frame would overflow its
64 KiB cap, the preview is omitted and the offer still succeeds. Tool results
never include preview bytes, tickets, or paths. `/iroh_info` shows one `files:`
line (`disabled`, `starting`, `ready (managed|external, version, alpn)`, or
`unavailable (reason)`) without roots, socket paths, or tickets.

**Air-gapped hosts.** Set `HERMES_IROH_BLOBSD_BIN=/path/to/blobsd`; the local
executable is still installed/started/supervised by the plugin. A compatible
mirror can set `HERMES_IROH_BLOBSD_RELEASE_BASE` instead.

**External hardened mode.** Run `blobsd` yourself (see
`blobsd/README.md` and `blobsd/systemd/blobsd.service`) with `--root`,
`--key`, `--socket`, `--store`, `--inbox`, `--inbound-store`, and
`--allowlist`; allowlist its node id in the channel allowlist, then point
`blobsd_socket` at it. The plugin detects and uses it as-is: it never
downloads, starts, stops, or replaces an external sidecar. Inbound blob
attachments remain inline when the sidecar is absent or not ready.

| Issue | Solution |
|-------|----------|
| `iroh_serve_files` not registered | `files_dir` unset/unreadable or the server platform is Windows/unsupported |
| `files: starting` for minutes | First managed install is downloading; a 404/network failure retries five times quickly, then every five minutes. Check the gateway log for state, not paths |
| `files: unavailable (checksum failed)` | The release asset did not match `SHA256SUMS.txt`; nothing was executed. Retry after the release finishes uploading |
| `files: unavailable (control socket occupied)` | An unresponsive process the plugin did not start owns `blobsd_socket`; stop it or choose another socket |
| `blobs-out` or `blobs-in` not advertised | Sidecar not ready or not reporting the expected blobs ALPN at handshake time; check `files:` and the private `blobsd.log` |
| Blob attachment fails with `attachment_transfer_failed` | The sidecar could not fetch the client ticket; check sidecar readiness/connectivity and retry, or use inline attachments when `blobs-in` is unavailable |
| Model can't find a file | Use a path relative to `files_dir`, no `..`, no absolute paths; archive directories first; it must be a regular file, symlink escapes rejected |

**Platforms.** Linux assets are gnu builds from ubuntu-22.04 (glibc ≥ 2.35);
macOS assets are unsigned. Windows servers fail closed. Updating the plugin
replaces the managed binary on the next gateway start; the child stops with
the gateway and leaves no system service behind.
