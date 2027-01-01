# Iroh Channel for Hermes Agent

A Hermes Agent `platform` plugin that gives the agent a direct peer-to-peer
channel over [Iroh](https://iroh.computer). Clients dial the agent's node by
ticket, authenticate with node keys, and exchange newline-delimited JSON frames
over QUIC bidirectional streams. No inbound port, no platform account, and no
relay account are required to run the plugin.

## What this is for

Iroh Channel connects Hermes Agent to a desktop client over one direct, encrypted
Iroh connection. Use it to chat with the agent from another machine without an
inbound port, a VPN, or a platform account. This plugin is the server half: it
serves allowlisted clients, and a client application is required to talk to it.

## Client application

**Hermes Iroh App** ([`hermes-iroh-app`](https://github.com/Dima-Migunov/hermes-iroh-app))
is the supported desktop client for Windows, macOS (Apple Silicon), and Linux.
Download a build from its
[releases page](https://github.com/Dima-Migunov/hermes-iroh-app/releases).

The app generates a stable client node id, shown under Connection on its Settings
page. Allowlist that node id on the server with
`/iroh_allow <client_node_id>` before the app can connect. The id is derived from
the app's local key and survives app restarts; losing that key creates a new node
id that must be allowlisted again.

This repository is the plugin directory: install it with
`hermes plugins install Dima-Migunov/hermes-iroh-channel`.

## Quick start

1. Install the plugin:
   `hermes plugins install Dima-Migunov/hermes-iroh-channel`
   ([details](#installation)).
2. Enable it with `scripts/enable.sh`, or use the
   [manual commands](#1-enable-the-plugin-and-the-platform).
3. [Restart the gateway from outside it](#2-restart-the-gateway-from-outside-it).
4. Read the ticket with `/iroh_info` ([details](#3-check-iroh_info)).
5. Install Hermes Iroh App ([download](#client-application)).
6. Copy the client node id from the app's Settings page and authorize it with
   `/iroh_allow <client_node_id>` ([details](#5-authorize-the-client)).
7. Paste the ticket into the app's server target field in Settings, then connect
   ([details](#4-send-the-ticket)).

## Layout

| Path | Purpose |
| --- | --- |
| `plugin.yaml` | Hermes manifest (`kind: platform`, name `iroh-channel`) |
| `pyproject.toml` | Runtime dependencies (`iroh>=2.0,<3`, `hermes-channel-common>=0.5`) and test extra |
| `__init__.py` | Import-light entry point delegating to `gateway_adapter.register` |
| `transport.py` | Iroh endpoint, node identity, allowlist, frame codec, stream sessions |
| `gateway_adapter.py` | Thin Iroh platform adapter built on `hermes_channel_common` |
| `tools.py` | Deferred `present` tool schema, acknowledgement, and registration |
| `after-install.md` | Post-install steps Hermes shows after the plugin is installed |
| `tests/` | Unit and loopback integration tests |

`transport.py` has no Hermes imports, so the protocol layer can be exercised in a
plain Python environment. Hermes imports live inside `gateway_adapter.register()`.

## Installation

The plugin declares its shared library as a floating Python dependency:
`hermes-channel-common>=0.5` in `project.dependencies` with
`[tool.uv.sources] hermes-channel-common = { git = "https://github.com/Dima-Migunov/hermes-channel-common.git" }`
and no `rev`, `tag`, or `branch`. Enabling the plugin resolves that package
into the workspace; there is no separate shared plugin install or pinned SHA.

```bash
# from GitHub
hermes plugins install Dima-Migunov/hermes-iroh-channel
```

The install clones the repository into `~/.hermes/plugins/iroh-channel/` and
leaves the plugin disabled. It asks `Enable 'iroh-channel' now? [y/N]`; answering
no is the default, so enabling is a separate, explicit step.

### 1. Enable the plugin and the platform

The helper is the supported terminal path:

```bash
scripts/enable.sh
```

It enables `iroh-channel`, sets `gateway.platforms.iroh.enabled=true`, verifies
the result with `hermes plugins list`, and prints the restart command for the
detected host. Re-running it is safe, and it never runs `pip install`.

Manual equivalent:

```bash
hermes plugins enable iroh-channel
hermes config set gateway.platforms.iroh.enabled true
```

`hermes plugins enable` is also the step that prepares the plugin's Python
dependencies: Hermes reads `pyproject.toml` (`iroh>=2.0,<3` and
`hermes-channel-common>=0.5`), asks for consent, and installs them into the
managed environment. The shared package resolves from the plugin's
`[tool.uv.sources]` git source, not from a separate plugin. Do not `pip install
iroh` yourself — a manually installed package is not part of that managed
environment and is not retained when Hermes rebuilds it.

Enabling the plugin loads `register()`. The endpoint itself binds when the
gateway connects the `iroh` platform, which is the second switch above.
Without the `iroh` package the plugin still loads, but reports the platform as
unavailable with an install hint and starts no endpoint.

#### Terminal helper

`scripts/enable.sh` is the supported terminal path. It does not restart the
gateway by default. `--restart` performs the restart and is only for a human
running the helper from a normal shell outside the gateway: restarting from
inside kills the agent session that invoked it. `scripts/enable.sh --help`
lists the options.

### 2. Restart the gateway from outside it

Platform plugins load only when the gateway starts. The agent runs inside the
gateway process, so it cannot restart that process; Hermes refuses with
`gateway_lifecycle_block`, and that refusal is expected. One human or host
action performs the restart:

| Host | Restart path |
| --- | --- |
| Local Hermes Desktop | Quit and reopen the app, or use its restart control |
| Web host with controls | Use the host panel's restart or stop/start control |
| CLI or systemd | From a shell outside the gateway: `systemctl --user restart hermes-gateway.service` (fallback `hermes gateway restart`) |
| Remote Desktop client | The client cannot restart a gateway on another host; the host operator or host panel must do it |

The helper prints the command for the detected host. It does not run it unless
a human passes `--restart` outside the gateway.

### 3. Check `/iroh_info`

```text
/iroh_info
```

When the endpoint is running, the output contains `endpoint: running` and a
dial ticket. While it says `endpoint: not running` and `ticket: unavailable`, a
`hint:` line names the next step. See [Slash commands](#slash-commands) for the
full output.

### 4. Send the ticket

Send the ticket to Hermes Iroh App: paste it into the app's server target field
in Settings. The node id identifies this agent; the ticket is the dial string.

### 5. Authorize the client

```text
/iroh_allow <client_node_id>
```

The client's node id must be in the allowlist before it can connect. Additions
take effect for the next connection without a restart. See
[`/iroh_allow`](#iroh_allow-client_node_id).

Revoke access later with `/iroh_revoke <client_node_id>`; removal also takes
effect for the node's next stream without a restart. See
[`/iroh_revoke`](#iroh_revoke-client_node_id).

### Troubleshooting installation

| Symptom | Cause | Action |
| --- | --- | --- |
| `gateway_lifecycle_block` | Expected: the agent is inside the gateway | Use the human or host restart step; do not retry the command from the session |
| `endpoint: not running` / `ticket: unavailable` | Platform disabled or the gateway has not restarted | Run `scripts/enable.sh`, then restart outside the gateway |
| `hint:` names the missing SDK | `iroh` is not importable | `hermes plugins enable iroh-channel`, accept the dependency prompt, restart |
| Client connects and is closed immediately | Node id not allowlisted | Run `/iroh_allow <node_id>` and reconnect |
| Clients time out while connecting under load | Pending handshake admission cap reached | Retry; raise `HERMES_IROH_MAX_PENDING_HANDSHAKES` if the host has capacity |
| Client gets `invalid_prompt` | `session_id` failed the grammar | Use only ASCII letters, digits, `_`, `.`, `-`, at most 128 characters, without `..` |

### Troubleshooting tool frames

Tool-frame correlation is silent by default. To enable content-free diagnostics for
one gateway process, prefix the normal gateway launch command with
`HERMES_IROH_DEBUG_TOOL_FRAMES=1`:

```bash
HERMES_IROH_DEBUG_TOOL_FRAMES=1 <your-normal-gateway-launch-command>
```

Only `1`, `true`, `yes`, and `on` (case-insensitive, with surrounding whitespace
ignored) enable it. Reproduce one turn, then inspect the gateway log for lines
prefixed with `iroh tool-frames debug:`. The gateway logger must be at `DEBUG`
level; otherwise these records are filtered out. Remove the variable and restart
normally when finished.

The report contains only correlation metadata: a short stream hash, record and
candidate counts, call ids and tool names, match counts, skip reasons, and text or
buffer lengths. For example, `event=candidate_select ... candidates=2 matches=2
reason=ambiguous` means the visible progress matched more than one unannounced
call. `reason=no_records` means no captured or recent call was available;
`no_match` means candidates existed but none matched; `already_announced` means
the matching call was already emitted; and `invalid_arguments` means a matched
record could not be bounded into a safe frame. `router_buffer` and
`final_delivery` events explain delivery decisions and final collection using
lengths and statuses only.

Diagnostics never include progress text, paths, argument keys or values, file
contents, queries, credentials, raw Hermes session ids, chat ids, node ids, or
client identity. They are debug for this change's correlation only and do not
change assistant-text delivery.

For a reproducible install, pin the commit:

```bash
hermes plugins install Dima-Migunov/hermes-iroh-channel --ref <40-character-commit-sha>
```

To work from a local checkout instead, copy the directory into
`~/.hermes/plugins/iroh-channel/` and run `hermes plugins enable iroh-channel`.
`hermes plugins install` takes a catalog name, `owner/repo`, or a Git URL — a
local filesystem path is not a supported source.

### Updating an installed plugin

```bash
hermes plugins check-updates
hermes plugins update iroh-channel
hermes gateway restart
```

Mutable state (node key, allowlist, managed `blobsd` tree, control socket, and
ownership marker) lives outside the plugin checkout in the external state
directory, so standard updates need no gateway stop, socket deletion, `chmod`,
or state environment variables. Resolution of the plugin's dependencies also
picks up the current `hermes-channel-common` default-branch commit, so there is
no separate shared plugin to update. The declared
`hermes-channel-common>=0.5` requirement string stays unchanged, so an update
does not add a new dependency-consent prompt. If Hermes does not hot-activate
the new Python code automatically, a normal gateway restart loads it. Startup
checks that the loaded shared library provides the external-state helpers and
reports a clear diagnostic naming `hermes-channel-common` if an old copy is
still loaded.

One-time legacy 5.9.x upgrade: the old release still keeps its live
`blobsd.sock` in the plugin directory, so the single update from 5.9.x can
still fail with `No such device or address` while a legacy sidecar runs. Stop
the gateway once before that first update (remove a leftover stale socket in
the plugin directory only if one remains):

```bash
hermes gateway stop
hermes plugins update iroh-channel
hermes gateway start
```

The new version automatically migrates legacy `node.key`, `allowlist.json`,
and `blobsd/` state on its first start. After that, updates work with the
gateway running without stop/chmod/socket/environment steps.

A pinned install (`pinned@<sha>`) is not moved by `plugins update`; install the
desired commit explicitly:

```bash
hermes plugins install Dima-Migunov/hermes-iroh-channel --ref <sha> --force --yes-deps --enable
hermes gateway restart
```

After either path, confirm the managed sidecar is healthy (paths shown for the
default profile; profile installs use their own state directory):

```bash
pgrep -af plugin-state/iroh-channel/blobsd/bin/blobsd
ls -l ~/.hermes/plugin-state/iroh-channel/blobsd.sock
tail -3 ~/.hermes/plugin-state/iroh-channel/blobsd/blobsd.log
```

## Configuration

State lives outside the plugin checkout in a profile-scoped directory resolved
without Hermes imports. For an installed plugin at `<home>/plugins/iroh-channel`
the default is `<home>/plugin-state/iroh-channel`; a profile install at
`<home>/profiles/<profile>/plugins/iroh-channel` resolves to
`<home>/profiles/<profile>/plugin-state/iroh-channel`, so profiles never share
keys, allowlists, sockets, or sidecars by default. A non-standard checkout
falls back to `<HERMES_HOME or ~/.hermes>/plugin-state/<plugin-name>`. No
configuration is needed for the normal flow. These are the settings the
manifest declares, all optional:

| Variable | Default | Meaning |
| --- | --- | --- |
| `HERMES_IROH_ALLOWLIST` | unset | Comma- or whitespace-separated node ids, unioned with the allowlist file |
| `HERMES_IROH_RELAY` | unset | Relay mode: unset/blank for the n0 default relays, `disabled`/`off`/`none` to disable relaying, or a comma-separated relay URL list |
| `HERMES_IROH_TURN_TIMEOUT` | `600` | Seconds to wait for a gateway turn before the stream fails with `timeout`; finite values from `1` to `86400` |
| `HERMES_IROH_MAX_PENDING_HANDSHAKES` | `32` | Concurrent incoming handshakes admitted before excess connections are refused |
| `HERMES_IROH_MAX_STREAMS_PER_NODE` | `2` | Concurrent prompts allowed per authenticated node id |
| `HERMES_IROH_MAX_PROMPTS_PER_MINUTE` | `30` | Prompts allowed per authenticated node id in a sliding 60-second window |
| `HERMES_IROH_MAX_RESPONSE_BYTES` | `4194304` (4 MiB) | Response content bytes forwarded per turn before `response_too_large` |

The four quota limits must be positive integers. `HERMES_IROH_TURN_TIMEOUT`
must be finite and between 1 and 86400 seconds. An invalid value fails startup
instead of silently falling back to the default.

### State directory and key file

Mutable state — `node.key`, `allowlist.json`, the managed `blobsd/` tree
(including `files.key`, `blobsd.trust`, store, binary, and logs),
`blobsd.sock`, and the private ownership marker `.hermes-state-owner.json` —
lives in the external state directory, never in the installed plugin checkout.
The node secret is a raw 32-byte Ed25519 key stored as
`<state_dir>/node.key`; it is created on first start and never regenerated, so
the node id is stable across restarts, updates, and reinstalls.

- Startup claims the state directory for the resolved plugin/profile scope
  before reading, migrating, or writing state. The owner marker contains only a
  version and scope token (never key material) and is mode `0600`. A directory
  already owned by another scope — for example a shared
  `HERMES_IROH_STATE_DIR` between two profiles — fails closed with an ownership
  diagnostic without reading or changing the owner's key, allowlist, state, or
  sidecar. Symlinked, foreign-owned, unreadable, or malformed markers also fail
  closed.
- Optional path overrides: `HERMES_IROH_STATE_DIR` moves the state directory,
  `HERMES_IROH_KEY_PATH` moves only the key file, and
  `HERMES_IROH_BLOBSD_SOCKET` (or the `blobsd_socket` config key) moves the
  control socket. Any override resolving inside the plugin directory is
  rejected with a diagnostic naming the setting and path. Setting an explicit
  override disables automatic legacy plugin-local migration.
- Startup automatically tightens owned permissive state paths to owner-only
  modes (`0700` directories, `0600` regular files, `0700` executables) without
  manual `chmod`: state directory, key, allowlist, managed `blobsd/` tree, and
  keys/stores/logs. Symlinked, foreign-owned, or unrepairable paths still fail
  closed with a path-naming diagnostic that exposes no key bytes.
- The key file must be a regular file owned by the current user with no group or
  other permission bits (`0600` or stricter). It is written atomically: a
  temporary sibling is `fsync`ed, `chmod 0600`, then renamed into place. A
  malformed key is never overwritten; startup fails naming the path and reason
  instead of silently changing identity.
- `blobsd` requires its control-socket parent to be private: it creates a
  missing directory with mode `0700` and refuses an existing group- or
  world-writable directory without changing it. Point
  `HERMES_IROH_BLOBSD_SOCKET` at a private directory or fix its mode.
- On first start after upgrading from a legacy plugin-local layout (only when
  no explicit state/key/socket override is set), startup validates and stops
  any marker-verified legacy managed `blobsd` child, removes an owned legacy
  `blobsd.sock`, migrates `node.key`, `allowlist.json`, and the `blobsd/` tree
  through the shared helper, and repairs permissions. Existing external entries
  win, symlinks/foreign/non-regular runtime entries are skipped, and the
  operation is idempotent; a malformed or mismatched legacy marker fails closed.
- `hermes plugins remove` deletes only the plugin checkout: external state stays
  owner-only and is reused on reinstall. Delete it explicitly per profile to
  reset identity and data, for example
  `rm -rf "${HOME}/.hermes/plugin-state/iroh-channel"` (or
  `${HOME}/.hermes/profiles/<profile>/plugin-state/iroh-channel`); other profiles'
  state is untouched. If the plugin is disabled, Hermes loads no code: enable
  or load it once to migrate before deleting or updating a disabled legacy copy.

### Relay configuration

| `HERMES_IROH_RELAY` | Result |
| --- | --- |
| unset or blank | `RelayMode.default_mode()` (n0 production relays) |
| `disabled`, `off`, `none` | `RelayMode.disabled()` |
| `https://relay.example.com,https://relay2.example.com` | `RelayMode.custom_from_urls([...])` with exactly those relays |
| anything unparseable | Startup fails with a diagnostic naming the entry position and reason |

Relay URLs must be absolute `http`/`https` URLs with a non-empty hostname and a
valid port. Empty list elements, other schemes, whitespace or control characters,
and URLs with userinfo (`https://user:secret@relay.example.com`) are rejected
before binding. Error messages name the entry position and the reason and never
echo the raw value, so embedded credentials cannot leak through an exception.
With relaying disabled, the ticket still carries direct addresses, so clients on
another network cannot connect unless a direct address is reachable.

Diagnostics are redacted: `/iroh_info`, startup logs, errors, and
`RelayConfig.describe()` show only the scheme, host, port, and path. Userinfo,
query strings, and fragments are omitted.

### Client allowlist

The effective allowlist is the **union** of the persisted file and the
environment variable, normalized by trimming whitespace and lowercasing.

File schema (`<state_dir>/allowlist.json`):

```json
{"allowed_node_ids": ["3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29"]}
```

Behavior:

- **Fail closed.** An absent, empty, or unparseable file plus an unset or empty
  environment variable yields an empty allowlist, which denies every client.
- The file must be a regular file owned by the current user, must not be a
  symlink, must not be group- or world-writable, and must be at most 1 MiB. A file
  that fails these checks contributes no entries and logs a content-free warning;
  environment entries still apply.
- A malformed file logs a warning and contributes no file entries; environment
  entries still apply.
- File and environment entries are validated as 64-character hexadecimal node
  ids. Invalid entries are ignored and authorize no client; the warning reports
  only a count.
- The check runs on the authenticated QUIC `remote_id` immediately after the
  connection is established, before `accept_bi()` and before any prompt byte is
  read. It runs again for every new stream before the prompt is read and again
  before the session is created. A rejected connection or stream is closed and no
  Hermes event is created.
- Revocation applies to new streams on established connections: after
  `/iroh_revoke` removes an entry, the next stream from that node fails with
  `unauthorized`. A turn that is already running may finish. Re-adding the entry
  accepts new streams again.
- Entries are deduplicated and persisted in normalized form. The file is
  rewritten atomically with mode `0600`.
- The file is re-read when its mtime, size, ctime, or mode changes, so manual
  edits, a permission fix (`chmod 600 allowlist.json`), and `/iroh_allow` take
  effect without a restart. If the file contributed no entries because it was
  group-writable or symlinked, correcting the file is picked up on the next
  check. Added and removed public node ids are logged at `INFO` on reload.
- Additions are validated as 64-character hexadecimal Iroh node ids (and through
  `EndpointId.from_string` when `iroh` is importable). Invalid values are refused
  and the allowlist is unchanged.
- `/iroh_allow` and `/iroh_revoke` refuse to rewrite a symlinked, wrong-owner,
  or group/world-writable file. A malformed but otherwise safe file can still be
  repaired by an explicit add.

The environment variable is a bootstrap mechanism, for example a container
secret. It does not replace the file, and nothing written by `/iroh_allow` goes
into the environment.

## Security model

- **Transport authentication is the authorization boundary.** A client is
  accepted only when its node id is in the effective allowlist. The node id is
  derived from the client's QUIC handshake, so a client cannot claim another
  node's identity.
- **Hermes user authorization is not bypassed for anything else.** Because every
  inbound event has already been authenticated and allowlisted, the platform
  registers with `trusted_inbound` when the running Hermes core exposes that
  field. Normal tool approvals, dangerous-command guards, and other platform
  authorizations are unaffected.
- **No unsolicited messages.** The platform delivers only replies to an active
  prompt stream; `supports_async_delivery` is off and sending to a chat without
  an active stream fails with an error result.
- **Bounded work before authentication.** At most 32 incoming handshakes are in
  flight; excess connections are refused or dropped without creating a handler
  task. Transient accept failures retry with 0.05 s to 5 s exponential backoff
  instead of stopping acceptance.
- **Per-client quotas.** Each authenticated node id has a concurrent-prompt limit,
  a prompt rate limit over a sliding 60-second window, and a per-turn response
  byte cap. One noisy client cannot starve another.
- **No secrets in logs.** Key material and relay credentials are never logged;
  failures name the path and the error class, not the data. Public node ids may be
  audited at `INFO` for allowlist changes, rejections, and quota decisions.
  High-volume rejection records are throttled with a suppressed-count summary so
  a flood cannot become a log-volume denial of service.

## Protocol

This section is the client-facing contract. It is versioned by the ALPN string:
a breaking change requires a new ALPN.

### Transport

| Property | Value |
| --- | --- |
| ALPN | `iroh-channel/3` |
| Transport | QUIC over Iroh, one endpoint per agent |
| Streams | One bidirectional stream per hello probe or prompt/response exchange |
| Framing | UTF-8 JSON Lines: one JSON object per line, one trailing `\n` per frame |
| Serialization | Compact JSON: `separators=(",", ":")`, non-ASCII preserved as UTF-8 |

A connection negotiated with another ALPN is refused. The server verifies the
negotiated ALPN again after the handshake and closes with an application error
code if it does not match.

A connection is closed before any stream is read when the remote node id is not
in the effective allowlist.

### Protocol-4 capability hello

Protocol 4 uses a JSON capability probe. A client opens a
dedicated bidirectional stream, sends one hello line, and finishes its write side:

```json
{"type":"hello","protocol":4}
```
A capability-aware client adds its own `"features"` array, for example
`["generative-ui","ui-control","blobs-out","blobs-in"]`. A feature is active for a node
only when both the client hello and the server hello list it; unknown or
malformed entries are ignored, and at most 64 client entries are read.
Activation stays effective while at least one authenticated connection from
that node that advertised it remains open. A client that never sends
`features` keeps the base text exchange and receives no optional tool/UI
frames.

An attachment-capable server replies with one line and finishes its response side:

```json
{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control"]}
```

A client can also ask for the gateway's slash-command catalog:

```json
{"type":"hello","protocol":4,"commands":true}
```

The reply then carries a bounded `commands` array. Each entry has `name`,
`description`, `category`, and `argument_mode` (which may be `null`), plus
optional `args_hint`, `aliases`, and `subcommands`:

```json
{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control"],"commands":[{"name":"new","description":"Start a new session (fresh session ID + history)","category":"Session","argument_mode":"text","args_hint":"[name]","aliases":["reset"]}]}
```

The catalog lists gateway-available built-in commands and plugin commands,
merges alternate spellings into aliases, omits CLI-only commands, and caps the
response at 200 entries and the ordinary 64 KiB hello line. Servers that predate
the flag ignore it and answer with the feature-only response.

When the gateway exposes its public model catalog accessors, the server lists
extra `models` and `model_modes` features (the latter licenses the catalog's
optional per-model mode fields):

```json
{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control","models","model_modes"]}
```

When the gateway exposes its session routing map and persistence deletion path,
the server also lists `session-delete`:

```json
{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control","session-delete"]}
```

When a managed-files handler is configured, the server also lists
`managed-files`:

```json
{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control","managed-files"]}
```

When the `blobsd` sidecar is ready and reports the expected iroh-blobs ALPN,
the server also lists `blobs-in` and the 64-character hexadecimal sidecar node id
as `blobs_node_id` (both omitted when the sidecar is unavailable):

```json
{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control","blobs-in"],"blobs_node_id":"3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29"}
```

A client opts in to blob attachments by advertising `blobs-in` in its hello
`features`; ticket attachments are accepted only from a node whose opt-in is
active. Inline chunks remain valid on protocol 4 when `blobs-in` is absent or
not negotiated.

### Model catalog

A client that sees `models` may request the active session's provider catalog on
a fresh stream:

```json
{"type":"models","session_id":"default"}
```

`session_id` is optional and follows the prompt rules: absent, `null`, or blank
becomes `default`, and an invalid value yields `invalid_prompt`. The server
answers with one `models` line and finishes the stream. The request creates no
session, consumes no prompt rate-limit slot, and invokes no agent:

```json
{"type":"models","providers":[{"slug":"openai","name":"OpenAI","models":["gpt-5.1"],"total_models":1,"is_current":true}],"current_model":"gpt-5.1","current_provider":"openai"}
```

Each provider row carries `slug`, `name`, `models` (model id strings),
`total_models`, and `is_current`. The response is bounded to 100 providers, 500
models per provider, 5,000 models total, and a 1 MiB encoded line; excess is
trimmed from the tail in provider order and malformed rows are omitted. The
response never includes provider URLs, API keys, or unknown provider fields.

When the hello advertises `model_modes`, a row may also carry `modes`, a mapping
from model id to that model's list of mode names, and the response may carry a
top-level `current_mode` string. Mode names are opaque to the wire (at most 8
per model, 32 bytes each, listed only for models the row carries); both fields
are absent when the gateway's catalog provides no mode data, which is today's
shape.

If the accessors are missing, return nothing, or raise, the server replies
`{"type":"error","message":"model_catalog_unavailable"}` and finishes the
stream. A failed catalog read does not affect prompts, sessions, or other
streams.

### Session deletion

A client that sees `session-delete` may ask the agent to delete the Hermes
conversation behind the authenticated node id and a session id, on a fresh
stream:

```json
{"type":"delete_session","session_id":"conv-1"}
```

`session_id` is required and follows the prompt rules; a missing, blank, or
invalid value yields `invalid_prompt`. The server answers with one line and
finishes the stream:

```json
{"type":"delete_session","session_id":"conv-1","deleted":true}
```

`deleted` is `true` when Hermes removed the session with its transcript, routing
entries, and retired media, and `false` when no Hermes session exists for the
pair. `false` is a normal answer, so repeating a deletion is safe. The request
creates no session, consumes no prompt rate-limit slot, and invokes no agent. A
session with an in-flight turn is refused with `session_busy` and left intact;
an unclassified failure answers `internal_error` without details.

A server that does not advertise `session-delete` answers a manual request with
`session_delete_unavailable` and is otherwise unaffected.

### Managed files

A server with a managed-files handler lists the additive `managed-files`
feature in its hello. A client opts in by listing `managed-files` in its own
hello `features`; without a handler or mutual opt-in, a managed-files request
answers `{"type":"error","message":"managed_files_unavailable"}`. Requests use a
fresh dedicated bidirectional stream: one UTF-8 JSON object line of at most
64 KiB (`invalid_prompt` for malformed JSON or fields, `prompt_too_large` over
the line limit). They create no session, consume no prompt rate-limit slot, and
invoke no agent.

Roots follow the shared managed-files policy: `Home` plus, when configured and
readable, the served-files folder (`files_dir` / `HERMES_IROH_FILES_DIR`) as
`Served files`; `HERMES_DASHBOARD_FILES_ROOT` or a hosted `HERMES_HOME` of
`/opt/data` instead locks access to one `Files` root with
`can_change_path: false`. Listings default to home. `Served files` is a full
managed-files root: an authorized, opted-in client can list, read, create,
overwrite, and delete files under it. That is broader than `iroh_serve_files`
outbound delivery, which itself remains read-only and only serves files from the
folder.

Request and response examples (each JSON line ends with `\n`):

```json
{"type":"files_list","path":"/home/user/docs"}
{"type":"files_list","path":"/home/user/docs","parent":"/home/user","can_change_path":true,"roots":[{"label":"Home","path":"/home/user"},{"label":"Served files","path":"/srv/hermes-files"}],"entries":[{"name":"notes","path":"/home/user/docs/notes","is_directory":true,"size":null,"mtime":1700000000.0,"mime_type":null},{"name":"report.txt","path":"/home/user/docs/report.txt","is_directory":false,"size":5,"mtime":1700000000.0,"mime_type":"text/plain"}],"truncated":true}
{"type":"files_read","path":"/home/user/docs/report.txt"}
{"type":"files_read_start","path":"/home/user/docs/report.txt","name":"report.txt","size":5,"mime_type":"text/plain"}
{"type":"files_upload","path":"/home/user/docs/new.txt","size":5}
{"type":"files_upload_ready","path":"/home/user/docs/new.txt"}
{"type":"files_upload","path":"/home/user/docs/new.txt","entry":{"name":"new.txt","path":"/home/user/docs/new.txt","is_directory":false,"size":5,"mtime":1700000000.0,"mime_type":"text/plain"}}
{"type":"files_mkdir","path":"/home/user/docs/notes2"}
{"type":"files_mkdir","path":"/home/user/docs/notes2","entry":{"name":"notes2","path":"/home/user/docs/notes2","is_directory":true,"size":null,"mtime":1700000000.0,"mime_type":null}}
{"type":"files_delete","path":"/home/user/docs/notes2","recursive":true}
{"type":"files_delete","path":"/home/user/docs/notes2","deleted":true}
```

- `files_list`: optional string `path`; replies one bounded `files_list` frame
  with canonical `path`, nullable `parent`, `can_change_path`, ordered `roots`
  (`label`, `path` pairs), `entries`, and optional `truncated: true`. Each entry
  carries `name`, `path`, `is_directory`, optional `broken_link: true`, `size`,
  `mtime`, and `mime_type`. The frame is at most 256 KiB and 1000 entries;
  excess entries are omitted with `truncated: true`.
- `files_read`: string `path`; refusals are one error frame (`not_found`,
  `path_forbidden`, `not_a_file`, `file_too_large`) with no header or bytes.
  Success is one `files_read_start` line, then exactly `size` raw bytes, then
  the end of the send side; chunks are at most 256 KiB with a 30 s write idle
  timeout.
- `files_upload`: string `path` and positive integer `size` of at most 100 MiB
  (zero or non-integer gives `invalid_prompt`; above 100 MiB gives
  `file_too_large`). Path and size are validated, and `files_upload_ready` is
  sent, before any body byte is accepted; refusals are one error frame
  (`path_forbidden`, `conflict`, `invalid_path`, and the shared refusal codes).
  The client then sends exactly `size` raw bytes with a 30 s read idle timeout;
  the server commits atomically and replies `files_upload` with `path` and the
  new `entry`. Short, aborted, stalled, or failed uploads remove the temporary
  file and leave the destination unchanged.
- `files_mkdir`: string `path`; creates missing parents and replies `files_mkdir`
  with `path` and `entry`.
- `files_delete`: string `path` and boolean `recursive`; replies `files_delete`
  with `path` and `deleted: true`. Deleting a directory requires
  `recursive: true` (`directory_not_empty` otherwise); sensitive paths, the
  filesystem root, and allowed roots fail `path_forbidden`.

Managed-files failures use the stable error values `managed_files_unavailable`,
`invalid_path`, `path_forbidden`, `not_found`, `not_a_file`, `not_a_directory`,
`conflict`, `directory_not_empty`, `file_too_large`, and `io_error`; unexpected
failures answer `internal_error` without host paths or exception text.

The hello stream creates no conversation, emits no `start`, and invokes no agent.
Do not reuse it for a prompt. Open a separate stream for the actual turn. Legacy
text-only clients need no hello.

A malformed or unsupported hello receives
`{"type":"error","message":"invalid_prompt"}`. Only that reply from a hello probe
indicates a pre-protocol-4 server; `unauthorized`, `rate_limited`, `timeout`, and
transport failures must not be treated as capability absence.

When outbound file delivery is configured (`files_dir`) and the `blobsd`
sidecar is ready, the server lists an extra `blobs-out` feature in `features`.
A protocol-4 client that predates this feature treats the unknown feature as
absent. `file_ref` frames are sent only when the client also advertises
`blobs-out` in its own hello `features` list (unknown client features are
ignored); see *Outbound file delivery*. The same readiness probe advertises
`blobs-in` plus `blobs_node_id` for inbound blob attachments; the node id pins
the client's temporary blob provider to the sidecar identity.

### Frame types

Every frame is a JSON object with a `type` field. Receivers ignore unknown fields
for forward compatibility.

| Type | Direction | Fields |
| --- | --- | --- |
| `hello` | client → server | `type`: `"hello"`, `protocol`: integer `4`; optional `commands`: `true` requests the bounded command catalog |
| `hello` | server → client | `type`: `"hello"`, `protocol`: integer `4`, `features`: `["attachments","generative-ui","ui-control"]`, plus `blobs-out` when outbound file delivery is available, plus `blobs-in` and `blobs_node_id` when the inbound sidecar is ready, plus `models` when the model catalog is available, plus `session-delete` when the gateway session-deletion path is available; plus a bounded `commands` array when the request asked for it |
| `hello` | client → server | `type`: `"hello"`, `protocol`: integer `4`, optional `features`: client capability strings (unknown ignored; active only when the server also lists them; `generative-ui` gates ordinary `tool` frames, `ui-control` gates UI `tool`/`tool_wait`/`tool_result` frames and `ui_response` reading, `blobs-out` opts in to `file_ref`, `blobs-in` opts in to blob-ticket attachments) |
| `models` | client → server | `type`: `"models"`, `session_id`: optional string (same rules as a prompt) |
| `models` | server → client | `type`: `"models"`, `providers`: array of provider rows, `current_model`: string, `current_provider`: string; one line capped at 1 MiB |
| `delete_session` | client → server | `type`: `"delete_session"`, `session_id`: required string (same rules as a prompt) |
| `delete_session` | server → client | `type`: `"delete_session"`, `session_id`: the requested id, `deleted`: boolean; one line |
| `files_list` | client → server | `type`: `"files_list"`, optional `path`: string |
| `files_list` | server → client | `type`: `"files_list"`, canonical `path`, nullable `parent`, `can_change_path`: boolean, ordered `roots`: `[{label, path}]`, `entries`: entry objects, optional `truncated`: `true`; at most 256 KiB and 1000 entries |
| `files_read` | client → server | `type`: `"files_read"`, `path`: required string |
| `files_read_start` | server → client | `type`: `"files_read_start"`, canonical `path`, `name`, `size`: byte count, `mime_type`; followed by exactly `size` raw bytes |
| `files_upload` | client → server | `type`: `"files_upload"`, `path`: required string, `size`: positive integer ≤ 100 MiB |
| `files_upload_ready` | server → client | `type`: `"files_upload_ready"`, canonical `path`; followed by exactly `size` raw upload bytes |
| `files_upload` | server → client | `type`: `"files_upload"`, canonical `path`, `entry`: new entry object |
| `files_mkdir` | client → server | `type`: `"files_mkdir"`, `path`: required string |
| `files_mkdir` | server → client | `type`: `"files_mkdir"`, canonical `path`, `entry`: new directory entry object |
| `files_delete` | client → server | `type`: `"files_delete"`, `path`: required string, `recursive`: required boolean |
| `files_delete` | server → client | `type`: `"files_delete"`, canonical `path`, `deleted`: `true` |
| `prompt` | client → server | `type`: `"prompt"`, `text`: string, `session_id`: optional string, `attachments`: optional metadata array (an entry may carry `ticket` for a blob transfer) |
| `attachment` | client → server | `type`: `"attachment"`, `id`: declared attachment id, `data`: canonical base64 string; only for entries without a `ticket` |
| `start` | server → client | `type`: `"start"`, `session_id`: the session id used |
| `tool` | server → client | `type`: `"tool"`, `id`: tool-call id when available, `name`: tool name, `arguments`: JSON object, `truncated`: optional `true` |
| `delta` | server → client | `type`: `"delta"`, `content`: string chunk of response text |
| `file_ref` | server → client | `type`: `"file_ref"`, `id` (unique on stream, `[A-Za-z0-9_-]{1,64}`), `tool_call_id`, `name` (display basename, 1-255, no separators), `mime`, `size` (positive int), `ticket` (opaque blobs bearer credential), optional `preview` (bounded standard base64 JPEG thumbnail for a served raster image); only sent to `blobs-out` clients, before the terminal frame; no absolute paths; ticket never logged |
| `done` | server → client | `type`: `"done"`, `metadata`: optional object |
| `error` | server → client | `type`: `"error"`, `message`: stable error value |

Documented examples (each is one exact line ending with `\n`):

```json
{"type":"prompt","session_id":"default","text":"hello"}
{"type":"start","session_id":"default"}
{"type":"tool","id":"call_1","name":"web_search","arguments":{"query":"heavy lift voyage analysis"}}
{"type":"delta","content":"🔍 Searching the web for \"heavy lift voyage analy...\""}
{"type":"delta","content":"Hello! How can I help?"}
{"type":"done"}
{"type":"error","message":"session_busy"}
```

### Prompt

The client sends exactly one prompt per stream, as the first line:

```json
{"type":"prompt","session_id":"default","text":"Summarize the changelog"}
```

- `text` must be a string. It is sent verbatim as the user turn. It must be
  non-empty unless `attachments` contains at least one file.
- `attachments` is optional. When present it contains 1–10 metadata objects;
  follow the prompt with attachment chunks on the same stream as described in
  [Attachment prompts](#attachment-prompts). Omitting it preserves the legacy
  text-only request byte-for-byte.
- `session_id` is optional. Absent, `null`, blank, or whitespace-only values
  become `default`. A non-blank value must match
  `^(?!.*\.\.)[A-Za-z0-9_.-]{1,128}$`: ASCII letters, digits, `_`, `.`, and `-`,
  at most 128 characters, with no two consecutive dots. Surrounding whitespace is
  not trimmed, so ` session` is invalid. The value identifies a conversation
  within the client's node id; use a stable per-conversation value to resume a
  conversation across reconnects. An invalid value yields `invalid_prompt` before
  a session is created.
- The hello, prompt, and attachment lines are each capped at 64 KiB (65,536 bytes)
  before their trailing newline. A longer line yields
  `{"type":"error","message":"prompt_too_large"}`.
- The client must send the newline (or close its send side) to finish the prompt
  line. For an attachment prompt, only `attachment` chunk objects may follow
  until the complete declared set has arrived. After that complete request the
  stream is a response channel; the client may send correlated `ui_response`
  control frames while the server streams the turn. Unknown frames are ignored,
  and an `attachment` frame received after completion is ignored rather than
  reported as an error.

The server waits 30 seconds for the prompt line, then fails the stream with
`timeout`.

### Attachment prompts

After a protocol-4 hello succeeds, open a new stream and send a prompt whose
metadata declares each file. For example, this declares a six-byte UTF-8 text
file whose contents are `hello!`:

```json
{"type":"prompt","session_id":"default","text":"Read this note","attachments":[{"id":"notes_1","name":"notes.txt","mime":"text/plain","size":6}]}
```

On the **same stream**, send one or more attachment lines, then finish the write
side after all files are complete:

```json
{"type":"attachment","id":"notes_1","data":"aGVsbG8h"}
```

Each metadata field is required:

| Field | Validation |
| --- | --- |
| `attachments` | Array of 1–10 objects; an empty array is invalid |
| `id` | Unique string matching `[A-Za-z0-9_-]{1,64}` |
| `name` | Display-only basename of 1–255 characters; no `/`, `\`, control characters, or the values `.` and `..`; safe Unicode names are preserved |
| `mime` | String of 1–255 characters with no control characters |
| `size` | Positive integer in bytes, not a boolean, at most 10 MiB per file; declared total at most 25 MiB |
| `ticket` | Optional non-empty printable ASCII string of at most 4096 bytes declaring an iroh-blobs blob transfer (Raw format); absent declares an inline chunk upload |

Malformed metadata (including an empty, non-string, non-printable, or oversized
`ticket`) receives `invalid_attachment`. More than 10 files, a declared
per-file size above 10 MiB, or a declared total above 25 MiB receives
`attachment_too_large`. Names are display metadata, never filesystem paths.

Inline chunk rules (entries without a `ticket`):

- Split raw file bytes into chunks of at most **36 KiB**. Encode each chunk
  independently as canonical RFC 4648 standard base64: the standard alphabet,
  required `=` padding, no whitespace, and no URL-safe substitutions. Decoding
  and canonical re-encoding must reproduce the exact `data` string.
- Every chunk must decode to at least one byte. A 36 KiB raw chunk remains below
  the 64 KiB JSON-line cap after base64 encoding.
- Chunks for different ids may be interleaved. The server concatenates decoded
  bytes per id in arrival order and accepts a file only at exactly its declared
  size. The resulting files retain declaration order for Hermes media staging.
- Unknown ids before the set completes, a chunk for an already-complete file
  before the set completes, excess bytes, missing files, too few bytes, a
  non-`attachment` frame before completion, or EOF before every file is complete
  receive `invalid_attachment`
  when a response can still be written. No partial upload reaches the agent.
  Once every declared file has reached its exact size, extra `attachment` frames
  are ignored control frames and do not change the prompt.

Blob-ticket rules (entries with a `ticket`):

- A ticket is accepted only for a node with an active `blobs-in` opt-in
  negotiated at hello; otherwise the prompt receives `invalid_attachment`.
- Blob entries MUST NOT send inline `attachment` lines. An `attachment` frame
  for a blob id receives `invalid_attachment` and invokes no agent.
- A prompt may mix inline and blob entries. The server reads inline chunks only
  for inline ids, then fetches blob tickets in declaration order through the
  `blobsd` sidecar, and stages the complete ordered set after every entry
  validates.
- The server verifies the ticket's node id equals the authenticated prompt node
  before the sidecar dials, the declared size matches the fetched blob, and the
  content hash matches the ticket. A malformed ticket, foreign-node ticket,
  hash/size mismatch, or inline chunk for a blob id receives
  `invalid_attachment`.
- When the sidecar or provider fetch cannot complete, the server answers
  `attachment_transfer_failed` and submits no partial media event. Ticket
  values never appear in logs, errors, or stored tool/session state; scratch
  files live in a private sidecar inbox outside the served root and are deleted
  after reading or on failure/cancellation.

Deadlines and atomicity:

- Upload completion has a **120-second total deadline from receipt of the prompt
  line**, covering inline chunk reading and every blob fetch, and a **30-second
  idle deadline between inline chunks**. Deadline exhaustion aborts pending blob
  fetches, discards scratch bytes, and yields `timeout`.
- The `(node id, session_id)` slot is reserved before chunk reading, so a
  concurrent prompt for that pair receives `session_busy`. The server validates
  the complete set before creating session state, emitting `start`, or invoking
  the handler. Cancellation or client EOF before completion discards partial
  data and removes scratch files.
- Hermes stages files sequentially with their declared display names and MIME
  values. PNG, JPEG, GIF, and WebP are offered as image media; other files remain
  document media. A media refusal or cache failure after `start` produces
  `attachment_rejected`, no partial media event, and no `done`.

Attachments belong to the current user turn only. Replies still use the ordinary
streamed plain-text `delta` frames; the server does not send files or images back
to the client.

### Response sequence

For every accepted prompt the server sends:

1. exactly one `start` frame carrying the session id, before any text;
2. zero or more `tool` frames and zero or more `delta` frames, with every
   `tool` frame placed before the `delta` that carries its progress line;
3. exactly one terminal frame: `done` on success or `error` on failure.

No frame follows the terminal frame. The server finishes its send side after the
terminal frame; the client observes end-of-stream.

An empty agent response is `start` immediately followed by `done`. A successful
`done` frame may also carry an optional `metadata` object; see
[Response metadata](#response-metadata). A `tool` frame never replaces or changes
`delta` content: concatenating `delta.content` still reconstructs the same text.

### Response metadata

A successful `done` frame may carry a `metadata` object describing the turn. It is
optional: a client that only understands `type` still completes the response, and
the frame is exactly `{"type":"done"}` when no metadata is available.

```json
{"type":"done","metadata":{"schema":1,"generated_at":"2026-11-21T12:00:00.000Z","latency_ms":812,"model":"gpt-5.1","provider":"openai","usage":{"input_tokens":1200,"output_tokens":300,"total_tokens":1500},"session_usage":{"input_tokens":10200,"output_tokens":2400,"total_tokens":12600,"api_calls":8,"context_tokens":8400,"context_length":128000,"context_percent":7},"balance":{"provider":"nous","remaining_micros":12500000,"remaining_usd":12.5,"paid_access":true,"as_of_ms":1763726400000}}}
```

| Field | Type | Meaning |
| --- | --- | --- |
| `schema` | integer | Metadata version; currently `1` |
| `generated_at` | string | ISO-8601 UTC timestamp when the terminal frame was built |
| `latency_ms` | integer | Milliseconds from prompt acceptance to the terminal frame |
| `model` | string | Model that produced the turn, when Hermes reports it |
| `provider` | string | Provider for that model, when Hermes reports it |
| `usage` | object | Per-turn token counts: `input_tokens`, `output_tokens`, `total_tokens`, and `reasoning_tokens`, `cache_read_tokens`, `cache_write_tokens` when available |
| `session_usage` | object | Cumulative conversation counters: `input_tokens`, `output_tokens`, `total_tokens`, `api_calls`, `estimated_cost_usd`, `cost_status`, `cost_source`, and the context fields `context_tokens` (tokens in use), `context_length` (window size), `context_percent` (integer 0-100) when available |
| `balance` | object | Account view: `provider`, `remaining_micros`, `remaining_usd`, `subscription_micros`, `subscription_usd`, `subscription_limit_usd`, `purchased_micros`, `purchased_usd`, `paid_access`, `as_of_ms`, and an optional `plan_gauge` with `id`, `label`, `used_bp`, `resets_at_ms` |

- `schema`, `generated_at`, and `latency_ms` are always present on a metadata
  object. Every other field is omitted when Hermes does not expose the value;
  the server never sends `null` or a fabricated placeholder.
- `usage` describes one turn; `session_usage` describes the whole conversation.
  The keys are distinct so a client cannot mistake session totals for the cost
  of one reply.
- The serialized `metadata` object is capped at 4096 bytes. If it would exceed
  that bound, cannot be encoded as JSON, or has a malformed mandatory field
  (`schema` not an integer, `generated_at` not an ISO-8601 UTC timestamp ending
  in `Z`, or `latency_ms` not a non-negative integer), the server omits the
  object and sends a bare `{"type":"done"}`; the turn still completes normally.
- Only a successful `done` frame carries metadata. `error` terminal frames never
  do.
- Metadata does not consume the response byte budget:
  `HERMES_IROH_MAX_RESPONSE_BYTES` bounds assistant text only.
- The object contains only the numeric, boolean, and short string fields listed
  above. It never contains prompt or response text, node ids, chat ids, session
  keys, API keys, tokens, credentials, endpoint URLs, or provider headers.
- Collection is best-effort and feature-detected: an older or changed Hermes
  core yields fewer fields, and a collection failure still produces a normal
  `done`.

### Tool call frames

A `tool` frame is optional structured data for a tool call whose human-readable
progress line is truncated (for example with `...`). It is sent only when
`generative-ui` is active for the node and the server can recover the recorded
arguments from the live Hermes agent; otherwise no frame is sent and the text
stream and terminal frame are unchanged.

```json
{"type":"tool","id":"call_abc123","name":"web_search","arguments":{"query":"heavy lift project cargo vessel voyage analysis"}}
```

| Field | Type | Meaning |
| --- | --- | --- |
| `type` | string | Always `"tool"` |
| `id` | string | Hermes tool-call id when available; omitted when Hermes exposes none |
| `name` | string | Tool name exactly as Hermes recorded it |
| `arguments` | object | Bounded, redacted copy of the recorded tool arguments |
| `truncated` | boolean | Present and `true` when any value was clipped, redacted, or dropped |

- A `tool` frame appears after `start` and before the `delta` frame whose content
  contains the corresponding progress line. The frame and the line describe the
  same call; a client SHOULD attach the frame to the next new progress line it
  receives. When one delta carries several new progress lines, their frames are
  sent in line order immediately before that delta.
- A tool call is announced at most once per response. Cumulative progress edits
  do not repeat a frame, and no `tool` frame follows `done` or `error`.
- Frame collection also runs for the turn-final delivery. If that delivery carries
  a new, uniquely correlatable progress line, its `tool` frame is sent before the
  delivery's text delta and before `done`. A final answer with no new progress
  produces no frame.
- The Hermes `pre_tool_call` observer accepts arguments as a mapping or as a JSON
  string that decodes to an object. Malformed JSON, arrays, scalars, and other
  unsupported shapes are ignored without logging argument values or changing the
  assistant-text stream.
- The frame is display data only. `delta.content` must not be edited, reordered,
  or reconstructed from it, and the client MUST NOT execute or replay the
  arguments.
- The encoded frame is capped at 16 KiB (16 * 1024 bytes). Values whose key names
  indicate credentials or secrets (for example `api_key`, `token`, `password`,
  `authorization`, `client_secret`) are replaced with `"[redacted]"`, and
  secret-shaped values embedded in longer strings are redacted too. Ordinary calls
  replace payload keys such as `content`, `patch`, or `data` with `"[omitted]"` so
  file and binary contents are not forwarded. A `present` call keeps its component
  text and data under the UI bounds below; only an oversized payload is trimmed.
  Overlong strings and collections are trimmed, unsupported values become
  `"[unsupported]"`, and the frame carries `"truncated":true`.
- Tool frames do not consume the assistant-text response budget. A client that
  does not understand `tool` or has not activated `generative-ui` sees exactly
  the same `delta` text and exactly one terminal frame.
- File-tool progress is correlated by operation as well as visible path text.
  `read_file` may show a basename, a truncated basename or path, and an optional
  line label such as ` L20` or ` L20-35`; Hermes path aliases (`path`, `file`,
  `filepath`, and defensively `file_path`) are recognized. `write_file` uses only
  its `path` argument and may show a truncated path prefix. Path separators are
  normalized for comparison without accessing the filesystem.
- A raw `read_file` or `write_file` name restricts matching to that operation, and
  the friendly `Writing` label means `write_file`. `Reading` is shared by
  `read_file` and `web_extract`, so the visible selector and argument schema must
  also match. An ellipsis never supplies or guesses hidden path characters, and
  `write_file.content` is never searched for a progress selector.
- A frame requires exactly one unannounced matching call in the active session.
  Duplicate basenames, shared truncated prefixes, and untruncated partial
  basenames remain ambiguous and produce text without a `tool` frame. Non-file
  tools retain unambiguous argument-prefix matching.
- Absence of a `tool` frame means "no structured data"; it never means an empty
  tool call. Some tool calls produce no progress line or no recoverable history.

Recommended client history model: keep the assistant message `content` exactly
as received, and store a parallel list such as
`toolCalls: [{ id, name, arguments, truncated, lineIndex }]` keyed by the progress
line's index in that message. Render the stored `arguments` in the tooltip for
that line. If a history entry predates this frame or has no matching entry, show
the line as-is.

### Interactive blocks

On Hermes versions that expose async tool registration, the plugin loads the
generated `ui_contract/` artifacts (manifest, `present`, `prompt_user`, and
`render_spec` schemas, and guidance) and registers three tools in the `iroh`
toolset:

- `present` is synchronous and display-only. It acknowledges immediately, emits
  one UI `tool` frame with `mode: "present"`, and never creates a `tool_wait`.
- `prompt_user` is async. It emits the UI `tool` announcement and one
  `tool_wait`, waits for one correlated `answer`, and returns the bounded answer
  or form object as its tool result in the same turn.
- `render_spec` is async. It emits the UI call and `tool_wait`, waits for one
  correlated `spec_validation`, and returns the client's `ok`, issues, and
  feedback so the model can repair an invalid spec in the same turn.

UI `tool` frames (`mode` `present`, `prompt_user`, or `render_spec`),
`tool_wait`, and `tool_result` require `ui-control` to be active for the node.
Without it the server sends none of those frames; the text stream and terminal
frame continue unchanged, and `present`/`prompt_user`/`render_spec` resolve
without a client response (for example `frame_rejected` or timeout).

When `prompt_user` UI is available, a model call to Hermes' built-in `clarify`
is rendered as the same interactive `prompt_user` UI and answered in the same
turn. The channel implements Hermes' native `send_clarify` card: each question
is shown with its choices (recommended-first default), `multi_select`, an
"Other" free-text field, Skip, and Cancel; one correlated `answer` resolves the
clarify result. The built-in `clarify` tool is not shadowed, so no
`tools.override` grant or `allow_tool_override` opt-in is required. If no active
Iroh stream can render the card, the gateway falls back to its ordinary text
clarify prompt. No Hermes-core change is needed.

The client answers a pending call on the same stream after the complete prompt
request:

```json
{"type":"ui_response","request_id":"<from tool_wait>","tool_call_id":"<tool-call id>","response_type":"answer","payload":{"value":"yes"}}
```

The server validates the 256 KiB control-frame limit, reads `ui_response` frames
only on a stream from a node with `ui-control` active (on any other stream the
client input is drained without action), correlates only with the pending call
on the same authenticated stream and session, resolves it at most once, and
emits one `tool_result`. Duplicate, stale, malformed, unknown, or cross-stream
responses are ignored. A disconnect, cancellation, timeout, terminal
completion, or plugin unload resolves pending calls with a bounded result; no
tool call is left unresolved.

UI `tool`, `tool_wait`, and `tool_result` frames use the existing frame sequence
and never alter delta text or produce a terminal frame. UI announcements do not
need a progress line; ordinary tool progress-line correlation stays unchanged.

When artifacts are missing, malformed, outdated, or hashed incorrectly, or when
registration is unavailable or rejected (no callable `register_tool`), platform registration succeeds.
All UI tools stay unavailable, the platform hint omits generative-ui
instructions, and chat continues with plain text. A prompt beginning with the
legacy `⟨answer⟩` marker is forwarded unchanged as ordinary text and does not
resolve a pending UI call.

### Append-only delta semantics

Delta content is concatenated in arrival order to reconstruct the reply:

```text
delta.content[0] + delta.content[1] + ... == assistant text
```

The server never repeats text already sent in the same response. When Hermes
starts a new text segment (for example after a tool call), the server separates
it from the previous segment with a blank line (`\n\n`) inside the next delta.
A segment boundary never ends the response.

Assistant text is forwarded as it is produced; the server does not wait for a
newline before sending a delta. An unterminated trailing line therefore arrives
immediately, and a progress line split across deltas may arrive as text without
a matching `tool` frame. A `tool` frame is emitted only when a delta carries the
complete correlatable progress line. A turn-end fragment is sent as ordinary
text without inventing a `tool` frame.

Each `delta` frame carries at most 16 KiB (16 * 1024 bytes) of UTF-8 content;
longer text is split on character boundaries, so a client can concatenate
without repair.

### Limits

| Limit | Value |
| --- | --- |
| Hello, prompt, or attachment JSON line | 64 KiB (65,536 bytes) |
| Model catalog response line | 1 MiB (1,048,576 bytes) |
| Model catalog providers | 100 |
| Model catalog models per provider | 500 |
| Model catalog models total | 5,000 |
| Delta frame content | 16 KiB |
| Tool frame | 16 KiB |
| Response content per turn | 4 MiB (`HERMES_IROH_MAX_RESPONSE_BYTES`) |
| Response metadata per `done` frame | 4096 bytes |
| Attachments per prompt | 10 |
| Attachment size | 10 MiB per file |
| Declared attachment total | 25 MiB |
| Attachment ticket | 4096 bytes |
| Client raw attachment chunk | 36 KiB |
| Prompt read timeout | 30 s |
| Attachment upload total deadline | 120 s from prompt receipt |
| Attachment inter-chunk idle deadline | 30 s |
| Managed-files request line | 64 KiB (65,536 bytes) |
| Managed-files listing frame | 256 KiB (262,144 bytes) |
| Managed-files listing entries | 1000 |
| Managed-files file size | 100 MiB (104,857,600 bytes) per file |
| Managed-files stream chunk | 256 KiB |
| Managed-files transfer idle timeout | 30 s |
| Turn timeout | 600 s (`HERMES_IROH_TURN_TIMEOUT`) |
| Pending incoming handshakes | 32 (`HERMES_IROH_MAX_PENDING_HANDSHAKES`) |
| Concurrent connections | 64 |
| Streams per connection | 8 |
| Total concurrent streams | 64 |
| Concurrent prompts per node id | 2 (`HERMES_IROH_MAX_STREAMS_PER_NODE`) |
| Prompts per node id per 60 s | 30 (`HERMES_IROH_MAX_PROMPTS_PER_MINUTE`) |
| In-flight prompts per node id + session id | 1 |

The `tool` frame limit is per frame. Tool frames are presentation data and do
not consume the 4 MiB assistant-text budget.

When a stream limit is reached the server answers the new stream with
`{"type":"error","message":"too_many_streams"}` and keeps existing streams
running. Exceeding the per-node prompt rate yields `rate_limited`. Exceeding the
response cap yields one `response_too_large` terminal error and stops forwarding.
Each node's quota is independent: one client reaching its limit does not block
another.

Acceptance is resilient: a transient endpoint accept error retries with bounded
exponential backoff (0.05 s doubling to 5 s, reset after a success) instead of
permanently stopping the accept loop.

### One in-flight prompt per session

A node id plus session id identifies one conversation. The slot includes the
attachment upload period. A second prompt for a conversation that already has an
in-flight prompt or incomplete upload receives:

```json
{"type":"error","message":"session_busy"}
```

The first stream is untouched. Retry after the first stream's terminal frame.
Different session ids, or different node ids, run concurrently.

### Error values

| Value | Meaning |
| --- | --- |
| `invalid_prompt` | Malformed JSON or object, an unsupported hello, a text-only prompt with empty or non-string `text`, a non-string `session_id`, or a `session_id` outside the accepted grammar |
| `invalid_attachment` | Malformed attachment metadata or chunks, malformed or foreign-node ticket, an inline chunk for a blob-ticket entry, non-canonical base64, unknown or duplicate-complete ids before the set completes, missing files, hash/size mismatch, a non-`attachment` frame before completion, or EOF before completion. Extra `attachment` frames after completion are ignored, not errors |
| `attachment_too_large` | More than 10 attachments, a declared file above 10 MiB, or a declared total above 25 MiB |
| `attachment_transfer_failed` | A declared blob ticket could not be fetched: the sidecar/provider was unreachable, the transfer failed, or the sidecar rejected it for a non-validation reason; no partial media event is submitted |
| `attachment_rejected` | Transport validation succeeded, but Hermes refused to stage the media or media caching failed; no partial media event or `done` is sent |
| `prompt_too_large` | A hello, prompt, `delete_session`, or attachment line exceeded 64 KiB |
| `session_busy` | Another prompt, attachment upload, or blob fetch is already in flight for this node id and session id |
| `timeout` | The prompt did not arrive within 30 s, an attachment upload or blob fetch exceeded its total or idle deadline, or the turn produced no terminal frame within the turn timeout |
| `unauthorized` | The node's allowlist entry was removed before the stream started; no prompt is read and no Hermes event is created |
| `internal_error` | Unclassified failure; no internal detail is sent |
| `too_many_streams` | The per-connection, total, or per-node concurrent-stream limit was reached |
| `rate_limited` | The node exceeded `HERMES_IROH_MAX_PROMPTS_PER_MINUTE`; no turn starts |
| `response_too_large` | The assistant response exceeded `HERMES_IROH_MAX_RESPONSE_BYTES`; forwarding stopped after one terminal error |
| `model_catalog_unavailable` | The model catalog accessors are missing, returned nothing, or raised; prompts and sessions are unaffected |
| `session_delete_unavailable` | The gateway session-deletion path is missing; nothing was deleted and prompts are unaffected |
| `managed_files_unavailable` | No managed-files handler is configured, the client did not opt in to `managed-files`, or the feature is not active for the node |
| `invalid_path` | A managed-files path is non-absolute, contains `..` or NUL, exceeds 4096 bytes, or is otherwise rejected by the path policy; a missing or blank path selects the default path (home) |
| `path_forbidden` | The path is sensitive, outside the allowed roots, or protected from deletion |
| `not_found` | The requested path does not exist or is unavailable |
| `not_a_file` | A `files_read` target is not a regular file (for example, a directory) |
| `not_a_directory` | A `files_list` target is not a directory |
| `conflict` | A managed-files operation conflicts with the target type, such as creating or uploading over a directory or a file parent |
| `directory_not_empty` | `files_delete` targeted a directory without `recursive: true` |
| `file_too_large` | A managed-files read or upload exceeds 100 MiB |
| `io_error` | A managed-files filesystem operation failed unexpectedly; no host path or detail is sent |

### Client/server compatibility

ALPN `iroh-channel/3` and hello protocol `4` are a breaking pair. The server
rejects every connection negotiated on another ALPN, including
`iroh-channel/2`, so older clients cannot exchange application data with it.
Client and plugin must be released and deployed together; there is no
mixed-version mode. The matching app is `hermes-iroh-app` 0.25.0; see
[Paired UI release notes](#paired-ui-release-notes).

| Client | Server | Behavior |
| --- | --- | --- |
| Protocol 4 | Protocol 4 | Hello advertises `attachments`, `generative-ui`, and `ui-control`; text, attachments, same-turn UI calls, and sidecar blob attachments (`blobs-in`) work when available |
| Protocol 4 | Older | The ALPN handshake fails; the client must show a paired-release notice |
| Older | Protocol 4 | The ALPN handshake fails; the server invokes no prompt handler |
| Older | Older | Behavior follows that older pair's own contract |

A protocol-4 client must not interpret `unauthorized`, `rate_limited`,
`timeout`, or a transport failure as a version mismatch. See
[Rollout and rollback](#rollout-and-rollback).

The `blobs-in`, `models`, `session-delete`, `commands`, and `managed-files`
hello capabilities are additive within protocol 4: a client requests each only
when the server advertises it, and a server that predates one simply never
advertises it. Inline attachment chunks remain the fallback when `blobs-in` is
absent.

### Rollout and rollback

1. Release the protocol-4 plugin and the matching app build as a versioned pair.
2. Deploy the server plugin and app together; the ALPN change rejects any
   unpaired peer before a prompt is read.
3. Confirm the protocol-4 hello advertises `attachments`, `generative-ui`, and
   `ui-control`, plus `blobs-in` and `blobs_node_id` when the blobs sidecar is
   ready, before enabling UI tools for users.
4. `session-delete` is additive: deploy the plugin first so its hello advertises
   the feature, then the app, which requests deletion only when it is present.
   Rolling the plugin back makes the feature disappear and the app keeps
   local-only deletion.

Rollback means downgrading both sides to the previous paired release. There is
no protocol-4 mixed-version compatibility and no data migration: new history
fields are client-side and additive, and the plugin stores no new persistent UI
state. Inbound blob scratch bytes are transient and cleaned on startup or use.
Already-cached media remains governed by Hermes cache retention.

### Close behavior

- The server finishes its send side after `done` or `error`.
- If the client closes the stream before the terminal frame (Stop), the server
  notices that the peer stopped reading, stops forwarding, and asks the plugin
  to cancel the active Hermes turn for that node and session. Generation stops
  through Hermes' adapter cancellation seams; no terminal frame is written and
  the stopped turn's late output is discarded.
- The session slot stays reserved while server-side cancellation settles, for
  up to 5 seconds. A prompt sent for the same session during that window
  receives `session_busy`; a later attempt after the slot is released is
  accepted. Unrelated sessions continue normally.
- Cancellation is bounded: if the running Hermes version has no supported
  cancellation seam, or cancellation does not confirm within the bound, the
  server releases the slot after the wait so the session can continue, while
  residual output from the stopped turn stays suppressed. Older clients may
  therefore see `session_busy` right after Stop and need to retry.
- Closing one stream never affects another stream or connection.

### Client walkthrough

```python
import asyncio
import json

import iroh


async def main(ticket: str) -> None:
    iroh.iroh_ffi.uniffi_set_default_event_loop(asyncio.get_running_loop())
    client = await iroh.Endpoint.bind(
        iroh.EndpointOptions(
            preset=iroh.preset_n0(),
            alpns=[b"iroh-channel/3"],
        )
    )
    addr = iroh.EndpointTicket.from_string(ticket).endpoint_addr()

    conn = await client.connect(addr, b"iroh-channel/3")
    bi = await conn.open_bi()
    send, recv = bi.send(), bi.recv()

    await send.write_all(
        json.dumps({"type": "prompt", "session_id": "default", "text": "hello"})
        .encode() + b"\n"
    )
    await send.finish()

    buffer = b""
    while True:
        chunk = await recv.read(65536)
        if not chunk:
            break
        buffer += chunk
        while b"\n" in buffer:
            line, buffer = buffer.split(b"\n", 1)
            frame = json.loads(line)
            if frame["type"] == "delta":
                print(frame["content"], end="", flush=True)
            elif frame["type"] == "tool":
                # Keep for the tooltip; never modify the delta text.
                print(
                    f"\n[tool {frame.get('id', '')}] {frame['name']}: "
                    f"{json.dumps(frame['arguments'], ensure_ascii=False)}",
                    flush=True,
                )
            elif frame["type"] == "done":
                print()
            elif frame["type"] == "error":
                print(f"\n[error] {frame['message']}")

    await client.close()


asyncio.run(main("<ticket from /iroh_info>"))
```

Sequence for this legacy text-only example: dial by ticket → `open_bi` → send one
`prompt` line → read `start`, `tool`/`delta`…, terminal frame → close the stream. The
client may close as soon as it has the terminal frame. An attachment-capable client
first completes the hello probe on its own stream, then opens a separate stream for
the metadata prompt and its attachment chunks.

### Session keying

The server keys a Hermes conversation as:

```text
chat_id = f"{remote_node_id}:{session_id}"
```

Hermes scopes a session by platform, chat id, and user id, and the platform sets
the user id to the authenticated node id. Two prompts from the same node id with
the same session id continue one conversation; different node ids or different
session ids are isolated.

## Slash commands

All three commands run in the gateway process that owns the session and return
text to the dispatcher; they never print and never raise into it.

### `/iroh_info`

Returns one labeled line per fact. A running endpoint:

```text
node id: 3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29
ticket: endpointabc123...
endpoint: running
alpn: iroh-channel/3
relay: default
allowlist entries: 2
files: ready (managed, version 0.1.0, alpn /iroh-bytes/4)
state dir: /home/you/.hermes/plugin-state/iroh-channel
```

When the endpoint is not running, `ticket` is `unavailable` and one `hint:`
line at the end names the next step:

```text
ticket: unavailable
endpoint: not running
hint: the endpoint is not connected; set gateway.platforms.iroh.enabled=true and restart the gateway from a normal shell outside it, then check /iroh_info again
```

- `node id` is derived from the stored key, so it works before the endpoint
  binds. If the key cannot be read, it prints `node id: unavailable`, logs the
  exception class, and still returns the other facts.
- `ticket` is the dial string only while the endpoint is running.
- `endpoint` is `running` after the platform connects and `not running` before
  the gateway restart or when the `iroh` package is missing.
- `relay` shows `default`, `disabled`, the redacted custom URL list (scheme,
  host, port, and path only), or `invalid configuration` when the setting cannot
  be parsed. Userinfo and query strings never appear.
- `allowlist entries` counts the effective union of the file and the environment.
- `files` is `disabled`, `starting`, `ready (managed|external, version, alpn)`,
  or `unavailable (reason)`. It never prints the served root, control-socket
  path, or tickets; see *Outbound file delivery*.
- `hint` appears only while the endpoint is not running. It names the missing
  SDK and the re-enable step, an unreadable key and the state directory, or the
  platform flag and the outside-the-gateway restart, in that order.

### `/iroh_allow <client_node_id>`

Validates the value, persists it to `allowlist.json`, and confirms the
normalized id:

```text
/iroh_allow 3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29
→ allowlisted: 3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29
```

With no argument or with extra arguments it returns
`usage: /iroh_allow <client_node_id>` and changes nothing. An invalid value
returns `invalid node id: <reason>` and changes nothing. If the allowlist file
cannot be written — including when it is a symlink, is not owned by the current
user, is group- or world-writable, or the state directory is insecure — it
returns `could not update allowlist: <error class>` and changes nothing.
Additions take effect for the next stream without a restart.

### `/iroh_revoke <client_node_id>`

Validates the value, removes it from `allowlist.json`, and confirms the
normalized id:

```text
/iroh_revoke 3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29
→ revoked: 3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29
```

With no argument or with extra arguments it returns
`usage: /iroh_revoke <client_node_id>` and changes nothing. An invalid value
returns `invalid node id: <reason>` and changes nothing. If the allowlist file
cannot be written — including when it is a symlink, is not owned by the current
user, is group- or world-writable, or the state directory is insecure — it
returns `could not update allowlist: <error class>` and changes nothing. An id
that is not in the file is accepted without creating the file. Removal takes
effect for the node's next stream without a restart.

`HERMES_IROH_ALLOWLIST` is a separate authorization source that this command
does not edit. When the variable still contains the id, the response is
`still authorized: <normalized-id> (HERMES_IROH_ALLOWLIST)` instead of a
revocation confirmation.

### Outbound file delivery

Set `files_dir` (a readable directory) and restart the gateway. On Linux and
macOS the plugin manages the rest: when no sidecar answers on `blobsd_socket`,
it downloads the `blobsd` asset for the host from the plugin's own
`v<version>` GitHub Release, verifies it against `SHA256SUMS.txt`, installs it
owner-only in the external state directory's `blobsd/` tree
(`blobsd/bin/blobsd`, version marker, `files.key`, `blobsd.trust`, store, and
logs), starts it, pins its node id in `blobsd.trust`, and restarts it if it
crashes. A healthy external sidecar is used untouched. Windows servers fail
closed.

When the sidecar is ready on the expected blobs ALPN, the same readiness probe
advertises `blobs-in` and `blobs_node_id` for inbound blob attachments. The
sidecar pulls client tickets into a private owner-only inbox and store outside
the served root; that scratch data is never reachable through outbound ticket
resolution and is removed after reading, on failure, or at sidecar startup.

The model-facing `iroh_serve_files` tool is registered whenever `files_dir` is
readable and the platform is supported. While the sidecar is downloading or
starting, calls return a generic retryable error; `blobs-out` is advertised
only when the sidecar is ready. The model calls `iroh_serve_files` with `paths`
(1-10, relative to the served root, no `..`, no absolute paths, regular files
only, symlink escapes rejected; archive directories first) and an optional
`caption` (<=2000 chars). `files_dir` must not expose plugin state: a path
that resolves to the node key, `allowlist.json`, the managed `blobsd/`
key/store, or the sidecar control socket is rejected with an error and sends
no `file_ref`. The tool returns one entry per file (`name`, `mime`,
`size`, `offered_for_download`); it never returns tickets, file contents, or
absolute paths. If a `file_ref` emission fails after some entries were already
sent, the error result includes `files` and `offered` for those entries instead
of claiming none were offered. Per call: max 10 files; max file size 256 GiB
(`HERMES_IROH_SERVE_FILES_MAX_FILE_BYTES`). If no connected client on the
session negotiated `blobs-out`, the tool returns an error and no `file_ref` is
sent. For each file the adapter emits a `file_ref` frame between the tool
announcement and the terminal frame. When a served file is a supported raster
image (PNG, JPEG, GIF, or WebP within the shared preview limits), the frame
carries an optional `preview`: a bounded standard-base64 JPEG thumbnail of at
most 32768 characters generated by `hermes-channel-common` off the event loop,
so clients can show the image before downloading the original. If preview
generation fails or a frame with `preview` would exceed the 64 KiB line cap,
the plugin omits `preview` and still sends the offer; tool results never
include preview bytes, tickets, or host paths. Clients fetch bytes from the
sidecar over iroh-blobs using the opaque `ticket`; per-node concurrency is
capped at 2 on the client; completed downloads are hash-verified; tickets are
bearer credentials treated as secrets (never logged, never in tool
args/results).

```json
{"type":"file_ref","id":"f1","tool_call_id":"call_1","name":"backup.tar","mime":"application/x-tar","size":3,"ticket":"OPAQUE-BLOBS-TICKET"}
```

Config keys (platform `gateway.platforms.iroh.*`, or env
`HERMES_IROH_FILES_DIR` / `HERMES_IROH_BLOBSD_SOCKET`):
`files_dir` (required for serving; `iroh_serve_files` only reads it, but the
managed-files feature can also create, overwrite, and delete files under it),
`blobsd_socket` (default `<state_dir>/blobsd.sock`, never inside the plugin
checkout; an override resolving inside the plugin directory is rejected).

Multiple profiles may configure the same `files_dir`. Sharing that root shares
only the served files under it: each profile keeps its own state directory,
node key, allowlist, socket, and managed sidecar. Concurrent managed-files
mutations (uploads, directory creation, deletion) across profiles sharing one
root are serialized through the shared library's per-user runtime locks outside
the served root; upload commits fail with `conflict` if the target changed
since the upload began, competing uploads to the same new path yield one
success and one `conflict`, and `.hermes-upload-*` temporary names are hidden
from listings and refused for direct access. No profile state, lock, or
ownership marker is written inside `files_dir`. The supported coordination
scope is same-user profiles; cross-user shared roots are unsupported unless
the users coordinate through matching lock-directory permissions.

- **Managed mode (default).** Only `files_dir` is required. The sidecar binary
  comes from the matching plugin release; a download failure retries five times
  quickly, then every five minutes while the gateway runs. A permanent failure
  (for example a checksum mismatch) deletes the temporary file, never executes
  it, and retries no faster than the five-minute cadence; an operator restart
  may retry immediately. `/iroh_info` reports
  `files: starting|ready|unavailable` without roots, socket paths, or tickets.
- **Air-gapped hosts.** Set `HERMES_IROH_BLOBSD_BIN=/path/to/blobsd`; the local
  executable is still supervised. External mirrors can set
  `HERMES_IROH_BLOBSD_RELEASE_BASE` to a compatible release URL.
- **External hardened mode.** Run `blobsd` yourself (see
  `blobsd/systemd/blobsd.service`), allowlist its node id in the channel
  allowlist, and set `blobsd_socket`. The plugin detects it over the control
  socket and never downloads, starts, stops, or replaces it.
- **Platforms.** Linux binaries are gnu builds from ubuntu-22.04 and require
  glibc >= 2.35; macOS binaries are unsigned. Windows servers are unsupported
  and fail closed (no tool, no `blobs-out`).
- **Updates and rollback.** The next gateway start replaces a managed binary
  from the new plugin release and restarts the child. Older apps ignore
  `file_ref`; older plugins simply lack the tool. The managed child stops with
  the gateway and leaves no system service behind.

## Delivery behavior and limitations

- **Streaming.** Assistant text is forwarded as the gateway produces it, as
  append-only deltas. A non-streamed reply arrives as a single delta followed by
  `done`.
- **Inbound attachments.** Users can send images and files for the current turn,
  and Hermes stages them for that turn. Inline base64 chunks work everywhere;
  when the sidecar advertises `blobs-in`, opted-in clients may send blob tickets
  instead and mixed inline/blob prompts retain declaration order. Replies remain
  streamed plain text.
- **Outbound files (optional).** When `files_dir` is configured (managed or
  external `blobsd` sidecar), `iroh_serve_files` + `blobs-out` deliver agent files
  to capable clients via `file_ref` (see *Outbound file delivery*); otherwise
  the platform hint says assistant-to-user file delivery is not supported.
- **No typing indicators.** `send_typing` is a no-op.
- **No editing or deletion.** `delete_message` returns `False`; edits are
  interpreted as stream progress, not as message mutations.
- **No unsolicited messages.** Delivery requires an active prompt stream. A send
  to a chat id with no active stream returns an unsuccessful result with
  `error="no active iroh stream"`.
- **No message chunking.** `max_message_length` is 0, so Hermes does not split
  replies; deltas are bounded by the 16 KiB frame limit instead.

## Releasing

Every push to `main` cuts a release automatically. The `release` workflow
derives the version part from the commits since the last tag, bumps
`pyproject.toml` and `plugin.yaml`, runs `python3 -m pytest -q`, commits
`chore: release vX.Y.Z`, creates an annotated tag, pushes `main` and the tag
atomically, and publishes the GitHub release. Clients see a new version on every
push.

| Commits since the last tag | Part |
| --- | --- |
| `feat!:` or a `BREAKING CHANGE:` footer | `major` |
| any `feat:` | `minor` |
| anything else | `patch` |

The same script runs locally and is the escape hatch when a release must be
forced:

```bash
scripts/release.sh --dry-run          # show the derived plan, change nothing
scripts/release.sh patch              # 1.0.0 -> 1.0.1, ignores the commits
scripts/release.sh minor --notes "..."
```

It refuses to run unless the working tree is clean, the branch is `main`, local
`main` matches `origin/main`, and the two metadata files already agree on the
current version. Override notes with `--notes "..."` or `--notes-file NOTES.md`;
use `--repo owner/name` when `origin` is not the GitHub repository that should
receive the release. The GitHub API call needs `GITHUB_TOKEN` in the environment
or in `.env` with permission to create releases; the workflow uses its built-in
token. A dry run does not need it.

The `release` workflow can also be started from the Actions tab with an explicit
part.

If the script stops after pushing, the commit and tag are already on the
remote; create the release for that tag in the GitHub UI.

### Paired UI release notes

Protocol 4 is a breaking pair. Release notes must name the matching app and
plugin versions and state that ALPN `iroh-channel/3` rejects unpaired peers.
Rollback means downgrading both sides; there is no mixed-version mode and no
data migration.

**Matching release pair:** `iroh-channel` **5.11.2** (this plugin) with
[`hermes-iroh-app`](https://github.com/Dima-Migunov/hermes-iroh-app)
**0.25.0**. Protocol 4, ALPN `iroh-channel/3`, `blobs-in` inbound blob
attachments, and the generated UI contract (`ui_contract/manifest.json`,
contract version 1, protocol 3) are released together; an unpaired peer is
rejected before a prompt is read. Rollback means downgrading both to the
previous paired release.

## Tests

```bash
python3 -m pytest -q          # unit and loopback integration tests
python3 -m compileall -q .    # byte-compilation check
```

Tests that need the Iroh SDK are skipped when `iroh` is not importable. The
integration tests bind loopback endpoints with relaying disabled, so they need
neither network access nor a relay account.
