"""External state layout, ownership, migration, and permission repair tests."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import blobsd
import gateway_adapter
import transport
from hermes_channel_common import ManagedFilesError
from hermes_channel_common.state import STATE_OWNER_MARKER

NODE_A = "a" * 64
NODE_B = "b" * 64
KEY_BYTES = b"\x11" * transport.SECRET_KEY_BYTES
KEY_BYTES_B = b"\x22" * transport.SECRET_KEY_BYTES


class FakeSecret:
    def __init__(self, raw: bytes) -> None:
        self.raw = raw

    def to_bytes(self) -> bytes:
        return self.raw

    def public(self) -> str:
        return hashlib.sha256(self.raw).hexdigest()


class FakeBackend:
    def generate(self) -> FakeSecret:
        return FakeSecret(b"\x33" * transport.SECRET_KEY_BYTES)

    def load(self, raw: bytes) -> FakeSecret:
        if len(raw) != transport.SECRET_KEY_BYTES:
            raise ValueError("wrong key size")
        return FakeSecret(raw)

    def to_bytes(self, secret: FakeSecret) -> bytes:
        return secret.raw

    def node_id(self, secret: FakeSecret) -> str:
        return secret.public()


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _clear_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "HERMES_IROH_STATE_DIR",
        "HERMES_IROH_KEY_PATH",
        "HERMES_IROH_BLOBSD_SOCKET",
        "HERMES_IROH_FILES_DIR",
    ):
        monkeypatch.delenv(name, raising=False)


def _make_plugin(
    tmp_path: Path, *, profile: str | None = None, name: str = "iroh-channel"
) -> tuple[Path, Path]:
    home = tmp_path / "hermes-home"
    base = home / "profiles" / profile if profile else home
    plugin = base / "plugins" / name
    plugin.mkdir(parents=True, exist_ok=True)
    return home, plugin


def _use_plugin(
    monkeypatch: pytest.MonkeyPatch, plugin: Path
) -> None:
    monkeypatch.setattr(transport, "PLUGIN_DIR", plugin)
    monkeypatch.setattr(blobsd, "PLUGIN_DIR", plugin)


def _make_unix_socket(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    short_dir = Path(tempfile.mkdtemp(prefix="iroh-sock-"))
    short_socket = short_dir / "s"
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.bind(str(short_socket))
        finally:
            sock.close()
        os.replace(short_socket, path)
    finally:
        shutil.rmtree(short_dir, ignore_errors=True)


def _write_marker(
    plugin: Path,
    *,
    pid: int,
    start_time: int | None,
    socket_path: Path | None = None,
) -> Path:
    managed = plugin / "blobsd"
    managed.mkdir(parents=True, exist_ok=True)
    marker = managed / "blobsd.managed.json"
    marker.write_text(
        json.dumps(
            {
                "pid": pid,
                "started_at": time.time(),
                "start_time": start_time,
                "socket": str(socket_path or plugin / "blobsd.sock"),
            }
        ),
        encoding="utf-8",
    )
    return marker


# 1.1 Shared helper availability


def test_missing_shared_helpers_report_a_clear_diagnostic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    monkeypatch.delattr(transport._shared_state, "plugin_state_dir")

    with pytest.raises(transport.TransportError) as exc:
        transport.ensure_state_layout()

    message = str(exc.value)
    assert "hermes-channel-common" in message
    assert "plugin_state_dir" in message


def test_default_paths_fail_clearly_with_an_old_shared_library(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    monkeypatch.delattr(transport._shared_state, "migrate_legacy_state")

    with pytest.raises(transport.TransportError, match="migrate_legacy_state"):
        transport.default_state_dir()


# 1.2 External defaults and overrides


def test_installed_plugin_resolves_state_and_socket_outside_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "iroh-channel"
    monkeypatch.setenv("HERMES_IROH_FILES_DIR", str(tmp_path / "served"))

    assert transport.default_state_dir() == state_dir
    assert not state_dir.is_relative_to(plugin)
    assert transport.default_key_path() == state_dir / "node.key"
    assert transport.default_allowlist_path() == state_dir / "allowlist.json"
    config = blobsd.resolve_config(os.environ, transport.default_state_dir())
    assert config is not None
    assert config.socket_path == state_dir / "blobsd.sock"
    assert not config.socket_path.is_relative_to(plugin)
    assert blobsd.default_socket_path() == state_dir / "blobsd.sock"


def test_profile_plugins_resolve_distinct_state_and_sockets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, default_plugin = _make_plugin(tmp_path)
    _, work_plugin = _make_plugin(tmp_path, profile="work")
    _, play_plugin = _make_plugin(tmp_path, profile="play")
    expected = {
        default_plugin: home / "plugin-state" / "iroh-channel",
        work_plugin: home / "profiles" / "work" / "plugin-state" / "iroh-channel",
        play_plugin: home / "profiles" / "play" / "plugin-state" / "iroh-channel",
    }
    sockets = set()
    states = set()
    for plugin, state_dir in expected.items():
        _use_plugin(monkeypatch, plugin)
        resolved = transport.default_state_dir()
        assert resolved == state_dir
        assert not resolved.is_relative_to(plugin)
        assert transport.default_key_path() == resolved / "node.key"
        assert transport.default_allowlist_path() == resolved / "allowlist.json"
        states.add(resolved)
        sockets.add(blobsd.default_socket_path(resolved))
    assert len(states) == 3
    assert len(sockets) == 3


def test_valid_external_overrides_are_honored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_override = tmp_path / "custom-state"
    key_override = tmp_path / "keys" / "custom.key"
    socket_override = tmp_path / "run" / "custom.sock"
    monkeypatch.setenv("HERMES_IROH_STATE_DIR", str(state_override))
    monkeypatch.setenv("HERMES_IROH_KEY_PATH", str(key_override))
    monkeypatch.setenv("HERMES_IROH_BLOBSD_SOCKET", str(socket_override))

    assert transport.default_state_dir() == state_override
    assert transport.default_key_path() == key_override
    assert transport.default_allowlist_path() == state_override / "allowlist.json"
    config = blobsd.resolve_config(
        {
            "HERMES_IROH_FILES_DIR": str(tmp_path / "served"),
            "HERMES_IROH_BLOBSD_SOCKET": str(socket_override),
        },
        state_override,
    )
    assert config is not None
    assert config.socket_path == socket_override


@pytest.mark.parametrize(
    ("setting", "attribute"),
    [
        ("HERMES_IROH_STATE_DIR", "default_state_dir"),
        ("HERMES_IROH_KEY_PATH", "default_key_path"),
    ],
)
def test_inside_plugin_state_and_key_overrides_are_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    setting: str,
    attribute: str,
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    bad = plugin / "nested" / "state"
    monkeypatch.setenv(setting, str(bad))

    with pytest.raises(transport.TransportError) as exc:
        getattr(transport, attribute)()

    message = str(exc.value)
    assert setting in message
    assert str(bad) in message
    assert "outside the plugin checkout" in message


def test_inside_plugin_socket_override_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    bad_socket = plugin / "blobsd.sock"
    monkeypatch.setenv("HERMES_IROH_FILES_DIR", str(tmp_path / "served"))
    monkeypatch.setenv("HERMES_IROH_BLOBSD_SOCKET", str(bad_socket))

    with pytest.raises(transport.TransportError) as exc:
        transport.ensure_state_layout()
    assert "HERMES_IROH_BLOBSD_SOCKET" in str(exc.value)
    assert str(bad_socket) in str(exc.value)

    with pytest.raises(blobsd.BlobsdError) as blobsd_exc:
        blobsd.resolve_config()
    assert "HERMES_IROH_BLOBSD_SOCKET" in str(blobsd_exc.value)
    assert str(bad_socket) in str(blobsd_exc.value)

    with pytest.raises(blobsd.BlobsdError, match="blobsd_socket"):
        blobsd.resolve_config(
            {"HERMES_IROH_FILES_DIR": str(tmp_path / "served")},
            blobsd_socket=str(bad_socket),
        )


def test_ensure_state_layout_keeps_plugin_checkout_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    (plugin / "code.py").write_text("x = 1\n", encoding="utf-8")

    transport.ensure_state_layout()

    state_dir = home / "plugin-state" / "iroh-channel"
    assert state_dir.is_dir()
    assert _mode(state_dir) == 0o700
    assert (state_dir / STATE_OWNER_MARKER).is_file()
    assert sorted(path.name for path in plugin.iterdir()) == ["code.py"]


# 1.3 Ownership claim


def test_ensure_state_layout_claims_state_for_plugin_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)

    transport.ensure_state_layout()

    marker = home / "plugin-state" / "iroh-channel" / STATE_OWNER_MARKER
    payload = json.loads(marker.read_text(encoding="utf-8"))
    assert payload["scope"] == str(plugin.resolve())
    assert _mode(marker) == 0o600


def test_same_scope_reopens_without_changing_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    transport.ensure_state_layout()
    state_dir = home / "plugin-state" / "iroh-channel"
    key = state_dir / "node.key"
    key.write_bytes(KEY_BYTES)
    key.chmod(0o600)
    marker = state_dir / STATE_OWNER_MARKER
    snapshot = (marker.read_bytes(), key.read_bytes())

    transport.ensure_state_layout()

    assert (marker.read_bytes(), key.read_bytes()) == snapshot


def test_second_profile_cannot_share_an_explicit_state_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin_a = _make_plugin(tmp_path, profile="work")
    _, plugin_b = _make_plugin(tmp_path, profile="play")
    shared = tmp_path / "shared-state"
    monkeypatch.setenv("HERMES_IROH_STATE_DIR", str(shared))

    _use_plugin(monkeypatch, plugin_a)
    transport.ensure_state_layout()
    key = shared / "node.key"
    key.write_bytes(KEY_BYTES)
    key.chmod(0o600)
    marker = shared / STATE_OWNER_MARKER
    marker_bytes = marker.read_bytes()

    _use_plugin(monkeypatch, plugin_b)
    with pytest.raises(transport.TransportError) as exc:
        transport.ensure_state_layout()

    assert "owned by another scope" in str(exc.value)
    assert key.read_bytes() == KEY_BYTES
    assert marker.read_bytes() == marker_bytes
    assert _mode(key) == 0o600


def test_key_and_socket_overrides_into_claimed_state_are_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin_a = _make_plugin(tmp_path, profile="work")
    _, plugin_b = _make_plugin(tmp_path, profile="play")
    shared = tmp_path / "shared-state"
    monkeypatch.setenv("HERMES_IROH_STATE_DIR", str(shared))
    _use_plugin(monkeypatch, plugin_a)
    transport.ensure_state_layout()

    _use_plugin(monkeypatch, plugin_b)
    monkeypatch.delenv("HERMES_IROH_STATE_DIR", raising=False)
    monkeypatch.setenv("HERMES_IROH_KEY_PATH", str(shared / "node.key"))
    with pytest.raises(transport.TransportError, match="owned by another scope"):
        transport.ensure_state_layout()
    monkeypatch.delenv("HERMES_IROH_KEY_PATH", raising=False)

    monkeypatch.setenv("HERMES_IROH_BLOBSD_SOCKET", str(shared / "blobsd.sock"))
    with pytest.raises(transport.TransportError, match="owned by another scope"):
        transport.ensure_state_layout()


def test_failed_claim_prevents_legacy_migration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin_a = _make_plugin(tmp_path, profile="work")
    _, plugin_b = _make_plugin(tmp_path, profile="play")
    shared = tmp_path / "shared-state"
    monkeypatch.setenv("HERMES_IROH_STATE_DIR", str(shared))
    _use_plugin(monkeypatch, plugin_a)
    transport.ensure_state_layout()

    _use_plugin(monkeypatch, plugin_b)
    legacy_key = plugin_b / "node.key"
    legacy_key.write_bytes(KEY_BYTES)
    legacy_key.chmod(0o600)

    with pytest.raises(transport.TransportError, match="owned by another scope"):
        transport.ensure_state_layout()

    assert legacy_key.read_bytes() == KEY_BYTES
    assert not (shared / "node.key").exists()


# 1.4 Legacy migration


def test_legacy_state_migrates_preserving_identity_allowlist_and_sidecar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    (plugin / "node.key").write_bytes(KEY_BYTES)
    (plugin / "node.key").chmod(0o664)
    (plugin / "allowlist.json").write_text(
        json.dumps({"allowed_node_ids": [NODE_A]}), encoding="utf-8"
    )
    managed = plugin / "blobsd"
    (managed / "store").mkdir(parents=True)
    (managed / "bin").mkdir()
    (managed / "files.key").write_bytes(b"files-key")
    (managed / "blobsd.trust").write_text(
        json.dumps({"node_id": NODE_A}), encoding="utf-8"
    )
    (managed / "store" / "blob").write_bytes(b"blob-data")
    (managed / "bin" / "blobsd").write_bytes(b"#!/bin/sh\n")
    (managed / "bin" / "blobsd").chmod(0o755)
    (managed / "bin" / "blobsd.version").write_text("9.9.9", encoding="utf-8")
    (managed / "blobsd.log").write_text("log\n", encoding="utf-8")
    for directory in (plugin, managed, managed / "store", managed / "bin"):
        directory.chmod(0o775)
    _make_unix_socket(plugin / "blobsd.sock")
    (plugin / "unrelated.txt").write_text("keep", encoding="utf-8")

    transport.ensure_state_layout()

    state_dir = home / "plugin-state" / "iroh-channel"
    assert not (plugin / "node.key").exists()
    assert not (plugin / "allowlist.json").exists()
    assert not (plugin / "blobsd").exists()
    assert not (plugin / "blobsd.sock").exists()
    assert (plugin / "unrelated.txt").read_text(encoding="utf-8") == "keep"
    assert _mode(state_dir) == 0o700
    assert _mode(state_dir / "node.key") == 0o600
    assert _mode(state_dir / "allowlist.json") == 0o600
    assert _mode(state_dir / "blobsd") == 0o700
    assert _mode(state_dir / "blobsd" / "store") == 0o700
    assert _mode(state_dir / "blobsd" / "store" / "blob") == 0o600
    assert _mode(state_dir / "blobsd" / "bin" / "blobsd") == 0o700
    assert (state_dir / "blobsd" / "files.key").read_bytes() == b"files-key"
    assert json.loads((state_dir / "blobsd" / "blobsd.trust").read_text()) == {
        "node_id": NODE_A
    }
    assert (state_dir / "blobsd" / "store" / "blob").read_bytes() == b"blob-data"
    assert (state_dir / "blobsd" / "bin" / "blobsd").read_bytes() == b"#!/bin/sh\n"
    assert (state_dir / "blobsd" / "bin" / "blobsd.version").read_text() == "9.9.9"
    assert (state_dir / "blobsd" / "blobsd.log").read_text() == "log\n"
    store = transport.NodeKeyStore(
        path=state_dir / "node.key", backend=FakeBackend()
    )
    assert store.node_id() == hashlib.sha256(KEY_BYTES).hexdigest()
    allowlist = transport.Allowlist(
        path=state_dir / "allowlist.json", env_reader=lambda: ""
    )
    assert allowlist.entries() == frozenset({NODE_A})


def test_existing_external_state_is_never_overwritten(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    (plugin / "node.key").write_bytes(KEY_BYTES)
    (plugin / "allowlist.json").write_text(
        json.dumps({"allowed_node_ids": [NODE_A]}), encoding="utf-8"
    )
    state_dir = home / "plugin-state" / "iroh-channel"
    state_dir.mkdir(parents=True)
    (state_dir / "node.key").write_bytes(KEY_BYTES_B)
    (state_dir / "node.key").chmod(0o600)
    (state_dir / "allowlist.json").write_text(
        json.dumps({"allowed_node_ids": [NODE_B]}), encoding="utf-8"
    )
    (state_dir / "allowlist.json").chmod(0o600)

    transport.ensure_state_layout()

    assert (state_dir / "node.key").read_bytes() == KEY_BYTES_B
    assert json.loads(
        (state_dir / "allowlist.json").read_text(encoding="utf-8")
    ) == {"allowed_node_ids": [NODE_B]}
    assert (plugin / "node.key").read_bytes() == KEY_BYTES
    assert json.loads(
        (plugin / "allowlist.json").read_text(encoding="utf-8")
    ) == {"allowed_node_ids": [NODE_A]}


def test_symlinked_and_runtime_legacy_entries_are_not_migrated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    outside = tmp_path / "outside.key"
    outside.write_bytes(KEY_BYTES)
    outside.chmod(0o600)
    (plugin / "node.key").symlink_to(outside)
    (plugin / "allowlist.json").write_text(
        json.dumps({"allowed_node_ids": [NODE_A]}), encoding="utf-8"
    )
    _make_unix_socket(plugin / "blobsd.sock")

    transport.ensure_state_layout()

    state_dir = home / "plugin-state" / "iroh-channel"
    assert not (state_dir / "node.key").exists()
    assert (plugin / "node.key").is_symlink()
    assert outside.read_bytes() == KEY_BYTES
    assert (state_dir / "allowlist.json").is_file()
    assert not (state_dir / "allowlist.json").is_symlink()
    assert not (plugin / "blobsd.sock").exists()
    assert not (state_dir / "blobsd.sock").exists()


def test_migration_is_idempotent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    (plugin / "node.key").write_bytes(KEY_BYTES)
    (plugin / "allowlist.json").write_text(
        json.dumps({"allowed_node_ids": [NODE_A]}), encoding="utf-8"
    )

    transport.ensure_state_layout()
    state_dir = home / "plugin-state" / "iroh-channel"
    snapshot = {
        path.relative_to(state_dir): (path.read_bytes(), _mode(path))
        for path in state_dir.rglob("*")
        if path.is_file()
    }
    transport.ensure_state_layout()

    assert {
        path.relative_to(state_dir): (path.read_bytes(), _mode(path))
        for path in state_dir.rglob("*")
        if path.is_file()
    } == snapshot
    assert not (plugin / "node.key").exists()


@pytest.mark.parametrize(
    "override_env",
    [
        "HERMES_IROH_STATE_DIR",
        "HERMES_IROH_KEY_PATH",
        "HERMES_IROH_BLOBSD_SOCKET",
    ],
)
def test_explicit_override_disables_automatic_migration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    override_env: str,
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    legacy_key = plugin / "node.key"
    legacy_key.write_bytes(KEY_BYTES)
    legacy_key.chmod(0o600)
    legacy_allowlist = plugin / "allowlist.json"
    legacy_allowlist.write_text(
        json.dumps({"allowed_node_ids": [NODE_A]}), encoding="utf-8"
    )
    if override_env == "HERMES_IROH_STATE_DIR":
        override = tmp_path / "custom-state"
    elif override_env == "HERMES_IROH_KEY_PATH":
        override = tmp_path / "custom-key"
    else:
        override = tmp_path / "custom.sock"
    monkeypatch.setenv(override_env, str(override))

    transport.ensure_state_layout()

    assert legacy_key.read_bytes() == KEY_BYTES
    assert legacy_allowlist.is_file()


def test_legacy_marker_is_removed_before_migration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    _make_unix_socket(plugin / "blobsd.sock")
    _write_marker(plugin, pid=999999, start_time=1)
    (plugin / "node.key").write_bytes(KEY_BYTES)
    (plugin / "node.key").chmod(0o600)

    transport.ensure_state_layout()

    state_dir = home / "plugin-state" / "iroh-channel"
    assert not (state_dir / "blobsd" / "blobsd.managed.json").exists()
    assert not (plugin / "blobsd").exists()
    assert not (plugin / "blobsd.sock").exists()


def test_stale_legacy_socket_without_marker_is_removed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    _make_unix_socket(plugin / "blobsd.sock")
    (plugin / "node.key").write_bytes(KEY_BYTES)
    (plugin / "node.key").chmod(0o600)

    transport.ensure_state_layout()

    assert not (plugin / "blobsd.sock").exists()
    assert not (plugin / "node.key").exists()


def test_malformed_legacy_marker_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    managed = plugin / "blobsd"
    managed.mkdir()
    (managed / "blobsd.managed.json").write_text("{not json", encoding="utf-8")
    (plugin / "node.key").write_bytes(KEY_BYTES)
    (plugin / "node.key").chmod(0o600)

    with pytest.raises(transport.TransportError, match="malformed"):
        transport.ensure_state_layout()

    assert (plugin / "node.key").read_bytes() == KEY_BYTES


def test_legacy_marker_socket_mismatch_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    _write_marker(plugin, pid=12345, start_time=1, socket_path=tmp_path / "other.sock")
    (plugin / "node.key").write_bytes(KEY_BYTES)
    (plugin / "node.key").chmod(0o600)

    with pytest.raises(transport.TransportError, match="does not match"):
        transport.ensure_state_layout()

    assert (plugin / "node.key").read_bytes() == KEY_BYTES


def test_verified_legacy_blobsd_child_is_stopped_before_migration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    process = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"]
    )
    try:
        start_time = transport._legacy_process_start_time(process.pid)
        if start_time is None:
            pytest.skip("process start time is unavailable on this host")
        _make_unix_socket(plugin / "blobsd.sock")
        _write_marker(plugin, pid=process.pid, start_time=start_time)
        (plugin / "node.key").write_bytes(KEY_BYTES)
        (plugin / "node.key").chmod(0o600)

        transport.ensure_state_layout()

        assert process.wait(timeout=5) is not None
        state_dir = home / "plugin-state" / "iroh-channel"
        assert (state_dir / "node.key").is_file()
        assert not (state_dir / "blobsd" / "blobsd.managed.json").exists()
        assert not (plugin / "blobsd.sock").exists()
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def test_reused_pid_legacy_marker_does_not_kill_unrelated_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    process = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"]
    )
    try:
        start_time = transport._legacy_process_start_time(process.pid)
        if start_time is None:
            pytest.skip("process start time is unavailable on this host")
        _make_unix_socket(plugin / "blobsd.sock")
        _write_marker(
            plugin, pid=process.pid, start_time=start_time + 1000
        )
        (plugin / "node.key").write_bytes(KEY_BYTES)
        (plugin / "node.key").chmod(0o600)

        transport.ensure_state_layout()

        assert process.poll() is None
        state_dir = home / "plugin-state" / "iroh-channel"
        assert (state_dir / "node.key").is_file()
        assert not (state_dir / "blobsd" / "blobsd.managed.json").exists()
        assert not (plugin / "blobsd.sock").exists()
    finally:
        process.kill()
        process.wait(timeout=5)


# 1.5 Permission repair


def test_startup_repairs_owned_permissive_external_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "iroh-channel"
    state_dir.mkdir(parents=True)
    state_dir.chmod(0o775)
    (state_dir / "node.key").write_bytes(KEY_BYTES)
    (state_dir / "node.key").chmod(0o644)

    transport.ensure_state_layout()

    assert _mode(state_dir) == 0o700
    assert _mode(state_dir / "node.key") == 0o600
    store = transport.NodeKeyStore(
        path=state_dir / "node.key", backend=FakeBackend()
    )
    assert store.node_id() == hashlib.sha256(KEY_BYTES).hexdigest()


def test_startup_refuses_symlinked_external_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "iroh-channel"
    state_dir.mkdir(parents=True)
    target = tmp_path / "outside.key"
    target.write_bytes(KEY_BYTES)
    target.chmod(0o600)
    (state_dir / "node.key").symlink_to(target)

    with pytest.raises(transport.TransportError, match="symbolic link"):
        transport.ensure_state_layout()

    assert (state_dir / "node.key").is_symlink()
    assert target.read_bytes() == KEY_BYTES


def test_startup_refuses_foreign_owned_external_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "iroh-channel"
    state_dir.mkdir(parents=True)
    key = state_dir / "node.key"
    key.write_bytes(KEY_BYTES)
    key.chmod(0o600)
    real_lstat = os.lstat

    def fake_lstat(path):
        info = real_lstat(path)
        if Path(path) == key:
            values = list(info)
            values[4] = info.st_uid + 1
            return os.stat_result(values)
        return info

    monkeypatch.setattr(transport.os, "lstat", fake_lstat)

    with pytest.raises(transport.TransportError, match="not owned"):
        transport.ensure_state_layout()

    assert key.read_bytes() == KEY_BYTES


def test_unrepairable_external_key_permissions_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "iroh-channel"
    state_dir.mkdir(parents=True)
    key = state_dir / "node.key"
    key.write_bytes(KEY_BYTES)
    key.chmod(0o644)
    real_chmod = os.chmod

    def failing_chmod(path, mode, *args, **kwargs):
        if Path(path) == key:
            raise OSError("simulated chmod failure")
        return real_chmod(path, mode, *args, **kwargs)

    monkeypatch.setattr(transport.os, "chmod", failing_chmod)

    with pytest.raises(transport.TransportError, match="cannot make state path private"):
        transport.ensure_state_layout()

    assert key.read_bytes() == KEY_BYTES
    assert _mode(key) == 0o644


def test_malformed_external_key_fails_closed_without_overwrite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "iroh-channel"
    state_dir.mkdir(parents=True)
    key = state_dir / "node.key"
    key.write_bytes(b"short")
    key.chmod(0o600)
    transport.ensure_state_layout()
    store = transport.NodeKeyStore(path=key, backend=FakeBackend())

    with pytest.raises(transport.KeyStoreError) as exc:
        store.load_or_create()

    assert str(key) in str(exc.value)
    assert key.read_bytes() == b"short"


# 3.1 Shared files_dir across profiles


def _profile_service(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    profile: str,
    shared_files: Path,
    lock_dir: Path,
) -> tuple[gateway_adapter.ChannelService, Path, Path, Any]:
    home, plugin = _make_plugin(tmp_path, profile=profile)
    _use_plugin(monkeypatch, plugin)
    monkeypatch.setenv("HERMES_MANAGED_FILES_LOCK_DIR", str(lock_dir))
    monkeypatch.setenv("HERMES_IROH_FILES_DIR", str(shared_files))
    profile_home = tmp_path / f"home-{profile}"
    profile_home.mkdir()
    monkeypatch.setenv("HOME", str(profile_home))
    transport.ensure_state_layout()
    state_dir = transport.default_state_dir()
    config = blobsd.resolve_config(
        os.environ,
        state_dir,
        files_dir=str(shared_files),
    )
    service = gateway_adapter.ChannelService(
        key_store=transport.NodeKeyStore(
            path=state_dir / "node.key", backend=FakeBackend()
        ),
        allowlist=transport.Allowlist(
            path=state_dir / "allowlist.json", env_reader=lambda: ""
        ),
    )
    service.blobsd_config = config
    handler = gateway_adapter.build_managed_files_handler(service)
    assert handler is not None
    return service, state_dir, profile_home, handler


def test_two_profiles_share_files_dir_with_separate_state_and_no_root_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    for name in (
        "HERMES_IROH_ALLOWLIST",
        "HERMES_MANAGED_FILES_LOCK_DIR",
    ):
        monkeypatch.delenv(name, raising=False)
    shared = tmp_path / "shared-files"
    shared.mkdir()
    lock_dir = tmp_path / "locks"

    service_a, state_a, home_a, handler_a = _profile_service(
        tmp_path, monkeypatch, profile="work", shared_files=shared, lock_dir=lock_dir
    )
    service_b, state_b, home_b, handler_b = _profile_service(
        tmp_path, monkeypatch, profile="play", shared_files=shared, lock_dir=lock_dir
    )

    assert state_a != state_b
    for state_dir, plugin_state in ((state_a, "work"), (state_b, "play")):
        assert not state_dir.is_relative_to(shared)
        marker = json.loads(
            (state_dir / STATE_OWNER_MARKER).read_text(encoding="utf-8")
        )
        assert plugin_state in marker["scope"]
    assert service_a.key_store.path != service_b.key_store.path
    assert service_a.allowlist.path != service_b.allowlist.path
    assert service_a.blobsd_config.socket_path != service_b.blobsd_config.socket_path
    assert [root.label for root in handler_a.policy.roots] == ["Home", "Served files"]
    assert [root.label for root in handler_b.policy.roots] == ["Home", "Served files"]
    assert str(home_a) in str(handler_a.policy.roots[0].path)
    assert str(home_b) in str(handler_b.policy.roots[0].path)

    target = shared / "shared.txt"
    session = handler_a.begin_upload(str(target), 5)
    session.write(b"hello")
    session.commit()

    listing = handler_b.list_directory(str(shared))
    assert [entry["name"] for entry in listing["entries"]] == ["shared.txt"]
    with handler_b.open_read(str(target)) as read:
        assert read.handle.read() == b"hello"

    results: list[str] = []
    barrier = threading.Barrier(2)
    collision = shared / "collision.txt"

    def upload(handler: Any, payload: bytes) -> None:
        upload = handler.begin_upload(str(collision), len(payload))
        barrier.wait(timeout=10)
        upload.write(payload)
        try:
            upload.commit()
            results.append("ok")
        except ManagedFilesError as exc:
            results.append(exc.code)

    threads = [
        threading.Thread(target=upload, args=(handler_a, b"A" * 16)),
        threading.Thread(target=upload, args=(handler_b, b"B" * 16)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
    assert not any(thread.is_alive() for thread in threads)
    assert sorted(results) == ["conflict", "ok"]
    assert collision.read_bytes() in (b"A" * 16, b"B" * 16)

    assert sorted(path.name for path in shared.iterdir()) == [
        "collision.txt",
        "shared.txt",
    ]
    assert not list(shared.rglob(".hermes-*"))
    assert not list(shared.rglob("*.lock"))
    assert not (shared / "node.key").exists()
    assert not (shared / "allowlist.json").exists()
    assert not (shared / STATE_OWNER_MARKER).exists()
    assert list(lock_dir.glob("*.lock"))
