"""blobsd manager: install, supervision, trust, status, and log hygiene."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import socket
import stat
import subprocess
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import blobsd
import blobsd_manager

FAKE_BLOBSD = r'''#!/usr/bin/env python3
import argparse, json, os, socket, sys, threading, time

parser = argparse.ArgumentParser()
for name in ("root", "key", "socket", "store", "allowlist"):
    parser.add_argument("--" + name)
args = parser.parse_args()
if os.environ.get("FAKE_BLOBSD_TOUCHED"):
    open(os.environ["FAKE_BLOBSD_TOUCHED"], "w").write("started")
print("fake blobsd root=%s socket=%s ticket=%s" % (args.root, args.socket, "T" * 40), flush=True)
if os.environ.get("FAKE_BLOBSD_NO_READY"):
    time.sleep(60)
    sys.exit(0)
try:
    os.unlink(args.socket)
except OSError:
    pass
server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
server.bind(args.socket)
server.listen()
node_id = os.environ.get("FAKE_BLOBSD_NODE_ID", "a" * 64)

def handle(conn):
    while True:
        header = conn.recv(4)
        if len(header) != 4:
            return
        length = int.from_bytes(header, "big")
        body = b""
        while len(body) < length:
            chunk = conn.recv(length - len(body))
            if not chunk:
                return
            body += chunk
        request = json.loads(body)
        if request.get("type") == "ping":
            response = {"ok": True, "version": "9.9.9", "alpn": "/iroh-bytes/4",
                        "node_id": node_id, "root": args.root}
        else:
            response = {"ok": True, "relpath": request.get("relpath"),
                        "path": args.root, "size": 3, "ticket": "FAKE-TICKET-" + "y" * 24}
        payload = json.dumps(response).encode()
        conn.sendall(len(payload).to_bytes(4, "big") + payload)

while True:
    conn, _ = server.accept()
    threading.Thread(target=handle, args=(conn,), daemon=True).start()
'''


class FakeAllowlist:
    def __init__(self, allowed=True, path=None):
        self.allowed = allowed
        self.path = Path(path) if path else Path("/nonexistent/allowlist.json")

    def check(self, node_id):
        return self.allowed


def write_plugin_yaml(tmp_path: Path) -> Path:
    path = tmp_path / "plugin.yaml"
    path.write_text("name: iroh-channel\nversion: 9.9.9\n", encoding="utf-8")
    return path


def make_manager(
    tmp_path,
    root,
    socket_path,
    binary,
    *,
    allowlist=None,
    scope_token=None,
    state_dir=None,
    plugin_yaml=None,
):
    config = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(tmp_path),
        blobsd_manager.BINARY_OVERRIDE_ENV: str(binary),
    }
    return blobsd_manager.BlobsdManager(
        config,
        state_dir=state_dir or (tmp_path / "state"),
        allowlist=allowlist or FakeAllowlist(True, tmp_path / "allowlist.json"),
        allowlist_path=tmp_path / "allowlist.json",
        plugin_yaml=plugin_yaml or write_plugin_yaml(tmp_path),
        scope_token=scope_token,
        env=env,
    )


async def wait_for(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("condition not met in time")


def test_asset_names_per_platform():
    assert blobsd_manager.asset_name("Linux", "x86_64") == "blobsd-linux-x86_64"
    assert blobsd_manager.asset_name("Linux", "amd64") == "blobsd-linux-x86_64"
    assert blobsd_manager.asset_name("Linux", "aarch64") == "blobsd-linux-aarch64"
    assert blobsd_manager.asset_name("Linux", "arm64") == "blobsd-linux-aarch64"
    assert blobsd_manager.asset_name("Darwin", "x86_64") == "blobsd-macos-x86_64"
    assert blobsd_manager.asset_name("Darwin", "arm64") == "blobsd-macos-arm64"
    with pytest.raises(blobsd_manager.UnsupportedPlatform):
        blobsd_manager.asset_name("Windows", "AMD64")
    with pytest.raises(blobsd_manager.UnsupportedPlatform):
        blobsd_manager.asset_name("Linux", "riscv64")


def test_parse_sums_valid_and_malformed():
    asset = "blobsd-linux-x86_64"
    digest = hashlib.sha256(b"data").hexdigest()
    assert blobsd_manager.parse_sums(f"{digest}  {asset}\n") == {asset: digest}
    assert blobsd_manager.parse_sums(f"{digest.upper()} *{asset}\n") == {asset: digest}
    with pytest.raises(blobsd_manager.InstallError):
        blobsd_manager.parse_sums("not a checksum\n")
    with pytest.raises(blobsd_manager.InstallError):
        blobsd_manager.parse_sums("\n")


def test_install_once_success_is_atomic_and_private(tmp_path):
    state = tmp_path / "state"
    calls = []
    data = b"fake binary"
    digest = hashlib.sha256(data).hexdigest()

    def fetch(url, max_bytes, timeout):
        calls.append(url)
        asset = blobsd_manager.asset_name()
        return f"{digest}  {asset}\n".encode()

    def fetch_file(url, destination, max_bytes, *, progress=None):
        destination.write_bytes(data)
        return digest

    binary = blobsd_manager.install_once(
        state, version="9.9.9", env={}, fetch=fetch, fetch_file=fetch_file
    )

    assert binary == state / "bin" / "blobsd"
    assert binary.read_bytes() == b"fake binary"
    assert stat.S_IMODE(binary.stat().st_mode) == 0o700
    assert stat.S_IMODE((state / "bin").stat().st_mode) == 0o700
    assert (state / "bin" / "blobsd.version").read_text() == "9.9.9"
    assert not list((state / "bin").glob(".blobsd-*"))
    # A second call reuses the version marker and does not download again.
    blobsd_manager.install_once(
        state, version="9.9.9", env={}, fetch=fetch, fetch_file=fetch_file
    )
    assert len(calls) == 1


def test_install_once_bad_checksum_never_executes(tmp_path):
    state = tmp_path / "state"
    asset = blobsd_manager.asset_name()

    def fetch(url, max_bytes, timeout):
        return f"{'0' * 64}  {asset}\n".encode()

    def fetch_file(url, destination, max_bytes, *, progress=None):
        destination.write_bytes(b"tampered")
        return hashlib.sha256(b"different").hexdigest()

    with pytest.raises(blobsd_manager.InstallError, match="checksum failed"):
        blobsd_manager.install_once(
            state, version="9.9.9", env={}, fetch=fetch, fetch_file=fetch_file
        )

    assert not (state / "bin" / "blobsd").exists()
    assert not list((state / "bin").glob(".blobsd-*"))


def test_install_once_missing_and_malformed_checksum(tmp_path):
    asset = blobsd_manager.asset_name()

    def fetch_missing(url, max_bytes, timeout):
        return f"{'0' * 64}  blobsd-other\n".encode()

    with pytest.raises(blobsd_manager.InstallError, match="entry missing"):
        blobsd_manager.install_once(
            tmp_path / "a", version="9.9.9", env={}, fetch=fetch_missing
        )

    def fetch_bad(url, max_bytes, timeout):
        return b"garbage"

    with pytest.raises(blobsd_manager.InstallError, match="malformed"):
        blobsd_manager.install_once(
            tmp_path / "b", version="9.9.9", env={}, fetch=fetch_bad
        )


def test_fetch_bytes_maps_network_failure_to_retryable(monkeypatch):
    import urllib.error

    def fail(url, timeout):
        raise urllib.error.URLError("network down")

    monkeypatch.setattr(blobsd_manager, "_open", fail)
    with pytest.raises(blobsd_manager.InstallError) as excinfo:
        blobsd_manager.fetch_bytes("https://example.invalid/x", 1024)
    assert excinfo.value.retryable is True


def test_install_once_http_404_is_retryable(tmp_path):
    def fetch(url, max_bytes, timeout):
        raise blobsd_manager.InstallError("download failed (404)", retryable=True)

    with pytest.raises(blobsd_manager.InstallError) as excinfo:
        blobsd_manager.install_once(
            tmp_path / "state", version="9.9.9", env={}, fetch=fetch
        )
    assert excinfo.value.retryable is True


def test_install_once_repairs_permissive_state_directory(tmp_path):
    state = tmp_path / "state"
    state.mkdir()
    os.chmod(state, 0o755)
    data = b"fake binary"
    digest = hashlib.sha256(data).hexdigest()
    asset = blobsd_manager.asset_name()

    def fetch(url, max_bytes, timeout):
        return f"{digest}  {asset}\n".encode()

    def fetch_file(url, destination, max_bytes, *, progress=None):
        destination.write_bytes(data)
        return digest

    binary = blobsd_manager.install_once(
        state, version="9.9.9", env={}, fetch=fetch, fetch_file=fetch_file
    )

    assert stat.S_IMODE(state.stat().st_mode) == 0o700
    assert stat.S_IMODE((state / "bin").stat().st_mode) == 0o700
    assert stat.S_IMODE(binary.stat().st_mode) == 0o700


def test_ensure_private_dir_refuses_a_symlink(tmp_path):
    target = tmp_path / "real"
    target.mkdir(mode=0o700)
    link = tmp_path / "state"
    link.symlink_to(target)

    with pytest.raises(blobsd_manager.InstallError):
        blobsd_manager._ensure_private_dir(link)


def test_install_once_override_uses_local_executable(tmp_path):
    binary = write_fake_binary(tmp_path)
    got = blobsd_manager.install_once(
        tmp_path / "state",
        version="9.9.9",
        env={blobsd_manager.BINARY_OVERRIDE_ENV: str(binary)},
    )
    assert got == binary


@pytest.mark.asyncio
async def test_install_with_retries_quick_attempts_then_slow(tmp_path):
    attempts = 0

    def installer(state_dir, *, version, env, progress):
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise blobsd_manager.InstallError("temporary", retryable=True)
        return tmp_path / "bin" / "blobsd"

    got = await blobsd_manager.install_with_retries(
        tmp_path,
        version="9.9.9",
        env={},
        quick_delays=(0, 0),
        slow_delay=0,
        installer=installer,
    )
    assert got.name == "blobsd"
    assert attempts == 3


@pytest.mark.asyncio
async def test_install_with_retries_gives_up_on_permanent_error(tmp_path):
    attempts = 0

    def installer(state_dir, *, version, env, progress):
        nonlocal attempts
        attempts += 1
        raise blobsd_manager.InstallError("checksum failed")

    with pytest.raises(blobsd_manager.InstallError):
        await blobsd_manager.install_with_retries(
            tmp_path,
            version="9.9.9",
            env={},
            quick_delays=(0, 0),
            slow_delay=0,
            installer=installer,
        )
    assert attempts == 1


def test_ensure_private_dir_creates_intermediate_parents_private(tmp_path):
    target = tmp_path / "state" / "blobsd"
    previous = os.umask(0o002)
    try:
        blobsd_manager._ensure_private_dir(target)
    finally:
        os.umask(previous)

    assert (tmp_path / "state").stat().st_mode & 0o777 == 0o700
    assert target.stat().st_mode & 0o777 == 0o700


@pytest.mark.asyncio
async def test_start_failure_is_retryable(tmp_path, monkeypatch):
    manager = make_manager(
        tmp_path, tmp_path / "root", tmp_path / "state" / "blobsd.sock",
        write_fake_binary(tmp_path),
    )

    async def fail(*args, **kwargs):
        raise OSError("spawn failed")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fail)

    with pytest.raises(blobsd_manager.InstallError) as excinfo:
        await manager._start_managed(write_fake_binary(tmp_path))
    assert excinfo.value.retryable is True


@pytest.mark.asyncio
async def test_supervisor_slow_retries_a_permanent_install_error(tmp_path, monkeypatch):
    manager = make_manager(
        tmp_path, tmp_path / "root", tmp_path / "state" / "blobsd.sock",
        write_fake_binary(tmp_path),
    )
    manager._stop = asyncio.Event()
    manager._fatal = False
    attempts = []
    delays = []

    async def ensure_sidecar():
        attempts.append(time.monotonic())
        raise blobsd_manager.InstallError("checksum failed")

    async def sleep_or_stop(delay, stop):
        delays.append(delay)
        stop.set()

    manager._ensure_sidecar = ensure_sidecar
    monkeypatch.setattr(blobsd_manager, "_sleep_or_stop", sleep_or_stop)

    await manager._run()

    assert len(attempts) == 1
    assert delays == [blobsd_manager.SLOW_RETRY_SECONDS]
    assert manager._status.reason == "checksum failed"


def test_status_descriptions_never_include_paths(tmp_path):
    manager = make_manager(
        tmp_path, tmp_path / "root", tmp_path / "state" / "blobsd.sock",
        write_fake_binary(tmp_path),
    )
    manager._status = blobsd_manager.BlobsdStatus(
        state="starting", mode="managed", progress=42
    )
    assert manager.describe() == "starting (managed, downloading 42%)"
    manager._status = blobsd_manager.BlobsdStatus(
        state="ready", mode="managed", version="0.1.0", alpn="/iroh-bytes/4"
    )
    assert manager.describe() == "ready (managed, version 0.1.0, alpn /iroh-bytes/4)"
    manager._status = blobsd_manager.BlobsdStatus(
        state="unavailable", mode="managed", reason="checksum failed"
    )
    assert manager.describe() == "unavailable (checksum failed)"
    assert str(tmp_path) not in manager.describe()


def test_service_status_and_blobs_out_use_manager():
    import gateway_adapter

    service = gateway_adapter.ChannelService.__new__(gateway_adapter.ChannelService)
    service.blobsd_config = None
    service.blobsd_manager = None
    assert service.files_status() == "disabled"
    assert service.blobs_out_available() is False

    class Manager:
        def __init__(self, ready, text):
            self.ready = ready
            self.text = text

        def is_ready(self):
            return self.ready

        def describe(self):
            return self.text

    service.blobsd_config = object()
    service.blobsd_manager = Manager(False, "starting (managed)")
    assert service.files_status() == "starting (managed)"
    assert service.blobs_out_available() is False
    service.blobsd_manager = Manager(True, "ready (managed, version 1, alpn x)")
    assert service.files_status().startswith("ready")
    assert service.blobs_out_available() is True


def test_managed_log_rotates_at_spawn(tmp_path):
    manager = make_manager(
        tmp_path, tmp_path / "root", tmp_path / "state" / "blobsd.sock",
        write_fake_binary(tmp_path),
    )
    managed = tmp_path / "state" / "blobsd"
    managed.mkdir(parents=True, mode=0o700)
    log = managed / "blobsd.log"
    log.write_bytes(b"x" * (blobsd_manager.LOG_MAX_BYTES + 1))

    manager._rotate_log()

    assert not log.exists()
    assert (managed / "blobsd.log.1").exists()


def test_write_log_rotates_on_size_and_keeps_one_generation(tmp_path, monkeypatch):
    manager = make_manager(
        tmp_path, tmp_path / "root", tmp_path / "state" / "blobsd.sock",
        write_fake_binary(tmp_path),
    )
    monkeypatch.setattr(blobsd_manager, "LOG_MAX_BYTES", 2048)
    managed = tmp_path / "state" / "blobsd"
    lines = [f"line {index:03d} ticket={'T' * 40}\n" for index in range(120)]

    for line in lines:
        manager._write_log(manager._redact(line))

    log = managed / "blobsd.log"
    rotated = managed / "blobsd.log.1"
    assert rotated.exists(), "the log must rotate while the sidecar keeps running"
    assert log.stat().st_size <= blobsd_manager.LOG_MAX_BYTES
    assert rotated.stat().st_size <= blobsd_manager.LOG_MAX_BYTES

    # Rotating before the oversized line keeps every line, in order.
    written = (rotated.read_text() + log.read_text()).splitlines()
    assert written == [
        line.replace("T" * 40, "<redacted>").rstrip("\n") for line in lines
    ]
    for path in (rotated, log):
        assert "T" * 40 not in path.read_text()


@pytest.mark.asyncio
async def test_unknown_occupied_socket_is_not_clobbered(tmp_path):
    import socket

    root = tmp_path / "root"
    root.mkdir()
    socket_path = tmp_path / "state" / "blobsd.sock"
    socket_path.parent.mkdir(parents=True, exist_ok=True)
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(str(socket_path))
    server.listen()
    manager = make_manager(tmp_path, root, socket_path, write_fake_binary(tmp_path))
    try:
        await manager.start()
        await wait_for(
            lambda: manager.describe().startswith("unavailable"), timeout=5
        )
        assert "control socket occupied" in manager.describe()
        assert not (tmp_path / "state" / "blobsd" / "blobsd.managed.json").exists()
        await manager.stop()
        assert socket_path.exists()
    finally:
        server.close()
        socket_path.unlink(missing_ok=True)


def test_trust_pin_is_private_and_node_scoped(tmp_path):
    socket_path = tmp_path / "state" / "blobsd.sock"
    manager = make_manager(
        tmp_path, tmp_path / "root", socket_path, write_fake_binary(tmp_path)
    )
    manager._pin_trust(
        {"node_id": "a" * 64, "version": "9.9.9", "alpn": "/iroh-bytes/4"}
    )
    trust = tmp_path / "state" / "blobsd" / "blobsd.trust"
    assert stat.S_IMODE(trust.stat().st_mode) == 0o600
    assert manager.trusts_node("A" * 64) is True
    assert manager.trusts_node("b" * 64) is False


@pytest.mark.asyncio
async def test_managed_lifecycle_restart_and_log_hygiene(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "file.txt").write_text("hi", encoding="utf-8")
    socket_path = tmp_path / "state" / "blobsd.sock"
    binary = write_fake_binary(tmp_path)
    manager = make_manager(tmp_path, root, socket_path, binary)

    await manager.start()
    await wait_for(lambda: manager.is_ready(), timeout=15)

    assert manager.describe().startswith("ready (managed")
    assert manager.trusts_node("a" * 64)
    marker = tmp_path / "state" / "blobsd" / "blobsd.managed.json"
    assert marker.exists()
    first_pid = manager._child.pid

    log = tmp_path / "state" / "blobsd" / "blobsd.log"
    await wait_for(lambda: log.exists() and "fake blobsd" in log.read_text(), timeout=5)
    text = log.read_text()
    assert stat.S_IMODE(log.stat().st_mode) == 0o600
    assert str(root) not in text
    assert str(socket_path) not in text
    assert "<path>" in text
    assert "T" * 40 not in text
    assert "ticket=<redacted>" in text

    manager._child.kill()
    await wait_for(
        lambda: manager.is_ready()
        and manager._child is not None
        and manager._child.pid != first_pid,
        timeout=15,
    )

    await manager.stop()
    assert manager._child is None
    assert not marker.exists()
    assert not socket_path.exists()


@pytest.mark.asyncio
async def test_external_sidecar_is_left_untouched(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "file.txt").write_text("hi", encoding="utf-8")
    socket_path = tmp_path / "external.sock"
    binary = write_fake_binary(tmp_path)
    external_env = dict(os.environ, PATH=os.environ.get("PATH", "/usr/bin:/bin"))
    external = subprocess.Popen(
        [str(binary), "--root", str(root), "--socket", str(socket_path)],
        env=external_env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        await wait_for(
            lambda: _ping_ok(socket_path), timeout=10
        )
        touched = tmp_path / "touched.txt"
        other = write_fake_binary(tmp_path / "other", touched=touched)
        manager = make_manager(tmp_path, root, socket_path, other)
        await manager.start()
        await wait_for(lambda: manager.is_ready(), timeout=10)
        assert manager.describe().startswith("ready (external")
        assert not touched.exists()
        assert external.poll() is None
        await manager.stop()
        assert external.poll() is None
        assert _ping_ok(socket_path)
    finally:
        external.terminate()
        external.wait(timeout=10)


@pytest.mark.asyncio
async def test_adopts_surviving_managed_child(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    socket_path = tmp_path / "state" / "blobsd.sock"
    binary = write_fake_binary(tmp_path)
    first = make_manager(tmp_path, root, socket_path, binary)
    second = make_manager(tmp_path, root, socket_path, binary)

    await first.start()
    await wait_for(lambda: first.is_ready(), timeout=15)
    pid = first._child.pid

    await second.start()
    await wait_for(lambda: second.is_ready(), timeout=10)
    assert second._adopted_pid == pid
    assert second._child is None
    marker = tmp_path / "state" / "blobsd" / "blobsd.managed.json"
    payload = json.loads(marker.read_text(encoding="utf-8"))
    assert payload["scope"] == str(tmp_path.resolve())
    assert payload["socket"] == str(socket_path)

    await second.stop()
    await first.stop()


@pytest.mark.asyncio
async def test_foreign_scope_marker_fails_closed_without_touching_sidecar(
    tmp_path,
):
    root = tmp_path / "root"
    root.mkdir()
    socket_path = tmp_path / "state" / "blobsd.sock"
    binary = write_fake_binary(tmp_path)
    first = make_manager(
        tmp_path, root, socket_path, binary, scope_token="profile-a"
    )
    intruder = make_manager(
        tmp_path, root, socket_path, binary, scope_token="profile-b"
    )
    marker = tmp_path / "state" / "blobsd" / "blobsd.managed.json"
    try:
        await first.start()
        await wait_for(lambda: first.is_ready(), timeout=15)
        original_marker = marker.read_text(encoding="utf-8")
        original_pid = first._child.pid

        await intruder.start()
        await wait_for(
            lambda: "ownership conflict" in intruder.describe(), timeout=5
        )

        assert intruder._child is None
        assert intruder._adopted_pid is None
        assert first.is_ready()
        assert first._child.pid == original_pid
        assert _ping_ok(socket_path)
        assert marker.read_text(encoding="utf-8") == original_marker

        await intruder.stop()
        assert first.is_ready()
        assert first._child.pid == original_pid
        assert _ping_ok(socket_path)
        assert marker.read_text(encoding="utf-8") == original_marker
    finally:
        await intruder.stop()
        await first.stop()


@pytest.mark.asyncio
async def test_cross_profile_sidecars_are_isolated(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    binary = write_fake_binary(tmp_path)
    profile_a = tmp_path / "profiles" / "a"
    profile_b = tmp_path / "profiles" / "b"
    profile_a.mkdir(parents=True)
    profile_b.mkdir(parents=True)
    manager_a = make_manager(
        tmp_path,
        root,
        tmp_path / "state-a" / "blobsd.sock",
        binary,
        state_dir=tmp_path / "state-a",
        plugin_yaml=write_plugin_yaml(profile_a),
    )
    manager_b = make_manager(
        tmp_path,
        root,
        tmp_path / "state-b" / "blobsd.sock",
        binary,
        state_dir=tmp_path / "state-b",
        plugin_yaml=write_plugin_yaml(profile_b),
    )
    try:
        await manager_a.start()
        await manager_b.start()
        await wait_for(
            lambda: manager_a.is_ready() and manager_b.is_ready(), timeout=15
        )
        pid_a = manager_a._child.pid
        pid_b = manager_b._child.pid
        assert pid_a != pid_b
        assert manager_a.scope_token != manager_b.scope_token
        marker_a = tmp_path / "state-a" / "blobsd" / "blobsd.managed.json"
        marker_b = tmp_path / "state-b" / "blobsd" / "blobsd.managed.json"
        assert json.loads(marker_a.read_text())["scope"] == str(profile_a.resolve())
        assert json.loads(marker_b.read_text())["scope"] == str(profile_b.resolve())

        await manager_a.stop()
        assert manager_b.is_ready()
        assert manager_b._child.pid == pid_b
        assert Path(manager_b.config.socket_path).exists()
        assert marker_b.exists()
        assert not marker_a.exists()
    finally:
        await manager_a.stop()
        await manager_b.stop()


@pytest.mark.asyncio
async def test_stale_child_and_socket_are_replaced(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    socket_path = tmp_path / "s.sock"
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(str(socket_path))
    server.listen()
    server.close()
    binary = write_fake_binary(tmp_path)
    manager = make_manager(tmp_path, root, socket_path, binary)
    manager._write_marker(999999, socket_path)
    try:
        await manager.start()
        await wait_for(lambda: manager.is_ready(), timeout=15)
        await wait_for(
            lambda: manager._child is not None
            and manager._child.pid != 999999,
            timeout=15,
        )
        marker = tmp_path / "state" / "blobsd" / "blobsd.managed.json"
        payload = json.loads(marker.read_text(encoding="utf-8"))
        assert payload["pid"] != 999999
        assert payload["scope"] == str(tmp_path.resolve())
        assert _ping_ok(socket_path)
    finally:
        await manager.stop()


def write_fake_binary(directory: Path, *, touched: Path | None = None) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "fake-blobsd"
    path.write_text(FAKE_BLOBSD, encoding="utf-8")
    path.chmod(0o755)
    if touched is not None:
        # Wrap the binary so execution leaves a marker.
        wrapper = directory / "touched-blobsd"
        wrapper.write_text(
            "#!/usr/bin/env bash\n"
            f"printf started > {touched}\n"
            f"exec {path} \"$@\"\n",
            encoding="utf-8",
        )
        wrapper.chmod(0o755)
        return wrapper
    return path


def _ping_ok(socket_path: Path) -> bool:
    try:
        blobsd.ping_sync(socket_path, timeout=0.5)
    except Exception:
        return False
    return True
