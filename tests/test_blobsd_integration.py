"""Integration with the real blobsd binary; skipped when it is absent."""

from __future__ import annotations

import asyncio
import os
import shutil
import time
from pathlib import Path

import pytest

import blobsd
import blobsd_manager

ROOT = Path(__file__).resolve().parent.parent


def _find_binary() -> Path | None:
    override = os.environ.get("HERMES_IROH_BLOBSD_BIN", "").strip()
    candidates = [
        Path(override).expanduser() if override else None,
        ROOT / "blobsd" / "target" / "release" / "blobsd",
        ROOT / "blobsd" / "target" / "debug" / "blobsd",
    ]
    for candidate in candidates:
        if candidate is not None and candidate.is_file() and os.access(candidate, os.X_OK):
            return candidate
    return None


BINARY = _find_binary()

pytestmark = pytest.mark.skipif(
    BINARY is None,
    reason="build blobsd (cargo build --manifest-path blobsd/Cargo.toml) or set HERMES_IROH_BLOBSD_BIN",
)


class Allowlist:
    path = Path("/nonexistent/allowlist.json")

    def check(self, node_id):
        return True


async def _wait(predicate, timeout=25.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.2)
    raise AssertionError("condition not met in time")


async def test_real_blobsd_managed_start_ticket_trust_and_restart(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "file.txt").write_text("hello", encoding="utf-8")
    socket_path = tmp_path / "state" / "blobsd.sock"
    config = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)
    plugin_yaml = tmp_path / "plugin.yaml"
    plugin_yaml.write_text("version: 9.9.9\n", encoding="utf-8")
    manager = blobsd_manager.BlobsdManager(
        config,
        state_dir=tmp_path / "state",
        allowlist=Allowlist(),
        allowlist_path=tmp_path / "allowlist.json",
        plugin_yaml=plugin_yaml,
        env={
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(tmp_path),
            blobsd_manager.BINARY_OVERRIDE_ENV: str(BINARY),
        },
    )

    try:
        await manager.start()
        await _wait(manager.is_ready)

        info = await blobsd.ping(socket_path)
        assert info["alpn"] == blobsd.BLOBS_ALPN_EXPECTED
        assert socket_path.stat().st_mode & 0o777 == 0o600
        assert socket_path.parent.stat().st_mode & 0o777 == 0o700
        assert manager.trusts_node(info["node_id"])
        trust = (tmp_path / "state" / "blobsd" / "blobsd.trust").read_text(
            encoding="utf-8"
        )
        assert info["node_id"] in trust

        response = await blobsd.ticket(socket_path, "file.txt")
        assert response["size"] == 5
        assert response["ticket"]

        first_pid = manager._child.pid
        manager._child.kill()
        await _wait(
            lambda: manager.is_ready()
            and manager._child is not None
            and manager._child.pid != first_pid
        )
    finally:
        await manager.stop()

    assert manager._child is None
    assert not (tmp_path / "state" / "blobsd" / "blobsd.managed.json").exists()
    assert not socket_path.exists()


async def test_real_blobsd_refuses_group_writable_socket_parent(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "file.txt").write_text("hello", encoding="utf-8")
    shared = tmp_path / "shared"
    shared.mkdir()
    os.chmod(shared, 0o775)
    socket_path = shared / "blobsd.sock"
    process = await asyncio.create_subprocess_exec(
        str(BINARY),
        "--root",
        str(root),
        "--key",
        str(tmp_path / "files.key"),
        "--socket",
        str(socket_path),
        "--store",
        str(tmp_path / "store"),
        "--allowlist",
        str(tmp_path / "allowlist.json"),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _, stderr = await asyncio.wait_for(process.communicate(), timeout=20)

    assert process.returncode != 0
    assert b"group" in stderr.lower() or b"private" in stderr.lower()
    assert not socket_path.exists()
    assert shared.stat().st_mode & 0o777 == 0o775
