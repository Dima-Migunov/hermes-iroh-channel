"""blobsd path validation + serve_files against a real fake sidecar socket."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import sys
from pathlib import Path

import pytest
from PIL import Image

from hermes_channel_common import preview as preview_module

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import blobsd

ALPN = blobsd.BLOBS_ALPN_EXPECTED
NODE_ID = "a" * 64


# --- path validation ---------------------------------------------------------

def test_validate_served_path_ok(tmp_path):
    root = tmp_path / "root"
    (root / "sub").mkdir(parents=True)
    f = root / "sub" / "file.txt"
    f.write_text("hi", encoding="utf-8")
    got = blobsd.validate_served_path(root, "sub/file.txt")
    assert got == f.resolve()
    assert got.name == "file.txt"


@pytest.mark.parametrize(
    "rel",
    ["../x", "a/../b", "a/..", "..", "/etc/passwd", "C:\\x", "a\\..\\b", "\\x", "//x", "a/\x00b", "", "sub"],
)
def test_validate_served_path_rejects_traversal_absolute_and_nonregular(tmp_path, rel):
    root = tmp_path / "root"
    (root / "sub").mkdir(parents=True)
    (root / "sub" / "f").write_text("x", encoding="utf-8")
    with pytest.raises(blobsd.BlobsdError):
        blobsd.validate_served_path(root, rel)


def test_validate_served_path_rejects_missing_and_empty(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "empty").write_text("", encoding="utf-8")
    with pytest.raises(blobsd.BlobsdError):
        blobsd.validate_served_path(root, "missing")
    with pytest.raises(blobsd.BlobsdError):
        blobsd.validate_served_path(root, "empty")


@pytest.mark.skipif(not hasattr(os, "symlink"), reason="no symlinks")
def test_validate_served_path_rejects_symlink_escape(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    os.symlink(outside, root / "link.txt")
    with pytest.raises(blobsd.BlobsdError):
        blobsd.validate_served_path(root, "link.txt")


def test_display_basename_and_mime():
    assert blobsd.display_basename("a/b/c.txt") == "c.txt"
    assert blobsd.display_basename("a\\b\\c.txt") == "c.txt"
    assert blobsd.display_basename("..") == "file"
    assert blobsd.guess_mime("x.txt") == "text/plain"
    assert blobsd.guess_mime("x.unknownext") == "application/octet-stream"
    assert blobsd.guess_mime("x.tar") == "application/x-tar"


def test_validate_serve_files_args_caps():
    ok, caption = blobsd.validate_serve_files_args({"paths": ["a"], "caption": "hi"})
    assert ok == ["a"] and caption == "hi"
    with pytest.raises(blobsd.BlobsdError):
        blobsd.validate_serve_files_args({"paths": []})
    with pytest.raises(blobsd.BlobsdError):
        blobsd.validate_serve_files_args({"paths": ["a"] * 11})
    with pytest.raises(blobsd.BlobsdError):
        blobsd.validate_serve_files_args({"paths": ["a"], "caption": "x" * 2001})
    with pytest.raises(blobsd.BlobsdError):
        blobsd.validate_serve_files_args({"paths": [1]})
    assert len(blobsd.validate_serve_files_args({"paths": ["a"] * 10})[0]) == 10


# --- fake sidecar over a real Unix socket ------------------------------------

async def _recv_exactly(reader: asyncio.StreamReader, n: int) -> bytes:
    return await reader.readexactly(n)


def _encode(msg: dict) -> bytes:
    payload = json.dumps(msg).encode()
    return len(payload).to_bytes(4, "big") + payload


class FakeSidecar:
    def __init__(self, socket_path: Path, root: Path):
        self.socket_path = socket_path
        self.root = root
        self.tickets_issued = []
        self.server = None

    async def __aenter__(self):
        async def handle(reader, writer):
            try:
                while True:
                    hdr = await reader.readexactly(4)
                    n = int.from_bytes(hdr, "big")
                    body = await reader.readexactly(n)
                    req = json.loads(body)
                    if req.get("type") == "ping":
                        resp = {"ok": True, "version": "0.1.0", "alpn": ALPN, "node_id": NODE_ID, "root": str(self.root)}
                    elif req.get("type") == "ticket":
                        relpath = req.get("relpath", "")
                        target = (self.root / relpath).resolve()
                        if not str(target).startswith(str(self.root.resolve())):
                            resp = {"ok": False, "error": "outside root"}
                        elif not target.is_file():
                            resp = {"ok": False, "error": "not found"}
                        else:
                            self.tickets_issued.append(relpath)
                            resp = {"ok": True, "relpath": relpath, "path": str(target), "size": target.stat().st_size, "ticket": "SECRET-TICKET-" + relpath}
                    else:
                        resp = {"ok": False, "error": "invalid request"}
                    writer.write(_encode(resp))
                    await writer.drain()
            except (asyncio.IncompleteReadError, ConnectionResetError):
                pass
            finally:
                writer.close()
        self.server = await asyncio.start_unix_server(handle, str(self.socket_path))
        return self

    async def __aexit__(self, *exc):
        self.server.close()
        await self.server.wait_closed()
        return False


class FakeAllowlist:
    def __init__(self, allowed=True):
        self.allowed = allowed

    def check(self, node_id):
        return self.allowed


class FakeSession:
    def __init__(self, negotiated=True):
        self.blobs_out_negotiated = negotiated
        self.emitted = []

    async def emit_file_ref(self, **kwargs):
        self.emitted.append(kwargs)
        return True


class FakeService:
    def __init__(self, session, allowed=True):
        self._session = session
        self.allowlist = FakeAllowlist(allowed)

    def find_ui_session(self, session_id):
        return self._session


@pytest.mark.asyncio
async def test_serve_files_success_emits_file_ref_no_tickets_to_model(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "backup.tar").write_bytes(b"PAYLOAD" * 10)
    socket_path = tmp_path / "blobsd.sock"
    session = FakeSession(negotiated=True)
    service = FakeService(session)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)

    async with FakeSidecar(socket_path, root):
        result_json = await blobsd.serve_files(
            service, {"paths": ["backup.tar"], "caption": "your backup"},
            {"session_id": "s", "tool_call_id": "call-9"}, cfg,
        )

    result = json.loads(result_json)
    assert result["ok"] is True
    assert result["offered"] == 1
    entry = result["files"][0]
    assert entry["name"] == "backup.tar"
    assert entry["mime"] == "application/x-tar"
    assert entry["size"] == 70
    assert entry["offered_for_download"] is True
    assert result["caption"] == "your backup"
    # no ticket, no absolute path in model-visible result
    assert "SECRET-TICKET" not in result_json
    assert "ticket" not in entry
    assert str(root) not in result_json
    assert "backup.tar" in result_json
    # frame emitted with the secret ticket, correlated to the tool call
    assert len(session.emitted) == 1
    em = session.emitted[0]
    assert em["name"] == "backup.tar" and em["size"] == 70
    assert em["ticket"].startswith("SECRET-TICKET")
    assert em["tool_call_id"] == "call-9"
    assert em["frame_id"] and len(em["frame_id"]) <= 64


@pytest.mark.asyncio
async def test_serve_files_offers_image_preview_without_leaking_it_to_model(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    Image.new("RGB", (64, 48), (40, 120, 200)).save(root / "photo.png", format="PNG")
    socket_path = tmp_path / "blobsd.sock"
    session = FakeSession(negotiated=True)
    service = FakeService(session)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)

    async with FakeSidecar(socket_path, root):
        result_json = await blobsd.serve_files(
            service, {"paths": ["photo.png"]}, {"session_id": "s", "tool_call_id": "call-1"}, cfg,
        )

    result = json.loads(result_json)
    assert result["ok"] is True
    entry = result["files"][0]
    assert entry["mime"] == "image/png"
    assert "preview" not in entry
    assert len(session.emitted) == 1
    emission = session.emitted[0]
    preview = emission["preview"]
    assert isinstance(preview, str) and preview
    assert preview not in result_json
    assert base64.b64decode(preview, validate=True).startswith(b"\xff\xd8\xff")
    assert "SECRET-TICKET" not in result_json
    assert "ticket" not in entry
    assert str(root) not in result_json


@pytest.mark.asyncio
async def test_serve_files_non_image_and_out_of_limits_images_have_no_preview(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "notes.txt").write_text("hello", encoding="utf-8")
    with (root / "huge.png").open("wb") as handle:
        handle.truncate(16 * 1024 * 1024 + 1)
    Image.new("1", (8193, 1)).save(root / "wide.png", format="PNG")
    socket_path = tmp_path / "blobsd.sock"
    session = FakeSession(negotiated=True)
    service = FakeService(session)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)

    async with FakeSidecar(socket_path, root):
        out = json.loads(
            await blobsd.serve_files(
                service,
                {"paths": ["notes.txt", "huge.png", "wide.png"]},
                {"session_id": "s"},
                cfg,
            )
        )

    assert out["ok"] is True
    assert out["offered"] == 3
    assert len(session.emitted) == 3
    assert all("preview" not in emission for emission in session.emitted)
    assert "preview" not in json.dumps(out)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["none", "raise"])
async def test_serve_files_preview_failure_still_offers_image(
    tmp_path, monkeypatch, failure
):
    root = tmp_path / "root"
    root.mkdir()
    Image.new("RGB", (32, 32), (200, 60, 40)).save(root / "photo.png", format="PNG")
    socket_path = tmp_path / "blobsd.sock"
    session = FakeSession(negotiated=True)
    service = FakeService(session)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)

    def fake_preview(path, mime):
        if failure == "raise":
            raise RuntimeError("preview exploded")
        return None

    monkeypatch.setattr(preview_module, "image_preview_base64", fake_preview)
    async with FakeSidecar(socket_path, root):
        out = json.loads(
            await blobsd.serve_files(
                service, {"paths": ["photo.png"]}, {"session_id": "s"}, cfg
            )
        )

    assert out["ok"] is True
    assert out["offered"] == 1
    assert len(session.emitted) == 1
    assert session.emitted[0]["ticket"].startswith("SECRET-TICKET")
    assert "preview" not in session.emitted[0]
    assert "preview" not in json.dumps(out)


@pytest.mark.asyncio
async def test_serve_files_no_frame_and_error_when_not_negotiated(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "f").write_text("x", encoding="utf-8")
    socket_path = tmp_path / "s.sock"
    session = FakeSession(negotiated=False)
    service = FakeService(session)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)
    async with FakeSidecar(socket_path, root):
        out = await blobsd.serve_files(service, {"paths": ["f"]}, {"session_id": "s"}, cfg)
    assert json.loads(out)["ok"] is False
    assert session.emitted == []


@pytest.mark.asyncio
async def test_serve_files_no_frame_on_traversal_or_missing_and_basename_only(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "f").write_text("x", encoding="utf-8")
    socket_path = tmp_path / "s.sock"
    session = FakeSession(negotiated=True)
    service = FakeService(session)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)
    async with FakeSidecar(socket_path, root) as sidecar:
        cases = {
            "../etc/passwd": "passwd",   # `..` traversal
            "missing": "missing",        # missing file
            "sub/../../x": "x",          # traversal
            "/etc/passwd": "passwd",     # absolute
        }
        for bad_path, expected_name in cases.items():
            out = json.loads(await blobsd.serve_files(service, {"paths": [bad_path]}, {"session_id": "s"}, cfg))
            assert out["ok"] is False
            assert str(root) not in json.dumps(out)
            assert out.get("name") == expected_name, out
        assert session.emitted == []
        assert sidecar.tickets_issued == []  # no ticket requested on invalid paths


class _FailingSecondEmissionSession(FakeSession):
    def __init__(self):
        super().__init__(negotiated=True)
        self.calls = 0

    async def emit_file_ref(self, **kwargs):
        self.calls += 1
        if self.calls == 2:
            return False
        self.emitted.append(kwargs)
        return True


@pytest.mark.asyncio
async def test_serve_files_reports_partial_offer_when_emission_fails(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "a.txt").write_text("a", encoding="utf-8")
    (root / "b.txt").write_text("b", encoding="utf-8")
    socket_path = tmp_path / "s.sock"
    session = _FailingSecondEmissionSession()
    service = FakeService(session)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)
    async with FakeSidecar(socket_path, root):
        out = json.loads(
            await blobsd.serve_files(
                service, {"paths": ["a.txt", "b.txt"]}, {"session_id": "s"}, cfg
            )
        )

    assert out["ok"] is False
    assert out["name"] == "b.txt"
    assert out["offered"] == 1
    assert [entry["name"] for entry in out["files"]] == ["a.txt"]
    assert len(session.emitted) == 1
    assert "SECRET-TICKET" not in json.dumps(out)


@pytest.mark.asyncio
async def test_serve_files_rejects_plugin_state_paths(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    key = root / "node.key"
    key.write_text("key", encoding="utf-8")
    allowlist = root / "allowlist.json"
    allowlist.write_text("{}", encoding="utf-8")
    managed = root / "managed"
    managed.mkdir()
    (managed / "files.key").write_text("sidecar-key", encoding="utf-8")
    (root / "public.txt").write_text("ok", encoding="utf-8")
    os.link(key, root / "hardlink.bin")
    configured_socket = root / "configured.sock"
    configured_socket.write_text("not a socket", encoding="utf-8")
    socket_path = tmp_path / "s.sock"
    session = FakeSession(negotiated=True)
    service = FakeService(session)
    service.key_store = type("KeyStore", (), {"path": key})()
    service.allowlist.path = allowlist
    service.blobsd_manager = type(
        "Manager",
        (),
        {
            "managed_dir": managed,
            "is_ready": lambda self: True,
            "trusts_node": lambda self, node_id: True,
        },
    )()
    service.blobsd_config = type(
        "Config", (), {"socket_path": configured_socket}
    )()
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)
    async with FakeSidecar(socket_path, root) as sidecar:
        for relpath in (
            "node.key",
            "allowlist.json",
            "managed/files.key",
            "hardlink.bin",
            "configured.sock",
        ):
            out = json.loads(
                await blobsd.serve_files(
                    service, {"paths": [relpath]}, {"session_id": "s"}, cfg
                )
            )
            assert out["ok"] is False
            assert out["name"] == relpath.rsplit("/", 1)[-1]
            assert str(root) not in json.dumps(out)
        assert session.emitted == []
        assert sidecar.tickets_issued == []


@pytest.mark.asyncio
async def test_serve_files_fails_closed_when_protected_path_unresolvable(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "f.txt").write_text("ok", encoding="utf-8")
    loop = root / "loop"
    os.symlink("loop", loop)
    socket_path = tmp_path / "s.sock"
    session = FakeSession(negotiated=True)
    service = FakeService(session)
    service.key_store = type("KeyStore", (), {"path": loop})()
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)
    async with FakeSidecar(socket_path, root) as sidecar:
        out = json.loads(
            await blobsd.serve_files(
                service, {"paths": ["f.txt"]}, {"session_id": "s"}, cfg
            )
        )

    assert out["ok"] is False
    assert session.emitted == []
    assert sidecar.tickets_issued == []


@pytest.mark.asyncio
async def test_serve_files_sidecar_failure_generic_error(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "f").write_text("x", encoding="utf-8")
    session = FakeSession(negotiated=True)
    service = FakeService(session)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=tmp_path / "nonexistent.sock")
    out = json.loads(await blobsd.serve_files(service, {"paths": ["f"]}, {"session_id": "s"}, cfg))
    assert out["ok"] is False
    assert session.emitted == []
    assert str(root) not in json.dumps(out)


@pytest.mark.asyncio
async def test_serve_files_non_allowlisted_sidecar_refused(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "f").write_text("x", encoding="utf-8")
    socket_path = tmp_path / "s.sock"
    session = FakeSession(negotiated=True)
    service = FakeService(session, allowed=False)  # sidecar node id not allowlisted
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)
    async with FakeSidecar(socket_path, root) as sidecar:
        out = json.loads(await blobsd.serve_files(service, {"paths": ["f"]}, {"session_id": "s"}, cfg))
    assert out["ok"] is False
    assert session.emitted == []
    assert sidecar.tickets_issued == []


@pytest.mark.asyncio
async def test_serve_files_retryable_while_sidecar_starting(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "f").write_text("x", encoding="utf-8")
    session = FakeSession(negotiated=True)
    service = FakeService(session)
    service.blobsd_manager = FakeManager(ready=False)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=tmp_path / "missing.sock")

    out = json.loads(
        await blobsd.serve_files(service, {"paths": ["f"]}, {"session_id": "s"}, cfg)
    )

    assert out["ok"] is False
    assert "starting" in out["error"]
    assert session.emitted == []


@pytest.mark.asyncio
async def test_serve_files_uses_managed_trust_not_channel_allowlist(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "f").write_text("x", encoding="utf-8")
    socket_path = tmp_path / "s.sock"
    session = FakeSession(negotiated=True)
    service = FakeService(session, allowed=False)
    service.blobsd_manager = FakeManager(ready=True, trusted=True)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)

    async with FakeSidecar(socket_path, root):
        out = json.loads(
            await blobsd.serve_files(service, {"paths": ["f"]}, {"session_id": "s"}, cfg)
        )

    assert out["ok"] is True
    assert len(session.emitted) == 1


@pytest.mark.asyncio
async def test_serve_files_rejects_untrusted_managed_sidecar(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "f").write_text("x", encoding="utf-8")
    socket_path = tmp_path / "s.sock"
    session = FakeSession(negotiated=True)
    service = FakeService(session, allowed=True)
    service.blobsd_manager = FakeManager(ready=True, trusted=False)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)

    async with FakeSidecar(socket_path, root) as sidecar:
        out = json.loads(
            await blobsd.serve_files(service, {"paths": ["f"]}, {"session_id": "s"}, cfg)
        )

    assert out["ok"] is False
    assert session.emitted == []
    assert sidecar.tickets_issued == []


class FakeManager:
    def __init__(self, ready=True, trusted=True):
        self.ready = ready
        self.trusted = trusted

    def is_ready(self):
        return self.ready

    def trusts_node(self, node_id):
        return self.trusted


@pytest.mark.asyncio
async def test_control_length_prefixed_protocol(tmp_path):
    socket_path = tmp_path / "s.sock"
    root = tmp_path
    async with FakeSidecar(socket_path, root):
        ping = await blobsd.ping(socket_path)
        assert ping["alpn"] == ALPN and ping["node_id"] == NODE_ID
        # sync ping works too (registration-time check)
        sync_ping = await asyncio.to_thread(blobsd.ping_sync, socket_path)
        assert sync_ping["node_id"] == NODE_ID


class FakeCtx:
    def __init__(self):
        self.registrations = []

    def register_tool(self, **kwargs):
        self.registrations.append(kwargs)
        return kwargs


def test_register_serve_files_fail_closed(tmp_path):
    import tools
    ctx = FakeCtx()
    service = FakeService(FakeSession())
    # no config → not registered
    assert tools.register_serve_files(ctx, service, None) is False
    # missing root → not registered
    cfg = blobsd.BlobsdConfig(files_dir=tmp_path / "nope", socket_path=tmp_path / "s.sock")
    assert tools.register_serve_files(ctx, service, cfg) is False
    assert ctx.registrations == []


def test_register_serve_files_when_root_readable_while_sidecar_starts(tmp_path):
    import tools
    root = tmp_path / "root"; root.mkdir()
    ctx = FakeCtx()
    service = FakeService(FakeSession())
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=tmp_path / "missing.sock")
    assert tools.register_serve_files(ctx, service, cfg) is True
    assert len(ctx.registrations) == 1
    assert ctx.registrations[0]["name"] == "iroh_serve_files"


def test_register_serve_files_refused_on_unreadable_root(tmp_path):
    import tools
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        pytest.skip("root can read mode-000 directories")
    root = tmp_path / "root"; root.mkdir()
    root.chmod(0o000)
    ctx = FakeCtx()
    service = FakeService(FakeSession())
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=tmp_path / "s.sock")
    try:
        assert tools.register_serve_files(ctx, service, cfg) is False
    finally:
        root.chmod(0o700)
    assert ctx.registrations == []


def test_register_serve_files_refused_on_unsupported_platform(tmp_path, monkeypatch):
    import tools
    import blobsd_manager
    root = tmp_path / "root"; root.mkdir()
    ctx = FakeCtx()
    service = FakeService(FakeSession())
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=tmp_path / "s.sock")
    monkeypatch.setattr(blobsd_manager, "platform_supported", lambda: False)
    assert tools.register_serve_files(ctx, service, cfg) is False
    assert ctx.registrations == []


@pytest.mark.asyncio
async def test_register_serve_files_when_sidecar_healthy_and_allowlisted(tmp_path):
    import tools
    root = tmp_path / "root"; root.mkdir()
    socket_path = tmp_path / "s.sock"
    ctx = FakeCtx()
    service = FakeService(FakeSession(), allowed=True)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)
    async with FakeSidecar(socket_path, root):
        ok = await asyncio.to_thread(tools.register_serve_files, ctx, service, cfg)
    assert ok is True
    assert len(ctx.registrations) == 1
    reg = ctx.registrations[0]
    assert reg["name"] == "iroh_serve_files"
    assert reg["schema"]["name"] == "iroh_serve_files"
    assert reg["default_platforms"] == ("iroh",)
    params = reg["schema"]["parameters"]
    assert params["properties"]["paths"]["maxItems"] == 10
    assert params["properties"]["paths"]["minItems"] == 1
    assert params["properties"]["caption"]["maxLength"] == 2000
    assert params["required"] == ["paths"]
    assert callable(reg["handler"])


@pytest.mark.asyncio
async def test_register_serve_files_sidecar_node_not_allowlisted(tmp_path):
    import tools
    root = tmp_path / "root"; root.mkdir()
    socket_path = tmp_path / "s.sock"
    ctx = FakeCtx()
    service = FakeService(FakeSession(), allowed=False)
    cfg = blobsd.BlobsdConfig(files_dir=root, socket_path=socket_path)
    async with FakeSidecar(socket_path, root):
        ok = await asyncio.to_thread(tools.register_serve_files, ctx, service, cfg)
    assert ok is True
    assert len(ctx.registrations) == 1


def test_platform_hint_both_ways():
    import gateway_adapter
    off = gateway_adapter._platform_hint(False, False)
    assert "not supported" in off.lower() and "serve_files" not in off
    on = gateway_adapter._platform_hint(False, True)
    assert "serve_files" in on
    assert "not supported" not in on.lower() or "is supported" in on.lower()
    assert "10" in on  # per-call cap
    assert "256" in on  # size cap
    assert "directory listing" in on.lower() or "directory listings" in on.lower()
    assert "explicitly asks" in on.lower()
    assert "not a request to send" in on.lower()
    assert "plugin state paths are rejected" in on.lower()
    # legacy clause removed only when registered
    assert "Assistant-to-user file delivery is not supported" not in on


def test_platform_hint_names_the_served_root():
    import gateway_adapter

    hint = gateway_adapter._platform_hint(False, True, "/mnt")
    assert "`/mnt`" in hint
    assert "relative to it" in hint
    assert "`/mnt`" not in gateway_adapter._platform_hint(False, True)


def test_serve_files_schema_requires_explicit_request():
    import tools

    description = tools._SERVE_FILES_SCHEMA["description"].lower()
    assert "explicitly asks" in description
    assert "not a request to send" in description
    assert "plugin state paths are rejected" in description
