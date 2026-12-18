"""transport: `blobs-out` hello feature + bounded `file_ref` frames."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import transport
import blobsd


# --- hello `blobs-out` -------------------------------------------------------

def test_hello_advertises_blobs_out_only_when_sidecar_healthy():
    raw = b'{"type":"hello","protocol":4}\n'
    assert "blobs-out" not in transport.parse_hello(raw)["features"]
    feats = transport.parse_hello(raw, blobs_out=True)["features"]
    assert "blobs-out" in feats
    assert transport.BLOBS_OUT_FEATURE == "blobs-out"
    # base features unchanged
    assert feats[:3] == ["attachments", "generative-ui", "ui-control"]


def test_hello_without_sidecar_does_not_advertise_blobs_out():
    raw = b'{"type":"hello","protocol":4}\n'
    assert transport.parse_hello(raw, blobs_out=False)["features"] == list(transport.HELLO_FEATURES)


def test_hello_client_features_parsed_unknown_tolerated():
    raw = json.dumps(
        {"type": "hello", "protocol": 4, "features": ["blobs-out", "future-x", 5, None, ""]}
    ).encode() + b"\n"
    assert transport.parse_hello_client_features(raw) == ("blobs-out", "future-x")
    # malformed / non-list → empty, no raise
    assert transport.parse_hello_client_features(b"not json") == ()
    assert transport.parse_hello_client_features(b'{"type":"hello","protocol":4,"features":"x"}') == ()
    assert transport.parse_hello_client_features(b'{"type":"hello","protocol":4}') == ()


# --- file_ref frame ----------------------------------------------------------

def _ref(**over):
    base = {
        "type": "file_ref",
        "id": "f1",
        "tool_call_id": "call-1",
        "name": "backup.tar",
        "mime": "application/x-tar",
        "size": 3,
        "ticket": "OPAQUE-TICKET",
    }
    base.update(over)
    return base


def test_file_ref_frame_valid_roundtrip():
    frame = transport.file_ref_frame(
        frame_id="f1", tool_call_id="call-1", name="backup.tar",
        mime="application/x-tar", size=3, ticket="OPAQUE-TICKET",
    )
    assert frame == _ref()
    encoded = transport.encode_frame(frame)
    assert len(encoded) <= transport.MAX_FILE_REF_BYTES
    assert transport.parse_file_ref(encoded) == _ref()
    # ticket appears only inside the frame payload
    assert b"OPAQUE-TICKET" in encoded


def test_file_ref_field_validation_table():
    ok = _ref()
    assert transport.validate_file_ref(ok)
    bad = [
        {**ok, "type": "x"},
        {**ok, "id": ""},
        {**ok, "id": "a" * 65},
        {**ok, "id": "bad id!"},
        {**ok, "id": "a/b"},
        {**ok, "tool_call_id": ""},
        {**ok, "tool_call_id": 5},
        {**ok, "name": ""},
        {**ok, "name": "a" * 256},
        {**ok, "name": "."},
        {**ok, "name": ".."},
        {**ok, "name": "a/b"},
        {**ok, "name": "a\\b"},
        {**ok, "name": "a\nb"},
        {**ok, "name": "/etc/passwd"},
        {**ok, "mime": ""},
        {**ok, "mime": "a" * 256},
        {**ok, "mime": "text/plain\n"},
        {**ok, "size": 0},
        {**ok, "size": -1},
        {**ok, "size": 1.5},
        {**ok, "size": True},
        {**ok, "size": "3"},
        {**ok, "ticket": ""},
        {**ok, "ticket": None},
        "not a dict",
    ]
    for frame in bad:
        assert not transport.validate_file_ref(frame), frame


def test_parse_file_ref_malformed_oversized_fallback():
    assert transport.parse_file_ref(b"not json\n") is None
    assert transport.parse_file_ref(json.dumps(_ref(size=0)).encode() + b"\n") is None
    assert transport.parse_file_ref(json.dumps(_ref(name="..")).encode() + b"\n") is None
    huge = json.dumps(_ref(ticket="x" * transport.MAX_FILE_REF_BYTES)).encode()
    assert transport.parse_file_ref(huge) is None
    assert transport.parse_file_ref(b"\xff\xfe") is None


def test_file_ref_line_within_64kib():
    # a maximal ticket still must fit; oversized line is dropped
    frame = transport.file_ref_frame(
        frame_id="f1", tool_call_id="c", name="n", mime="m", size=1, ticket="t" * (transport.MAX_FILE_REF_BYTES + 1)
    )
    assert frame is None


def _preview_b64(size_bytes: int = 64) -> str:
    return base64.b64encode(b"\xff\xd8\xff" + b"x" * (size_bytes - 3)).decode("ascii")


def test_file_ref_preview_roundtrip_and_validation():
    preview = _preview_b64(128)
    frame = transport.file_ref_frame(
        frame_id="f1", tool_call_id="call-1", name="photo.png",
        mime="image/png", size=3, ticket="OPAQUE-TICKET", preview=preview,
    )
    assert frame is not None
    assert frame["preview"] == preview
    assert transport.validate_file_ref(frame)
    assert transport.parse_file_ref(transport.encode_frame(frame)) == frame

    max_preview = base64.b64encode(b"\xff\xd8\xff" + b"x" * (24576 - 3)).decode("ascii")
    assert len(max_preview) == transport.FILE_REF_PREVIEW_MAX_CHARS
    max_frame = transport.file_ref_frame(
        frame_id="f1", tool_call_id="call-1", name="photo.png",
        mime="image/png", size=3, ticket="OPAQUE-TICKET", preview=max_preview,
    )
    assert max_frame is not None
    assert len(transport.encode_frame(max_frame)) <= transport.MAX_FILE_REF_BYTES

    bad_previews = [
        "",
        None,
        5,
        "not base64!",
        " " + _preview_b64(32),
        _preview_b64(32) + "\n",
        _preview_b64(32)[:-1],
        base64.b64encode(b"x" * 24577).decode("ascii"),
    ]
    for bad in bad_previews:
        assert not transport.validate_file_ref(_ref(preview=bad)), bad
        if bad is not None:
            assert transport.file_ref_frame(
                frame_id="f1", tool_call_id="call-1", name="photo.png",
                mime="image/png", size=3, ticket="OPAQUE-TICKET", preview=bad,
            ) is None
    assert transport.file_ref_frame(
        frame_id="f1", tool_call_id="call-1", name="photo.png",
        mime="image/png", size=3, ticket="OPAQUE-TICKET", preview=None,
    ) == transport.file_ref_frame(
        frame_id="f1", tool_call_id="call-1", name="photo.png",
        mime="image/png", size=3, ticket="OPAQUE-TICKET",
    )


def test_parse_file_ref_drops_only_invalid_preview():
    raw = (json.dumps(_ref(preview="not-base64!")) + "\n").encode()
    assert transport.parse_file_ref(raw) == _ref()
    raw_oversized_preview = (
        json.dumps(_ref(preview="A" * (transport.FILE_REF_PREVIEW_MAX_CHARS + 4)))
        + "\n"
    ).encode()
    assert transport.parse_file_ref(raw_oversized_preview) == _ref()
    raw_over_frame_cap = (
        json.dumps(_ref(preview="A" * transport.MAX_FILE_REF_BYTES)) + "\n"
    ).encode()
    assert transport.parse_file_ref(raw_over_frame_cap) is None


# --- StreamSession.emit_file_ref --------------------------------------------

class _Send:
    def __init__(self):
        self.lines = []
        self.loops = []

    async def write_all(self, data: bytes):
        self.loops.append(asyncio.get_running_loop())
        self.lines.append(data)

    async def finish(self):
        pass


class _CancelDuringWrite(_Send):
    """Simulates the session ending immediately after the frame is written."""

    def __init__(self):
        super().__init__()
        self.session = None
        self.armed = False

    async def write_all(self, data: bytes):
        await super().write_all(data)
        if self.armed and self.session is not None:
            self.session.cancel()


@pytest.mark.asyncio
async def test_emit_file_ref_succeeds_once_the_frame_is_written():
    send = _CancelDuringWrite()
    sess = transport.StreamSession(
        send,
        node_id="n",
        session_id="s",
        chat_id="c",
        negotiated_features=frozenset({"generative-ui"}),
    )
    send.session = sess
    sess.blobs_out_negotiated = True
    await sess.start()
    await sess.emit_tool("t", "serve_files", {})

    send.armed = True
    assert await sess.emit_file_ref(frame_id="a", tool_call_id="t", name="n", mime="m", size=1, ticket="x") is True

    # The frame landed before the cancel; the client can still download it.
    assert [json.loads(line)["type"] for line in send.lines][-1] == "file_ref"
    assert sess.cancelled is True
    # A later emission has no live stream.
    assert await sess.emit_file_ref(frame_id="b", tool_call_id="t", name="n", mime="m", size=1, ticket="x") is False


def test_emit_file_ref_from_a_worker_loop_runs_on_the_session_loop():
    async def scenario():
        send = _Send()
        sess = transport.StreamSession(send, node_id="n", session_id="s", chat_id="c")
        sess.blobs_out_negotiated = True
        await sess.start()
        session_loop = asyncio.get_running_loop()
        result = {}

        def worker():
            result["ok"] = asyncio.run(
                sess.emit_file_ref(
                    frame_id="a", tool_call_id="t", name="n", mime="m", size=1, ticket="x"
                )
            )

        thread = threading.Thread(target=worker)
        thread.start()
        while thread.is_alive():
            await asyncio.sleep(0.01)
        thread.join()
        return send, session_loop, result

    send, session_loop, result = asyncio.run(scenario())

    assert result["ok"] is True
    assert send.loops and all(loop is session_loop for loop in send.loops)


@pytest.mark.asyncio
async def test_emit_file_ref_includes_valid_preview():
    send = _Send()
    sess = transport.StreamSession(send, node_id="n", session_id="s", chat_id="c")
    sess.blobs_out_negotiated = True
    await sess.start()
    await sess.emit_tool("t", "serve_files", {})
    preview = _preview_b64(64)

    assert await sess.emit_file_ref(
        frame_id="a", tool_call_id="t", name="photo.png", mime="image/png",
        size=1, ticket="SECRET-TICKET", preview=preview,
    ) is True

    frame = json.loads(send.lines[-1])
    assert frame["type"] == "file_ref"
    assert frame["preview"] == preview
    assert frame["ticket"] == "SECRET-TICKET"


@pytest.mark.asyncio
async def test_emit_file_ref_retries_without_preview_on_invalid_or_overflow():
    max_preview = base64.b64encode(
        b"\xff\xd8\xff" + b"x" * (24576 - 3)
    ).decode("ascii")
    cases = [
        ("a", "not-base64!", "SECRET-TICKET"),
        ("b", max_preview, "T" * 40000),
    ]
    for frame_id, preview, ticket in cases:
        send = _Send()
        sess = transport.StreamSession(
            send, node_id="n", session_id="s", chat_id="c"
        )
        sess.blobs_out_negotiated = True
        await sess.start()
        await sess.emit_tool("t", "serve_files", {})

        assert await sess.emit_file_ref(
            frame_id=frame_id, tool_call_id="t", name="photo.png",
            mime="image/png", size=1, ticket=ticket, preview=preview,
        ) is True
        await sess.finish()

        ref_line = [line for line in send.lines if b'"file_ref"' in line][-1]
        ref = json.loads(ref_line)
        assert ref["type"] == "file_ref"
        assert ref["ticket"] == ticket
        assert "preview" not in ref
        assert len(ref_line) <= transport.MAX_FILE_REF_BYTES


def test_legacy_file_ref_without_preview_and_unknown_field_tolerance():
    legacy = _ref()
    assert transport.validate_file_ref(legacy)
    encoded = transport.encode_frame(legacy)
    assert transport.parse_file_ref(encoded) == legacy

    preview = _preview_b64(32)
    with_preview = transport.parse_file_ref(
        transport.encode_frame(_ref(preview=preview))
    )
    assert with_preview["preview"] == preview
    legacy_view = {key: with_preview[key] for key in legacy}
    assert legacy_view == legacy
    assert transport.validate_file_ref(legacy_view)


@pytest.mark.asyncio
async def test_emit_file_ref_ordering_gating_uniqueness():
    send = _Send()
    sess = transport.StreamSession(
        send,
        node_id="n",
        session_id="s",
        chat_id="c",
        negotiated_features=frozenset({"generative-ui"}),
    )

    # not negotiated → refused
    assert await sess.emit_file_ref(frame_id="a", tool_call_id="t", name="n", mime="m", size=1, ticket="x") is False

    sess.blobs_out_negotiated = True
    await sess.start()
    await sess.emit_tool("t", "serve_files", {})
    assert await sess.emit_file_ref(frame_id="a", tool_call_id="t", name="n", mime="m", size=1, ticket="x") is True
    # duplicate id rejected
    assert await sess.emit_file_ref(frame_id="a", tool_call_id="t", name="n", mime="m", size=1, ticket="x") is False
    await sess.finish()

    types = [json.loads(line)["type"] for line in send.lines]
    assert types == ["start", "tool", "file_ref", "done"]
    assert types[-1] == "done"  # terminal last
    # ticket appears only inside file_ref, not in start/tool/done
    for line in send.lines:
        if json.loads(line)["type"] != "file_ref":
            assert b'"x"' not in line and b"ticket" not in line


# --- hello `blobs-in` --------------------------------------------------------

def test_hello_advertises_blobs_in_and_node_id_only_when_ready():
    raw = b'{"type":"hello","protocol":4}\n'
    plain = transport.parse_hello(raw)
    assert "blobs-in" not in plain["features"]
    assert "blobs_node_id" not in plain
    node_id = "A" * 64
    featured = transport.parse_hello(raw, blobs_in_node_id=node_id)
    assert "blobs-in" in featured["features"]
    assert featured["blobs_node_id"] == node_id.lower()
    for bad in ("", "x" * 64, "a" * 63, 5, None):
        response = transport.parse_hello(raw, blobs_in_node_id=bad)
        assert "blobs-in" not in response["features"]
        assert "blobs_node_id" not in response


def test_hello_client_features_accepts_blobs_in_opt_in():
    raw = json.dumps(
        {"type": "hello", "protocol": 4, "features": ["blobs-in", "blobs-out"]}
    ).encode() + b"\n"
    assert transport.parse_hello_client_features(raw) == ("blobs-in", "blobs-out")


# --- blobsd.receive client ---------------------------------------------------

NODE_ID = "a" * 64


def _receive_response(msg: dict) -> bytes:
    payload = json.dumps(msg).encode("utf-8")
    return len(payload).to_bytes(4, "big") + payload


class FakeReceiveSidecar:
    def __init__(self, socket_path: Path, handler):
        self.socket_path = socket_path
        self.handler = handler
        self.requests: list[dict] = []
        self.server = None

    async def __aenter__(self):
        async def handle(reader, writer):
            try:
                header = await reader.readexactly(4)
                length = int.from_bytes(header, "big")
                body = await reader.readexactly(length)
                request = json.loads(body)
                self.requests.append(request)
                await self.handler(request, reader, writer)
            except (asyncio.IncompleteReadError, ConnectionResetError, asyncio.CancelledError):
                pass
            finally:
                try:
                    writer.close()
                    await writer.wait_closed()
                except Exception:
                    pass

        self.server = await asyncio.start_unix_server(handle, str(self.socket_path))
        return self

    async def __aexit__(self, *exc):
        self.server.close()
        await self.server.wait_closed()
        return False


async def test_blobsd_receive_reads_validates_and_deletes_scratch(tmp_path):
    inbox = tmp_path / "inbox"
    inbox.mkdir(mode=0o700)
    scratch = inbox / ".inbound-1"
    scratch.write_bytes(b"abc")
    scratch.chmod(0o600)
    socket_path = tmp_path / "blobsd.sock"
    seen = []

    async def handler(request, reader, writer):
        seen.append(request)
        if request.get("type") == "receive":
            writer.write(
                _receive_response(
                    {"ok": True, "path": str(scratch), "size": 3}
                )
            )
            await writer.drain()

    async with FakeReceiveSidecar(socket_path, handler):
        data = await blobsd.receive(
            socket_path,
            "TICKET-SECRET-123",
            NODE_ID,
            3,
            3,
            inbox,
            timeout=1.0,
        )

    assert data == b"abc"
    assert not scratch.exists()
    request = seen[0]
    assert request["type"] == "receive"
    assert request["expected_node_id"] == NODE_ID
    assert request["expected_size"] == 3
    assert request["max_bytes"] == 3
    assert request["timeout_ms"] > 0
    assert "TICKET-SECRET-123" not in repr(request.get("error"))


async def test_blobsd_receive_rejects_path_escape_without_touching_outside(
    tmp_path,
):
    inbox = tmp_path / "inbox"
    inbox.mkdir(mode=0o700)
    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"abc")
    outside.chmod(0o600)
    socket_path = tmp_path / "blobsd.sock"
    ticket = "TICKET-SECRET-ESCAPE"

    async def handler(request, reader, writer):
        writer.write(
            _receive_response({"ok": True, "path": str(outside), "size": 3})
        )
        await writer.drain()

    async with FakeReceiveSidecar(socket_path, handler):
        with pytest.raises(blobsd.BlobsdReceiveError) as excinfo:
            await blobsd.receive(
                socket_path, ticket, NODE_ID, 3, 3, inbox, timeout=1.0
            )

    assert excinfo.value.code == "invalid_response"
    assert outside.read_bytes() == b"abc"
    assert ticket not in str(excinfo.value)


@pytest.mark.skipif(not hasattr(os, "symlink"), reason="no symlinks")
async def test_blobsd_receive_rejects_symlink_scratch(tmp_path):
    inbox = tmp_path / "inbox"
    inbox.mkdir(mode=0o700)
    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"abc")
    outside.chmod(0o600)
    link = inbox / "link"
    os.symlink(outside, link)
    socket_path = tmp_path / "blobsd.sock"

    async def handler(request, reader, writer):
        writer.write(
            _receive_response({"ok": True, "path": str(link), "size": 3})
        )
        await writer.drain()

    async with FakeReceiveSidecar(socket_path, handler):
        with pytest.raises(blobsd.BlobsdReceiveError) as excinfo:
            await blobsd.receive(
                socket_path, "T", NODE_ID, 3, 3, inbox, timeout=1.0
            )
    assert excinfo.value.code == "invalid_response"
    assert outside.read_bytes() == b"abc"


async def test_blobsd_receive_rejects_size_and_owner_permission_mismatch(
    tmp_path,
):
    inbox = tmp_path / "inbox"
    inbox.mkdir(mode=0o700)
    scratch = inbox / ".inbound-size"
    scratch.write_bytes(b"abcd")
    scratch.chmod(0o600)
    socket_path = tmp_path / "blobsd.sock"

    async def wrong_size(request, reader, writer):
        writer.write(
            _receive_response({"ok": True, "path": str(scratch), "size": 4})
        )
        await writer.drain()

    async with FakeReceiveSidecar(socket_path, wrong_size):
        with pytest.raises(blobsd.BlobsdReceiveError) as excinfo:
            await blobsd.receive(
                socket_path, "T", NODE_ID, 3, 3, inbox, timeout=1.0
            )
    assert excinfo.value.code == "size_mismatch"
    assert not scratch.exists()

    scratch.write_bytes(b"abc")
    scratch.chmod(0o644)
    async def too_permissive(request, reader, writer):
        writer.write(
            _receive_response({"ok": True, "path": str(scratch), "size": 3})
        )
        await writer.drain()

    socket_path2 = tmp_path / "blobsd2.sock"
    async with FakeReceiveSidecar(socket_path2, too_permissive):
        with pytest.raises(blobsd.BlobsdReceiveError) as excinfo:
            await blobsd.receive(
                socket_path2, "T", NODE_ID, 3, 3, inbox, timeout=1.0
            )
    assert excinfo.value.code == "invalid_response"
    assert not scratch.exists()  # unsafe scratch inside the inbox is removed


@pytest.mark.parametrize(
    ("server_error", "expected"),
    [
        ("node_mismatch", "node_mismatch"),
        ("hash_mismatch", "hash_mismatch"),
        ("size_mismatch", "size_mismatch"),
        ("too_large", "too_large"),
        ("timeout", "timeout"),
        ("busy", "busy"),
        ("fetch_failed", "fetch_failed"),
        ("unexpected internal detail TICKET-X", "fetch_failed"),
    ],
)
async def test_blobsd_receive_maps_sidecar_errors_without_tickets(
    tmp_path, server_error, expected
):
    inbox = tmp_path / "inbox"
    inbox.mkdir(mode=0o700)
    socket_path = tmp_path / "blobsd.sock"

    async def handler(request, reader, writer):
        writer.write(_receive_response({"ok": False, "error": server_error}))
        await writer.drain()

    async with FakeReceiveSidecar(socket_path, handler):
        with pytest.raises(blobsd.BlobsdReceiveError) as excinfo:
            await blobsd.receive(
                socket_path,
                "TICKET-X",
                NODE_ID,
                3,
                3,
                inbox,
                timeout=1.0,
            )
    assert excinfo.value.code == expected
    assert "TICKET-X" not in str(excinfo.value)


async def test_blobsd_receive_unreachable_sidecar_is_fetch_failed(tmp_path):
    inbox = tmp_path / "inbox"
    inbox.mkdir(mode=0o700)
    with pytest.raises(blobsd.BlobsdReceiveError) as excinfo:
        await blobsd.receive(
            tmp_path / "missing.sock",
            "TICKET-X",
            NODE_ID,
            3,
            3,
            inbox,
            timeout=0.1,
        )
    assert excinfo.value.code == "fetch_failed"


async def test_blobsd_receive_deadline_expiry_times_out(tmp_path):
    inbox = tmp_path / "inbox"
    inbox.mkdir(mode=0o700)
    socket_path = tmp_path / "blobsd.sock"

    async def handler(request, reader, writer):
        await asyncio.sleep(1)

    async with FakeReceiveSidecar(socket_path, handler):
        with pytest.raises(blobsd.BlobsdReceiveError) as excinfo:
            await blobsd.receive(
                socket_path,
                "TICKET-X",
                NODE_ID,
                3,
                3,
                inbox,
                timeout=0.05,
            )
    assert excinfo.value.code == "timeout"


async def test_blobsd_receive_cancellation_closes_request_and_cleans(tmp_path):
    inbox = tmp_path / "inbox"
    inbox.mkdir(mode=0o700)
    scratch = inbox / ".inbound-cancel"
    socket_path = tmp_path / "blobsd.sock"
    created = asyncio.Event()
    cleaned = asyncio.Event()

    async def handler(request, reader, writer):
        scratch.write_bytes(b"abc")
        scratch.chmod(0o600)
        created.set()
        data = await reader.read(1)
        if not data:
            try:
                scratch.unlink()
            except OSError:
                pass
            cleaned.set()

    async with FakeReceiveSidecar(socket_path, handler):
        task = asyncio.create_task(
            blobsd.receive(
                socket_path,
                "TICKET-X",
                NODE_ID,
                3,
                3,
                inbox,
                timeout=10.0,
            )
        )
        await asyncio.wait_for(created.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.wait_for(cleaned.wait(), timeout=2)
    assert not scratch.exists()
