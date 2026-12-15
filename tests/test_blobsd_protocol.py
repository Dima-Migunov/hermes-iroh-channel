"""transport: `blobs-out` hello feature + bounded `file_ref` frames."""

from __future__ import annotations

import asyncio
import json
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import transport


# --- hello `blobs-out` -------------------------------------------------------

def test_hello_advertises_blobs_out_only_when_sidecar_healthy():
    raw = b'{"type":"hello","protocol":3}\n'
    assert "blobs-out" not in transport.parse_hello(raw)["features"]
    feats = transport.parse_hello(raw, blobs_out=True)["features"]
    assert "blobs-out" in feats
    assert transport.BLOBS_OUT_FEATURE == "blobs-out"
    # base features unchanged
    assert feats[:3] == ["attachments", "generative-ui", "ui-control"]


def test_hello_without_sidecar_does_not_advertise_blobs_out():
    raw = b'{"type":"hello","protocol":3}\n'
    assert transport.parse_hello(raw, blobs_out=False)["features"] == list(transport.HELLO_FEATURES)


def test_hello_client_features_parsed_unknown_tolerated():
    raw = json.dumps(
        {"type": "hello", "protocol": 3, "features": ["blobs-out", "future-x", 5, None, ""]}
    ).encode() + b"\n"
    assert transport.parse_hello_client_features(raw) == ("blobs-out", "future-x")
    # malformed / non-list → empty, no raise
    assert transport.parse_hello_client_features(b"not json") == ()
    assert transport.parse_hello_client_features(b'{"type":"hello","protocol":3,"features":"x"}') == ()
    assert transport.parse_hello_client_features(b'{"type":"hello","protocol":3}') == ()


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
