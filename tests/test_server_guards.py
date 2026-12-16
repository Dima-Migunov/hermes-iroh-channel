"""Server-side revocation, admission, and per-client quota tests."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import transport

NODE_A = "a" * 64
NODE_B = "b" * 64


class FakeSend:
    def __init__(self) -> None:
        self.chunks: list[bytes] = []
        self.closed = False

    async def write_all(self, data: bytes) -> None:
        self.chunks.append(data)

    async def finish(self) -> None:
        self.closed = True

    def frames(self) -> list[dict]:
        return [json.loads(chunk.decode("utf-8")) for chunk in self.chunks]


class FakeRecv:
    def __init__(self, payload: bytes | None) -> None:
        self.payload = payload
        self.reads = 0

    async def read(self, size_limit: int) -> bytes:
        self.reads += 1
        if self.payload is None:
            await asyncio.Event().wait()
        data, self.payload = self.payload or b"", None
        return data


class EofRecv(FakeRecv):
    async def read(self, size_limit: int) -> bytes:
        self.reads += 1
        if self.payload is None:
            return b""
        data, self.payload = self.payload[:size_limit], self.payload[size_limit:]
        return data


class FakeBi:
    def __init__(self, payload: bytes | None = None) -> None:
        self._recv = FakeRecv(payload) if payload is None else EofRecv(payload)
        self._send = FakeSend()

    def recv(self) -> FakeRecv:
        return self._recv

    def send(self) -> FakeSend:
        return self._send

    def frames(self) -> list[dict]:
        return self._send.frames()


class StoppableSend(FakeSend):
    def __init__(self) -> None:
        super().__init__()
        self._stopped = asyncio.Event()

    async def stopped(self) -> None:
        await self._stopped.wait()

    def stop(self) -> None:
        self._stopped.set()


def prompt_bytes(text: str = "hi", session_id: str = "default") -> bytes:
    return json.dumps(
        {"type": "prompt", "session_id": session_id, "text": text}
    ).encode() + b"\n"


def attachment_prompt_bytes(session_id: str = "default") -> bytes:
    return json.dumps(
        {
            "type": "prompt",
            "session_id": session_id,
            "text": "hi",
            "attachments": [
                {
                    "id": "a1",
                    "name": "a.bin",
                    "mime": "application/octet-stream",
                    "size": 1,
                }
            ],
        }
    ).encode() + b"\n"


def attachment_chunk_bytes(attachment_id: str = "a1", data: str = "YQ==") -> bytes:
    return json.dumps(
        {"type": "attachment", "id": attachment_id, "data": data}
    ).encode() + b"\n"


class GatedRecv:
    def __init__(self, prompt: bytes, chunk: bytes) -> None:
        self._prompt = prompt
        self._chunk = chunk
        self.waiting = asyncio.Event()
        self.release = asyncio.Event()

    async def read(self, size_limit: int) -> bytes:
        if self._prompt is not None:
            data, self._prompt = self._prompt, None
            assert len(data) <= size_limit
            return data
        self.waiting.set()
        await self.release.wait()
        if self._chunk is not None:
            data, self._chunk = self._chunk, None
            assert len(data) <= size_limit
            return data
        return b""


def make_server(
    tmp_path, allow_ids=(NODE_A,), **kwargs
) -> transport.ChannelServer:
    path = tmp_path / "allowlist.json"
    if allow_ids is not None:
        path.write_text(
            json.dumps({"allowed_node_ids": list(allow_ids)}),
            encoding="utf-8",
        )
        path.chmod(0o600)
    return transport.ChannelServer(
        key_store=transport.NodeKeyStore(path=tmp_path / "node.key"),
        allowlist=transport.Allowlist(path=path, env_reader=lambda: ""),
        **kwargs,
    )


async def wait_until(predicate, timeout: float = 2.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("condition was not met in time")


def rewrite_allowlist(path: Path, ids) -> None:
    path.write_text(
        json.dumps({"allowed_node_ids": list(ids)}), encoding="utf-8"
    )
    path.chmod(0o600)


# --------------------------------------------------------------------------- #
# Capability negotiation
# --------------------------------------------------------------------------- #


async def test_hello_finishes_without_creating_or_invoking_a_session(tmp_path):
    server = make_server(tmp_path)
    invoked = []

    async def handler(session, text):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    bi = FakeBi(b'{"type":"hello","protocol":4}\n')

    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {
            "type": "hello",
            "protocol": 4,
            "features": ["attachments", "generative-ui", "ui-control"],
        }
    ]
    assert bi._send.closed is True
    assert invoked == []
    assert server._sessions == {}
    assert server._node_prompt_times == {}


async def test_hello_finishes_write_side_after_reply_without_agent_turn(tmp_path):
    server = make_server(tmp_path)
    invoked = []

    async def handler(session, text):
        invoked.append(text)
        await session.finish()

    class RecordingSend(FakeSend):
        def __init__(self) -> None:
            super().__init__()
            self.events: list[str] = []

        async def write_all(self, data: bytes) -> None:
            self.events.append("write")
            await super().write_all(data)

        async def finish(self) -> None:
            self.events.append("finish")
            await super().finish()

    server.set_prompt_handler(handler)
    bi = FakeBi(b'{"type":"hello","protocol":4}\n')
    bi._send = RecordingSend()

    await server._serve_stream(bi, NODE_A)

    assert bi._send.events == ["write", "finish"]
    assert bi._send.closed is True
    assert invoked == []
    assert server._sessions == {}


async def test_hello_stream_does_not_consume_a_following_prompt(tmp_path):
    server = make_server(tmp_path)
    invoked = []

    async def handler(session, text):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    bi = FakeBi(
        b'{"type":"hello","protocol":4}\n'
        b'{"type":"prompt","text":"must not run"}\n'
    )

    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {
            "type": "hello",
            "protocol": 4,
            "features": ["attachments", "generative-ui", "ui-control"],
        }
    ]
    assert invoked == []
    assert server._sessions == {}
    assert server._node_prompt_times == {}


async def test_hello_accepts_a_line_exactly_at_the_size_limit(tmp_path):
    server = make_server(tmp_path)
    prefix = b'{"type":"hello","protocol":4}'
    raw = prefix + b" " * (transport.MAX_PROMPT_BYTES - len(prefix)) + b"\n"
    bi = FakeBi(raw)

    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {
            "type": "hello",
            "protocol": 4,
            "features": ["attachments", "generative-ui", "ui-control"],
        }
    ]
    assert bi._send.closed is True


async def test_hello_rejects_an_oversized_line(tmp_path):
    server = make_server(tmp_path)
    prefix = b'{"type":"hello","protocol":4}'
    raw = prefix + b" " * (transport.MAX_PROMPT_BYTES - len(prefix) + 1) + b"\n"
    bi = FakeBi(raw)

    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_PROMPT_TOO_LARGE}
    ]
    assert bi._send.closed is True
    assert server._sessions == {}


async def test_hello_times_out_without_starting_an_agent_turn(tmp_path):
    server = make_server(tmp_path, prompt_timeout=0.01)
    invoked = []

    async def handler(session, text):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    bi = FakeBi(None)

    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [{"type": "error", "message": transport.ERR_TIMEOUT}]
    assert bi._send.closed is True
    assert invoked == []
    assert server._sessions == {}
    assert server._node_prompt_times == {}


# --------------------------------------------------------------------------- #
# Session ids at the stream boundary
# --------------------------------------------------------------------------- #


async def test_invalid_session_id_is_rejected_without_invoking_the_handler(
    tmp_path,
):
    server = make_server(tmp_path)
    invoked: list[str] = []

    async def handler(session, text):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    bi = FakeBi(prompt_bytes("hello", session_id="../escape"))

    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_INVALID_PROMPT}
    ]
    assert invoked == []
    assert server._sessions == {}
    assert server._node_prompt_times == {}


# --------------------------------------------------------------------------- #
# Attachment upload reservation and atomic validation
# --------------------------------------------------------------------------- #


async def test_extra_attachment_after_completion_is_ignored_control_frame(tmp_path):
    server = make_server(tmp_path)
    invoked = []
    received = []

    async def handler(session, text, attachments):
        invoked.append(text)
        await asyncio.sleep(0.01)
        await session.finish()

    server.set_prompt_handler(handler)
    server.on_ui_response = lambda session, frame: received.append(frame)
    response = {
        "type": "ui_response",
        "request_id": "r1",
        "tool_call_id": "c1",
        "response_type": "answer",
        "payload": {"value": "yes"},
    }
    hello = FakeBi(
        json.dumps(
            {
                "type": "hello",
                "protocol": 4,
                "features": ["ui-control"],
            }
        ).encode()
        + b"\n"
    )
    await server._serve_stream(hello, NODE_A)
    bi = FakeBi(
        attachment_prompt_bytes()
        + attachment_chunk_bytes()
        + attachment_chunk_bytes()  # extra frame after the complete set
        + json.dumps(response).encode()
        + b"\n"
    )

    await server._serve_stream(bi, NODE_A)

    assert invoked == ["hi"]
    assert received == [response]
    assert bi.frames()[-1] == {"type": "done"}


async def test_attachment_upload_reserves_session_before_reading_chunks(tmp_path):
    server = make_server(tmp_path)
    invoked: list[str] = []

    async def handler(session, text, attachments):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    first = FakeBi()
    first._recv = GatedRecv(
        attachment_prompt_bytes(), attachment_chunk_bytes()
    )
    first_task = asyncio.create_task(server._serve_stream(first, NODE_A))
    await asyncio.wait_for(first._recv.waiting.wait(), timeout=2)

    chat_id = transport.make_chat_id(NODE_A, "default")
    assert server.session_for(chat_id) is None
    assert first.frames() == []
    assert invoked == []

    blocked = FakeBi(
        attachment_prompt_bytes() + attachment_chunk_bytes()
    )
    await server._serve_stream(blocked, NODE_A)
    assert blocked.frames() == [
        {"type": "error", "message": transport.ERR_SESSION_BUSY}
    ]
    assert invoked == []

    first._recv.release.set()
    await asyncio.wait_for(first_task, timeout=2)
    assert [frame["type"] for frame in first.frames()] == ["start", "done"]
    assert invoked == ["hi"]
    assert server._sessions == {}
    assert server._upload_reservations == set()


@pytest.mark.parametrize(
    "payload",
    [
        attachment_prompt_bytes() + attachment_chunk_bytes(data="YR=="),
        attachment_prompt_bytes() + attachment_chunk_bytes(attachment_id="other"),
        attachment_prompt_bytes() + attachment_chunk_bytes(data="YWI="),
        attachment_prompt_bytes(),
    ],
)
async def test_invalid_attachment_upload_is_atomic_and_releases_slot(
    tmp_path, payload
):
    server = make_server(tmp_path)
    invoked: list[str] = []

    async def handler(session, text, attachments):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    invalid = FakeBi(payload)
    invalid._recv = EofRecv(payload)
    await server._serve_stream(invalid, NODE_A)

    assert invalid.frames() == [
        {"type": "error", "message": transport.ERR_INVALID_ATTACHMENT}
    ]
    assert invalid._send.closed is True
    assert invoked == []
    assert server._sessions == {}
    assert server._upload_reservations == set()

    valid = FakeBi(
        attachment_prompt_bytes() + attachment_chunk_bytes()
    )
    await server._serve_stream(valid, NODE_A)
    assert [frame["type"] for frame in valid.frames()] == ["start", "done"]
    assert invoked == ["hi"]


async def test_cancelled_attachment_upload_releases_slot_without_a_session(
    tmp_path,
):
    server = make_server(tmp_path)
    invoked: list[str] = []

    async def handler(session, text, attachments):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    pending = FakeBi()
    pending._recv = GatedRecv(
        attachment_prompt_bytes(), attachment_chunk_bytes()
    )
    task = asyncio.create_task(server._serve_stream(pending, NODE_A))
    await asyncio.wait_for(pending._recv.waiting.wait(), timeout=2)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert pending.frames() == []
    assert invoked == []
    assert server._sessions == {}
    assert server._upload_reservations == set()

    valid = FakeBi(
        attachment_prompt_bytes() + attachment_chunk_bytes()
    )
    await server._serve_stream(valid, NODE_A)
    assert [frame["type"] for frame in valid.frames()] == ["start", "done"]
    assert invoked == ["hi"]


async def test_handler_receives_validated_attachments_in_declaration_order(tmp_path):
    server = make_server(tmp_path)
    received = []
    prompt = json.dumps(
        {
            "type": "prompt",
            "session_id": "default",
            "text": "",
            "attachments": [
                {"id": "a1", "name": "a.txt", "mime": "text/plain", "size": 2},
                {
                    "id": "b2",
                    "name": "b.txt",
                    "mime": "text/plain",
                    "size": 1,
                },
            ],
        }
    ).encode() + b"\n"

    async def handler(session, text, attachments):
        received.append((text, attachments))
        await session.finish()

    server.set_prompt_handler(handler)
    bi = FakeBi(
        prompt
        + attachment_chunk_bytes("b2", "Yw==")
        + attachment_chunk_bytes("a1", "YWI=")
    )

    await server._serve_stream(bi, NODE_A)

    assert [frame["type"] for frame in bi.frames()] == ["start", "done"]
    assert len(received) == 1
    text, attachments = received[0]
    assert text == ""
    assert [
        (
            item.metadata.id,
            item.metadata.name,
            item.metadata.mime,
            item.metadata.size,
            item.data,
        )
        for item in attachments
    ] == [
        ("a1", "a.txt", "text/plain", 2, b"ab"),
        ("b2", "b.txt", "text/plain", 1, b"c"),
    ]


async def test_trailing_control_frame_after_attachments_is_ignored(tmp_path):
    server = make_server(tmp_path)
    invoked = []

    async def handler(session, text, attachments):
        invoked.append((text, attachments))
        await session.finish()

    server.set_prompt_handler(handler)
    payload = (
        attachment_prompt_bytes()
        + attachment_chunk_bytes()
        + b'{"type":"done"}\n'
    )
    bi = FakeBi(payload)
    bi._recv = EofRecv(payload)

    await server._serve_stream(bi, NODE_A)

    assert len(invoked) == 1
    assert bi.frames()[-1] == {"type": "done"}
    assert server._sessions == {}
    assert server._upload_reservations == set()


async def test_text_prompt_supports_a_three_argument_handler(tmp_path):
    server = make_server(tmp_path)
    received = []

    async def handler(session, text, attachments):
        received.append((text, attachments))
        await session.finish()

    server.set_prompt_handler(handler)
    bi = FakeBi(prompt_bytes("legacy"))

    await server._serve_stream(bi, NODE_A)

    assert [frame["type"] for frame in bi.frames()] == ["start", "done"]
    assert received == [("legacy", ())]


@pytest.mark.parametrize("handler_kind", ["two_arg", "keyword_only", "missing"])
async def test_attachment_prompt_rejects_handler_without_third_positional_argument(
    tmp_path, handler_kind
):
    server = make_server(tmp_path)
    invoked = []

    if handler_kind == "keyword_only":

        async def handler(session, text, *, attachments=()):
            invoked.append((text, attachments))
            await session.finish()

    elif handler_kind == "two_arg":

        async def handler(session, text):
            invoked.append(text)
            await session.finish()

    if handler_kind != "missing":
        server.set_prompt_handler(handler)
    bi = FakeBi(attachment_prompt_bytes() + attachment_chunk_bytes())

    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_ATTACHMENT_REJECTED}
    ]
    assert invoked == []
    assert server._sessions == {}
    assert server._upload_reservations == set()


async def test_legacy_text_prompt_ignores_trailing_bytes(tmp_path):
    server = make_server(tmp_path)
    invoked: list[str] = []

    async def handler(session, text):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    bi = FakeBi(prompt_bytes("legacy") + b"not an attachment frame")

    await server._serve_stream(bi, NODE_A)

    assert [frame["type"] for frame in bi.frames()] == ["start", "done"]
    assert invoked == ["legacy"]
    assert server._sessions == {}
    assert server._upload_reservations == set()


# --------------------------------------------------------------------------- #
# Revocation on established connections
# --------------------------------------------------------------------------- #


async def test_revoked_node_cannot_open_a_new_stream(tmp_path):
    server = make_server(tmp_path)
    invoked: list[str] = []

    async def handler(session, text):
        invoked.append(text)
        await session.append("ok")
        await session.finish()

    server.set_prompt_handler(handler)
    first = FakeBi(prompt_bytes("one"))
    await server._serve_stream(first, NODE_A)
    assert first.frames()[-1] == {"type": "done"}
    assert invoked == ["one"]

    rewrite_allowlist(tmp_path / "allowlist.json", [])
    revoked = FakeBi(prompt_bytes("two"))
    await server._serve_stream(revoked, NODE_A)

    assert revoked.frames() == [
        {"type": "error", "message": transport.ERR_UNAUTHORIZED}
    ]
    assert revoked._recv.reads == 0
    assert invoked == ["one"]
    assert server._sessions == {}


async def test_in_flight_turn_continues_and_readding_allows_new_streams(
    tmp_path,
):
    server = make_server(tmp_path)
    started = asyncio.Event()
    release = asyncio.Event()
    invoked: list[str] = []

    async def handler(session, text):
        invoked.append(text)
        started.set()
        await release.wait()
        await session.append("finished")
        await session.finish()

    server.set_prompt_handler(handler)
    first = FakeBi(prompt_bytes("slow"))
    first_task = asyncio.create_task(server._serve_stream(first, NODE_A))
    await asyncio.wait_for(started.wait(), timeout=2)

    rewrite_allowlist(tmp_path / "allowlist.json", [])
    blocked = FakeBi(prompt_bytes("blocked"))
    await server._serve_stream(blocked, NODE_A)
    assert blocked.frames() == [
        {"type": "error", "message": transport.ERR_UNAUTHORIZED}
    ]
    assert first_task.done() is False

    release.set()
    await asyncio.wait_for(first_task, timeout=2)
    assert first.frames()[-1] == {"type": "done"}
    assert "".join(
        frame["content"]
        for frame in first.frames()
        if frame["type"] == "delta"
    ) == "finished"

    rewrite_allowlist(tmp_path / "allowlist.json", [NODE_A])
    again = FakeBi(prompt_bytes("again"))
    await server._serve_stream(again, NODE_A)
    assert again.frames()[-1] == {"type": "done"}
    assert invoked == ["slow", "again"]


# --------------------------------------------------------------------------- #
# Admission and acceptance
# --------------------------------------------------------------------------- #


class QueueEndpoint:
    def __init__(self) -> None:
        self.queue: asyncio.Queue = asyncio.Queue()

    async def accept_next(self):
        return await self.queue.get()


class FakeConnection:
    def __init__(self, remote_id: str = NODE_A) -> None:
        self._remote_id = remote_id
        self.closed = False

    def alpn(self) -> bytes:
        return transport.ALPN

    def remote_id(self) -> str:
        return self._remote_id

    def close(self, code: int, reason: bytes) -> None:
        self.closed = True

    async def accept_bi(self):
        await asyncio.Event().wait()


class FakeIncoming:
    def __init__(self, gate: asyncio.Event, connection=None) -> None:
        self.gate = gate
        self.connection = connection or FakeConnection()
        self.closed = False

    async def accept(self):
        await self.gate.wait()
        return self

    async def connect(self):
        return self.connection

    def close(self) -> None:
        self.closed = True


async def test_admission_cap_bounds_handshake_tasks_and_releases_slots(
    tmp_path,
):
    server = make_server(tmp_path, max_pending_handshakes=2)
    endpoint = QueueEndpoint()
    server._endpoint = endpoint
    server._handshake_semaphore = asyncio.Semaphore(2)
    loop_task = asyncio.create_task(server._accept_loop())
    gate = asyncio.Event()
    try:
        endpoint.queue.put_nowait(FakeIncoming(gate))
        endpoint.queue.put_nowait(FakeIncoming(gate))
        await wait_until(lambda: len(server._connection_tasks) == 2)

        refused = FakeIncoming(gate)
        endpoint.queue.put_nowait(refused)
        await wait_until(lambda: refused.closed is True)

        assert server.rejection_count == 1
        assert len(server._connection_tasks) == 2

        gate.set()
        await wait_until(lambda: server._active_connections == 2)

        admitted = FakeIncoming(gate)
        endpoint.queue.put_nowait(admitted)
        await wait_until(lambda: server._active_connections == 3)
    finally:
        loop_task.cancel()
        await asyncio.gather(loop_task, return_exceptions=True)
        tasks = list(server._connection_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        server._endpoint = None


async def test_accept_loop_retries_transient_failures(tmp_path, monkeypatch):
    monkeypatch.setattr(transport, "ACCEPT_BACKOFF_MIN", 0.001)
    server = make_server(tmp_path)
    server._handshake_semaphore = asyncio.Semaphore(1)

    class FlakyEndpoint:
        def __init__(self) -> None:
            self.calls = 0
            self.retried = asyncio.Event()

        async def accept_next(self):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("transient")
            self.retried.set()
            await asyncio.Event().wait()

    endpoint = FlakyEndpoint()
    server._endpoint = endpoint
    task = asyncio.create_task(server._accept_loop())
    try:
        await asyncio.wait_for(endpoint.retried.wait(), timeout=2)
        assert endpoint.calls == 2
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        server._endpoint = None


async def test_accept_loop_exits_when_the_endpoint_stops(tmp_path, monkeypatch):
    monkeypatch.setattr(transport, "ACCEPT_BACKOFF_MIN", 0.01)
    server = make_server(tmp_path)

    class DownEndpoint:
        async def accept_next(self):
            raise RuntimeError("down")

    server._endpoint = DownEndpoint()
    task = asyncio.create_task(server._accept_loop())
    await asyncio.sleep(0.02)
    server._endpoint = None

    await asyncio.wait_for(task, timeout=2)


async def test_rejection_burst_is_throttled_but_counted(tmp_path, caplog):
    server = make_server(tmp_path)

    with caplog.at_level("INFO", logger="transport"):
        for _ in range(10):
            server._log_rejection("test", node_id=NODE_A)

    records = [
        record
        for record in caplog.records
        if "iroh audit: rejected" in record.getMessage()
    ]
    assert len(records) == 1
    assert server.rejection_count == 10

    caplog.clear()
    server._last_rejection_log -= transport.REJECTION_LOG_INTERVAL + 1
    with caplog.at_level("INFO", logger="transport"):
        server._log_rejection("test", node_id=NODE_A)

    records = [
        record
        for record in caplog.records
        if "iroh audit: rejected" in record.getMessage()
    ]
    assert len(records) == 1
    assert "suppressed=9" in records[0].getMessage()


# --------------------------------------------------------------------------- #
# Client stop cancellation hook and slot retention
# --------------------------------------------------------------------------- #


async def test_client_stop_runs_async_hook_after_suppressing_writes(tmp_path):
    server = make_server(tmp_path)
    started = asyncio.Event()
    hook_entered = asyncio.Event()
    release_hook = asyncio.Event()
    ended = []
    seen: list[transport.StreamSession] = []

    async def handler(session, text):
        seen.append(session)
        started.set()
        await asyncio.Event().wait()

    async def on_client_stop(session):
        seen.append(session)
        hook_entered.set()
        await release_hook.wait()

    server.set_prompt_handler(handler)
    server.on_client_stop = on_client_stop
    server.on_session_end = ended.append
    bi = FakeBi(prompt_bytes("first"))
    send = StoppableSend()
    bi._send = send
    task = asyncio.create_task(server._serve_stream(bi, NODE_A))
    await asyncio.wait_for(started.wait(), timeout=2)
    chat_id = transport.make_chat_id(NODE_A, "default")
    session = server.session_for(chat_id)
    assert session is not None

    send.stop()
    await asyncio.wait_for(hook_entered.wait(), timeout=2)
    try:
        assert server.session_for(chat_id) is session
        assert session is seen[0]
        assert session.cancelled is True
        assert session.terminal is False
        assert send.frames() == [{"type": "start", "session_id": "default"}]
        await session.append("late output")
        assert send.frames() == [{"type": "start", "session_id": "default"}]
        assert not task.done()
    finally:
        release_hook.set()

    await asyncio.wait_for(task, timeout=2)
    assert server._sessions == {}
    assert ended == [session]
    assert send.frames() == [{"type": "start", "session_id": "default"}]
    assert send.closed is True


async def test_client_stop_hook_timeout_releases_slot(tmp_path, caplog):
    server = make_server(tmp_path, client_stop_timeout=0.05)
    started = asyncio.Event()
    hook_entered = asyncio.Event()

    async def handler(session, text):
        started.set()
        await asyncio.Event().wait()

    async def on_client_stop(session):
        hook_entered.set()
        await asyncio.Event().wait()

    server.set_prompt_handler(handler)
    server.on_client_stop = on_client_stop
    bi = FakeBi(prompt_bytes("first"))
    send = StoppableSend()
    bi._send = send
    task = asyncio.create_task(server._serve_stream(bi, NODE_A))
    await asyncio.wait_for(started.wait(), timeout=2)

    with caplog.at_level("INFO", logger="transport"):
        send.stop()
        await asyncio.wait_for(hook_entered.wait(), timeout=2)
        await asyncio.wait_for(task, timeout=1)

    assert server._sessions == {}
    assert send.frames() == [{"type": "start", "session_id": "default"}]
    assert send.closed is True
    assert any(
        "client stop hook reason=timeout" in record.getMessage()
        for record in caplog.records
    )


async def test_client_stop_hook_exception_is_isolated(tmp_path, caplog):
    server = make_server(tmp_path)
    started = asyncio.Event()

    async def handler(session, text):
        if text == "first":
            started.set()
            await asyncio.Event().wait()
        await session.append("recovered")
        await session.finish()

    async def on_client_stop(session):
        raise RuntimeError("secret-prompt-content")

    server.set_prompt_handler(handler)
    server.on_client_stop = on_client_stop
    first = FakeBi(prompt_bytes("first"))
    send = StoppableSend()
    first._send = send
    task = asyncio.create_task(server._serve_stream(first, NODE_A))
    await asyncio.wait_for(started.wait(), timeout=2)

    with caplog.at_level("INFO", logger="transport"):
        send.stop()
        await asyncio.wait_for(task, timeout=2)

    assert server._sessions == {}
    assert send.frames() == [{"type": "start", "session_id": "default"}]
    assert any(
        "client stop hook reason=RuntimeError" in record.getMessage()
        for record in caplog.records
    )
    assert "secret-prompt-content" not in caplog.text

    retry = FakeBi(prompt_bytes("second"))
    await asyncio.wait_for(server._serve_stream(retry, NODE_A), timeout=2)
    assert [frame["type"] for frame in retry.frames()] == [
        "start",
        "delta",
        "done",
    ]


async def test_client_stop_holds_slot_until_hook_settles(tmp_path):
    server = make_server(tmp_path, client_stop_timeout=5.0)
    started = asyncio.Event()
    hook_entered = asyncio.Event()
    release_hook = asyncio.Event()
    calls: list[str] = []

    async def handler(session, text):
        calls.append(text)
        if text == "first":
            started.set()
            await asyncio.Event().wait()
        elif text == "other":
            await session.append("other ok")
            await session.finish()
        else:
            await session.append("recovered")
            await session.finish()

    async def on_client_stop(session):
        hook_entered.set()
        await release_hook.wait()

    server.set_prompt_handler(handler)
    server.on_client_stop = on_client_stop
    first = FakeBi(prompt_bytes("first", "same"))
    send = StoppableSend()
    first._send = send
    first_task = asyncio.create_task(server._serve_stream(first, NODE_A))
    await asyncio.wait_for(started.wait(), timeout=2)

    send.stop()
    await asyncio.wait_for(hook_entered.wait(), timeout=2)
    try:
        racing = FakeBi(prompt_bytes("second", "same"))
        await asyncio.wait_for(
            server._serve_stream(racing, NODE_A), timeout=2
        )
        assert racing.frames() == [
            {"type": "error", "message": transport.ERR_SESSION_BUSY}
        ]
        assert racing._send.closed is True

        other = FakeBi(prompt_bytes("other", "other"))
        await asyncio.wait_for(
            server._serve_stream(other, NODE_A), timeout=2
        )
        assert [frame["type"] for frame in other.frames()] == [
            "start",
            "delta",
            "done",
        ]
        assert other.frames()[1] == {"type": "delta", "content": "other ok"}

        assert not first_task.done()
        assert server.session_for(
            transport.make_chat_id(NODE_A, "same")
        ) is not None
    finally:
        release_hook.set()

    await asyncio.wait_for(first_task, timeout=2)
    assert server._sessions == {}

    retry = FakeBi(prompt_bytes("third", "same"))
    await asyncio.wait_for(server._serve_stream(retry, NODE_A), timeout=2)
    assert [frame["type"] for frame in retry.frames()] == [
        "start",
        "delta",
        "done",
    ]
    assert retry.frames()[0]["session_id"] == "same"
    assert calls == ["first", "other", "third"]


# --------------------------------------------------------------------------- #
# Per-node quotas
# --------------------------------------------------------------------------- #


class QueueConnection:
    def __init__(self, remote_id: str) -> None:
        self._remote_id = remote_id
        self.queue: asyncio.Queue = asyncio.Queue()

    async def accept_bi(self):
        return await self.queue.get()


async def test_per_node_stream_limit_bounds_one_node_only(tmp_path):
    server = make_server(
        tmp_path, allow_ids=(NODE_A, NODE_B), max_streams_per_node=1
    )
    server._endpoint = object()
    connection_a = QueueConnection(NODE_A)
    connection_b = QueueConnection(NODE_B)
    serve_a = asyncio.create_task(
        server._serve_connection(connection_a, NODE_A)
    )
    serve_b = asyncio.create_task(
        server._serve_connection(connection_b, NODE_B)
    )
    try:
        first_a = FakeBi(None)
        connection_a.queue.put_nowait(first_a)
        await wait_until(lambda: server._node_streams.get(NODE_A) == 1)

        second_a = FakeBi(None)
        connection_a.queue.put_nowait(second_a)
        await wait_until(
            lambda: second_a.frames()
            and second_a.frames()[-1]["message"]
            == transport.ERR_TOO_MANY_STREAMS
        )
        assert server._node_streams[NODE_A] == 1

        stream_b = FakeBi(None)
        connection_b.queue.put_nowait(stream_b)
        await wait_until(lambda: server._node_streams.get(NODE_B) == 1)
        assert stream_b.frames() == []
    finally:
        for task in (serve_a, serve_b):
            task.cancel()
        stream_tasks = list(server._stream_tasks)
        for task in stream_tasks:
            task.cancel()
        await asyncio.gather(
            serve_a, serve_b, *stream_tasks, return_exceptions=True
        )
        server._endpoint = None


class ClosingConnection:
    def __init__(self, stream) -> None:
        self.stream = stream
        self.calls = 0

    async def accept_bi(self):
        self.calls += 1
        if self.calls == 1:
            return self.stream
        raise RuntimeError("connection closed")


async def test_hello_after_connection_close_does_not_reenable_blobs_out(tmp_path):
    server = make_server(tmp_path)
    server.blobs_out_probe = lambda: True
    captured = {}

    async def handler(session, text):
        captured["negotiated"] = session.blobs_out_negotiated
        await session.finish()

    server.set_prompt_handler(handler)
    server._endpoint = object()
    hello = FakeBi(
        json.dumps(
            {"type": "hello", "protocol": 4, "features": ["blobs-out"]}
        ).encode()
        + b"\n"
    )
    try:
        await asyncio.wait_for(
            server._serve_connection(ClosingConnection(hello), NODE_A),
            timeout=2,
        )
        for task in list(server._stream_tasks):
            await asyncio.gather(task, return_exceptions=True)
        assert server._blobs_out_clients == {}

        prompt = FakeBi(prompt_bytes())
        await server._serve_stream(prompt, NODE_A)
        assert captured["negotiated"] is False
    finally:
        server._endpoint = None


async def test_blobs_out_survives_another_connection_closing(tmp_path):
    server = make_server(tmp_path)
    server.blobs_out_probe = lambda: True
    captured = {}

    async def handler(session, text):
        captured["negotiated"] = session.blobs_out_negotiated
        await session.finish()

    server.set_prompt_handler(handler)
    server._endpoint = object()
    connection_a = QueueConnection(NODE_A)
    connection_b = QueueConnection(NODE_A)
    serve_a = asyncio.create_task(
        server._serve_connection(connection_a, NODE_A)
    )
    serve_b = asyncio.create_task(
        server._serve_connection(connection_b, NODE_A)
    )
    try:
        hello = FakeBi(
            json.dumps(
                {"type": "hello", "protocol": 4, "features": ["blobs-out"]}
            ).encode()
            + b"\n"
        )
        connection_a.queue.put_nowait(hello)
        await wait_until(
            lambda: hello.frames()
            and hello.frames()[-1].get("type") == "hello"
        )
        assert "blobs-out" in hello.frames()[-1]["features"]

        serve_b.cancel()
        await asyncio.gather(serve_b, return_exceptions=True)

        prompt = FakeBi(prompt_bytes())
        connection_a.queue.put_nowait(prompt)
        await wait_until(lambda: "negotiated" in captured)
        assert captured["negotiated"] is True
    finally:
        serve_a.cancel()
        stream_tasks = list(server._stream_tasks)
        for task in stream_tasks:
            task.cancel()
        await asyncio.gather(
            serve_a, *stream_tasks, return_exceptions=True
        )
        server._endpoint = None


async def test_per_node_prompt_rate_limit_is_per_node(tmp_path, caplog):
    server = make_server(
        tmp_path, allow_ids=(NODE_A, NODE_B), max_prompts_per_minute=1
    )
    invoked: list[str] = []

    async def handler(session, text):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    first = FakeBi(prompt_bytes("one"))
    await server._serve_stream(first, NODE_A)
    assert first.frames()[-1] == {"type": "done"}

    with caplog.at_level("INFO", logger="transport"):
        second = FakeBi(prompt_bytes("two"))
        await server._serve_stream(second, NODE_A)

    assert second.frames() == [
        {"type": "error", "message": transport.ERR_RATE_LIMITED}
    ]
    assert invoked == ["one"]
    assert len(server._node_prompt_times[NODE_A]) == 2
    assert any(
        f"reason={transport.ERR_RATE_LIMITED}" in record.getMessage()
        and NODE_A in record.getMessage()
        for record in caplog.records
    )

    other = FakeBi(prompt_bytes("three"))
    await server._serve_stream(other, NODE_B)
    assert other.frames()[-1] == {"type": "done"}
    assert invoked == ["one", "three"]


async def test_prompt_rate_windows_are_dropped_when_their_streams_end(
    tmp_path, monkeypatch
):
    server = make_server(
        tmp_path, allow_ids=(NODE_A, NODE_B), max_prompts_per_minute=5
    )

    async def handler(session, text):
        await session.finish()

    server.set_prompt_handler(handler)
    for node in (NODE_A, NODE_B):
        await server._serve_stream(FakeBi(prompt_bytes()), node)
    assert set(server._node_prompt_times) == {NODE_A, NODE_B}

    # Once every timestamp is outside the window, ending the stream forgets
    # the node instead of keeping an empty deque for the gateway's lifetime.
    monkeypatch.setattr(transport, "PROMPT_RATE_WINDOW", 0.0)
    for node in (NODE_A, NODE_B):
        await server._serve_stream(FakeBi(prompt_bytes()), node)

    assert server._node_prompt_times == {}


async def test_pruning_another_node_keeps_a_live_window_limited(
    tmp_path, monkeypatch
):
    server = make_server(
        tmp_path, allow_ids=(NODE_A, NODE_B), max_prompts_per_minute=1
    )
    invoked: list[str] = []

    async def handler(session, text):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    await server._serve_stream(FakeBi(prompt_bytes("one")), NODE_A)

    # Node B's window is expired and pruned at stream end; node A's single
    # timestamp is still inside the restored window and must keep counting.
    monkeypatch.setattr(transport, "PROMPT_RATE_WINDOW", 0.0)
    await server._serve_stream(FakeBi(prompt_bytes("two")), NODE_B)
    assert NODE_B not in server._node_prompt_times
    monkeypatch.setattr(transport, "PROMPT_RATE_WINDOW", 60.0)

    limited = FakeBi(prompt_bytes("three"))
    await server._serve_stream(limited, NODE_A)

    assert limited.frames() == [
        {"type": "error", "message": transport.ERR_RATE_LIMITED}
    ]
    assert invoked == ["one", "two"]
    assert len(server._node_prompt_times[NODE_A]) == 2


# --------------------------------------------------------------------------- #
# Inbound blob attachments (`blobs-in`)
# --------------------------------------------------------------------------- #

SIDECAR_NODE = "c" * 64
INBOX = "/private/inbound-inbox"


def hello_bytes(*features: str) -> bytes:
    payload = {"type": "hello", "protocol": 4}
    if features:
        payload["features"] = list(features)
    return json.dumps(payload).encode() + b"\n"


def blob_prompt_bytes(
    ticket: str = "SECRET-TICKET-VALUE",
    attachment_id: str = "b1",
    size: int = 3,
    extra_attachments=None,
) -> bytes:
    attachments = [
        {
            "id": attachment_id,
            "name": "b.bin",
            "mime": "application/octet-stream",
            "size": size,
            "ticket": ticket,
        }
    ]
    if extra_attachments:
        attachments.extend(extra_attachments)
    return json.dumps(
        {
            "type": "prompt",
            "session_id": "default",
            "text": "hi",
            "attachments": attachments,
        }
    ).encode() + b"\n"


def ready_blobs_in_probe():
    return SIDECAR_NODE, INBOX


async def test_hello_advertises_blobs_in_and_node_id_only_when_ready(tmp_path):
    server = make_server(tmp_path)
    server.blobs_in_probe = ready_blobs_in_probe
    hello = FakeBi(hello_bytes())
    await server._serve_stream(hello, NODE_A)
    frame = hello.frames()[0]
    assert "blobs-in" in frame["features"]
    assert frame["blobs_node_id"] == SIDECAR_NODE
    assert "inbox" not in frame

    for probe in (
        lambda: None,
        lambda: (_ for _ in ()).throw(RuntimeError("boom")),
        lambda: ("bad", INBOX),
    ):
        other = make_server(tmp_path)
        other.blobs_in_probe = probe
        hello = FakeBi(hello_bytes())
        await other._serve_stream(hello, NODE_A)
        response = hello.frames()[0]
        assert "blobs-in" not in response["features"]
        assert "blobs_node_id" not in response


async def test_blob_attachment_requires_negotiated_blobs_in(tmp_path):
    server = make_server(tmp_path)
    server.blobs_in_probe = ready_blobs_in_probe
    called = False

    async def fetch(**kwargs):
        nonlocal called
        called = True
        return b"abc"

    server.blobs_receive = fetch
    invoked = []

    async def handler(session, text, attachments):
        invoked.append((text, attachments))
        await session.finish()

    server.set_prompt_handler(handler)
    rejected = FakeBi(blob_prompt_bytes())
    await server._serve_stream(rejected, NODE_A)
    assert rejected.frames() == [
        {"type": "error", "message": transport.ERR_INVALID_ATTACHMENT}
    ]

    # A hello without the client opt-in does not enable tickets either.
    hello = FakeBi(hello_bytes())
    await server._serve_stream(hello, NODE_A)
    rejected = FakeBi(blob_prompt_bytes())
    await server._serve_stream(rejected, NODE_A)
    assert rejected.frames() == [
        {"type": "error", "message": transport.ERR_INVALID_ATTACHMENT}
    ]
    assert called is False
    assert invoked == []


async def test_mixed_inline_and_blob_attachment_server_flow(tmp_path, caplog):
    server = make_server(tmp_path)
    server.blobs_in_probe = ready_blobs_in_probe
    calls = []

    async def fetch(**kwargs):
        calls.append(kwargs)
        return b"xyz"

    server.blobs_receive = fetch
    hello = FakeBi(hello_bytes("blobs-in"))
    await server._serve_stream(hello, NODE_A)
    assert "blobs-in" in hello.frames()[-1]["features"]
    received = []

    async def handler(session, text, attachments):
        received.append((text, attachments))
        await session.finish()

    server.set_prompt_handler(handler)
    prompt = blob_prompt_bytes(
        size=3,
        extra_attachments=[
            {
                "id": "a1",
                "name": "a.txt",
                "mime": "text/plain",
                "size": 1,
            }
        ],
    )
    # Declared blob first, inline second; chunks may arrive before the fetch.
    bi = FakeBi(prompt + attachment_chunk_bytes("a1", "YQ=="))
    with caplog.at_level("DEBUG", logger="transport"):
        await server._serve_stream(bi, NODE_A)

    assert [frame["type"] for frame in bi.frames()] == ["start", "done"]
    assert len(received) == 1
    text, attachments = received[0]
    assert text == "hi"
    assert [(item.metadata.id, item.data) for item in attachments] == [
        ("b1", b"xyz"),
        ("a1", b"a"),
    ]
    assert all(item.metadata.ticket is None for item in attachments)
    assert len(calls) == 1
    kwargs = calls[0]
    assert kwargs["ticket"] == "SECRET-TICKET-VALUE"
    assert kwargs["expected_node_id"] == NODE_A
    assert kwargs["expected_size"] == 3
    assert kwargs["max_bytes"] == 3
    assert kwargs["inbox"] == INBOX
    assert kwargs["timeout"] > 0
    raw_frames = b"".join(bi._send.chunks)
    assert b"SECRET-TICKET-VALUE" not in raw_frames
    assert "SECRET-TICKET-VALUE" not in repr(received)
    assert "SECRET-TICKET-VALUE" not in caplog.text


async def test_blob_attachment_fetch_error_mapping(tmp_path):
    class CodedError(Exception):
        def __init__(self, code):
            super().__init__(code)
            self.code = code

    for error, expected in (
        (CodedError("node_mismatch"), transport.ERR_INVALID_ATTACHMENT),
        (CodedError("hash_mismatch"), transport.ERR_INVALID_ATTACHMENT),
        (CodedError("size_mismatch"), transport.ERR_INVALID_ATTACHMENT),
        (CodedError("invalid_ticket"), transport.ERR_INVALID_ATTACHMENT),
        (RuntimeError("sidecar unreachable"), transport.ERR_ATTACHMENT_TRANSFER_FAILED),
    ):
        server = make_server(tmp_path)
        server.blobs_in_probe = ready_blobs_in_probe
        invoked = []

        async def fetch(_error=error, **kwargs):
            raise _error

        async def handler(session, text, attachments):
            invoked.append(text)
            await session.finish()

        server.blobs_receive = fetch
        server.set_prompt_handler(handler)
        await server._serve_stream(FakeBi(hello_bytes("blobs-in")), NODE_A)
        bi = FakeBi(blob_prompt_bytes())
        await server._serve_stream(bi, NODE_A)
        assert bi.frames() == [{"type": "error", "message": expected}]
        assert invoked == []
        assert server._sessions == {}
        assert server._upload_reservations == set()


async def test_inline_chunk_for_blob_entry_is_rejected_by_server(tmp_path):
    server = make_server(tmp_path)
    server.blobs_in_probe = ready_blobs_in_probe
    called = False

    async def fetch(**kwargs):
        nonlocal called
        called = True
        return b"abc"

    server.blobs_receive = fetch
    invoked = []

    async def handler(session, text, attachments):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    await server._serve_stream(FakeBi(hello_bytes("blobs-in")), NODE_A)
    bi = FakeBi(
        blob_prompt_bytes(size=3) + attachment_chunk_bytes("b1", "YWJj")
    )
    await server._serve_stream(bi, NODE_A)
    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_INVALID_ATTACHMENT}
    ]
    assert called is False
    assert invoked == []


async def test_blob_attachment_deadline_and_cancellation_cleanup(
    tmp_path, monkeypatch
):
    server = make_server(tmp_path)
    server.blobs_in_probe = ready_blobs_in_probe
    invoked = []

    async def handler(session, text, attachments):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)
    await server._serve_stream(FakeBi(hello_bytes("blobs-in")), NODE_A)

    started = asyncio.Event()
    cleaned = asyncio.Event()

    async def slow_fetch(**kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaned.set()

    server.blobs_receive = slow_fetch
    monkeypatch.setattr(transport, "ATTACHMENT_UPLOAD_TIMEOUT", 0.05)
    expired = FakeBi(blob_prompt_bytes())
    await server._serve_stream(expired, NODE_A)
    assert expired.frames() == [{"type": "error", "message": transport.ERR_TIMEOUT}]
    assert server._upload_reservations == set()
    assert invoked == []

    monkeypatch.setattr(transport, "ATTACHMENT_UPLOAD_TIMEOUT", 120.0)
    started.clear()
    cleaned.clear()
    pending = FakeBi(blob_prompt_bytes())
    task = asyncio.create_task(server._serve_stream(pending, NODE_A))
    await asyncio.wait_for(started.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.wait_for(cleaned.wait(), timeout=2)
    assert server._upload_reservations == set()
    assert server._sessions == {}
    assert invoked == []
    assert pending.frames() == []


async def test_client_stop_during_blob_fetch_discards_without_handler(tmp_path):
    class StoppableSend(FakeSend):
        def __init__(self):
            super().__init__()
            self._stopped = asyncio.Event()

        async def stopped(self):
            await self._stopped.wait()

        def stop(self):
            self._stopped.set()

    server = make_server(tmp_path)
    server.blobs_in_probe = ready_blobs_in_probe
    invoked = []
    started = asyncio.Event()
    cleaned = asyncio.Event()

    async def slow_fetch(**kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaned.set()

    async def handler(session, text, attachments):
        invoked.append(text)
        await session.finish()

    server.blobs_receive = slow_fetch
    server.set_prompt_handler(handler)
    await server._serve_stream(FakeBi(hello_bytes("blobs-in")), NODE_A)

    bi = FakeBi(blob_prompt_bytes())
    send = StoppableSend()
    bi._send = send
    task = asyncio.create_task(server._serve_stream(bi, NODE_A))
    await asyncio.wait_for(started.wait(), timeout=2)
    send.stop()
    await asyncio.wait_for(task, timeout=2)
    await asyncio.wait_for(cleaned.wait(), timeout=2)

    assert invoked == []
    assert server._sessions == {}
    assert server._upload_reservations == set()
    assert send.frames() == []
