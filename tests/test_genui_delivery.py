"""Generative-UI feature negotiation, gating, and consent tests."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import gateway_adapter
import transport

NODE_A = "a" * 64
NODE_B = "b" * 64


def _encode(obj) -> bytes:
    return json.dumps(obj).encode("utf-8") + b"\n"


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
    def __init__(self, payload: bytes) -> None:
        self.payload = payload

    async def read(self, size_limit: int) -> bytes:
        if not self.payload:
            return b""
        if self.payload is None:
            return b""
        data, self.payload = self.payload[:size_limit], self.payload[size_limit:]
        return data


class FakeBi:
    def __init__(self, payload: bytes = b"") -> None:
        self._send = FakeSend()
        self._recv = FakeRecv(payload)

    def send(self) -> FakeSend:
        return self._send

    def recv(self) -> FakeRecv:
        return self._recv

    def frames(self) -> list[dict]:
        return self._send.frames()


def _make_server(tmp_path, handler=None, *, allow_ids=(NODE_A,), **kwargs):
    path = tmp_path / "allowlist.json"
    path.write_text(
        json.dumps({"allowed_node_ids": list(allow_ids)}), encoding="utf-8"
    )
    path.chmod(0o600)
    server = transport.ChannelServer(
        key_store=transport.NodeKeyStore(path=tmp_path / "node.key"),
        allowlist=transport.Allowlist(path=path, env_reader=lambda: ""),
        prompt_handler=handler,
        **kwargs,
    )
    return server


def _hello(*features: str) -> FakeBi:
    return FakeBi(
        _encode({"type": "hello", "protocol": 3, "features": list(features)})
    )


class QueueConnection:
    def __init__(self) -> None:
        self.queue: asyncio.Queue = asyncio.Queue()

    async def accept_bi(self):
        return await self.queue.get()


async def _wait_until(predicate, timeout: float = 2.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("condition was not met in time")


async def test_feature_activation_is_mutual_and_revoked_on_last_close(tmp_path):
    server = _make_server(tmp_path, allow_ids=(NODE_A, NODE_B))
    server._endpoint = object()
    connection_a = QueueConnection()
    connection_c = QueueConnection()
    connection_b = QueueConnection()
    serve_a = asyncio.create_task(server._serve_connection(connection_a, NODE_A))
    serve_c = asyncio.create_task(server._serve_connection(connection_c, NODE_A))
    serve_b = asyncio.create_task(server._serve_connection(connection_b, NODE_B))
    try:
        hello_a = _hello("generative-ui", "ui-control")
        hello_c = _hello("generative-ui", "ui-control")
        connection_a.queue.put_nowait(hello_a)
        connection_c.queue.put_nowait(hello_c)
        await _wait_until(
            lambda: hello_a.frames()
            and hello_a.frames()[-1].get("type") == "hello"
            and hello_c.frames()
            and hello_c.frames()[-1].get("type") == "hello"
        )
        assert server._active_features(NODE_A) == frozenset(
            {"generative-ui", "ui-control"}
        )

        # Client-only features the server does not offer (and entries past the
        # 64-feature read bound) are ignored.
        hello_b = _hello(
            *(["unknown"] * 64), "generative-ui", "ui-control", "models"
        )
        connection_b.queue.put_nowait(hello_b)
        await _wait_until(lambda: hello_b.frames())
        assert hello_b.frames()[-1]["type"] == "hello"
        assert server._active_features(NODE_B) == frozenset()

        # Closing one advertising connection keeps the feature active.
        serve_c.cancel()
        await asyncio.gather(serve_c, return_exceptions=True)
        assert server._active_features(NODE_A) == frozenset(
            {"generative-ui", "ui-control"}
        )

        # Closing the last advertising connection revokes it.
        serve_a.cancel()
        await asyncio.gather(serve_a, return_exceptions=True)
        assert server._active_features(NODE_A) == frozenset()
    finally:
        for task in (serve_a, serve_b, serve_c):
            task.cancel()
        stream_tasks = list(server._stream_tasks)
        for task in stream_tasks:
            task.cancel()
        await asyncio.gather(
            serve_a, serve_b, serve_c, *stream_tasks, return_exceptions=True
        )
        server._endpoint = None


async def test_prompt_features_require_advertising_hello(tmp_path):
    seen: list[tuple[frozenset[str], bool]] = []

    async def handler(session, text):
        delivered = await session.emit_tool("c1", "web_search", {"query": "q"})
        seen.append((session.negotiated_features, delivered))
        await session.append("hello")
        await session.finish()

    server = _make_server(tmp_path, handler, allow_ids=(NODE_A, NODE_B))
    hello = _hello("generative-ui", "ui-control")
    await server._serve_stream(hello, NODE_A)
    assert hello.frames()[-1]["type"] == "hello"

    advertised = FakeBi(_encode({"type": "prompt", "text": "hi"}))
    await server._serve_stream(advertised, NODE_A)
    fresh = FakeBi(_encode({"type": "prompt", "text": "hi"}))
    await server._serve_stream(fresh, NODE_B)

    assert seen == [
        (frozenset({"generative-ui", "ui-control"}), True),
        (frozenset(), False),
    ]
    assert [frame["type"] for frame in advertised.frames()] == [
        "start",
        "tool",
        "delta",
        "done",
    ]
    assert [frame["type"] for frame in fresh.frames()] == [
        "start",
        "delta",
        "done",
    ]
    assert "".join(
        frame["content"]
        for frame in fresh.frames()
        if frame["type"] == "delta"
    ) == "hello"


async def test_emit_tool_gates_ordinary_and_ui_frames():
    send = FakeSend()
    ui_control_only = transport.StreamSession(
        send,
        node_id=NODE_A,
        session_id="default",
        chat_id="chat",
        negotiated_features=frozenset({"ui-control"}),
    )
    await ui_control_only.start()
    assert await ui_control_only.emit_tool("c1", "web_search", {"query": "q"}) is False
    assert await ui_control_only.emit_tool(
        "c2", "present", {}, mode="present"
    ) is True

    send_ui = FakeSend()
    generative_ui_only = transport.StreamSession(
        send_ui,
        node_id=NODE_A,
        session_id="default",
        chat_id="chat",
        negotiated_features=frozenset({"generative-ui"}),
    )
    await generative_ui_only.start()
    assert await generative_ui_only.emit_tool(
        "c1", "web_search", {"query": "q"}
    ) is True
    assert await generative_ui_only.emit_tool(
        "c2", "present", {}, mode="present"
    ) is False
    await generative_ui_only.append("plain")
    await generative_ui_only.finish()

    assert [frame["type"] for frame in send_ui.frames()] == [
        "start",
        "tool",
        "delta",
        "done",
    ]
    assert send_ui.frames()[2] == {"type": "delta", "content": "plain"}


async def test_ui_control_frames_without_ui_control_are_dropped():
    send = FakeSend()
    session = transport.StreamSession(
        send,
        node_id=NODE_A,
        session_id="default",
        chat_id="chat",
        negotiated_features=frozenset({"generative-ui"}),
    )
    await session.start()
    assert await session.emit_tool_wait("r1", "c1", "prompt_user") is False
    assert await session.emit_tool_result("r1", "c1", "prompt_user") is False
    assert [frame["type"] for frame in send.frames()] == ["start"]

    send_ui = FakeSend()
    accepted = transport.StreamSession(
        send_ui,
        node_id=NODE_A,
        session_id="default",
        chat_id="chat",
        negotiated_features=frozenset({"ui-control"}),
    )
    await accepted.start()
    assert await accepted.emit_tool_wait("r1", "c1", "prompt_user") is True
    assert await accepted.emit_tool_result("r1", "c1", "prompt_user") is True


async def test_pending_call_without_ui_control_resolves_without_frames(tmp_path):
    path = tmp_path / "allowlist.json"
    path.write_text(
        json.dumps({"allowed_node_ids": [NODE_A]}), encoding="utf-8"
    )
    path.chmod(0o600)
    service = gateway_adapter.ChannelService(
        key_store=transport.NodeKeyStore(tmp_path / "key"),
        allowlist=transport.Allowlist(path=path, env_reader=lambda: ""),
    )
    send = FakeSend()
    session = transport.StreamSession(
        send,
        node_id=NODE_A,
        session_id="default",
        chat_id=transport.make_chat_id(NODE_A, "default"),
    )
    service.bind_ui_session(session)
    await session.start()

    result = await service.wait_ui_call(
        "prompt_user",
        {"question": "ok?"},
        {"session_id": session.chat_id, "tool_call_id": "c1"},
    )

    assert json.loads(result) == {"ok": False, "error": "frame_rejected"}
    assert [frame["type"] for frame in send.frames()] == ["start"]
    assert service.ui_call_count(session) == 0


GOLDEN_FIXTURE = Path(__file__).parent / "fixtures" / "genui_turn.jsonl"


async def test_canonical_genui_turn_matches_golden_fixture():
    send = FakeSend()
    session = transport.StreamSession(
        send,
        node_id=NODE_A,
        session_id="canonical",
        chat_id="chat",
        negotiated_features=frozenset({"generative-ui", "ui-control"}),
    )
    await session.start()
    assert await session.emit_tool(
        "call-present",
        "present",
        {"components": [{"_type": "Text", "value": "Hello"}]},
        mode="present",
    ) is True
    await session.append("Here is your UI.")
    assert await session.emit_tool(
        "call-prompt",
        "prompt_user",
        {
            "question": "Continue?",
            "components": [{"_type": "Text", "value": "Continue?"}],
        },
        mode="prompt_user",
        request_id="req-prompt",
    ) is True
    assert await session.emit_tool_wait(
        "req-prompt", "call-prompt", "prompt_user"
    ) is True
    answer = transport.parse_ui_response(
        _encode(
            {
                "type": "ui_response",
                "request_id": "req-prompt",
                "tool_call_id": "call-prompt",
                "response_type": "answer",
                "payload": {"value": "yes"},
            }
        )
    )
    assert answer is not None
    assert await session.emit_tool_result(
        "req-prompt", "call-prompt", "prompt_user"
    ) is True
    assert await session.emit_tool(
        "call-render",
        "render_spec",
        {"spec": {"root": "Card"}},
        mode="render_spec",
        request_id="req-render",
    ) is True
    assert await session.emit_tool_wait(
        "req-render", "call-render", "render_spec"
    ) is True
    validation = transport.parse_ui_response(
        _encode(
            {
                "type": "ui_response",
                "request_id": "req-render",
                "tool_call_id": "call-render",
                "response_type": "spec_validation",
                "payload": {"ok": True},
            }
        )
    )
    assert validation is not None
    assert await session.emit_tool_result(
        "req-render", "call-render", "render_spec"
    ) is True
    await session.finish(
        {
            "schema": 1,
            "generated_at": "2026-12-13T00:00:00.000Z",
            "latency_ms": 5,
        }
    )

    expected = [
        json.loads(line)
        for line in GOLDEN_FIXTURE.read_text(encoding="utf-8").splitlines()
        if line
    ]
    assert send.frames() == expected


async def test_ui_response_is_correlated_only_under_ui_control(tmp_path):
    received = []

    async def handler(session, text):
        await asyncio.sleep(0.01)
        await session.finish()

    server = _make_server(tmp_path, handler, allow_ids=(NODE_A, NODE_B))
    server.on_ui_response = lambda session, frame: received.append(frame)
    response = {
        "type": "ui_response",
        "request_id": "r1",
        "tool_call_id": "c1",
        "response_type": "answer",
        "payload": {"value": "yes"},
    }
    await server._serve_stream(_hello("ui-control"), NODE_A)

    with_control = FakeBi(
        _encode({"type": "prompt", "text": "hi"}) + _encode(response)
    )
    await server._serve_stream(with_control, NODE_A)
    assert received == [response]

    without_control = FakeBi(
        _encode({"type": "prompt", "text": "hi"}) + _encode(response)
    )
    await server._serve_stream(without_control, NODE_B)
    assert received == [response]
    assert without_control.frames()[-1] == {"type": "done"}
