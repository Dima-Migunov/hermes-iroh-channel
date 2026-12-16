"""Protocol-4 UI control frame and lifecycle tests."""

from __future__ import annotations

import asyncio
import json
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import transport


def _encode(obj) -> bytes:
    return json.dumps(obj).encode("utf-8") + b"\n"


def test_protocol4_constants():
    assert transport.ALPN == b"iroh-channel/3"
    assert transport.HELLO_PROTOCOL == 4
    assert transport.HELLO_FEATURES == ("attachments", "generative-ui", "ui-control")


def test_parse_hello_protocol4():
    frame = transport.parse_hello(
        _encode({"type": "hello", "protocol": 4})
    )
    assert frame == {
        "type": "hello",
        "protocol": 4,
        "features": ["attachments", "generative-ui", "ui-control"],
    }


@pytest.mark.parametrize("protocol", [1, 2, 3])
def test_parse_hello_rejects_unsupported_protocol(protocol):
    with pytest.raises(transport.PromptError):
        transport.parse_hello(_encode({"type": "hello", "protocol": protocol}))


def test_ui_frame_limit_is_256kib():
    assert transport.MAX_UI_FRAME_BYTES == 256 * 1024
    assert transport.MAX_TOOL_FRAME_BYTES == 16 * 1024


def test_ui_tool_frame_carries_mode_and_request():
    frame = transport.ui_tool_frame(
        "call-1",
        "prompt_user",
        {"question": "ok?"},
        mode="prompt_user",
        title="Confirm",
        display="inline",
        request_id="req-1",
    )
    assert frame["type"] == "tool"
    assert frame["mode"] == "prompt_user"
    assert frame["title"] == "Confirm"
    assert frame["display"] == "inline"
    assert frame["request_id"] == "req-1"
    assert frame["id"] == "call-1"
    assert len(transport.encode_frame(frame)) <= transport.MAX_UI_FRAME_BYTES


def test_ui_tool_frame_allows_256kib():
    big = "x" * (200 * 1024)
    frame = transport.ui_tool_frame(
        "c", "render_spec", {"data": big}, mode="render_spec", request_id="r"
    )
    assert frame is not None
    assert len(transport.encode_frame(frame)) <= transport.MAX_UI_FRAME_BYTES


def test_ui_tool_frame_oversized_marked_truncated_or_dropped():
    big = "x" * (300 * 1024)
    frame = transport.ui_tool_frame(
        "c", "render_spec", {"data": big}, mode="render_spec", request_id="r"
    )
    assert frame is None or (
        len(transport.encode_frame(frame)) <= transport.MAX_UI_FRAME_BYTES
        and frame.get("truncated") is True
    )


def test_tool_wait_and_result_frames():
    wait = transport.tool_wait_frame("req-1", "call-1", "prompt_user")
    assert wait == {
        "type": "tool_wait",
        "request_id": "req-1",
        "tool_call_id": "call-1",
        "mode": "prompt_user",
    }
    result = transport.tool_result_frame("req-1", "call-1", "prompt_user")
    assert result["type"] == "tool_result"
    assert result["request_id"] == "req-1"
    assert result["tool_call_id"] == "call-1"
    # Byte-exact wire pin: key order and separators are part of the contract.
    assert transport.encode_frame(wait) == (
        b'{"type":"tool_wait","request_id":"req-1","tool_call_id":"call-1",'
        b'"mode":"prompt_user"}\n'
    )
    assert transport.encode_frame(result) == (
        b'{"type":"tool_result","request_id":"req-1",'
        b'"tool_call_id":"call-1","mode":"prompt_user"}\n'
    )


def test_parse_ui_response_valid():
    raw = _encode(
        {
            "type": "ui_response",
            "request_id": "req-1",
            "tool_call_id": "call-1",
            "response_type": "answer",
            "payload": {"value": "yes"},
        }
    )
    frame = transport.parse_ui_response(raw)
    assert frame == {
        "type": "ui_response",
        "request_id": "req-1",
        "tool_call_id": "call-1",
        "response_type": "answer",
        "payload": {"value": "yes"},
    }


@pytest.mark.parametrize(
    "payload",
    [
        b"not json",
        _encode({"type": "ui_response", "request_id": "", "tool_call_id": "c",
                 "response_type": "answer", "payload": {}}),
        _encode({"type": "ui_response", "request_id": "r", "tool_call_id": "",
                 "response_type": "answer", "payload": {}}),
        _encode({"type": "ui_response", "request_id": "r", "tool_call_id": "c",
                 "response_type": "nope", "payload": {}}),
        _encode({"type": "ui_response", "request_id": "r", "tool_call_id": "c",
                 "response_type": "answer", "payload": []}),
        _encode({"type": "ui_response", "request_id": "r", "tool_call_id": "c",
                 "response_type": "answer"}),
        _encode({"type": "other", "request_id": "r", "tool_call_id": "c",
                 "response_type": "answer", "payload": {}}),
    ],
)
def test_parse_ui_response_malformed_returns_none(payload):
    assert transport.parse_ui_response(payload) is None


def test_prompt_heartbeat_is_an_ignored_control_frame():
    assert transport.parse_ui_response(b'{"type":"ping"}\n') is None


def test_parse_ui_response_oversized_returns_none():
    raw = _encode(
        {
            "type": "ui_response",
            "request_id": "r",
            "tool_call_id": "c",
            "response_type": "answer",
            "payload": {"x": "y" * (300 * 1024)},
        }
    )
    assert transport.parse_ui_response(raw) is None


class _FakeSend:
    def __init__(self):
        self.chunks = []
        self.closed = False

    async def write_all(self, data):
        self.chunks.append(data)

    async def finish(self):
        self.closed = True

    def frames(self):
        return [json.loads(chunk) for chunk in self.chunks]


class _EofRecv:
    def __init__(self, payload):
        self.payload = payload

    async def read(self, size_limit):
        if not self.payload:
            return b""
        data, self.payload = self.payload[:size_limit], self.payload[size_limit:]
        return data


class _FakeBi:
    def __init__(self, payload):
        self._send = _FakeSend()
        self._recv = _EofRecv(payload)

    def send(self):
        return self._send

    def recv(self):
        return self._recv


def _make_server(tmp_path, handler, **kwargs):
    return transport.ChannelServer(
        key_store=transport.NodeKeyStore(tmp_path / "key"),
        allowlist=_allowlist(tmp_path),
        prompt_handler=handler,
        **kwargs,
    )


def _allowlist(tmp_path):
    allowlist = transport.Allowlist(path=tmp_path / "allowlist.json")
    allowlist._file_entries = frozenset({NODE})
    allowlist._loaded = True
    return allowlist


NODE = "a" * 64


async def _advertise(server, *features):
    hello = _FakeBi(
        _encode({"type": "hello", "protocol": 4, "features": list(features)})
    )
    await server._serve_stream(hello, NODE)


async def test_control_reader_routes_ui_response_after_prompt(tmp_path):
    received = []
    server = _make_server(tmp_path, None)
    await _advertise(server, "ui-control")

    async def handler(session, text):
        await asyncio.sleep(0.01)
        await session.finish()

    server.set_prompt_handler(handler)
    server.on_ui_response = lambda session, frame: received.append(frame)
    response = _encode(
        {
            "type": "ui_response",
            "request_id": "r1",
            "tool_call_id": "c1",
            "response_type": "answer",
            "payload": {"value": "yes"},
        }
    )
    bi = _FakeBi(
        _encode({"type": "prompt", "text": "hi"}) + response
    )

    await server._serve_stream(bi, NODE)

    assert received == [
        {
            "type": "ui_response",
            "request_id": "r1",
            "tool_call_id": "c1",
            "response_type": "answer",
            "payload": {"value": "yes"},
        }
    ]
    assert bi._send.frames()[-1] == {"type": "done"}


async def test_control_reader_ignores_unknown_and_malformed_frames(tmp_path):
    received = []
    server = _make_server(tmp_path, None)
    await _advertise(server, "ui-control")

    async def handler(session, text):
        await asyncio.sleep(0.01)
        await session.finish()

    server.set_prompt_handler(handler)
    server.on_ui_response = lambda session, frame: received.append(frame)
    bi = _FakeBi(
        _encode({"type": "prompt", "text": "hi"})
        + b'{"type":"other"}\n'
        + b"not json\n"
        + b'{"type":"ui_response"}\n'
    )

    await server._serve_stream(bi, NODE)

    assert received == []
    assert bi._send.frames()[-1] == {"type": "done"}


class _FakeUISession:
    def __init__(self, chat_id="node:default"):
        self.chat_id = chat_id
        self.session_id = chat_id.split(":")[-1]
        self.node_id = NODE
        self.terminal = False
        self.cancelled = False
        self.frames = []

    async def emit_tool(self, tool_id, name, arguments, **kwargs):
        self.frames.append(("tool", tool_id, name, kwargs))
        return True

    async def emit_tool_wait(self, request_id, tool_call_id, mode):
        self.frames.append(("wait", request_id, tool_call_id, mode))
        return True

    async def emit_tool_result(self, request_id, tool_call_id, mode):
        self.frames.append(("result", request_id, tool_call_id, mode))
        return True


def _service(tmp_path):
    import gateway_adapter

    return gateway_adapter.ChannelService(
        key_store=transport.NodeKeyStore(tmp_path / "key"),
        allowlist=_allowlist(tmp_path),
    )


def test_ui_session_and_announcement_state_are_thread_safe(tmp_path):
    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session)
    previous_interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        barrier = threading.Barrier(3)
        errors = []

        def churn():
            barrier.wait()
            try:
                for _ in range(2000):
                    service.unbind_ui_session(session)
                    service.bind_ui_session(session)
            except Exception as exc:  # pragma: no cover - only on a regression
                errors.append(exc)

        def lookup():
            barrier.wait()
            try:
                for _ in range(2000):
                    service.find_ui_session("missing")
            except Exception as exc:  # pragma: no cover - only on a regression
                errors.append(exc)

        threads = [threading.Thread(target=churn), threading.Thread(target=lookup)]
        for thread in threads:
            thread.start()
        barrier.wait()
        for thread in threads:
            thread.join()
        assert errors == []

        for index in range(100):
            results = []
            start = threading.Barrier(3)

            def announce(key=f"key-{index}"):
                start.wait()
                results.append(service.mark_tool_announced("chat", key))

            threads = [threading.Thread(target=announce) for _ in range(2)]
            for thread in threads:
                thread.start()
            start.wait()
            for thread in threads:
                thread.join()
            assert results.count(True) == 1
    finally:
        sys.setswitchinterval(previous_interval)


async def test_pending_registry_caps_calls_per_stream(tmp_path):
    import gateway_adapter

    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session)
    pending = [
        service.begin_ui_call(session, session.chat_id, f"c{index}", "prompt_user")
        for index in range(gateway_adapter.UI_PENDING_MAX_PER_STREAM)
    ]

    assert all(item is not None for item in pending)
    assert (
        service.begin_ui_call(session, session.chat_id, "overflow", "prompt_user")
        is None
    )


async def test_duplicate_and_cross_stream_responses_are_ignored(tmp_path):
    service = _service(tmp_path)
    session = _FakeUISession("node:one")
    other = _FakeUISession("node:two")
    service.bind_ui_session(session)
    pending = service.begin_ui_call(session, session.chat_id, "c1", "prompt_user")

    response = {
        "type": "ui_response",
        "request_id": pending.request_id,
        "tool_call_id": "c1",
        "response_type": "answer",
        "payload": {"value": "yes"},
    }
    assert service.resolve_ui_response(other, response) is False
    assert service.resolve_ui_response(session, response) is True
    assert service.resolve_ui_response(session, response) is False
    assert pending.future.result() == {"value": "yes"}


async def test_deferred_tool_result_write_is_held_until_it_runs(tmp_path):
    import gc

    import gateway_adapter

    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session)
    gate = asyncio.Event()
    written = []

    async def blocked_emit(request_id, tool_call_id, mode):
        await gate.wait()
        written.append((request_id, tool_call_id, mode))
        return True

    session.emit_tool_result = blocked_emit
    pending = service.begin_ui_call(session, session.chat_id, "c1", "prompt_user")

    assert service.resolve_ui_response(
        session,
        {
            "request_id": pending.request_id,
            "tool_call_id": "c1",
            "response_type": "answer",
            "payload": {"value": "yes"},
        },
    ) is True

    # Drop every local reference and collect: the frame write must still be
    # held by the service, not only by the loop's weak task reference.
    gc.collect()
    assert written == []
    assert len(gateway_adapter._DEFERRED_UI_WRITES) == 1

    gate.set()
    for _ in range(5):
        await asyncio.sleep(0)

    assert written == [(pending.request_id, "c1", "prompt_user")]
    assert gateway_adapter._DEFERRED_UI_WRITES == set()


async def test_wrong_response_type_does_not_resolve(tmp_path):
    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session)
    pending = service.begin_ui_call(session, session.chat_id, "c1", "render_spec")

    assert service.resolve_ui_response(
        session,
        {
            "request_id": pending.request_id,
            "tool_call_id": "c1",
            "response_type": "answer",
            "payload": {},
        },
    ) is False
    assert pending.future.done() is False


async def test_wait_ui_call_returns_answer_and_emits_lifecycle_frames(tmp_path):
    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session)
    task = asyncio.create_task(
        service.wait_ui_call(
            "prompt_user",
            {"question": "ok?"},
            {"session_id": session.chat_id, "tool_call_id": "c1"},
        )
    )
    await asyncio.sleep(0)
    wait_frame = next(frame for frame in session.frames if frame[0] == "wait")

    assert service.resolve_ui_response(
        session,
        {
            "request_id": wait_frame[1],
            "tool_call_id": "c1",
            "response_type": "answer",
            "payload": {"value": "yes"},
        },
    )
    result = await asyncio.wait_for(task, timeout=1)
    await asyncio.sleep(0)

    assert json.loads(result) == {"value": "yes"}
    assert [frame[0] for frame in session.frames].count("tool") == 1
    assert [frame[0] for frame in session.frames].count("wait") == 1
    assert [frame[0] for frame in session.frames].count("result") == 1


async def test_wait_ui_call_timeout_returns_bounded_result(tmp_path, monkeypatch):
    import gateway_adapter

    monkeypatch.setattr("hermes_channel_common.ui_sessions.UI_PENDING_TIMEOUT", 0.01)
    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session)

    result = await service.wait_ui_call(
        "render_spec",
        {"spec": {}},
        {"session_id": session.chat_id, "tool_call_id": "c1"},
    )

    assert json.loads(result) == {"ok": False, "error": "timeout"}
    assert service.ui_call_count(session) == 0


async def test_cancel_session_resolves_pending_call(tmp_path):
    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session)
    task = asyncio.create_task(
        service.wait_ui_call(
            "prompt_user",
            {"question": "ok?"},
            {"session_id": session.chat_id, "tool_call_id": "c1"},
        )
    )
    await asyncio.sleep(0)

    service.cancel_session_ui_calls(session)
    result = await asyncio.wait_for(task, timeout=1)

    assert json.loads(result) == {"ok": False, "error": "cancelled"}
    assert service.ui_call_count(session) == 0


async def test_present_ui_announces_once_without_waiting(tmp_path):
    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session)
    context = {"session_id": session.chat_id, "tool_call_id": "c1"}

    await service.present_ui({"components": [{"_type": "Text", "value": "hi"}]}, context)
    await service.present_ui({"components": []}, context)

    tools = [frame for frame in session.frames if frame[0] == "tool"]
    assert len(tools) == 1
    assert tools[0][3]["mode"] == "present"
    assert not any(frame[0] == "wait" for frame in session.frames)


def test_contract_loader_fails_closed(tmp_path):
    import tools as iroh_tools

    assert iroh_tools.load_ui_contract() is not None
    assert iroh_tools.load_ui_contract(tmp_path) is None


async def test_render_spec_returns_validation_feedback(tmp_path):
    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session)
    task = asyncio.create_task(
        service.wait_ui_call(
            "render_spec",
            {"spec": {"root": "Card"}},
            {"session_id": session.chat_id, "tool_call_id": "c1"},
        )
    )
    await asyncio.sleep(0)
    wait_frame = next(frame for frame in session.frames if frame[0] == "wait")

    assert service.resolve_ui_response(
        session,
        {
            "request_id": wait_frame[1],
            "tool_call_id": "c1",
            "response_type": "spec_validation",
            "payload": {"ok": False, "issues": ["unknown component"], "feedback": "fix root"},
        },
    )
    result = json.loads(await asyncio.wait_for(task, timeout=1))

    assert result["ok"] is False
    assert result["issues"] == ["unknown component"]


def test_registration_fails_closed_when_contract_is_invalid(tmp_path, monkeypatch):
    import tools as iroh_tools

    class Context:
        manifest = object()

        def register_tool(self, **kwargs):
            raise AssertionError("UI tool must not register")

    monkeypatch.setattr(iroh_tools, "UI_CONTRACT_DIR", tmp_path)
    monkeypatch.setattr(iroh_tools, "_contract", None)

    assert iroh_tools.register_tools(Context()) is False


async def test_present_handler_schedules_announcement_inside_loop(tmp_path, monkeypatch):
    import tools as iroh_tools

    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session)
    monkeypatch.setattr(iroh_tools, "_service", service)

    result = iroh_tools._present(
        {"components": []},
        session_id=session.chat_id,
        tool_call_id="c1",
    )
    await asyncio.sleep(0)

    assert result == '{"ok":true,"status":"presented"}'
    assert [frame for frame in session.frames if frame[0] == "tool"]


async def test_present_task_is_retained_until_completion(tmp_path, monkeypatch):
    import tools as iroh_tools

    release = asyncio.Event()

    class BlockingService:
        async def present_ui(self, arguments, context):
            await release.wait()
            return ""

    monkeypatch.setattr(iroh_tools, "_service", BlockingService())
    monkeypatch.setattr(iroh_tools, "_present_tasks", set())

    result = iroh_tools._present({"components": []})
    await asyncio.sleep(0)

    assert result == '{"ok":true,"status":"presented"}'
    assert len(iroh_tools._present_tasks) == 1
    task = next(iter(iroh_tools._present_tasks))
    assert not task.done()

    release.set()
    await asyncio.wait_for(task, timeout=1)
    await asyncio.sleep(0)

    assert iroh_tools._present_tasks == set()
async def test_hermes_session_alias_finds_the_active_stream(tmp_path):
    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session, "hermes-123")

    assert service.find_ui_session("hermes-123") is session
    service.unbind_ui_session(session)
    assert service.find_ui_session("hermes-123") is None
    assert service.find_ui_session(session.chat_id) is None


async def test_wait_ui_call_accepts_hermes_alias_and_conversation_id(tmp_path):
    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session, "hermes-123")

    task = asyncio.create_task(
        service.wait_ui_call(
            "prompt_user",
            {"question": "ok?"},
            {"session_id": "hermes-123", "tool_call_id": "c1"},
        )
    )
    await asyncio.sleep(0)
    wait_frame = next(frame for frame in session.frames if frame[0] == "wait")
    assert service.resolve_ui_response(
        session,
        {
            "request_id": wait_frame[1],
            "tool_call_id": "c1",
            "response_type": "answer",
            "payload": {"value": "yes"},
        },
    )
    result = await asyncio.wait_for(task, timeout=1)
    assert json.loads(result) == {"value": "yes"}


async def test_mismatched_session_uses_the_single_live_stream(tmp_path):
    service = _service(tmp_path)
    session = _FakeUISession()
    service.bind_ui_session(session)

    task = asyncio.create_task(
        service.wait_ui_call(
            "prompt_user",
            {"question": "ok?"},
            {"session_id": "different-hermes-id", "tool_call_id": "c1"},
        )
    )
    await asyncio.sleep(0)
    wait_frame = next(frame for frame in session.frames if frame[0] == "wait")
    assert service.resolve_ui_response(
        session,
        {
            "request_id": wait_frame[1],
            "tool_call_id": "c1",
            "response_type": "answer",
            "payload": {"value": "yes"},
        },
    )
    result = await asyncio.wait_for(task, timeout=1)
    assert json.loads(result) == {"value": "yes"}


async def test_mismatched_session_fails_closed_when_several_are_live(tmp_path):
    service = _service(tmp_path)
    first = _FakeUISession("node:one")
    second = _FakeUISession("node:two")
    service.bind_ui_session(first)
    service.bind_ui_session(second)

    result = await service.wait_ui_call(
        "prompt_user",
        {"question": "ok?"},
        {"session_id": "different-hermes-id", "tool_call_id": "c1"},
    )

    assert json.loads(result) == {"ok": False, "error": "no_active_stream"}
    assert first.frames == []
    assert second.frames == []


def test_hermes_session_id_reads_the_adapter_store():
    import gateway_adapter

    class Store:
        def peek_session_id(self, key):
            assert key == "session-key"
            return "hermes-123"

    class Adapter:
        _session_store = Store()

        def _source_session_key(self, source):
            assert source == "source"
            return "session-key"

    assert gateway_adapter._hermes_session_id(Adapter(), "source") == "hermes-123"
    assert gateway_adapter._hermes_session_id(object(), "source") == ""

