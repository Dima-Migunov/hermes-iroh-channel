"""Session deletion: request parsing, stream dispatch, adapter handler."""

from __future__ import annotations

import json
import sys
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import gateway_adapter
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


class EofRecv:
    def __init__(self, payload: bytes) -> None:
        self.payload = payload

    async def read(self, size_limit: int) -> bytes:
        if not self.payload:
            return b""
        data, self.payload = self.payload[:size_limit], self.payload[size_limit:]
        return data


class FakeBi:
    def __init__(self, payload: bytes) -> None:
        self._recv = EofRecv(payload)
        self._send = FakeSend()

    def recv(self) -> EofRecv:
        return self._recv

    def send(self) -> FakeSend:
        return self._send

    def frames(self) -> list[dict]:
        return self._send.frames()


def make_server(tmp_path, **kwargs) -> transport.ChannelServer:
    path = tmp_path / "allowlist.json"
    path.write_text(
        json.dumps({"allowed_node_ids": [NODE_A]}), encoding="utf-8"
    )
    path.chmod(0o600)
    return transport.ChannelServer(
        key_store=transport.NodeKeyStore(path=tmp_path / "node.key"),
        allowlist=transport.Allowlist(path=path, env_reader=lambda: ""),
        **kwargs,
    )


def delete_line(session_id="conv-1") -> bytes:
    return json.dumps(
        {"type": "delete_session", "session_id": session_id}
    ).encode() + b"\n"


def prompt_line(text: str = "hi") -> bytes:
    payload = {"type": "prompt", "session_id": "default", "text": text}
    return json.dumps(payload).encode() + b"\n"


def delete_handler(result=True):
    calls: list[tuple[str, str]] = []

    async def handler(node_id: str, session_id: str) -> bool:
        calls.append((node_id, session_id))
        if isinstance(result, Exception):
            raise result
        return result

    handler.calls = calls
    return handler


# --------------------------------------------------------------------------- #
# Request parsing
# --------------------------------------------------------------------------- #


def test_delete_request_uses_the_given_session_id():
    assert transport.parse_delete_request(delete_line("conv-1")) == "conv-1"


@pytest.mark.parametrize(
    "payload",
    [
        {"type": "delete_session"},
        {"type": "delete_session", "session_id": None},
        {"type": "delete_session", "session_id": ""},
        {"type": "delete_session", "session_id": "   "},
        {"type": "delete_session", "session_id": 7},
    ],
)
def test_delete_request_requires_a_session_id(payload):
    raw = json.dumps(payload).encode() + b"\n"

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_delete_request(raw)

    assert excinfo.value.code == transport.ERR_INVALID_PROMPT


@pytest.mark.parametrize(
    "session_id",
    ["../bad", "a/b", "dot..dot", "has space", "x" * 129, "line\nbreak"],
)
def test_delete_request_rejects_invalid_session_ids(session_id):
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_delete_request(delete_line(session_id))

    assert excinfo.value.code == transport.ERR_INVALID_PROMPT


@pytest.mark.parametrize(
    "raw",
    [
        b'{"type":"prompt","text":"hi"}\n',
        b'{"type":"models"}\n',
        b'{"type":"hello","protocol":4}\n',
    ],
)
def test_non_delete_frames_are_not_claimed_by_the_parser(raw):
    assert transport.parse_delete_request(raw) is None


def test_oversized_delete_request_is_rejected():
    raw = (
        b'{"type":"delete_session","session_id":"'
        + b"a" * transport.MAX_PROMPT_BYTES
        + b'"}\n'
    )

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_delete_request(raw)

    assert excinfo.value.code == transport.ERR_PROMPT_TOO_LARGE


# --------------------------------------------------------------------------- #
# Hello feature
# --------------------------------------------------------------------------- #


def test_hello_advertises_session_delete_only_when_available():
    plain = transport.parse_hello(b'{"type":"hello","protocol":4}\n')
    with_delete = transport.parse_hello(
        b'{"type":"hello","protocol":4}\n', session_delete=True
    )

    assert transport.SESSION_DELETE_FEATURE == "session-delete"
    assert "session-delete" not in plain["features"]
    assert with_delete["features"] == [
        "attachments",
        "generative-ui",
        "ui-control",
        "session-delete",
    ]


async def test_server_hello_advertises_session_delete_only_with_a_handler(
    tmp_path,
):
    server = make_server(tmp_path)

    plain = FakeBi(b'{"type":"hello","protocol":4}\n')
    await server._serve_stream(plain, NODE_A)
    assert "session-delete" not in plain.frames()[0]["features"]

    server.session_delete_handler = delete_handler()
    featured = FakeBi(b'{"type":"hello","protocol":4}\n')
    await server._serve_stream(featured, NODE_A)
    assert featured.frames()[0]["features"] == [
        "attachments",
        "generative-ui",
        "ui-control",
        "session-delete",
    ]


# --------------------------------------------------------------------------- #
# Stream dispatch
# --------------------------------------------------------------------------- #


async def test_server_deletes_and_reports_the_result(tmp_path):
    server = make_server(tmp_path)
    handler = delete_handler(True)
    server.session_delete_handler = handler

    bi = FakeBi(delete_line("conv-1"))
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "delete_session", "session_id": "conv-1", "deleted": True}
    ]
    assert bi._send.closed is True
    assert handler.calls == [(NODE_A, "conv-1")]
    assert server._sessions == {}


async def test_server_reports_false_for_an_unknown_session(tmp_path):
    server = make_server(tmp_path)
    server.session_delete_handler = delete_handler(False)

    bi = FakeBi(delete_line("missing"))
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "delete_session", "session_id": "missing", "deleted": False}
    ]


async def test_server_refuses_a_busy_session(tmp_path):
    server = make_server(tmp_path)
    handler = delete_handler(True)
    server.session_delete_handler = handler
    session = transport.StreamSession(
        FakeSend(),
        node_id=NODE_A,
        session_id="conv-1",
        chat_id=transport.make_chat_id(NODE_A, "conv-1"),
    )
    await session.start()
    server._sessions[session.chat_id] = session

    bi = FakeBi(delete_line("conv-1"))
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_SESSION_BUSY}
    ]
    assert handler.calls == []
    assert server._sessions[session.chat_id] is session


async def test_server_rejects_an_invalid_delete_request(tmp_path):
    server = make_server(tmp_path)
    handler = delete_handler(True)
    server.session_delete_handler = handler

    bi = FakeBi(delete_line("../bad"))
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_INVALID_PROMPT}
    ]
    assert handler.calls == []


async def test_server_reports_unavailable_without_a_handler(tmp_path):
    server = make_server(tmp_path)

    bi = FakeBi(delete_line())
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {
            "type": "error",
            "message": transport.ERR_SESSION_DELETE_UNAVAILABLE,
        }
    ]
    assert bi._send.closed is True


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (RuntimeError("secret"), transport.ERR_INTERNAL),
        (
            transport.PromptError(transport.ERR_SESSION_BUSY),
            transport.ERR_SESSION_BUSY,
        ),
    ],
)
async def test_server_maps_delete_handler_errors(tmp_path, error, code):
    server = make_server(tmp_path)
    server.session_delete_handler = delete_handler(error)

    bi = FakeBi(delete_line())
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [{"type": "error", "message": code}]
    assert "secret" not in bi._send.chunks[0].decode()


async def test_delete_request_is_read_only_and_keeps_the_rate_limit(tmp_path):
    server = make_server(tmp_path, max_prompts_per_minute=1)
    server.session_delete_handler = delete_handler(True)
    invoked: list[str] = []

    async def prompt_handler(session, text):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(prompt_handler)

    for _ in range(3):
        delete_stream = FakeBi(delete_line())
        await server._serve_stream(delete_stream, NODE_A)
        assert delete_stream.frames()[0]["type"] == "delete_session"
        assert server._sessions == {}

    prompt_stream = FakeBi(prompt_line("hello"))
    await server._serve_stream(prompt_stream, NODE_A)

    assert invoked == ["hello"]
    assert prompt_stream.frames()[-1] == {"type": "done"}


async def test_unauthorized_delete_request_is_refused(tmp_path):
    server = make_server(tmp_path)
    handler = delete_handler(True)
    server.session_delete_handler = handler

    bi = FakeBi(delete_line())
    await server._serve_stream(bi, NODE_B)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_UNAUTHORIZED}
    ]
    assert handler.calls == []


# --------------------------------------------------------------------------- #
# Gateway adapter handler
# --------------------------------------------------------------------------- #


class FakeRoutingStore:
    def __init__(self, mapping: dict[str, str]) -> None:
        self.mapping = mapping
        self.removed: list[str] = []
        self.keys: list[str] = []
        self.row: object | None = object()
        self.persistence = SimpleNamespace(
            scope=SimpleNamespace(profile_dir=Path("/profile")),
            sessions=SimpleNamespace(get=lambda session_id: self.row),
        )

    def peek_session_id(self, key: str):
        return self.mapping.get(key)

    def remove_by_session_id(self, session_id: str) -> int:
        self.removed.append(session_id)
        return 1

    def _persistence_for_key(self, key: str):
        self.keys.append(key)
        return self.persistence


class FakeDeleteAdapter:
    def __init__(self, store: FakeRoutingStore) -> None:
        self._session_store = store
        self.sources: list[SimpleNamespace] = []

    def build_source(self, **kwargs):
        source = SimpleNamespace(**kwargs)
        self.sources.append(source)
        return source

    def _source_session_key(self, source) -> str:
        return "agent:main:iroh:dm:" + source.chat_id


def install_fake_gateway(monkeypatch, tmp_path, *, removed=True, error=None):
    calls = SimpleNamespace(
        deletes=[],
        threads=[],
        handle=SimpleNamespace(
            scope=SimpleNamespace(profile_dir=tmp_path)
        ),
    )

    def delete_session(store, session_id, sessions_dir):
        calls.threads.append(threading.get_ident())
        calls.deletes.append((store, session_id, sessions_dir))
        if error is not None:
            raise error
        return removed

    store_module = type(sys)("gateway.platforms.api_server_store")
    store_module.delete_session = delete_session
    constants_module = type(sys)("hermes_constants")
    constants_module.get_hermes_home = lambda: tmp_path
    for name, module in {
        "gateway": type(sys)("gateway"),
        "gateway.platforms": type(sys)("gateway.platforms"),
        "gateway.platforms.api_server_store": store_module,
        "hermes_constants": constants_module,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)
    return calls


def test_delete_handler_requires_routing_and_persistence_accessors(
    tmp_path, monkeypatch
):
    install_fake_gateway(monkeypatch, tmp_path)
    adapter = FakeDeleteAdapter(FakeRoutingStore({}))

    assert gateway_adapter.build_session_delete_handler(adapter) is not None

    adapter._session_store = SimpleNamespace(peek_session_id=lambda key: None)
    assert gateway_adapter.build_session_delete_handler(adapter) is None

    adapter._session_store = SimpleNamespace(
        peek_session_id=lambda key: None,
        remove_by_session_id=lambda session_id: 0,
    )
    assert gateway_adapter.build_session_delete_handler(adapter) is None

    adapter = FakeDeleteAdapter(FakeRoutingStore({}))
    adapter._source_session_key = None
    assert gateway_adapter.build_session_delete_handler(adapter) is None

    broken = type(sys)("gateway.platforms.api_server_store")
    monkeypatch.setitem(sys.modules, "gateway.platforms.api_server_store", broken)
    adapter = FakeDeleteAdapter(FakeRoutingStore({}))
    assert gateway_adapter.build_session_delete_handler(adapter) is None


async def test_delete_handler_removes_the_mapped_session_off_loop(
    tmp_path, monkeypatch
):
    calls = install_fake_gateway(monkeypatch, tmp_path)
    routing = FakeRoutingStore(
        {
            "agent:main:iroh:dm:"
            + transport.make_chat_id(NODE_A, "conv-1"): "hermes-1"
        }
    )
    routing.persistence = calls.handle
    adapter = FakeDeleteAdapter(routing)
    handler = gateway_adapter.build_session_delete_handler(adapter)
    main_thread = threading.get_ident()

    assert await handler(NODE_A, "conv-1") is True

    assert calls.deletes == [
        (calls.handle, "hermes-1", tmp_path / "sessions")
    ]
    assert routing.removed == ["hermes-1"]
    assert routing.keys == [
        "agent:main:iroh:dm:"
        + transport.make_chat_id(NODE_A, "conv-1")
    ]
    assert calls.threads and all(
        thread_id != main_thread for thread_id in calls.threads
    )


async def test_delete_handler_reports_an_unknown_pair_without_deleting(
    tmp_path, monkeypatch
):
    calls = install_fake_gateway(monkeypatch, tmp_path)
    adapter = FakeDeleteAdapter(FakeRoutingStore({}))
    handler = gateway_adapter.build_session_delete_handler(adapter)

    assert await handler(NODE_A, "missing") is False

    assert calls.deletes == []


async def test_delete_handler_drops_a_stale_route_when_the_row_is_gone(
    tmp_path, monkeypatch
):
    install_fake_gateway(monkeypatch, tmp_path, removed=False)
    routing = FakeRoutingStore(
        {
            "agent:main:iroh:dm:"
            + transport.make_chat_id(NODE_A, "conv-1"): "hermes-1"
        }
    )
    adapter = FakeDeleteAdapter(routing)
    handler = gateway_adapter.build_session_delete_handler(adapter)

    assert await handler(NODE_A, "conv-1") is False

    assert routing.removed == ["hermes-1"]


async def test_delete_handler_drops_the_route_after_a_post_delete_failure(
    tmp_path, monkeypatch
):
    install_fake_gateway(monkeypatch, tmp_path, error=RuntimeError("hook failed"))
    routing = FakeRoutingStore(
        {
            "agent:main:iroh:dm:"
            + transport.make_chat_id(NODE_A, "conv-1"): "hermes-1"
        }
    )
    routing.row = None
    adapter = FakeDeleteAdapter(routing)
    handler = gateway_adapter.build_session_delete_handler(adapter)

    with pytest.raises(RuntimeError):
        await handler(NODE_A, "conv-1")

    assert routing.removed == ["hermes-1"]


async def test_delete_handler_maps_a_write_guard_to_session_busy(
    tmp_path, monkeypatch
):
    class SessionWriteGuarded(RuntimeError):
        pass

    errors_module = type(sys)("persistence.core.errors")
    errors_module.SessionWriteGuarded = SessionWriteGuarded
    for name, module in {
        "persistence": type(sys)("persistence"),
        "persistence.core": type(sys)("persistence.core"),
        "persistence.core.errors": errors_module,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)
    install_fake_gateway(
        monkeypatch,
        tmp_path,
        error=SessionWriteGuarded("live turn"),
    )
    routing = FakeRoutingStore(
        {
            "agent:main:iroh:dm:"
            + transport.make_chat_id(NODE_A, "conv-1"): "hermes-1"
        }
    )
    adapter = FakeDeleteAdapter(routing)
    handler = gateway_adapter.build_session_delete_handler(adapter)

    with pytest.raises(transport.PromptError) as excinfo:
        await handler(NODE_A, "conv-1")

    assert excinfo.value.code == transport.ERR_SESSION_BUSY
    assert routing.removed == []


async def test_connect_advertises_session_delete_only_with_accessors(
    tmp_path, monkeypatch
):
    install_fake_gateway(monkeypatch, tmp_path)

    async def fake_start(self):
        self._endpoint = object()

    monkeypatch.setattr(transport.ChannelServer, "start", fake_start)
    monkeypatch.setattr(
        gateway_adapter, "build_managed_files_handler", lambda service: None
    )
    service = gateway_adapter.ChannelService(
        key_store=transport.NodeKeyStore(
            path=tmp_path / "node.key", backend=None
        ),
        allowlist=transport.Allowlist(
            path=tmp_path / "allowlist.json", env_reader=lambda: NODE_A
        ),
    )

    class Base:
        def __init__(self, config, platform) -> None:
            self.config = config
            self.platform = platform

        def build_source(self, **kwargs):
            return SimpleNamespace(**kwargs)

        def _source_session_key(self, source) -> str:
            return "agent:main:iroh:dm:" + source.chat_id

        def _mark_connected(self) -> None:
            pass

    adapter_class = gateway_adapter.build_adapter_class(
        service,
        Base,
        "iroh",
        lambda **kwargs: SimpleNamespace(**kwargs),
        lambda **kwargs: SimpleNamespace(**kwargs),
    )

    without = adapter_class(None)
    assert await without.connect() is True
    server = service.server
    assert server.session_delete_handler is None
    plain = FakeBi(b'{"type":"hello","protocol":4}\n')
    await server._serve_stream(plain, NODE_A)
    assert "session-delete" not in plain.frames()[0]["features"]

    with_accessors = adapter_class(None)
    with_accessors._session_store = FakeRoutingStore({})
    assert await with_accessors.connect() is True
    assert server.session_delete_handler is not None
    featured = FakeBi(b'{"type":"hello","protocol":4}\n')
    await server._serve_stream(featured, NODE_A)
    assert featured.frames()[0]["features"] == [
        "attachments",
        "generative-ui",
        "ui-control",
        "session-delete",
    ]
