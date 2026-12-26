"""Managed files: negotiation, request/response contract, streaming, wiring."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import gateway_adapter
import transport
from hermes_channel_common.managed_files import ManagedFiles, ManagedFilesError

NODE_A = "a" * 64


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


class BlockingSend(FakeSend):
    def __init__(self, block_after: int = 0) -> None:
        super().__init__()
        self.block_after = block_after

    async def write_all(self, data: bytes) -> None:
        if len(self.chunks) >= self.block_after:
            await asyncio.Event().wait()
        await super().write_all(data)


class FakeRecv:
    def __init__(self, payload: bytes) -> None:
        self.payload = payload

    async def read(self, size_limit: int) -> bytes:
        if not self.payload:
            return b""
        data, self.payload = self.payload[:size_limit], self.payload[size_limit:]
        return data


class CoalescingRecv:
    """Returns the whole payload on the first read, ignoring the size hint."""

    def __init__(self, payload: bytes) -> None:
        self.payload = payload

    async def read(self, size_limit: int) -> bytes:
        del size_limit
        data, self.payload = self.payload, b""
        return data


class ChunkRecv:
    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = list(chunks)

    async def read(self, size_limit: int) -> bytes:
        del size_limit
        return self.chunks.pop(0) if self.chunks else b""


class StallRecv:
    def __init__(self, initial: bytes = b"") -> None:
        self.initial = initial

    async def read(self, size_limit: int) -> bytes:
        if self.initial:
            data, self.initial = self.initial[:size_limit], self.initial[size_limit:]
            return data
        await asyncio.Event().wait()
        return b""


class GatedRecv:
    def __init__(self, payload: bytes) -> None:
        self.payload = payload
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def read(self, size_limit: int) -> bytes:
        self.started.set()
        await self.release.wait()
        if not self.payload:
            return b""
        data, self.payload = self.payload[:size_limit], self.payload[size_limit:]
        return data


class ResettingSend(FakeSend):
    def __init__(
        self,
        *,
        block_write_after: int = 1,
        fail_write_after: int | None = None,
    ) -> None:
        super().__init__()
        self.block_write_after = block_write_after
        self.fail_write_after = fail_write_after
        self.reset_calls = 0
        self.reset_args: list[int] = []
        self.finish_calls = 0

    async def write_all(self, data: bytes) -> None:
        if (
            self.fail_write_after is not None
            and len(self.chunks) >= self.fail_write_after
        ):
            raise OSError("write failed")
        if len(self.chunks) >= self.block_write_after:
            await asyncio.Event().wait()
        await super().write_all(data)

    async def finish(self) -> None:
        self.finish_calls += 1
        await asyncio.Event().wait()

    def reset(self, code: int) -> None:
        self.reset_args.append(code)
        self.reset_calls += 1


class FakeBi:
    def __init__(self, payload: bytes = b"", *, recv=None, send=None) -> None:
        self._recv = recv if recv is not None else FakeRecv(payload)
        self._send = send if send is not None else FakeSend()

    def recv(self):
        return self._recv

    def send(self):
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


async def activate(server: transport.ChannelServer) -> dict:
    bi = FakeBi(
        _encode({"type": "hello", "protocol": 4, "features": ["managed-files"]})
    )
    await server._serve_stream(bi, NODE_A)
    return bi.frames()[0]


def managed_service(tmp_path):
    home = tmp_path / "home"
    served = tmp_path / "served"
    home.mkdir()
    served.mkdir()
    service = ManagedFiles.from_environment(
        served_root=str(served), env={"HOME": str(home)}
    )
    return service, home.resolve(), served.resolve()


class TrackingHandle:
    def __init__(self, handle) -> None:
        self._handle = handle
        self.closed = False
        self.threads: list[int] = []

    def read(self, size: int) -> bytes:
        self.threads.append(threading.get_ident())
        return self._handle.read(size)

    def close(self) -> None:
        self.closed = True
        self._handle.close()


class RecordingUpload:
    def __init__(self, inner) -> None:
        self.inner = inner
        self.path = inner.path
        self.written: list[bytes] = []
        self.aborts = 0
        self.commits = 0
        self.fail_write: BaseException | None = None
        self.fail_commit: BaseException | None = None
        self.threads: list[int] = []

    def write(self, chunk: bytes) -> int:
        self.threads.append(threading.get_ident())
        if self.fail_write is not None:
            raise self.fail_write
        self.written.append(bytes(chunk))
        return self.inner.write(chunk)

    def commit(self):
        self.threads.append(threading.get_ident())
        self.commits += 1
        if self.fail_commit is not None:
            raise self.fail_commit
        return self.inner.commit()

    def abort(self) -> None:
        self.threads.append(threading.get_ident())
        self.aborts += 1
        self.inner.abort()


class RecordingHandler:
    def __init__(self, inner) -> None:
        self.inner = inner
        self.calls: list[tuple] = []
        self.threads: list[tuple[str, int]] = []
        self.uploads: list[RecordingUpload] = []
        self.handles: list[TrackingHandle] = []
        self.begin_attempts: list[tuple] = []
        self.failures: dict[str, BaseException] = {}

    def _record(self, name: str, *args) -> None:
        self.calls.append((name, args))
        self.threads.append((name, threading.get_ident()))
        failure = self.failures.get(name)
        if failure is not None:
            raise failure

    def list_directory(self, path=None):
        self._record("list_directory", path)
        return self.inner.list_directory(path)

    def open_read(self, path=None):
        self._record("open_read", path)
        opened = self.inner.open_read(path)
        data = dict(opened)
        handle = TrackingHandle(opened["handle"])
        data["handle"] = handle
        self.handles.append(handle)
        return data

    def begin_upload(self, path=None, size=0):
        self.begin_attempts.append((path, size))
        self._record("begin_upload", path, size)
        upload = RecordingUpload(self.inner.begin_upload(path, size))
        self.uploads.append(upload)
        return upload

    def create_directory(self, path=None):
        self._record("create_directory", path)
        return self.inner.create_directory(path)

    def delete_path(self, path=None, recursive=False):
        self._record("delete_path", path, recursive)
        return self.inner.delete_path(path, recursive=recursive)


def temp_uploads(directory: Path) -> list[Path]:
    return [
        path
        for path in directory.iterdir()
        if path.name.startswith(".hermes-upload-")
    ]


# --------------------------------------------------------------------------- #
# Constants, parsing, and frame builders
# --------------------------------------------------------------------------- #


def test_managed_files_constants():
    assert transport.MANAGED_FILES_FEATURE == "managed-files"
    assert transport.FILES_LIST == "files_list"
    assert transport.FILES_READ == "files_read"
    assert transport.FILES_READ_START == "files_read_start"
    assert transport.FILES_UPLOAD == "files_upload"
    assert transport.FILES_UPLOAD_READY == "files_upload_ready"
    assert transport.FILES_MKDIR == "files_mkdir"
    assert transport.FILES_DELETE == "files_delete"
    assert transport.MAX_FILES_FRAME_BYTES == 256 * 1024
    assert transport.MAX_MANAGED_FILE_BYTES == 100 * 1024 * 1024
    assert transport.FILE_TRANSFER_IDLE_TIMEOUT == 30.0
    assert transport.FILE_TRANSFER_CHUNK_BYTES == 256 * 1024
    assert transport.MAX_FILES_ENTRIES == 1000
    assert transport.ALPN == b"iroh-channel/3"
    assert transport.HELLO_PROTOCOL == 4


def test_hello_advertises_managed_files_only_when_available():
    raw = b'{"type":"hello","protocol":4}\n'
    plain = transport.parse_hello(raw)
    featured = transport.parse_hello(raw, managed_files=True)
    both = transport.parse_hello(
        raw, session_delete=True, managed_files=True
    )

    assert "managed-files" not in plain["features"]
    assert plain["features"] == ["attachments", "generative-ui", "ui-control"]
    assert featured["features"] == [
        "attachments",
        "generative-ui",
        "ui-control",
        "managed-files",
    ]
    assert both["features"] == [
        "attachments",
        "generative-ui",
        "ui-control",
        "session-delete",
        "managed-files",
    ]


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (
            {"type": "files_list"},
            {"type": "files_list", "path": None},
        ),
        (
            {"type": "files_list", "path": "/home/u/docs"},
            {"type": "files_list", "path": "/home/u/docs"},
        ),
        (
            {"type": "files_read", "path": "/home/u/a.txt"},
            {"type": "files_read", "path": "/home/u/a.txt"},
        ),
        (
            {"type": "files_upload", "path": "/home/u/a.txt", "size": 5},
            {"type": "files_upload", "path": "/home/u/a.txt", "size": 5},
        ),
        (
            {"type": "files_mkdir", "path": "/home/u/new"},
            {"type": "files_mkdir", "path": "/home/u/new"},
        ),
        (
            {"type": "files_delete", "path": "/home/u/new", "recursive": False},
            {"type": "files_delete", "path": "/home/u/new", "recursive": False},
        ),
        (
            {"type": "files_delete", "path": "/home/u/new", "recursive": True},
            {"type": "files_delete", "path": "/home/u/new", "recursive": True},
        ),
    ],
)
def test_parse_managed_files_request_accepts_valid_requests(payload, expected):
    assert transport.parse_managed_files_request(_encode(payload)) == expected


@pytest.mark.parametrize(
    "payload",
    [
        {"type": "prompt", "text": "hi"},
        {"type": "hello", "protocol": 4},
        {"type": "models"},
        {"type": "delete_session", "session_id": "default"},
        {"type": "unknown"},
    ],
)
def test_parse_managed_files_request_ignores_other_frames(payload):
    assert transport.parse_managed_files_request(_encode(payload)) is None
    assert transport.managed_files_request_type(_encode(payload)) is None


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b"not json\n",
        b"[]\n",
        b'"files_list"\n',
        b"\xff\n",
        b'{"type":"files_list","path":5}\n',
        b'{"type":"files_list","path":null}\n',
        b'{"type":"files_read"}\n',
        b'{"type":"files_read","path":5}\n',
        b'{"type":"files_read","path":null}\n',
        b'{"type":"files_upload"}\n',
        b'{"type":"files_upload","path":"/x"}\n',
        b'{"type":"files_upload","path":"/x","size":0}\n',
        b'{"type":"files_upload","path":"/x","size":-1}\n',
        b'{"type":"files_upload","path":"/x","size":true}\n',
        b'{"type":"files_upload","path":"/x","size":"5"}\n',
        b'{"type":"files_upload","path":"/x","size":1.5}\n',
        b'{"type":"files_mkdir"}\n',
        b'{"type":"files_mkdir","path":[]}\n',
        b'{"type":"files_delete","path":"/x"}\n',
        b'{"type":"files_delete","path":"/x","recursive":1}\n',
        b'{"type":"files_delete","path":"/x","recursive":"false"}\n',
        b'{"type":"files_delete","path":"/x","recursive":null}\n',
    ],
)
def test_parse_managed_files_request_rejects_malformed_fields(raw):
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_managed_files_request(raw)

    assert excinfo.value.code == transport.ERR_INVALID_PROMPT


@pytest.mark.parametrize(
    "path",
    [
        "x" * (transport.MAX_MANAGED_PATH_BYTES + 1),
        "/tmp/bad\x00name",
    ],
)
def test_parse_managed_files_request_rejects_invalid_paths(path):
    raw = _encode({"type": "files_read", "path": path})

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_managed_files_request(raw)

    assert excinfo.value.code == transport.ERR_INVALID_PATH


def test_parse_managed_files_request_rejects_unencodable_path():
    raw = b'{"type":"files_read","path":"\\ud800"}\n'

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_managed_files_request(raw)

    assert excinfo.value.code == transport.ERR_INVALID_PATH


def test_parse_managed_files_request_upload_size_bounds():
    max_size = transport.MAX_MANAGED_FILE_BYTES
    accepted = transport.parse_managed_files_request(
        _encode({"type": "files_upload", "path": "/x", "size": max_size})
    )
    assert accepted == {
        "type": "files_upload",
        "path": "/x",
        "size": max_size,
    }
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_managed_files_request(
            _encode({"type": "files_upload", "path": "/x", "size": max_size + 1})
        )
    assert excinfo.value.code == transport.ERR_FILE_TOO_LARGE


def test_parse_managed_files_request_line_size_bound():
    prefix = b'{"type":"files_list"}'
    exact = prefix + b" " * (transport.MAX_PROMPT_BYTES - len(prefix))
    assert transport.parse_managed_files_request(exact) == {
        "type": "files_list",
        "path": None,
    }
    oversized = prefix + b" " * (transport.MAX_PROMPT_BYTES - len(prefix) + 1)
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_managed_files_request(oversized)
    assert excinfo.value.code == transport.ERR_PROMPT_TOO_LARGE


def test_managed_files_request_type_detection():
    assert (
        transport.managed_files_request_type(_encode({"type": "files_upload"}))
        == "files_upload"
    )
    assert transport.managed_files_request_type(b"not json\n") is None
    assert (
        transport.managed_files_request_type(_encode({"type": "prompt"}))
        is None
    )


def _entry(**overrides):
    entry = {
        "name": "a.txt",
        "path": "/home/u/a.txt",
        "is_directory": False,
        "size": 5,
        "mtime": 1700000000.5,
        "mime_type": "text/plain",
    }
    entry.update(overrides)
    return entry


def _listing(**overrides):
    listing = {
        "path": "/home/u",
        "parent": None,
        "can_change_path": True,
        "roots": [
            {"label": "Home", "path": "/home/u"},
            {"label": "Served files", "path": "/srv/files"},
        ],
        "entries": [_entry()],
    }
    listing.update(overrides)
    return listing


def test_validate_files_entry_cleans_and_accepts_entries():
    assert transport.validate_files_entry(_entry(extra="drop")) == _entry()
    directory = _entry(
        name="docs",
        path="/home/u/docs",
        is_directory=True,
        size=None,
        mime_type=None,
    )
    assert transport.validate_files_entry(directory) == directory
    broken = _entry(
        name="dangling",
        path="/home/u/dangling",
        size=None,
        mtime=None,
        mime_type=None,
        broken_link=True,
    )
    assert transport.validate_files_entry(broken) == broken
    assert transport.validate_files_entry(
        _entry(broken_link=False)
    ) == _entry()


@pytest.mark.parametrize(
    "entry",
    [
        None,
        [],
        "x",
        _entry(name=""),
        _entry(name=5),
        _entry(path=""),
        _entry(path=5),
        _entry(is_directory="no"),
        _entry(size=True),
        _entry(size=-1),
        _entry(size="5"),
        _entry(mtime=True),
        _entry(mtime="yesterday"),
        _entry(mtime=float("nan")),
        _entry(mtime=float("inf")),
        _entry(mime_type=""),
        _entry(mime_type=7),
        _entry(broken_link="yes"),
    ],
)
def test_validate_files_entry_rejects_malformed_entries(entry):
    assert transport.validate_files_entry(entry) is None


def test_files_list_frame_matches_wire_shape_and_bounds():
    frame = transport.files_list_frame(
        _listing(entries=[_entry(), _entry()], truncated=True)
    )

    assert frame == {
        "type": "files_list",
        "path": "/home/u",
        "parent": None,
        "can_change_path": True,
        "roots": [
            {"label": "Home", "path": "/home/u"},
            {"label": "Served files", "path": "/srv/files"},
        ],
        "entries": [_entry(), _entry()],
        "truncated": True,
    }
    assert len(transport.encode_frame(frame)) <= transport.MAX_FILES_FRAME_BYTES
    assert "truncated" not in transport.files_list_frame(_listing())


@pytest.mark.parametrize(
    "listing",
    [
        None,
        [],
        _listing(path=""),
        _listing(path=5),
        {"path": "/home/u", "roots": [], "entries": []},
        _listing(parent=5),
        _listing(parent=""),
        _listing(can_change_path="yes"),
        _listing(roots="Home"),
        _listing(roots=[]),
        _listing(roots=[{"label": "Home"}]),
        _listing(roots=[{"path": "/home/u"}]),
        _listing(roots=[{"label": "", "path": "/home/u"}]),
        _listing(entries="none"),
        _listing(entries=[_entry(), {"name": "bad"}]),
        _listing(truncated="yes"),
    ],
)
def test_files_list_frame_rejects_malformed_listings(listing):
    assert transport.files_list_frame(listing) is None


def test_files_list_frame_truncates_entries_to_the_entry_cap():
    entries = [
        _entry(name=f"f{index:04d}.txt", path=f"/home/u/f{index:04d}.txt")
        for index in range(1005)
    ]

    frame = transport.files_list_frame(_listing(entries=entries))

    assert frame is not None
    assert len(frame["entries"]) == transport.MAX_FILES_ENTRIES
    assert frame["truncated"] is True


def test_files_list_frame_truncates_to_the_byte_cap():
    entries = [
        _entry(name=f"f{index}", path="/home/u/" + ("x" * 600))
        for index in range(1000)
    ]

    frame = transport.files_list_frame(_listing(entries=entries))

    assert frame is not None
    assert 0 < len(frame["entries"]) < len(entries)
    assert frame["truncated"] is True
    assert len(transport.encode_frame(frame)) <= transport.MAX_FILES_FRAME_BYTES


def test_files_entry_frames_match_wire_shape():
    header = transport.files_read_start_frame(
        "/home/u/a.txt", "a.txt", 5, "text/plain"
    )
    assert header == {
        "type": "files_read_start",
        "path": "/home/u/a.txt",
        "name": "a.txt",
        "size": 5,
        "mime_type": "text/plain",
    }
    assert transport.files_read_start_frame(
        "/home/u/empty", "empty", 0, "application/octet-stream"
    )["size"] == 0
    assert transport.files_upload_ready_frame("/home/u/a.txt") == {
        "type": "files_upload_ready",
        "path": "/home/u/a.txt",
    }
    assert transport.files_upload_frame("/home/u/a.txt", _entry()) == {
        "type": "files_upload",
        "path": "/home/u/a.txt",
        "entry": _entry(),
    }
    assert transport.files_mkdir_frame("/home/u/docs", _entry(
        name="docs", path="/home/u/docs", is_directory=True, size=None, mime_type=None
    )) == {
        "type": "files_mkdir",
        "path": "/home/u/docs",
        "entry": _entry(
            name="docs",
            path="/home/u/docs",
            is_directory=True,
            size=None,
            mime_type=None,
        ),
    }
    assert transport.files_delete_frame("/home/u/a.txt") == {
        "type": "files_delete",
        "path": "/home/u/a.txt",
        "deleted": True,
    }


@pytest.mark.parametrize(
    "args",
    [
        ("", "a.txt", 1, "text/plain"),
        ("/a", "", 1, "text/plain"),
        ("/a", "a", True, "text/plain"),
        ("/a", "a", -1, "text/plain"),
        ("/a", "a", "1", "text/plain"),
        ("/a", "a", transport.MAX_MANAGED_FILE_BYTES + 1, "text/plain"),
        ("/a", "a", 1, ""),
        ("/a", "a", 1, 5),
        ("/" + "x" * transport.MAX_FILES_FRAME_BYTES, "a", 1, "text/plain"),
    ],
)
def test_files_read_start_frame_rejects_malformed_metadata(args):
    assert transport.files_read_start_frame(*args) is None


def test_files_result_frames_reject_malformed_fields():
    assert transport.files_upload_ready_frame("") is None
    assert transport.files_upload_ready_frame(5) is None
    assert transport.files_upload_ready_frame(
        "/" + "x" * transport.MAX_FILES_FRAME_BYTES
    ) is None
    assert transport.files_upload_frame("", _entry()) is None
    assert transport.files_upload_frame("/home/u/a.txt", {"name": "bad"}) is None
    assert transport.files_mkdir_frame("/home/u/docs", None) is None
    assert transport.files_delete_frame("") is None
    assert transport.files_delete_frame(5) is None


# --------------------------------------------------------------------------- #
# LineReader.read_exact
# --------------------------------------------------------------------------- #


async def _collect_chunks(reader, count, **kwargs):
    chunks = []
    async for chunk in reader.read_exact(count, **kwargs):
        chunks.append(chunk)
    return chunks


async def test_read_exact_drains_buffered_bytes_and_bounds_chunks():
    recv = ChunkRecv([b"line\nbody-rest", b"-tail"])
    reader = transport.LineReader(recv)

    assert await reader.read_line() == b"line"
    chunks = await _collect_chunks(reader, 14, chunk_size=4)

    assert b"".join(chunks) == b"body-rest-tail"
    assert [len(chunk) for chunk in chunks] == [4, 4, 1, 4, 1]


async def test_read_exact_handles_zero_and_validation():
    reader = transport.LineReader(ChunkRecv([]))
    assert await _collect_chunks(reader, 0) == []
    with pytest.raises(ValueError):
        await _collect_chunks(reader, -1)
    with pytest.raises(ValueError):
        await _collect_chunks(reader, 1, chunk_size=0)


async def test_read_exact_rejects_short_stream_and_idle_stall():
    short = transport.LineReader(ChunkRecv([b"ab"]))
    with pytest.raises(transport.PromptError) as excinfo:
        await _collect_chunks(short, 3)
    assert excinfo.value.code == transport.ERR_INVALID_PROMPT

    stalled = transport.LineReader(StallRecv())
    with pytest.raises(transport.PromptError) as excinfo:
        await _collect_chunks(stalled, 1, timeout=0.02)
    assert excinfo.value.code == transport.ERR_TIMEOUT


# --------------------------------------------------------------------------- #
# Server negotiation, dispatch, and listing/mkdir/delete
# --------------------------------------------------------------------------- #


async def test_server_advertises_and_gates_managed_files(tmp_path):
    service, home, _served = managed_service(tmp_path)

    plain_server = make_server(tmp_path)
    hello = FakeBi(_encode({"type": "hello", "protocol": 4, "features": ["managed-files"]}))
    await plain_server._serve_stream(hello, NODE_A)
    assert "managed-files" not in hello.frames()[0]["features"]
    request = FakeBi(_encode({"type": "files_list"}))
    await plain_server._serve_stream(request, NODE_A)
    assert request.frames() == [
        {"type": "error", "message": "managed_files_unavailable"}
    ]

    server = make_server(tmp_path, managed_files_handler=service)
    plain = FakeBi(_encode({"type": "hello", "protocol": 4}))
    await server._serve_stream(plain, NODE_A)
    assert plain.frames()[0]["features"][-1] == "managed-files"
    unopted = FakeBi(_encode({"type": "files_list"}))
    await server._serve_stream(unopted, NODE_A)
    assert unopted.frames() == [
        {"type": "error", "message": "managed_files_unavailable"}
    ]

    hello = await activate(server)
    assert "managed-files" in hello["features"]
    ip = FakeBi(_encode({"type": "files_list", "path": str(home)}))
    await server._serve_stream(ip, NODE_A)
    assert ip.frames()[0]["type"] == "files_list"
    assert ip.frames()[0]["path"] == str(home)


async def test_revoked_peer_cannot_complete_inflight_managed_request(tmp_path):
    service, home, _served = managed_service(tmp_path)
    handler = RecordingHandler(service)
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)

    recv = GatedRecv(_encode({"type": "files_list", "path": str(home)}))
    bi = FakeBi(recv=recv)
    task = asyncio.create_task(server._serve_stream(bi, NODE_A))
    await asyncio.wait_for(recv.started.wait(), timeout=2)
    (tmp_path / "allowlist.json").write_text(
        json.dumps({"allowed_node_ids": []}), encoding="utf-8"
    )
    recv.release.set()
    await asyncio.wait_for(task, timeout=2)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_UNAUTHORIZED}
    ]
    assert handler.calls == []
    assert handler.begin_attempts == []


async def test_server_managed_requests_do_not_touch_prompt_state(tmp_path):
    service, home, _served = managed_service(tmp_path)
    invoked: list[str] = []

    async def prompt_handler(session, text):
        invoked.append(text)
        await session.append("ok")
        await session.finish()

    server = make_server(
        tmp_path,
        managed_files_handler=service,
        prompt_handler=prompt_handler,
        max_prompts_per_minute=1,
    )
    await activate(server)
    target = home / "made"
    for payload in (
        {"type": "files_list", "path": str(home)},
        {"type": "files_list", "path": str(home)},
        {"type": "files_mkdir", "path": str(target)},
        {"type": "files_delete", "path": str(target), "recursive": True},
    ):
        bi = FakeBi(_encode(payload))
        await server._serve_stream(bi, NODE_A)
        assert bi.frames()[0]["type"] != "error"

    assert server._sessions == {}
    assert server._node_prompt_times == {}
    assert server._upload_reservations == set()
    assert invoked == []


async def test_server_rejects_malformed_managed_requests_before_handler(tmp_path):
    service, home, _served = managed_service(tmp_path)
    handler = RecordingHandler(service)
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)

    cases = [
        (b"not json\n", transport.ERR_INVALID_PROMPT),
        (b"[]\n", transport.ERR_INVALID_PROMPT),
        (_encode({"type": "files_read"}), transport.ERR_INVALID_PROMPT),
        (
            _encode({"type": "files_delete", "path": "/x", "recursive": 1}),
            transport.ERR_INVALID_PROMPT,
        ),
        (
            _encode({"type": "files_upload", "path": "/x", "size": 0}),
            transport.ERR_INVALID_PROMPT,
        ),
        (
            _encode(
                {
                    "type": "files_upload",
                    "path": "/x",
                    "size": transport.MAX_MANAGED_FILE_BYTES + 1,
                }
            ),
            transport.ERR_FILE_TOO_LARGE,
        ),
        (
            _encode(
                {
                    "type": "files_read",
                    "path": "x" * (transport.MAX_MANAGED_PATH_BYTES + 1),
                }
            ),
            transport.ERR_INVALID_PATH,
        ),
        (
            b'{"type":"files_list","path":"/' + b"x" * transport.MAX_PROMPT_BYTES + b'"}\n',
            transport.ERR_PROMPT_TOO_LARGE,
        ),
    ]
    for raw, code in cases:
        bi = FakeBi(raw)
        await server._serve_stream(bi, NODE_A)
        assert bi.frames() == [{"type": "error", "message": code}]
        assert bi._send.closed is True

    assert handler.calls == []
    assert handler.begin_attempts == []


async def test_files_list_returns_roots_entries_and_hides_sensitive(tmp_path):
    service, home, served = managed_service(tmp_path)
    (home / "docs").mkdir()
    (home / "note.txt").write_text("hello", encoding="utf-8")
    (home / ".env").write_text("SECRET=1", encoding="utf-8")
    (home / "dangling").symlink_to(home / "missing-target")
    server = make_server(tmp_path, managed_files_handler=service)
    await activate(server)

    bi = FakeBi(_encode({"type": "files_list"}))
    await server._serve_stream(bi, NODE_A)
    frame = bi.frames()[0]

    assert frame["type"] == "files_list"
    assert frame["path"] == str(home)
    assert frame["parent"] is None
    assert frame["can_change_path"] is True
    assert frame["roots"] == [
        {"label": "Home", "path": str(home)},
        {"label": "Served files", "path": str(served)},
    ]
    assert [entry["name"] for entry in frame["entries"]] == [
        "docs",
        "dangling",
        "note.txt",
    ]
    note = next(e for e in frame["entries"] if e["name"] == "note.txt")
    assert note == {
        "name": "note.txt",
        "path": str(home / "note.txt"),
        "is_directory": False,
        "size": 5,
        "mtime": (home / "note.txt").stat().st_mtime,
        "mime_type": "text/plain",
    }
    dangling = next(e for e in frame["entries"] if e["name"] == "dangling")
    assert dangling["broken_link"] is True
    assert "truncated" not in frame

    listed = FakeBi(
        _encode({"type": "files_list", "path": str(served)})
    )
    await server._serve_stream(listed, NODE_A)
    assert listed.frames()[0]["roots"] == frame["roots"]
    assert listed.frames()[0]["path"] == str(served)


async def test_blank_files_list_path_selects_default_home(tmp_path):
    service, home, _served = managed_service(tmp_path)
    server = make_server(tmp_path, managed_files_handler=service)
    await activate(server)

    bi = FakeBi(_encode({"type": "files_list", "path": ""}))
    await server._serve_stream(bi, NODE_A)

    frame = bi.frames()[0]
    assert frame["type"] == "files_list"
    assert frame["path"] == str(home)


async def test_files_list_truncates_large_directory(tmp_path):
    service, home, _served = managed_service(tmp_path)
    for index in range(1005):
        (home / f"f{index:04d}.txt").write_bytes(b"")
    server = make_server(tmp_path, managed_files_handler=service)
    await activate(server)

    bi = FakeBi(_encode({"type": "files_list"}))
    await server._serve_stream(bi, NODE_A)
    frame = bi.frames()[0]

    assert len(frame["entries"]) <= 1000
    assert frame["truncated"] is True
    assert len(transport.encode_frame(frame)) <= transport.MAX_FILES_FRAME_BYTES


@pytest.mark.parametrize(
    ("path_name", "code"),
    [
        ("missing", transport.ERR_NOT_FOUND),
        ("file.txt", transport.ERR_NOT_A_DIRECTORY),
        ("outside", transport.ERR_PATH_FORBIDDEN),
        ("sensitive", transport.ERR_PATH_FORBIDDEN),
        ("relative", transport.ERR_INVALID_PATH),
    ],
)
async def test_files_list_failure_codes(tmp_path, path_name, code):
    service, home, _served = managed_service(tmp_path)
    file_path = home / "file.txt"
    file_path.write_text("x", encoding="utf-8")
    (home / ".ssh").mkdir()
    targets = {
        "missing": str(home / "missing"),
        "file.txt": str(file_path),
        "outside": str(tmp_path / "elsewhere"),
        "sensitive": str(home / ".ssh"),
        "relative": "relative/path",
    }
    server = make_server(tmp_path, managed_files_handler=service)
    await activate(server)

    bi = FakeBi(
        _encode({"type": "files_list", "path": targets[path_name]})
    )
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [{"type": "error", "message": code}]
    assert str(home) not in bi._send.chunks[0].decode("utf-8")


async def test_files_mkdir_and_refusal_codes(tmp_path):
    service, home, _served = managed_service(tmp_path)
    (home / "existing-file").write_text("x", encoding="utf-8")
    server = make_server(tmp_path, managed_files_handler=service)
    await activate(server)

    nested = home / "nested" / "deep"
    bi = FakeBi(_encode({"type": "files_mkdir", "path": str(nested)}))
    await server._serve_stream(bi, NODE_A)
    frame = bi.frames()[0]
    assert nested.is_dir()
    assert frame["type"] == "files_mkdir"
    assert frame["path"] == str(nested.resolve())
    assert frame["entry"]["name"] == "deep"
    assert frame["entry"]["path"] == str(nested.resolve())
    assert frame["entry"]["is_directory"] is True

    for payload, code in [
        ({"type": "files_mkdir", "path": str(home / "existing-file")}, "conflict"),
        ({"type": "files_mkdir", "path": str(home / ".ssh" / "new")}, "path_forbidden"),
        ({"type": "files_mkdir", "path": str(tmp_path / "elsewhere")}, "path_forbidden"),
        ({"type": "files_mkdir", "path": "relative"}, "invalid_path"),
    ]:
        failed = FakeBi(_encode(payload))
        await server._serve_stream(failed, NODE_A)
        assert failed.frames() == [{"type": "error", "message": code}]


async def test_files_delete_files_directories_and_protected_paths(tmp_path):
    service, home, _served = managed_service(tmp_path)
    file_path = home / "file.txt"
    file_path.write_text("x", encoding="utf-8")
    tree = home / "tree"
    (tree / "inner").mkdir(parents=True)
    (tree / "inner" / "a.txt").write_text("a", encoding="utf-8")
    secret = home / ".env"
    secret.write_text("SECRET=1", encoding="utf-8")
    server = make_server(tmp_path, managed_files_handler=service)
    await activate(server)

    deleted_file = FakeBi(
        _encode({"type": "files_delete", "path": str(file_path), "recursive": False})
    )
    await server._serve_stream(deleted_file, NODE_A)
    assert deleted_file.frames() == [
        {
            "type": "files_delete",
            "path": str(file_path),
            "deleted": True,
        }
    ]
    assert not file_path.exists()

    blocked = FakeBi(
        _encode({"type": "files_delete", "path": str(tree), "recursive": False})
    )
    await server._serve_stream(blocked, NODE_A)
    assert blocked.frames() == [
        {"type": "error", "message": "directory_not_empty"}
    ]
    assert (tree / "inner" / "a.txt").exists()

    recursive = FakeBi(
        _encode({"type": "files_delete", "path": str(tree), "recursive": True})
    )
    await server._serve_stream(recursive, NODE_A)
    assert recursive.frames() == [
        {"type": "files_delete", "path": str(tree), "deleted": True}
    ]
    assert not tree.exists()

    for payload, code in [
        ({"type": "files_delete", "path": str(home / "missing"), "recursive": False}, "not_found"),
        ({"type": "files_delete", "path": str(home), "recursive": True}, "path_forbidden"),
        ({"type": "files_delete", "path": "/", "recursive": True}, "path_forbidden"),
        ({"type": "files_delete", "path": str(secret), "recursive": False}, "path_forbidden"),
    ]:
        failed = FakeBi(_encode(payload))
        await server._serve_stream(failed, NODE_A)
        assert failed.frames() == [{"type": "error", "message": code}]
    assert secret.exists()


# --------------------------------------------------------------------------- #
# Streaming read/upload
# --------------------------------------------------------------------------- #


async def test_files_read_streams_header_and_exact_bytes(tmp_path):
    service, home, _served = managed_service(tmp_path)
    content = bytes(range(256)) * 1025 + b"tail"
    source = home / "blob.bin"
    source.write_bytes(content)
    server = make_server(tmp_path, managed_files_handler=service)
    await activate(server)

    bi = FakeBi(_encode({"type": "files_read", "path": str(source)}))
    await server._serve_stream(bi, NODE_A)

    header_chunk = bi._send.chunks[0]
    assert header_chunk.endswith(b"\n")
    header = json.loads(header_chunk.decode("utf-8"))
    assert header == {
        "type": "files_read_start",
        "path": str(source.resolve()),
        "name": "blob.bin",
        "size": len(content),
        "mime_type": "application/octet-stream",
    }
    data_chunks = bi._send.chunks[1:]
    assert b"".join(data_chunks) == content
    assert all(
        0 < len(chunk) <= transport.FILE_TRANSFER_CHUNK_BYTES
        for chunk in data_chunks
    )
    assert len(data_chunks) >= 2
    assert bi._send.closed is True


async def test_files_read_empty_file_sends_header_and_no_bytes(tmp_path):
    service, home, _served = managed_service(tmp_path)
    source = home / "empty.txt"
    source.write_bytes(b"")
    server = make_server(tmp_path, managed_files_handler=service)
    await activate(server)

    bi = FakeBi(_encode({"type": "files_read", "path": str(source)}))
    await server._serve_stream(bi, NODE_A)

    assert len(bi._send.chunks) == 1
    assert json.loads(bi._send.chunks[0]) == {
        "type": "files_read_start",
        "path": str(source.resolve()),
        "name": "empty.txt",
        "size": 0,
        "mime_type": "text/plain",
    }
    assert bi._send.closed is True


async def test_files_read_refusals_precede_payload(tmp_path):
    service, home, _served = managed_service(tmp_path)
    directory = home / "dir"
    directory.mkdir()
    secret = home / ".env"
    secret.write_text("SECRET=1", encoding="utf-8")
    large = home / "large.bin"
    with large.open("wb") as handle:
        handle.truncate(transport.MAX_MANAGED_FILE_BYTES + 1)
    server = make_server(tmp_path, managed_files_handler=service)
    await activate(server)

    for payload, code in [
        ({"type": "files_read", "path": str(home / "missing")}, "not_found"),
        ({"type": "files_read", "path": str(directory)}, "not_a_file"),
        ({"type": "files_read", "path": str(secret)}, "path_forbidden"),
        ({"type": "files_read", "path": str(tmp_path / "elsewhere")}, "path_forbidden"),
        ({"type": "files_read", "path": str(large)}, "file_too_large"),
    ]:
        bi = FakeBi(_encode(payload))
        await server._serve_stream(bi, NODE_A)
        assert bi.frames() == [{"type": "error", "message": code}]
        assert len(bi._send.chunks) == 1
        assert bi._send.closed is True


async def test_files_read_stalled_writer_aborts_after_idle_timeout(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(transport, "FILE_TRANSFER_IDLE_TIMEOUT", 0.05)
    service, home, _served = managed_service(tmp_path)
    source = home / "big.bin"
    source.write_bytes(b"x" * (transport.FILE_TRANSFER_CHUNK_BYTES * 2))
    handler = RecordingHandler(service)
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)
    send = BlockingSend(block_after=1)
    bi = FakeBi(
        _encode({"type": "files_read", "path": str(source)}), send=send
    )

    await asyncio.wait_for(server._serve_stream(bi, NODE_A), timeout=1.5)

    assert handler.handles and handler.handles[0].closed is True
    assert len(send.chunks) == 1
    assert json.loads(send.chunks[0])["type"] == "files_read_start"
    assert send.closed is False


@pytest.mark.parametrize("failure", ["stalled", "failed_write"])
async def test_files_read_write_failure_aborts_send_without_finish_wait(
    tmp_path, monkeypatch, failure
):
    monkeypatch.setattr(transport, "FILE_TRANSFER_IDLE_TIMEOUT", 0.05)
    service, home, _served = managed_service(tmp_path)
    source = home / "small.bin"
    source.write_bytes(b"x")
    handler = RecordingHandler(service)
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)
    send = ResettingSend(
        block_write_after=1,
        fail_write_after=1 if failure == "failed_write" else None,
    )
    bi = FakeBi(
        _encode({"type": "files_read", "path": str(source)}), send=send
    )
    started = asyncio.get_running_loop().time()

    await asyncio.wait_for(server._serve_stream(bi, NODE_A), timeout=1.0)

    elapsed = asyncio.get_running_loop().time() - started
    assert handler.handles[0].closed is True
    assert send.reset_calls == 1
    assert send.reset_args == [0]
    assert send.finish_calls == 0
    assert elapsed < 0.4


async def test_files_upload_commits_atomically_and_reports_entry(tmp_path):
    service, home, _served = managed_service(tmp_path)
    destination = home / "nested" / "new.txt"
    content = b"hello upload"
    server = make_server(tmp_path, managed_files_handler=service)
    await activate(server)
    recv = CoalescingRecv(
        _encode(
            {"type": "files_upload", "path": str(destination), "size": len(content)}
        )
        + content
    )
    bi = FakeBi(recv=recv)

    await server._serve_stream(bi, NODE_A)

    canonical = str(destination.resolve())
    assert len(bi._send.chunks) == 2
    assert json.loads(bi._send.chunks[0]) == {
        "type": "files_upload_ready",
        "path": canonical,
    }
    result = json.loads(bi._send.chunks[1])
    assert result["type"] == "files_upload"
    assert result["path"] == canonical
    assert result["entry"]["name"] == "new.txt"
    assert result["entry"]["path"] == canonical
    assert result["entry"]["is_directory"] is False
    assert result["entry"]["size"] == len(content)
    assert result["entry"]["mime_type"] == "text/plain"
    assert destination.read_bytes() == content
    assert temp_uploads(destination.parent) == []
    assert bi._send.closed is True

    overwritten = b"replacement"
    second = FakeBi(
        _encode(
            {
                "type": "files_upload",
                "path": str(destination),
                "size": len(overwritten),
            }
        )
        + overwritten
    )
    await server._serve_stream(second, NODE_A)
    assert second.frames()[0]["type"] == "files_upload_ready"
    assert second.frames()[1]["type"] == "files_upload"
    assert destination.read_bytes() == overwritten
    assert temp_uploads(destination.parent) == []


async def test_files_upload_refusals_send_only_error_before_ready(tmp_path):
    service, home, _served = managed_service(tmp_path)
    handler = RecordingHandler(service)
    existing_dir = home / "existing-dir"
    existing_dir.mkdir()
    parent_file = home / "not-a-dir"
    parent_file.write_text("x", encoding="utf-8")
    (home / ".env").write_text("SECRET=1", encoding="utf-8")
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)

    cases = [
        (
            _encode({"type": "files_upload", "path": "/x", "size": 0}),
            "invalid_prompt",
            False,
        ),
        (
            _encode(
                {
                    "type": "files_upload",
                    "path": "/x",
                    "size": transport.MAX_MANAGED_FILE_BYTES + 1,
                }
            ),
            "file_too_large",
            False,
        ),
        (
            _encode({"type": "files_upload", "path": "/x"}),
            "invalid_prompt",
            False,
        ),
        (
            _encode(
                {
                    "type": "files_upload",
                    "path": str(home / ".env"),
                    "size": 3,
                }
            )
            + b"abc",
            "path_forbidden",
            True,
        ),
        (
            _encode(
                {
                    "type": "files_upload",
                    "path": str(existing_dir),
                    "size": 3,
                }
            )
            + b"abc",
            "conflict",
            True,
        ),
        (
            _encode(
                {
                    "type": "files_upload",
                    "path": str(parent_file / "child.txt"),
                    "size": 3,
                }
            )
            + b"abc",
            "conflict",
            True,
        ),
        (
            _encode(
                {
                    "type": "files_upload",
                    "path": str(tmp_path / "elsewhere.txt"),
                    "size": 3,
                }
            )
            + b"abc",
            "path_forbidden",
            True,
        ),
        (
            _encode(
                {"type": "files_upload", "path": "relative.txt", "size": 3}
            )
            + b"abc",
            "invalid_path",
            True,
        ),
    ]
    for raw, code, attempts_handler in cases:
        before = len(handler.begin_attempts)
        bi = FakeBi(raw)
        await server._serve_stream(bi, NODE_A)
        assert bi.frames() == [{"type": "error", "message": code}]
        assert bi._send.closed is True
        assert len(handler.begin_attempts) == before + (1 if attempts_handler else 0)
    assert handler.uploads == []
    assert temp_uploads(home) == []
    assert (home / ".env").read_text(encoding="utf-8") == "SECRET=1"


async def test_files_upload_short_body_aborts_and_preserves_destination(tmp_path):
    service, home, _served = managed_service(tmp_path)
    destination = home / "existing.txt"
    destination.write_text("original", encoding="utf-8")
    handler = RecordingHandler(service)
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)

    bi = FakeBi(
        _encode(
            {"type": "files_upload", "path": str(destination), "size": 10}
        )
        + b"1234"
    )
    await server._serve_stream(bi, NODE_A)

    frames = bi.frames()
    assert frames[0] == {
        "type": "files_upload_ready",
        "path": str(destination.resolve()),
    }
    assert frames[1] == {"type": "error", "message": "invalid_prompt"}
    assert all(frame.get("type") != "files_upload" for frame in frames)
    assert len(handler.uploads) == 1
    assert handler.uploads[0].aborts >= 1
    assert handler.uploads[0].commits == 0
    assert destination.read_text(encoding="utf-8") == "original"
    assert temp_uploads(home) == []


async def test_files_upload_stalled_body_aborts_after_idle_timeout(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(transport, "FILE_TRANSFER_IDLE_TIMEOUT", 0.05)
    service, home, _served = managed_service(tmp_path)
    destination = home / "existing.txt"
    destination.write_text("original", encoding="utf-8")
    handler = RecordingHandler(service)
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)
    request = _encode(
        {"type": "files_upload", "path": str(destination), "size": 10}
    )
    bi = FakeBi(recv=StallRecv(initial=request))

    await asyncio.wait_for(server._serve_stream(bi, NODE_A), timeout=1.5)

    frames = bi.frames()
    assert frames[0]["type"] == "files_upload_ready"
    assert frames[1] == {"type": "error", "message": "timeout"}
    assert handler.uploads[0].aborts >= 1
    assert handler.uploads[0].commits == 0
    assert destination.read_text(encoding="utf-8") == "original"
    assert temp_uploads(home) == []


@pytest.mark.parametrize(
    ("field", "error", "code"),
    [
        ("write", ManagedFilesError("io_error"), "io_error"),
        ("write", OSError("disk path secret"), "io_error"),
        ("write", RuntimeError("unexpected detail"), "internal_error"),
        ("commit", ManagedFilesError("file_too_large"), "file_too_large"),
        ("commit", OSError("disk path secret"), "io_error"),
        ("commit", RuntimeError("unexpected detail"), "internal_error"),
    ],
)
async def test_files_upload_write_and_commit_failures_abort(
    tmp_path, field, error, code
):
    service, home, _served = managed_service(tmp_path)
    destination = home / "target.txt"
    handler = RecordingHandler(service)
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)
    # Fail on the first upload call: set the failure before streaming bodies
    # through a patched handler hook.
    original_begin = handler.begin_upload

    def begin_upload(path=None, size=0):
        upload = original_begin(path, size)
        setattr(upload, f"fail_{field}", error)
        return upload

    handler.begin_upload = begin_upload
    content = b"content"
    bi = FakeBi(
        _encode(
            {"type": "files_upload", "path": str(destination), "size": len(content)}
        )
        + content
    )
    await server._serve_stream(bi, NODE_A)

    frames = bi.frames()
    assert frames[0]["type"] == "files_upload_ready"
    assert frames[1] == {"type": "error", "message": code}
    assert "secret" not in bi._send.chunks[1].decode("utf-8")
    assert handler.uploads[0].aborts >= 1
    assert not destination.exists()
    assert temp_uploads(home) == []


async def test_filesystem_work_runs_in_worker_threads(tmp_path):
    service, home, _served = managed_service(tmp_path)
    handler = RecordingHandler(service)
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)
    loop_thread = threading.get_ident()

    source = home / "read.txt"
    source.write_text("read me", encoding="utf-8")
    target = home / "write.txt"
    for payload, body in [
        ({"type": "files_list", "path": str(home)}, b""),
        ({"type": "files_mkdir", "path": str(home / "folder")}, b""),
        ({"type": "files_delete", "path": str(home / "folder"), "recursive": True}, b""),
        ({"type": "files_read", "path": str(source)}, b""),
        ({"type": "files_upload", "path": str(target), "size": 4}, b"data"),
    ]:
        bi = FakeBi(_encode(payload) + body)
        await server._serve_stream(bi, NODE_A)
        assert json.loads(bi._send.chunks[0])["type"] != "error"

    assert [name for name, _ in handler.threads] == [
        "list_directory",
        "create_directory",
        "delete_path",
        "open_read",
        "begin_upload",
    ]
    assert all(thread != loop_thread for _, thread in handler.threads)
    assert all(thread != loop_thread for thread in handler.handles[0].threads)
    assert all(thread != loop_thread for thread in handler.uploads[0].threads)


# --------------------------------------------------------------------------- #
# Error mapping and logging
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("code", sorted(transport.MANAGED_FILES_ERROR_CODES))
async def test_managed_files_error_codes_pass_through(tmp_path, code):
    service, home, _served = managed_service(tmp_path)
    handler = RecordingHandler(service)
    handler.failures["list_directory"] = ManagedFilesError(code)
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)

    bi = FakeBi(_encode({"type": "files_list", "path": str(home)}))
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [{"type": "error", "message": code}]
    assert str(home) not in bi._send.chunks[0].decode("utf-8")


class _CodedError(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (RuntimeError("secret /home/private/path.txt"), "internal_error"),
        (OSError("secret /home/private/path.txt"), "io_error"),
        (_CodedError("unknown_bogus"), "internal_error"),
        (_CodedError("not_found"), "not_found"),
    ],
)
async def test_managed_files_unexpected_errors_map_generically(
    tmp_path, error, code
):
    service, home, _served = managed_service(tmp_path)
    handler = RecordingHandler(service)
    handler.failures["list_directory"] = error
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)

    bi = FakeBi(_encode({"type": "files_list", "path": str(home)}))
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [{"type": "error", "message": code}]
    assert "secret" not in bi._send.chunks[0].decode("utf-8")
    assert "/home/private" not in bi._send.chunks[0].decode("utf-8")


@pytest.mark.parametrize(
    ("method", "payload", "bad_result"),
    [
        ("list_directory", {"type": "files_list"}, {"path": "/x"}),
        (
            "create_directory",
            {"type": "files_mkdir", "path": "/home/u/new"},
            {"name": "new"},
        ),
        (
            "delete_path",
            {"type": "files_delete", "path": "/home/u/x", "recursive": False},
            {"path": "/home/u/x", "deleted": False},
        ),
    ],
)
async def test_malformed_handler_results_map_to_internal_error(
    tmp_path, method, payload, bad_result
):
    service, home, _served = managed_service(tmp_path)

    class BadHandler:
        def __init__(self):
            self.aborted = 0

        def list_directory(self, path=None):
            return bad_result

        def create_directory(self, path=None):
            return bad_result

        def delete_path(self, path=None, recursive=False):
            return bad_result

    server = make_server(tmp_path, managed_files_handler=BadHandler())
    await activate(server)
    bi = FakeBi(_encode(payload))
    await server._serve_stream(bi, NODE_A)
    assert bi.frames() == [{"type": "error", "message": "internal_error"}]


async def test_malformed_read_metadata_closes_handle_and_errors(tmp_path):
    service, home, _served = managed_service(tmp_path)
    source = home / "a.txt"
    source.write_text("hello", encoding="utf-8")
    closed = []

    class Handle:
        def read(self, size):
            return b""

        def close(self):
            closed.append(True)

    class BadReadHandler:
        def open_read(self, path=None):
            return {"path": "/x", "name": "a.txt", "size": 5, "handle": Handle()}

    server = make_server(tmp_path, managed_files_handler=BadReadHandler())
    await activate(server)
    bi = FakeBi(_encode({"type": "files_read", "path": str(source)}))
    await server._serve_stream(bi, NODE_A)
    assert bi.frames() == [{"type": "error", "message": "internal_error"}]
    assert closed == [True]


async def test_malformed_handler_mapping_raises_maps_to_internal_error(tmp_path):
    service, home, _served = managed_service(tmp_path)
    closed = []

    class RaisingMapping(dict):
        def get(self, key, default=None):
            raise RuntimeError("mapping secret")

    class Handle:
        def read(self, size):
            return b""

        def close(self):
            closed.append(True)

    class MalformedOpened:
        def __init__(self):
            self.handle = Handle()

        @property
        def path(self):
            raise RuntimeError("metadata secret")

        name = "a.txt"
        size = 5
        mime_type = "text/plain"

    class MalformedHandler:
        def list_directory(self, path=None):
            return RaisingMapping(
                path="/x", parent=None, can_change_path=True, roots=[], entries=[]
            )

        def create_directory(self, path=None):
            return RaisingMapping(path="/x")

        def delete_path(self, path=None, recursive=False):
            return RaisingMapping(path="/x", deleted=True)

        def open_read(self, path=None):
            return MalformedOpened()

    server = make_server(tmp_path, managed_files_handler=MalformedHandler())
    await activate(server)
    for payload in (
        {"type": "files_list", "path": str(home)},
        {"type": "files_mkdir", "path": str(home / "x")},
        {"type": "files_delete", "path": str(home / "x"), "recursive": False},
        {"type": "files_read", "path": str(home / "a.txt")},
    ):
        bi = FakeBi(_encode(payload))
        await server._serve_stream(bi, NODE_A)
        assert bi.frames() == [{"type": "error", "message": "internal_error"}]
    assert closed == [True]


class _PathlessUpload:
    def __init__(self, path_value=...):
        if path_value is not ...:
            self.path = path_value
        self.aborts = 0
        self.commits = 0

    def write(self, chunk):
        return len(chunk)

    def commit(self):
        self.commits += 1
        return {
            "name": "x.txt",
            "path": "/x",
            "is_directory": False,
            "size": 1,
            "mtime": 1.0,
            "mime_type": "text/plain",
        }

    def abort(self):
        self.aborts += 1


class _RaisingPathUpload(_PathlessUpload):
    @property
    def path(self):
        raise RuntimeError("path secret")


@pytest.mark.parametrize(
    "upload",
    [
        _PathlessUpload(),
        _PathlessUpload(""),
        _PathlessUpload(5),
        _RaisingPathUpload(),
    ],
)
async def test_malformed_upload_path_is_rejected_before_ready(
    tmp_path, upload
):
    service, home, _served = managed_service(tmp_path)

    class UploadHandler:
        def begin_upload(self, path=None, size=0):
            return upload

    server = make_server(tmp_path, managed_files_handler=UploadHandler())
    await activate(server)
    bi = FakeBi(
        _encode(
            {"type": "files_upload", "path": str(home / "x.txt"), "size": 1}
        )
        + b"x"
    )
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [{"type": "error", "message": "internal_error"}]
    assert upload.aborts == 1
    assert upload.commits == 0


async def test_malformed_error_code_property_maps_to_internal_error(tmp_path):
    service, home, _served = managed_service(tmp_path)

    class BadCodeError(Exception):
        @property
        def code(self):
            raise RuntimeError("code secret")

    class ErrorHandler:
        def list_directory(self, path=None):
            raise BadCodeError("boom")

    server = make_server(tmp_path, managed_files_handler=ErrorHandler())
    await activate(server)
    bi = FakeBi(_encode({"type": "files_list", "path": str(home)}))
    await server._serve_stream(bi, NODE_A)
    assert bi.frames() == [{"type": "error", "message": "internal_error"}]


async def test_oversized_open_read_metadata_maps_to_file_too_large(tmp_path):
    service, home, _served = managed_service(tmp_path)
    closed = []

    class Handle:
        def read(self, size):
            return b""

        def close(self):
            closed.append(True)

    class OversizedHandler:
        def open_read(self, path=None):
            return {
                "path": "/x",
                "name": "big.bin",
                "size": transport.MAX_MANAGED_FILE_BYTES + 1,
                "mime_type": "application/octet-stream",
                "handle": Handle(),
            }

    server = make_server(tmp_path, managed_files_handler=OversizedHandler())
    await activate(server)
    bi = FakeBi(_encode({"type": "files_read", "path": str(home / "big.bin")}))
    await server._serve_stream(bi, NODE_A)
    assert bi.frames() == [{"type": "error", "message": "file_too_large"}]
    assert closed == [True]


async def test_unexpected_handler_failure_does_not_break_server(tmp_path):
    service, home, _served = managed_service(tmp_path)
    handler = RecordingHandler(service)
    server = make_server(tmp_path, managed_files_handler=handler)
    invoked: list[str] = []

    async def prompt_handler(session, text):
        invoked.append(text)
        await session.append("ok")
        await session.finish()

    server.set_prompt_handler(prompt_handler)
    await activate(server)
    handler.failures["list_directory"] = RuntimeError("boom")

    failed = FakeBi(_encode({"type": "files_list", "path": str(home)}))
    await server._serve_stream(failed, NODE_A)
    assert failed.frames() == [{"type": "error", "message": "internal_error"}]

    del handler.failures["list_directory"]
    recovered = FakeBi(_encode({"type": "files_list", "path": str(home)}))
    await server._serve_stream(recovered, NODE_A)
    assert recovered.frames()[0]["type"] == "files_list"

    prompt = FakeBi(_encode({"type": "prompt", "session_id": "default", "text": "hi"}))
    await server._serve_stream(prompt, NODE_A)
    assert [frame["type"] for frame in prompt.frames()] == [
        "start",
        "delta",
        "done",
    ]
    assert invoked == ["hi"]


async def test_managed_files_operations_do_not_log_paths_or_content(
    tmp_path, caplog
):
    service, home, _served = managed_service(tmp_path)
    secret_path = home / "very-secret-name.txt"
    secret_content = "TOP-SECRET-CONTENT"
    secret_path.write_text(secret_content, encoding="utf-8")
    handler = RecordingHandler(service)
    server = make_server(tmp_path, managed_files_handler=handler)
    await activate(server)
    handler.failures["delete_path"] = OSError(
        f"failed at {secret_path} with {secret_content}"
    )
    with caplog.at_level(logging.DEBUG, logger="transport"):
        for payload, body in [
            ({"type": "files_list", "path": str(home)}, b""),
            ({"type": "files_read", "path": str(secret_path)}, b""),
            (
                {
                    "type": "files_upload",
                    "path": str(home / "upload-name.txt"),
                    "size": len(secret_content),
                },
                secret_content.encode(),
            ),
            (
                {"type": "files_delete", "path": str(secret_path), "recursive": False},
                b"",
            ),
        ]:
            bi = FakeBi(_encode(payload) + body)
            await server._serve_stream(bi, NODE_A)

    log = caplog.text
    assert "very-secret-name" not in log
    assert "upload-name" not in log
    assert secret_content not in log
    assert str(home) not in log


# --------------------------------------------------------------------------- #
# Gateway adapter wiring
# --------------------------------------------------------------------------- #


class _FakeBackend:
    def generate(self):
        return SimpleNamespace(to_bytes=lambda: b"x" * 32)

    def load(self, raw):
        return SimpleNamespace(to_bytes=lambda: raw)

    def to_bytes(self, secret):
        return secret.to_bytes()

    def node_id(self, secret):
        return "a" * 64


def make_channel_service(tmp_path) -> gateway_adapter.ChannelService:
    return gateway_adapter.ChannelService(
        key_store=transport.NodeKeyStore(
            path=tmp_path / "node.key", backend=_FakeBackend()
        ),
        allowlist=transport.Allowlist(
            path=tmp_path / "allowlist.json", env_reader=lambda: NODE_A
        ),
    )


@pytest.fixture
def gateway_env(tmp_path, monkeypatch):
    monkeypatch.delenv("HERMES_DASHBOARD_FILES_ROOT", raising=False)
    monkeypatch.delenv("HERMES_HOME", raising=False)
    monkeypatch.delenv("HERMES_IROH_FILES_DIR", raising=False)
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    return home


@pytest.fixture
def fake_server_start(monkeypatch):
    async def fake_start(server_self):
        server_self._endpoint = object()

    monkeypatch.setattr(transport.ChannelServer, "start", fake_start)


async def test_service_start_attaches_handler_with_home_and_served_roots(
    tmp_path, gateway_env, fake_server_start
):
    served = tmp_path / "served"
    served.mkdir()
    (served / "shared.txt").write_text("shared", encoding="utf-8")
    import blobsd

    service = make_channel_service(tmp_path)
    service.blobsd_config = blobsd.BlobsdConfig(
        files_dir=served, socket_path=tmp_path / "blobsd.sock"
    )
    server = await service.start()
    try:
        assert server.managed_files_handler is not None
        policy = server.managed_files_handler.policy
        assert [root.as_dict() for root in policy.roots] == [
            {"label": "Home", "path": str(gateway_env.resolve())},
            {"label": "Served files", "path": str(served.resolve())},
        ]
        assert policy.default_path == str(gateway_env.resolve())
        assert policy.can_change_path is True

        hello = await activate(server)
        assert "managed-files" in hello["features"]
        listing = FakeBi(_encode({"type": "files_list"}))
        await server._serve_stream(listing, NODE_A)
        frame = listing.frames()[0]
        assert frame["roots"] == [
            {"label": "Home", "path": str(gateway_env.resolve())},
            {"label": "Served files", "path": str(served.resolve())},
        ]
        assert frame["path"] == str(gateway_env.resolve())
        assert frame["can_change_path"] is True
    finally:
        await service.stop()


async def test_service_start_builds_managed_files_handler_off_event_loop(
    tmp_path, gateway_env, fake_server_start, monkeypatch
):
    threads = []

    def build_handler(service):
        threads.append(threading.get_ident())
        return None

    monkeypatch.setattr(
        gateway_adapter, "build_managed_files_handler", build_handler
    )
    loop_thread = threading.get_ident()
    service = make_channel_service(tmp_path)
    server = await service.start()
    try:
        assert server.managed_files_handler is None
        assert threads and threads[0] != loop_thread
    finally:
        await service.stop()


async def test_service_start_uses_env_served_folder(
    tmp_path, gateway_env, monkeypatch, fake_server_start
):
    served = tmp_path / "env-served"
    served.mkdir()
    monkeypatch.setenv("HERMES_IROH_FILES_DIR", str(served))
    service = make_channel_service(tmp_path)
    server = await service.start()
    try:
        roots = [
            root.as_dict()
            for root in server.managed_files_handler.policy.roots
        ]
        assert roots == [
            {"label": "Home", "path": str(gateway_env.resolve())},
            {"label": "Served files", "path": str(served.resolve())},
        ]
    finally:
        await service.stop()


@pytest.mark.parametrize("missing", [True, False])
async def test_service_start_missing_or_unreadable_served_folder_keeps_home(
    tmp_path, gateway_env, monkeypatch, fake_server_start, missing
):
    served = tmp_path / "bad-served"
    if not missing:
        served.mkdir()
        served.chmod(0o000)
    monkeypatch.setenv("HERMES_IROH_FILES_DIR", str(served))
    service = make_channel_service(tmp_path)
    try:
        server = await service.start()
        try:
            assert server.managed_files_handler is not None
            roots = [
                root.as_dict()
                for root in server.managed_files_handler.policy.roots
            ]
            assert roots == [
                {"label": "Home", "path": str(gateway_env.resolve())}
            ]
            hello = await activate(server)
            assert "managed-files" in hello["features"]
        finally:
            await service.stop()
    finally:
        if served.exists():
            served.chmod(0o700)


async def test_service_start_dashboard_root_locks_to_one_root(
    tmp_path, gateway_env, monkeypatch, fake_server_start
):
    served = tmp_path / "served"
    served.mkdir()
    locked = tmp_path / "locked"
    locked.mkdir()
    monkeypatch.setenv("HERMES_IROH_FILES_DIR", str(served))
    monkeypatch.setenv("HERMES_DASHBOARD_FILES_ROOT", str(locked))
    service = make_channel_service(tmp_path)
    server = await service.start()
    try:
        handler = server.managed_files_handler
        assert handler is not None
        assert [root.as_dict() for root in handler.policy.roots] == [
            {"label": "Files", "path": str(locked.resolve())}
        ]
        assert handler.policy.can_change_path is False
        assert handler.policy.default_path == str(locked.resolve())
        listing = handler.list_directory()
        assert listing["path"] == str(locked.resolve())
        assert listing["can_change_path"] is False
        assert all(
            root["label"] != "Home" for root in listing["roots"]
        )
    finally:
        await service.stop()


async def test_service_start_hosted_home_locks_to_data_root(
    tmp_path, gateway_env, monkeypatch, fake_server_start
):
    if os.path.exists("/opt/data") and not os.path.isdir("/opt/data"):
        pytest.skip("/opt/data exists and is not a directory on this host")
    monkeypatch.setenv("HERMES_HOME", "/opt/data")
    service = make_channel_service(tmp_path)
    server = await service.start()
    try:
        handler = server.managed_files_handler
        assert handler is not None
        assert [root.as_dict() for root in handler.policy.roots] == [
            {"label": "Files", "path": "/opt/data"}
        ]
        assert handler.policy.can_change_path is False
        assert handler.policy.default_path == "/opt/data"
    finally:
        await service.stop()


async def test_service_start_missing_library_starts_without_feature(
    tmp_path, gateway_env, monkeypatch, fake_server_start, caplog
):
    monkeypatch.setitem(
        sys.modules, "hermes_channel_common.managed_files", None
    )
    service = make_channel_service(tmp_path)
    with caplog.at_level(logging.WARNING, logger="gateway_adapter"):
        server = await service.start()
    try:
        assert server.managed_files_handler is None
        hello = FakeBi(_encode({"type": "hello", "protocol": 4}))
        await server._serve_stream(hello, NODE_A)
        assert "managed-files" not in hello.frames()[0]["features"]
        assert "managed files unavailable" in caplog.text
        assert str(gateway_env) not in caplog.text
    finally:
        await service.stop()


async def test_service_start_policy_failure_starts_without_feature(
    tmp_path, gateway_env, monkeypatch, fake_server_start, caplog
):
    missing_home = tmp_path / "no-such-home"
    monkeypatch.setenv("HOME", str(missing_home))
    service = make_channel_service(tmp_path)
    with caplog.at_level(logging.WARNING, logger="gateway_adapter"):
        server = await service.start()
    try:
        assert server.managed_files_handler is None
        hello = FakeBi(_encode({"type": "hello", "protocol": 4}))
        await server._serve_stream(hello, NODE_A)
        assert "managed-files" not in hello.frames()[0]["features"]
        assert "managed files unavailable" in caplog.text
        assert str(missing_home) not in caplog.text
        assert str(tmp_path) not in caplog.text
    finally:
        await service.stop()


async def test_gateway_service_does_not_log_request_paths(
    tmp_path, gateway_env, fake_server_start, caplog
):
    served = tmp_path / "served"
    served.mkdir()
    service = make_channel_service(tmp_path)
    import blobsd

    service.blobsd_config = blobsd.BlobsdConfig(
        files_dir=served, socket_path=tmp_path / "blobsd.sock"
    )
    server = await service.start()
    try:
        await activate(server)
        secret = gateway_env / "gateway-secret.txt"
        secret.write_text("CONTENT-SECRET", encoding="utf-8")
        with caplog.at_level(logging.DEBUG, logger="gateway_adapter"):
            bi = FakeBi(_encode({"type": "files_read", "path": str(secret)}))
            await server._serve_stream(bi, NODE_A)
            upload = FakeBi(
                _encode(
                    {
                        "type": "files_upload",
                        "path": str(gateway_env / "upload-secret.txt"),
                        "size": 7,
                    }
                )
                + b"payload"
            )
            await server._serve_stream(upload, NODE_A)
        assert "gateway-secret" not in caplog.text
        assert "upload-secret" not in caplog.text
        assert "CONTENT-SECRET" not in caplog.text
        assert str(gateway_env) not in caplog.text
        assert str(served) not in caplog.text
    finally:
        await service.stop()
