"""Canonical attachment chunk and ordered upload assembly tests."""

from __future__ import annotations

import asyncio
import base64
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import transport


class FakeRecv:
    def __init__(self, chunks) -> None:
        self.chunks = list(chunks)
        self.reads = 0

    async def read(self, size_limit: int) -> bytes:
        self.reads += 1
        if not self.chunks:
            return b""
        chunk = self.chunks.pop(0)
        assert len(chunk) <= size_limit
        return chunk


def metadata(attachment_id: str, size: int) -> transport.Attachment:
    return transport.Attachment(
        id=attachment_id,
        name=f"{attachment_id}.bin",
        mime="application/octet-stream",
        size=size,
    )


def chunk(attachment_id: str, data: str) -> bytes:
    return json.dumps(
        {"type": "attachment", "id": attachment_id, "data": data},
        separators=(",", ":"),
    ).encode("utf-8") + b"\n"


def encoded(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


async def assemble(attachments, chunks):
    reader = transport.LineReader(FakeRecv(chunks))
    return await transport.assemble_attachments(
        reader, attachments, asyncio.get_running_loop().time() + 1
    )


def test_parse_attachment_chunk_decodes_canonical_padded_base64():
    attachment_id, data = transport.parse_attachment_chunk(chunk("a1", "YQ=="))

    assert attachment_id == "a1"
    assert data == b"a"


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b"not json",
        b"\xff",
        b"[]",
        b"{}",
        b'{"type":"prompt","id":"a1","data":"YQ=="}',
        b'{"type":"attachment","data":"YQ=="}',
        b'{"type":"attachment","id":1,"data":"YQ=="}',
        b'{"type":"attachment","id":"a.b","data":"YQ=="}',
        b'{"type":"attachment","id":"a1"}',
        chunk("a1", ""),
        chunk("a1", "Y Q=="),
        chunk("a1", "YQ==\n"),
        chunk("a1", "YQ"),
        chunk("a1", "YQ==="),
        chunk("a1", "YR=="),
        chunk("a1", "YWJ="),
        chunk("a1", "_w=="),
        chunk("a1", "***="),
        chunk("a1", 1),
        chunk("a1", None),
    ],
)
def test_parse_attachment_chunk_rejects_malformed_or_noncanonical_data(raw):
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_attachment_chunk(raw)

    assert excinfo.value.code == "invalid_attachment"


async def test_assembly_concatenates_chunks_by_id_in_arrival_order():
    result = await assemble(
        (metadata("a", 2), metadata("b", 1)),
        [chunk("b", encoded(b"b")), chunk("a", encoded(b"a")), chunk("a", encoded(b"A"))],
    )

    assert [(item.metadata.id, item.data) for item in result] == [
        ("a", b"aA"),
        ("b", b"b"),
    ]


async def test_assembly_returns_files_in_declaration_order():
    result = await assemble(
        (metadata("first", 1), metadata("second", 1)),
        [chunk("second", encoded(b"2")), chunk("first", encoded(b"1"))],
    )

    assert [(item.metadata.id, item.data) for item in result] == [
        ("first", b"1"),
        ("second", b"2"),
    ]


@pytest.mark.parametrize(
    ("declared", "chunks"),
    [
        ((metadata("a", 1),), [chunk("other", encoded(b"a"))]),
        (
            (metadata("a", 1), metadata("b", 1)),
            [
                chunk("a", encoded(b"a")),
                chunk("a", encoded(b"a")),
                chunk("b", encoded(b"b")),
            ],
        ),
        ((metadata("a", 1),), [chunk("a", encoded(b"ab"))]),
        ((metadata("a", 2),), [chunk("a", encoded(b"a"))]),
        ((metadata("a", 2), metadata("b", 1)), [chunk("a", encoded(b"a"))]),
        ((metadata("a", 1),), [b'{"type":"done"}\n']),
        ((metadata("a", 1),), []),
    ],
)
async def test_assembly_rejects_unknown_duplicate_incomplete_or_wrong_frames(declared, chunks):
    with pytest.raises(transport.PromptError) as excinfo:
        await assemble(declared, chunks)

    assert excinfo.value.code == "invalid_attachment"


async def test_assembly_without_attachments_does_not_read_the_stream():
    recv = FakeRecv([])
    reader = transport.LineReader(recv)

    result = await transport.assemble_attachments(
        reader, (), asyncio.get_running_loop().time() + 1
    )

    assert result == ()
    assert recv.reads == 0


def test_documented_client_chunks_fit_the_line_cap_and_keep_final_padding():
    data = b"x" * (2 * 36 * 1024 + 1)
    raw_chunks = [
        data[offset : offset + transport.ATTACHMENT_CLIENT_CHUNK_BYTES]
        for offset in range(0, len(data), transport.ATTACHMENT_CLIENT_CHUNK_BYTES)
    ]
    encoded_chunks = [encoded(part) for part in raw_chunks]

    assert transport.ATTACHMENT_CLIENT_CHUNK_BYTES == 36 * 1024
    assert [len(part) for part in raw_chunks] == [36 * 1024, 36 * 1024, 1]
    assert encoded_chunks[-1] == "eA=="
    assert all(len(chunk("a", part)) <= transport.MAX_PROMPT_BYTES for part in encoded_chunks)


async def test_assembly_rejects_an_unterminated_final_chunk():
    raw = chunk("a", encoded(b"a"))[:-1]

    with pytest.raises(transport.PromptError) as excinfo:
        await assemble((metadata("a", 1),), [raw])

    assert excinfo.value.code == "invalid_attachment"


async def test_assembly_times_out_waiting_for_eof_after_the_complete_set():
    class StalledRecv:
        def __init__(self, first):
            self.first = first

        async def read(self, size_limit):
            if self.first is not None:
                chunk = self.first
                self.first = None
                return chunk
            await asyncio.Future()

    reader = transport.LineReader(StalledRecv(chunk("a", encoded(b"a"))))

    with pytest.raises(transport.PromptError) as excinfo:
        await transport.assemble_attachments(
            reader,
            (metadata("a", 1),),
            asyncio.get_running_loop().time() + 0.01,
        )

    assert excinfo.value.code == "timeout"


async def test_finish_upload_rejects_an_expired_deadline_before_reading():
    recv = FakeRecv([])
    reader = transport.LineReader(recv)
    finish_attachment_upload = getattr(transport, "finish_attachment_upload", None)
    assert finish_attachment_upload is not None

    with pytest.raises(transport.PromptError) as excinfo:
        await finish_attachment_upload(
            reader, asyncio.get_running_loop().time() - 1
        )

    assert excinfo.value.code == "timeout"
    assert recv.reads == 0


@pytest.mark.parametrize(
    "trailing",
    [b'{"type":"done"}\n', b"trailing without newline"],
)
async def test_assembly_rejects_trailing_data_after_the_complete_set(trailing):
    with pytest.raises(transport.PromptError) as excinfo:
        await assemble(
            (metadata("a", 1),),
            [chunk("a", encoded(b"a")), trailing],
        )

    assert excinfo.value.code == "invalid_attachment"
