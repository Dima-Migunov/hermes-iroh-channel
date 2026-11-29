"""Bounded prompt reading tests."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import transport


class FakeRecv:
    def __init__(self, chunks, delay: float = 0.0) -> None:
        self.chunks = list(chunks)
        self.delay = delay
        self.reads = 0

    async def read(self, size_limit: int) -> bytes:
        self.reads += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        if not self.chunks:
            return b""
        chunk = self.chunks.pop(0)
        assert len(chunk) <= size_limit
        return chunk


async def test_prompt_in_one_read():
    recv = FakeRecv([b'{"type":"prompt","text":"hi"}\n'])

    raw = await transport.read_prompt_line(recv)

    assert raw == b'{"type":"prompt","text":"hi"}'
    assert recv.reads == 1


async def test_prompt_split_across_reads():
    recv = FakeRecv([b'{"type":"prom', b'pt","text":"a', b'b"}\n'])

    raw = await transport.read_prompt_line(recv)

    assert raw == b'{"type":"prompt","text":"ab"}'
    assert recv.reads == 3


async def test_trailing_bytes_after_newline_are_ignored():
    recv = FakeRecv([b'{"type":"prompt","text":"hi"}\nextra bytes'])

    raw = await transport.read_prompt_line(recv)

    assert raw == b'{"type":"prompt","text":"hi"}'
    assert recv.chunks == []


async def test_oversized_line_is_rejected_before_newline():
    recv = FakeRecv([b"x" * transport.PROMPT_READ_CHUNK for _ in range(20)])

    with pytest.raises(transport.PromptError) as excinfo:
        await transport.read_prompt_line(recv, limit=100)

    assert excinfo.value.code == transport.ERR_PROMPT_TOO_LARGE


async def test_size_limit_applies_within_a_single_chunk():
    recv = FakeRecv([b"x" * 200 + b"\n"])

    with pytest.raises(transport.PromptError) as excinfo:
        await transport.read_prompt_line(recv, limit=100)

    assert excinfo.value.code == transport.ERR_PROMPT_TOO_LARGE


async def test_line_exactly_at_limit_is_accepted():
    recv = FakeRecv([b"x" * 100 + b"\n"])

    raw = await transport.read_prompt_line(recv, limit=100)

    assert raw == b"x" * 100


async def test_empty_stream_is_rejected():
    recv = FakeRecv([])

    with pytest.raises(transport.PromptError) as excinfo:
        await transport.read_prompt_line(recv)

    assert excinfo.value.code == transport.ERR_INVALID_PROMPT


async def test_eof_without_newline_returns_buffered_bytes():
    recv = FakeRecv([b'{"type":"prompt","text":"hi"}'])

    raw = await transport.read_prompt_line(recv)

    assert raw == b'{"type":"prompt","text":"hi"}'


async def test_timeout_is_reported():
    recv = FakeRecv([b"{"], delay=1.0)

    with pytest.raises(transport.PromptError) as excinfo:
        await transport.read_prompt_line(recv, timeout=0.01)

    assert excinfo.value.code == transport.ERR_TIMEOUT


async def test_default_timeout_matches_documented_value():
    assert transport.PROMPT_TIMEOUT == 30.0
    assert transport.MAX_PROMPT_BYTES == 64 * 1024


async def test_line_reader_preserves_bytes_after_the_prompt_newline():
    recv = FakeRecv(
        [
            b'{"type":"prompt","text":"hi"}\n'
            b'{"type":"attachment","id":"a1","data":"YQ=="}\n'
        ]
    )
    reader = transport.LineReader(recv)

    assert await reader.read_line() == b'{"type":"prompt","text":"hi"}'
    assert await reader.read_line() == (
        b'{"type":"attachment","id":"a1","data":"YQ=="}'
    )


async def test_attachment_line_accepts_exact_limit_and_rejects_oversize():
    recv = FakeRecv([b"x" * 100 + b"\n"])
    reader = transport.LineReader(recv)
    deadline = asyncio.get_running_loop().time() + 1

    assert await transport.read_attachment_line(
        reader, deadline, limit=100
    ) == b"x" * 100

    recv = FakeRecv([b"x" * 101 + b"\n"])
    reader = transport.LineReader(recv)
    with pytest.raises(transport.PromptError) as excinfo:
        await transport.read_attachment_line(reader, deadline, limit=100)

    assert excinfo.value.code == "prompt_too_large"


async def test_attachment_line_idle_timeout_is_reported():
    recv = FakeRecv([b"x"], delay=0.02)
    reader = transport.LineReader(recv)
    deadline = asyncio.get_running_loop().time() + 1

    with pytest.raises(transport.PromptError) as excinfo:
        await transport.read_attachment_line(
            reader, deadline, idle_timeout=0.01
        )

    assert excinfo.value.code == "timeout"


async def test_attachment_total_deadline_applies_across_chunks():
    recv = FakeRecv([b"one\n", b"two\n"], delay=0.02)
    reader = transport.LineReader(recv)
    deadline = asyncio.get_running_loop().time() + 0.03

    assert await transport.read_attachment_line(
        reader, deadline, idle_timeout=1
    ) == b"one"
    with pytest.raises(transport.PromptError) as excinfo:
        await transport.read_attachment_line(
            reader, deadline, idle_timeout=1
        )

    assert excinfo.value.code == "timeout"


async def test_attachment_total_deadline_prevents_a_late_read():
    recv = FakeRecv([b"late\n"])
    reader = transport.LineReader(recv)
    deadline = asyncio.get_running_loop().time() + 0.01
    await asyncio.sleep(0.02)

    with pytest.raises(transport.PromptError) as excinfo:
        await transport.read_attachment_line(reader, deadline)

    assert excinfo.value.code == "timeout"
    assert recv.reads == 0


async def test_attachment_empty_stream_is_invalid_attachment():
    reader = transport.LineReader(FakeRecv([]))
    deadline = asyncio.get_running_loop().time() + 1

    with pytest.raises(transport.PromptError) as excinfo:
        await transport.read_attachment_line(reader, deadline)

    assert excinfo.value.code == "invalid_attachment"


def test_attachment_deadline_constants_match_documented_values():
    assert transport.ATTACHMENT_IDLE_TIMEOUT == 30.0
    assert transport.ATTACHMENT_UPLOAD_TIMEOUT == 120.0
