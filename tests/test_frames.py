"""Frame codec and prompt parsing tests."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import transport


def test_encode_is_compact_single_line_utf8():
    frame = transport.delta_frame("héllo\nworld")
    line = transport.encode_frame(frame)

    assert line.endswith(b"\n")
    assert line.count(b"\n") == 1
    assert b'{"type":"delta","content":"h\\u00e9llo\\nworld"}' not in line
    decoded = json.loads(line.decode("utf-8"))
    assert decoded == {"type": "delta", "content": "héllo\nworld"}


@pytest.mark.parametrize(
    ("frame", "expected"),
    [
        (transport.start_frame("default"), b'{"type":"start","session_id":"default"}\n'),
        (transport.delta_frame("hi"), b'{"type":"delta","content":"hi"}\n'),
        (transport.done_frame(), b'{"type":"done"}\n'),
        (transport.error_frame("timeout"), b'{"type":"error","message":"timeout"}\n'),
    ],
)
def test_exact_frame_bytes(frame, expected):
    assert transport.encode_frame(frame) == expected


def _valid_metadata(**overrides) -> dict:
    metadata = {
        "schema": 1,
        "generated_at": "2026-12-13T00:00:00.000Z",
        "latency_ms": 12,
    }
    metadata.update(overrides)
    return metadata


def test_done_frame_with_metadata_is_attached():
    metadata = _valid_metadata()

    frame = transport.done_frame(metadata)

    assert frame == {"type": "done", "metadata": metadata}
    assert transport.encode_frame(frame) == (
        b'{"type":"done","metadata":{"schema":1,'
        b'"generated_at":"2026-12-13T00:00:00.000Z","latency_ms":12}}\n'
    )


@pytest.mark.parametrize(
    "metadata",
    [
        None,
        {},
        {"unserializable": object()},
        {"infinite": float("inf")},
        {"nan": float("nan")},
        _valid_metadata(schema="1"),
        _valid_metadata(schema=True),
        _valid_metadata(generated_at="not-a-time"),
        _valid_metadata(generated_at="2026-12-13T00:00:00.000+03:00"),
        _valid_metadata(generated_at=5),
        _valid_metadata(latency_ms=-1),
        _valid_metadata(latency_ms=True),
        _valid_metadata(latency_ms="12"),
        _valid_metadata(extra=object()),
    ],
)
def test_done_frame_omits_unusable_metadata(metadata):
    assert transport.done_frame(metadata) == {"type": "done"}


def test_done_frame_accepts_metadata_at_the_size_bound():
    base = _valid_metadata(blob="")
    overhead = len(
        json.dumps(
            base, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
    )
    metadata = _valid_metadata(
        blob="x" * (transport.MAX_METADATA_BYTES - overhead)
    )
    encoded = json.dumps(
        metadata, ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")

    assert len(encoded) == transport.MAX_METADATA_BYTES
    assert transport.done_frame(metadata) == {
        "type": "done",
        "metadata": metadata,
    }


def test_done_frame_drops_metadata_over_the_size_bound():
    metadata = _valid_metadata(blob="x" * transport.MAX_METADATA_BYTES)

    assert transport.done_frame(metadata) == {"type": "done"}


def test_tool_frame_exact_bytes():
    frame = transport.tool_frame("call_1", "web_search", {"query": "q"})

    assert frame == {
        "type": "tool",
        "id": "call_1",
        "name": "web_search",
        "arguments": {"query": "q"},
    }
    assert transport.encode_frame(frame) == (
        b'{"type":"tool","id":"call_1","name":"web_search",'
        b'"arguments":{"query":"q"}}\n'
    )


def test_tool_frame_omits_an_empty_id_and_marks_truncation():
    frame = transport.tool_frame("", "terminal", {"command": "ls"}, truncated=True)

    assert frame == {
        "type": "tool",
        "name": "terminal",
        "arguments": {"command": "ls"},
        "truncated": True,
    }
    assert "id" not in frame


@pytest.mark.parametrize(
    "arguments",
    [None, [], "text", 1, {"blob": object()}, {"nan": float("nan")}],
)
def test_tool_frame_rejects_non_object_or_unencodable_arguments(arguments):
    assert transport.tool_frame("call_1", "tool", arguments) is None


def test_tool_frame_rejects_an_oversized_payload():
    arguments = {"blob": "x" * transport.MAX_TOOL_FRAME_BYTES}

    assert transport.tool_frame("call_1", "tool", arguments) is None


def test_alpn_and_hello_constants_are_stable():
    assert transport.ALPN == b"iroh-channel/3"
    assert transport.HELLO_PROTOCOL == 4
    assert transport.HELLO_FEATURES == (
        "attachments",
        "generative-ui",
        "ui-control",
    )
    assert transport.MODEL_CATALOG_FEATURE == "models"
    assert transport.MODEL_MODES_FEATURE == "model_modes"
    assert transport.SESSION_DELETE_FEATURE == "session-delete"
    assert transport.MAX_MODEL_PROVIDERS == 100
    assert transport.MAX_MODELS_PER_PROVIDER == 500
    assert transport.MAX_MODEL_IDS == 5000
    assert transport.MAX_MODEL_CATALOG_BYTES == 1024 * 1024
    assert transport.MAX_MODEL_PROVIDER_SLUG == 128
    assert transport.MAX_MODEL_PROVIDER_NAME == 200
    assert transport.MAX_MODEL_ID == 256
    assert transport.MAX_MODEL_CURRENT == 256
    assert transport.MAX_MODEL_MODE_NAME == 32
    assert transport.MAX_MODES_PER_MODEL == 8
    assert transport.MAX_MODEL_TOTAL == 1_000_000


def test_parse_valid_hello():
    assert transport.parse_hello(b'{"type":"hello","protocol":4}\n') == {
        "type": "hello",
        "protocol": 4,
        "features": ["attachments", "generative-ui", "ui-control"],
    }


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b"not json\n",
        b"[]\n",
        b'{"type":"prompt","protocol":2}\n',
        b'{"type":"hello"}\n',
        b'{"type":"hello","protocol":1}\n',
        b'{"type":"hello","protocol":2}\n',
        b'{"type":"hello","protocol":3}\n',
        b'{"type":"hello","protocol":"2"}\n',
        b'{"type":"hello","protocol":true}\n',
        b"\xff\n",
    ],
)
def test_malformed_or_unsupported_hello_is_rejected(raw):
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_hello(raw)

    assert excinfo.value.code == transport.ERR_INVALID_PROMPT


def test_oversized_hello_is_rejected():
    raw = (
        b'{"type":"hello","protocol":2,"extra":"'
        + b"x" * transport.MAX_PROMPT_BYTES
        + b'"}'
    )

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_hello(raw)

    assert excinfo.value.code == transport.ERR_PROMPT_TOO_LARGE


def test_error_constants_are_stable():
    assert transport.ERR_INVALID_PROMPT == "invalid_prompt"
    assert transport.ERR_PROMPT_TOO_LARGE == "prompt_too_large"
    assert transport.ERR_SESSION_BUSY == "session_busy"
    assert transport.ERR_TIMEOUT == "timeout"
    assert transport.ERR_UNAUTHORIZED == "unauthorized"
    assert transport.ERR_INTERNAL == "internal_error"
    assert transport.ERR_TOO_MANY_STREAMS == "too_many_streams"
    assert transport.ERR_RATE_LIMITED == "rate_limited"
    assert transport.ERR_RESPONSE_TOO_LARGE == "response_too_large"
    assert transport.ERR_INVALID_ATTACHMENT == "invalid_attachment"
    assert transport.ERR_ATTACHMENT_TOO_LARGE == "attachment_too_large"
    assert transport.ERR_ATTACHMENT_TRANSFER_FAILED == "attachment_transfer_failed"
    assert transport.ERR_ATTACHMENT_REJECTED == "attachment_rejected"
    assert (
        transport.ERR_MODEL_CATALOG_UNAVAILABLE == "model_catalog_unavailable"
    )
    assert (
        transport.ERR_SESSION_DELETE_UNAVAILABLE
        == "session_delete_unavailable"
    )
    assert transport.ERR_MANAGED_FILES_UNAVAILABLE == "managed_files_unavailable"
    assert transport.ERR_INVALID_PATH == "invalid_path"
    assert transport.ERR_PATH_FORBIDDEN == "path_forbidden"
    assert transport.ERR_NOT_FOUND == "not_found"
    assert transport.ERR_NOT_A_FILE == "not_a_file"
    assert transport.ERR_NOT_A_DIRECTORY == "not_a_directory"
    assert transport.ERR_CONFLICT == "conflict"
    assert transport.ERR_DIRECTORY_NOT_EMPTY == "directory_not_empty"
    assert transport.ERR_FILE_TOO_LARGE == "file_too_large"
    assert transport.ERR_IO_ERROR == "io_error"
    assert transport.ERROR_VALUES == frozenset(
        {
            "invalid_prompt",
            "prompt_too_large",
            "session_busy",
            "timeout",
            "unauthorized",
            "internal_error",
            "too_many_streams",
            "rate_limited",
            "response_too_large",
            "invalid_attachment",
            "attachment_too_large",
            "attachment_transfer_failed",
            "attachment_rejected",
            "model_catalog_unavailable",
            "session_delete_unavailable",
            "managed_files_unavailable",
            "invalid_path",
            "path_forbidden",
            "not_found",
            "not_a_file",
            "not_a_directory",
            "conflict",
            "directory_not_empty",
            "file_too_large",
            "io_error",
        }
    )


def test_attachment_errors_encode_as_distinct_stable_frames():
    values = [
        "invalid_attachment",
        "attachment_too_large",
        "attachment_transfer_failed",
        "attachment_rejected",
        "invalid_prompt",
        "prompt_too_large",
        "timeout",
        "internal_error",
    ]
    frames = [transport.error_frame(value) for value in values]

    assert len(set(values)) == len(values)
    assert [transport.encode_frame(frame) for frame in frames] == [
        b'{"type":"error","message":"invalid_attachment"}\n',
        b'{"type":"error","message":"attachment_too_large"}\n',
        b'{"type":"error","message":"attachment_transfer_failed"}\n',
        b'{"type":"error","message":"attachment_rejected"}\n',
        b'{"type":"error","message":"invalid_prompt"}\n',
        b'{"type":"error","message":"prompt_too_large"}\n',
        b'{"type":"error","message":"timeout"}\n',
        b'{"type":"error","message":"internal_error"}\n',
    ]


def test_parse_valid_prompt():
    prompt = transport.parse_prompt(
        b'{"type":"prompt","session_id":"client-1","text":"hello"}\n'
    )

    assert prompt.session_id == "client-1"
    assert prompt.text == "hello"
    assert prompt.attachments == ()


def attachment_metadata(**overrides) -> dict:
    metadata = {
        "id": "a1",
        "name": "error.png",
        "mime": "image/png",
        "size": 4,
    }
    metadata.update(overrides)
    return metadata


def prompt_with_attachments(attachments, text: str = "hi") -> bytes:
    return json.dumps(
        {"type": "prompt", "text": text, "attachments": attachments}
    ).encode()


def test_parse_prompt_with_attachment_metadata_in_declared_order():
    prompt = transport.parse_prompt(
        prompt_with_attachments(
            [
                attachment_metadata(),
                attachment_metadata(
                    id="doc-2", name="report.pdf", mime="application/pdf", size=9
                ),
            ]
        )
    )

    assert [
        (item.id, item.name, item.mime, item.size) for item in prompt.attachments
    ] == [
        ("a1", "error.png", "image/png", 4),
        ("doc-2", "report.pdf", "application/pdf", 9),
    ]


def test_attachment_only_prompt_preserves_a_safe_unicode_name():
    prompt = transport.parse_prompt(
        prompt_with_attachments(
            [attachment_metadata(name="ошибка 🚀.png")], text=""
        )
    )

    assert prompt.text == ""
    assert prompt.attachments[0].name == "ошибка 🚀.png"


def test_attachment_metadata_accepts_exact_field_and_size_limits():
    attachments = [
        attachment_metadata(
            id="a" * 64,
            name="é" * 255,
            mime="m" * 255,
            size=10 * 1024 * 1024,
        ),
        attachment_metadata(
            id="b",
            name="b.bin",
            mime="application/octet-stream",
            size=10 * 1024 * 1024,
        ),
        attachment_metadata(
            id="c",
            name="c.bin",
            mime="application/octet-stream",
            size=5 * 1024 * 1024,
        ),
    ]

    prompt = transport.parse_prompt(prompt_with_attachments(attachments))

    assert len(prompt.attachments) == 3
    assert sum(item.size for item in prompt.attachments) == 25 * 1024 * 1024
    assert prompt.attachments[0].id == "a" * 64
    assert prompt.attachments[0].name == "é" * 255
    assert prompt.attachments[0].mime == "m" * 255


def test_attachment_count_limit_accepts_ten_and_rejects_eleven():
    attachments = [
        attachment_metadata(id=f"a{index}", size=1) for index in range(10)
    ]
    assert len(
        transport.parse_prompt(prompt_with_attachments(attachments)).attachments
    ) == 10

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_prompt(
            prompt_with_attachments(
                attachments + [attachment_metadata(id="a10", size=1)]
            )
        )

    assert excinfo.value.code == "attachment_too_large"


def test_attachment_per_file_size_limit():
    limit = 10 * 1024 * 1024
    assert transport.parse_prompt(
        prompt_with_attachments([attachment_metadata(size=limit)])
    ).attachments[0].size == limit

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_prompt(
            prompt_with_attachments([attachment_metadata(size=limit + 1)])
        )

    assert excinfo.value.code == "attachment_too_large"


def test_attachment_total_size_limit():
    limit = 25 * 1024 * 1024
    attachments = [
        attachment_metadata(id="a", size=10 * 1024 * 1024),
        attachment_metadata(id="b", size=10 * 1024 * 1024),
        attachment_metadata(id="c", size=5 * 1024 * 1024),
    ]
    assert sum(
        item.size
        for item in transport.parse_prompt(
            prompt_with_attachments(attachments)
        ).attachments
    ) == limit

    attachments[-1]["size"] += 1
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_prompt(prompt_with_attachments(attachments))

    assert excinfo.value.code == "attachment_too_large"


@pytest.mark.parametrize(
    "attachments",
    [
        None,
        {},
        "a1",
        [],
        [None],
        [{}],
        [attachment_metadata(id=None)],
        [attachment_metadata(id="")],
        [attachment_metadata(id="a" * 65)],
        [attachment_metadata(id="a.b")],
        [attachment_metadata(id="é")],
        [attachment_metadata(name=None)],
        [attachment_metadata(name="")],
        [attachment_metadata(name="x" * 256)],
        [attachment_metadata(name=".")],
        [attachment_metadata(name="..")],
        [attachment_metadata(name="dir/file.png")],
        [attachment_metadata(name="dir\\file.png")],
        [attachment_metadata(name="file\n.png")],
        [attachment_metadata(name="file\x00.png")],
        [attachment_metadata(mime=None)],
        [attachment_metadata(mime="")],
        [attachment_metadata(mime="m" * 256)],
        [attachment_metadata(mime="text/plain\n")],
        [attachment_metadata(mime="text/plain\x7f")],
        [attachment_metadata(size=None)],
        [attachment_metadata(size=True)],
        [attachment_metadata(size=False)],
        [attachment_metadata(size=0)],
        [attachment_metadata(size=-1)],
        [attachment_metadata(size=1.0)],
        [attachment_metadata(size="1")],
        [attachment_metadata(), attachment_metadata()],
    ],
)
def test_malformed_attachment_metadata_is_rejected(attachments):
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_prompt(prompt_with_attachments(attachments))

    assert excinfo.value.code == "invalid_attachment"


@pytest.mark.parametrize("missing", ["id", "name", "mime", "size"])
def test_attachment_metadata_requires_every_field(missing):
    metadata = attachment_metadata()
    del metadata[missing]

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_prompt(prompt_with_attachments([metadata]))

    assert excinfo.value.code == "invalid_attachment"


@pytest.mark.parametrize(
    ("raw", "code"),
    [
        (b'{"type":"prompt","text":""}\n', "invalid_prompt"),
        (b'{"type":"prompt","text":"","attachments":[]}\n', "invalid_attachment"),
    ],
)
def test_empty_text_requires_nonempty_valid_attachments(raw, code):
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_prompt(raw)

    assert excinfo.value.code == code


@pytest.mark.parametrize(
    "raw",
    [
        b'{"type":"prompt","text":"hi"}\n',
        b'{"type":"prompt","session_id":null,"text":"hi"}\n',
        b'{"type":"prompt","session_id":"","text":"hi"}\n',
        b'{"type":"prompt","session_id":"   ","text":"hi"}\n',
    ],
)
def test_session_id_defaults(raw):
    assert transport.parse_prompt(raw).session_id == "default"


@pytest.mark.parametrize(
    "session_id",
    ["conv-1", "a_b.c-d", "A" * 128, "0", ".", "-", "_", "a.b.c"],
)
def test_valid_session_ids_are_used(session_id):
    raw = json.dumps(
        {"type": "prompt", "text": "hi", "session_id": session_id}
    ).encode() + b"\n"

    assert transport.parse_prompt(raw).session_id == session_id


@pytest.mark.parametrize(
    "session_id",
    [
        "a" * 129,
        "..",
        "a..b",
        "../etc/passwd",
        "a/b",
        "a b",
        "a\tb",
        "a\nb",
        " x",
        "x ",
        "x\ny",
        "a:b",
        "a\\b",
        "é",
        "\x00",
    ],
)
def test_invalid_session_ids_are_rejected_before_a_session_exists(session_id):
    raw = json.dumps(
        {"type": "prompt", "text": "hi", "session_id": session_id}
    ).encode() + b"\n"

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_prompt(raw)

    assert excinfo.value.code == transport.ERR_INVALID_PROMPT


def test_lone_surrogate_session_id_is_rejected():
    raw = b'{"type":"prompt","text":"hi","session_id":"\\ud800"}\n'

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_prompt(raw)

    assert excinfo.value.code == transport.ERR_INVALID_PROMPT


def test_missing_trailing_newline_is_accepted():
    assert transport.parse_prompt(b'{"type":"prompt","text":"hi"}').text == "hi"


def test_crlf_is_accepted():
    assert transport.parse_prompt(b'{"type":"prompt","text":"hi"}\r\n').text == "hi"


def test_extra_prompt_bytes_after_first_line_are_not_part_of_the_prompt():
    raw = b'{"type":"prompt","text":"hi"}\n{"type":"prompt","text":"ignored"}\n'
    text = raw.split(b"\n")[0]
    assert transport.parse_prompt(text).text == "hi"


@pytest.mark.parametrize(
    ("raw", "code"),
    [
        (b"not json\n", transport.ERR_INVALID_PROMPT),
        (b"[]\n", transport.ERR_INVALID_PROMPT),
        (b'"str"\n', transport.ERR_INVALID_PROMPT),
        (b"null\n", transport.ERR_INVALID_PROMPT),
        (b'{"type":"delta","content":"x"}\n', transport.ERR_INVALID_PROMPT),
        (b'{"text":"hi"}\n', transport.ERR_INVALID_PROMPT),
        (b'{"type":"prompt"}\n', transport.ERR_INVALID_PROMPT),
        (b'{"type":"prompt","text":""}\n', transport.ERR_INVALID_PROMPT),
        (b'{"type":"prompt","text":123}\n', transport.ERR_INVALID_PROMPT),
        (b'{"type":"prompt","text":null}\n', transport.ERR_INVALID_PROMPT),
        (b'{"type":"prompt","text":"hi","session_id":7}\n', transport.ERR_INVALID_PROMPT),
        (b'\xff\xfe\n', transport.ERR_INVALID_PROMPT),
    ],
)
def test_invalid_prompts(raw, code):
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_prompt(raw)

    assert excinfo.value.code == code


def test_unknown_fields_are_ignored():
    prompt = transport.parse_prompt(
        b'{"type":"prompt","text":"hi","extra":{"x":1},"session_id":"s"}\n'
    )

    assert prompt.session_id == "s"
    assert prompt.text == "hi"


def test_oversized_prompt_is_rejected():
    payload = json.dumps(
        {"type": "prompt", "text": "x" * (transport.MAX_PROMPT_BYTES + 1)}
    ).encode()

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_prompt(payload)

    assert excinfo.value.code == transport.ERR_PROMPT_TOO_LARGE


def test_prompt_at_the_exact_limit_is_accepted():
    body = "x" * 100
    payload = json.dumps({"type": "prompt", "text": body}).encode()
    padded = payload + b" " * (transport.MAX_PROMPT_BYTES - len(payload))

    assert transport.parse_prompt(padded).text == body


def test_chunking_splits_by_utf8_bytes_without_breaking_characters():
    text = "é" * (transport.MAX_DELTA_BYTES // 2 + 10)
    chunks = transport.chunk_text(text, transport.MAX_DELTA_BYTES)

    assert "".join(chunks) == text
    for chunk in chunks:
        assert len(chunk.encode("utf-8")) <= transport.MAX_DELTA_BYTES


def test_chunking_keeps_short_text_whole():
    assert transport.chunk_text("short") == ["short"]
    assert transport.chunk_text("") == []


def test_chunking_handles_four_byte_characters():
    text = "\U0001f600" * 10
    chunks = transport.chunk_text(text, 16)

    assert "".join(chunks) == text
    for chunk in chunks:
        assert len(chunk.encode("utf-8")) <= 16


def _naive_chunk_text(text: str, limit: int) -> list[str]:
    chunks: list[str] = []
    current = ""
    for character in text:
        candidate = current + character
        if current and len(candidate.encode("utf-8")) > limit:
            chunks.append(current)
            current = character
        else:
            current = candidate
    if current:
        chunks.append(current)
    return chunks


CHUNK_SAMPLES = {
    "ascii": "The quick brown fox jumps over the lazy dog. " * 3,
    "cjk": "日本語のテキストを分割します。" * 4,
    "emoji": "\U0001f600\U0001f389\U0001f680" * 5,
    "mixed": "héllo 漢字 😀 ok\n" * 5,
}


@pytest.mark.parametrize("sample", sorted(CHUNK_SAMPLES))
@pytest.mark.parametrize("limit", [1, 2, 3, 4, 16, 4096, 16384])
def test_chunking_matches_naive_splitter(sample, limit):
    text = CHUNK_SAMPLES[sample]

    chunks = transport.chunk_text(text, limit)

    assert chunks == _naive_chunk_text(text, limit)
    assert "".join(chunks) == text


def test_chat_id_composition():
    assert transport.make_chat_id("abc", "default") == "abc:default"
    assert transport.make_chat_id("abc", "s1") == "abc:s1"
