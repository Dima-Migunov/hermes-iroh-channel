"""Documentation contract tests: README examples must match the codec."""

from __future__ import annotations

import base64
import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import gateway_adapter
import transport

README = Path(__file__).resolve().parent.parent / "README.md"


def readme_text() -> str:
    return README.read_text(encoding="utf-8")


def json_blocks(text: str) -> list[str]:
    return re.findall(r"```json\n(.*?)```", text, re.S)


def json_lines(section: str) -> list[str]:
    return [
        line
        for block in json_blocks(section)
        for line in block.strip().splitlines()
        if line.strip()
    ]


def section(text: str, heading: str) -> str:
    return text.split(heading, 1)[1].split("###", 1)[0]


def frame_lines(text: str) -> list[str]:
    section = text.split("Documented examples")[1].split("```json")[1]
    block = section.split("```", 1)[0]
    return [line for line in block.strip().splitlines() if line.strip()]


def test_readme_exists_and_documents_alpn():
    text = readme_text()

    assert transport.ALPN.decode() in text


def test_documented_frame_examples_are_single_line_objects():
    lines = frame_lines(readme_text())

    assert lines
    for line in lines:
        payload = json.loads(line)
        assert isinstance(payload, dict)
        assert "type" in payload


def test_documented_hello_examples_match_the_codec():
    lines = json_lines(section(readme_text(), "### Protocol-4 capability hello"))

    assert lines == [
        '{"type":"hello","protocol":4}',
        '{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control"]}',
        '{"type":"hello","protocol":4,"commands":true}',
        '{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control"],"commands":[{"name":"new","description":"Start a new session (fresh session ID + history)","category":"Session","argument_mode":"text","args_hint":"[name]","aliases":["reset"]}]}',
        '{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control","models","model_modes"]}',
        '{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control","session-delete"]}',
        '{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control","managed-files"]}',
        '{"type":"hello","protocol":4,"features":["attachments","generative-ui","ui-control","blobs-in"],"blobs_node_id":"3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29"}',
    ]
    response = transport.parse_hello(lines[0].encode("utf-8") + b"\n")
    assert json.loads(lines[1]) == response == {
        "type": "hello",
        "protocol": 4,
        "features": ["attachments", "generative-ui", "ui-control"],
    }
    assert transport.hello_requests_commands(lines[2].encode("utf-8") + b"\n")
    assert json.loads(lines[3]) == response | {
        "commands": transport.clean_command_catalog(
            [
                {
                    "name": "new",
                    "description": "Start a new session (fresh session ID + history)",
                    "category": "Session",
                    "argument_mode": "text",
                    "args_hint": "[name]",
                    "aliases": ["reset"],
                }
            ]
        )
    }
    assert json.loads(lines[4]) == transport.parse_hello(
        lines[0].encode("utf-8") + b"\n", models=True
    )
    assert json.loads(lines[5]) == transport.parse_hello(
        lines[0].encode("utf-8") + b"\n", session_delete=True
    )
    assert json.loads(lines[6]) == transport.parse_hello(
        lines[0].encode("utf-8") + b"\n", managed_files=True
    )
    assert json.loads(lines[7]) == transport.parse_hello(
        lines[0].encode("utf-8") + b"\n",
        blobs_in_node_id="3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29",
    )


def test_documented_managed_files_examples_match_the_codec():
    lines = json_lines(section(readme_text(), "### Managed files"))

    assert len(lines) == 11
    assert transport.parse_managed_files_request(
        lines[0].encode("utf-8") + b"\n"
    ) == {"type": "files_list", "path": "/home/user/docs"}
    listing = json.loads(lines[1])
    assert transport.files_list_frame(listing) == listing
    assert transport.parse_managed_files_request(
        lines[2].encode("utf-8") + b"\n"
    ) == {"type": "files_read", "path": "/home/user/docs/report.txt"}
    read_start = json.loads(lines[3])
    assert transport.files_read_start_frame(
        read_start["path"],
        read_start["name"],
        read_start["size"],
        read_start["mime_type"],
    ) == read_start
    assert transport.parse_managed_files_request(
        lines[4].encode("utf-8") + b"\n"
    ) == {
        "type": "files_upload",
        "path": "/home/user/docs/new.txt",
        "size": 5,
    }
    ready = json.loads(lines[5])
    assert transport.files_upload_ready_frame(ready["path"]) == ready
    uploaded = json.loads(lines[6])
    assert transport.files_upload_frame(uploaded["path"], uploaded["entry"]) == uploaded
    assert transport.parse_managed_files_request(
        lines[7].encode("utf-8") + b"\n"
    ) == {"type": "files_mkdir", "path": "/home/user/docs/notes2"}
    made_dir = json.loads(lines[8])
    assert transport.files_mkdir_frame(
        made_dir["path"], made_dir["entry"]
    ) == made_dir
    assert transport.parse_managed_files_request(
        lines[9].encode("utf-8") + b"\n"
    ) == {
        "type": "files_delete",
        "path": "/home/user/docs/notes2",
        "recursive": True,
    }
    deleted = json.loads(lines[10])
    assert transport.files_delete_frame(deleted["path"]) == deleted


def test_documented_session_deletion_examples_match_the_codec():
    lines = json_lines(section(readme_text(), "### Session deletion"))

    assert len(lines) == 2
    assert (
        transport.parse_delete_request(lines[0].encode("utf-8") + b"\n")
        == "conv-1"
    )
    assert json.loads(lines[1]) == {
        "type": "delete_session",
        "session_id": "conv-1",
        "deleted": True,
    }


def test_documented_model_catalog_examples_match_the_codec():
    lines = json_lines(section(readme_text(), "### Model catalog"))

    assert len(lines) == 2
    request = transport.parse_models_request(lines[0].encode("utf-8") + b"\n")
    assert request == "default"
    response = transport.clean_model_catalog(json.loads(lines[1]))
    assert response is not None
    assert json.loads(lines[1]) == response


def test_documented_attachment_examples_parse_and_match_the_declared_size():
    lines = json_lines(section(readme_text(), "### Attachment prompts"))

    assert len(lines) == 2
    prompt = transport.parse_prompt(lines[0].encode("utf-8") + b"\n")
    assert prompt.session_id == "default"
    assert prompt.text == "Read this note"
    assert len(prompt.attachments) == 1
    metadata = prompt.attachments[0]
    assert (metadata.id, metadata.name, metadata.mime, metadata.size) == (
        "notes_1",
        "notes.txt",
        "text/plain",
        6,
    )

    chunk_id, data = transport.parse_attachment_chunk(lines[1].encode("utf-8") + b"\n")
    encoded = json.loads(lines[1])["data"]
    assert encoded == "aGVsbG8h"
    assert chunk_id == metadata.id
    assert data == b"hello!"
    assert len(data) == metadata.size
    assert base64.b64encode(data).decode("ascii") == encoded


def test_documented_prompt_examples_parse_with_the_codec():
    lines = [line for line in frame_lines(readme_text()) if '"prompt"' in line]

    assert lines
    for line in lines:
        prompt = transport.parse_prompt(line.encode("utf-8") + b"\n")
        assert prompt.text
        assert prompt.session_id


def test_documented_response_examples_match_generated_frames():
    lines = frame_lines(readme_text())
    documented = {json.loads(line)["type"]: line for line in lines}

    assert documented["start"] == transport.encode_frame(
        transport.start_frame("default")
    ).decode().strip()
    assert documented["delta"] == transport.encode_frame(
        transport.delta_frame("Hello! How can I help?")
    ).decode().strip()
    assert documented["done"] == transport.encode_frame(
        transport.done_frame()
    ).decode().strip()
    assert documented["error"] == transport.encode_frame(
        transport.error_frame(transport.ERR_SESSION_BUSY)
    ).decode().strip()


def test_every_documented_error_value_is_implemented():
    text = readme_text()
    section = text.split("### Error values")[1].split("###")[0]
    documented = {
        match
        for match in re.findall(r"\| `([a-z_]+)` \|", section)
    }

    assert documented <= transport.ERROR_VALUES
    required = {
        transport.ERR_INVALID_PROMPT,
        transport.ERR_INVALID_ATTACHMENT,
        transport.ERR_ATTACHMENT_TOO_LARGE,
        transport.ERR_ATTACHMENT_TRANSFER_FAILED,
        transport.ERR_ATTACHMENT_REJECTED,
        transport.ERR_PROMPT_TOO_LARGE,
        transport.ERR_SESSION_BUSY,
        transport.ERR_TIMEOUT,
        transport.ERR_UNAUTHORIZED,
        transport.ERR_INTERNAL,
        transport.ERR_MANAGED_FILES_UNAVAILABLE,
        transport.ERR_INVALID_PATH,
        transport.ERR_PATH_FORBIDDEN,
        transport.ERR_NOT_FOUND,
        transport.ERR_NOT_A_FILE,
        transport.ERR_NOT_A_DIRECTORY,
        transport.ERR_CONFLICT,
        transport.ERR_DIRECTORY_NOT_EMPTY,
        transport.ERR_FILE_TOO_LARGE,
        transport.ERR_IO_ERROR,
    }
    assert required <= documented


def test_documented_limits_match_constants():
    text = readme_text()

    assert f"{transport.MAX_PROMPT_BYTES // 1024} KiB" in text
    assert (
        f"| Model catalog response line | "
        f"{transport.MAX_MODEL_CATALOG_BYTES // (1024 * 1024)} MiB "
        f"({transport.MAX_MODEL_CATALOG_BYTES:,} bytes) |"
        in text
    )
    assert (
        f"| Model catalog providers | {transport.MAX_MODEL_PROVIDERS} |" in text
    )
    assert (
        f"| Model catalog models per provider | "
        f"{transport.MAX_MODELS_PER_PROVIDER} |"
        in text
    )
    assert (
        f"| Model catalog models total | {transport.MAX_MODEL_IDS:,} |" in text
    )
    assert f"{transport.MAX_DELTA_BYTES // 1024} KiB" in text
    assert f"{int(transport.PROMPT_TIMEOUT)} s" in text
    assert f"{int(transport.DEFAULT_TURN_TIMEOUT)} s" in text
    assert f"| Concurrent connections | {transport.DEFAULT_MAX_CONNECTIONS} |" in text
    assert (
        f"| Streams per connection | {transport.DEFAULT_MAX_STREAMS_PER_CONNECTION} |"
        in text
    )
    assert (
        f"| Total concurrent streams | {transport.DEFAULT_MAX_TOTAL_STREAMS} |" in text
    )
    assert (
        f"| Response metadata per `done` frame | {transport.MAX_METADATA_BYTES} bytes |"
        in text
    )
    assert f"| Attachments per prompt | {transport.MAX_ATTACHMENTS} |" in text
    assert (
        f"| Attachment size | {transport.MAX_ATTACHMENT_BYTES // (1024 * 1024)} MiB per file |"
        in text
    )
    assert (
        f"| Declared attachment total | {transport.MAX_ATTACHMENT_TOTAL_BYTES // (1024 * 1024)} MiB |"
        in text
    )
    assert (
        f"| Client raw attachment chunk | {transport.ATTACHMENT_CLIENT_CHUNK_BYTES // 1024} KiB |"
        in text
    )
    assert (
        f"| Attachment ticket | {transport.MAX_ATTACHMENT_TICKET_BYTES} bytes |"
        in text
    )
    assert (
        f"| Attachment upload total deadline | {int(transport.ATTACHMENT_UPLOAD_TIMEOUT)} s from prompt receipt |"
        in text
    )
    assert (
        f"| Attachment inter-chunk idle deadline | {int(transport.ATTACHMENT_IDLE_TIMEOUT)} s |"
        in text
    )
    assert (
        f"| Managed-files listing frame | "
        f"{transport.MAX_FILES_FRAME_BYTES // 1024} KiB "
        f"({transport.MAX_FILES_FRAME_BYTES:,} bytes) |"
        in text
    )
    assert (
        f"| Managed-files listing entries | {transport.MAX_FILES_ENTRIES} |"
        in text
    )
    assert (
        f"| Managed-files file size | "
        f"{transport.MAX_MANAGED_FILE_BYTES // (1024 * 1024)} MiB "
        f"({transport.MAX_MANAGED_FILE_BYTES:,} bytes) per file |"
        in text
    )
    assert (
        f"| Managed-files stream chunk | "
        f"{transport.FILE_TRANSFER_CHUNK_BYTES // 1024} KiB |"
        in text
    )
    assert (
        f"| Managed-files transfer idle timeout | "
        f"{int(transport.FILE_TRANSFER_IDLE_TIMEOUT)} s |"
        in text
    )


def _metadata_reference_section(text: str) -> str:
    return text.split("### Response metadata")[1].split("###", 1)[0]


def _metadata_reference_names(text: str) -> set[str]:
    section = _metadata_reference_section(text)
    table = "\n".join(
        line for line in section.splitlines() if line.startswith("|")
    )
    return set(re.findall(r"`([a-z][a-z0-9_]*)`", table))


def _nested_keys(value) -> set[str]:
    keys: set[str] = set()
    if isinstance(value, dict):
        for key, item in value.items():
            keys.add(key)
            keys |= _nested_keys(item)
    return keys


def _maximal_metadata() -> dict:
    agent = SimpleNamespace(
        session_input_tokens=1,
        session_output_tokens=2,
        session_total_tokens=3,
        session_reasoning_tokens=4,
        session_cache_read_tokens=5,
        session_cache_write_tokens=6,
        session_api_calls=7,
        session_estimated_cost_usd=0.5,
        session_cost_status="estimated",
        session_cost_source="catalog",
        context_compressor=SimpleNamespace(
            last_prompt_tokens=8, context_length=100
        ),
        _credits_state={
            "provider": "nous",
            "remaining_micros": 1_000_000,
            "subscription_micros": 2_000_000,
            "subscription_limit_micros": 3_000_000,
            "purchased_micros": 4_000_000,
            "paid_access": True,
            "as_of_ms": 1,
            "plan_gauge": {
                "id": "gauge",
                "label": "Gauge",
                "used_bp": 5,
                "resets_at_ms": 2,
            },
        },
    )
    return gateway_adapter.build_metadata(
        generated_at="2026-11-21T12:00:00.000Z",
        latency_ms=1,
        model_settings={"model": "model", "provider": "provider"},
        turn_usage={
            "input_tokens": 1,
            "output_tokens": 2,
            "total_tokens": 3,
            "reasoning_tokens": 4,
            "cache_read_tokens": 5,
            "cache_write_tokens": 6,
        },
        agent=agent,
    )


def test_documented_metadata_fields_match_the_collector():
    documented = _metadata_reference_names(readme_text())
    collected = _nested_keys(_maximal_metadata())

    assert documented == collected


def test_documented_metadata_omission_behavior():
    section = _metadata_reference_section(readme_text())

    assert "omitted" in section
    assert "null" in section
    assert f"{transport.MAX_METADATA_BYTES} bytes" in section
    assert '{"type":"done"}' in section


def test_documented_environment_variables_exist_in_code():
    text = readme_text()
    documented = set(re.findall(r"HERMES_IROH_[A-Z_]+", text))
    source = (
        (README.parent / "transport.py").read_text(encoding="utf-8")
        + (README.parent / "gateway_adapter.py").read_text(encoding="utf-8")
        + (README.parent / "blobsd.py").read_text(encoding="utf-8")
        + (README.parent / "blobsd_manager.py").read_text(encoding="utf-8")
    )

    assert documented
    for name in documented:
        assert name in source, f"{name} is documented but unused"


def test_documented_slash_commands_match_the_registered_names():
    text = readme_text()
    documented = set(re.findall(r"`/(iroh_[a-z]+)", text))
    source = (README.parent / "gateway_adapter.py").read_text(encoding="utf-8")

    assert documented == {"iroh_info", "iroh_allow", "iroh_revoke"}
    for name in documented:
        assert f'name="{name}"' in source


def test_documented_chat_id_formula_matches_implementation():
    text = readme_text()

    assert 'chat_id = f"{remote_node_id}:{session_id}"' in text
    assert transport.make_chat_id("node", "s") == "node:s"


def test_readme_compatibility_matrix_matches_supported_behaviors():
    text = readme_text()

    assert "### Client/server compatibility" in text
    compatibility = text.split("### Client/server compatibility", 1)[1].split("###", 1)[0]
    rows = set()
    for line in compatibility.splitlines():
        if not line.startswith("|"):
            continue
        cells = [cell.strip() for cell in line.replace("`", "").split("|")[1:-1]]
        row = " ".join(" ".join(cells).split())
        if row.startswith(("Protocol 4", "Older")):
            rows.add(row)
    assert rows == {
        "Protocol 4 Protocol 4 Hello advertises attachments, generative-ui, and ui-control; text, attachments, same-turn UI calls, and sidecar blob attachments (blobs-in) work when available",
        "Protocol 4 Older The ALPN handshake fails; the client must show a paired-release notice",
        "Older Protocol 4 The ALPN handshake fails; the server invokes no prompt handler",
        "Older Older Behavior follows that older pair's own contract",
    }


def test_readme_documents_server_first_rollout_and_text_rollback():
    text = readme_text()

    assert "### Rollout and rollback" in text
    rollout = text.split("### Rollout and rollback", 1)[1].split("\n## ", 1)[0]
    prose = " ".join(rollout.lower().split())
    assert "versioned pair" in prose
    assert "alpn change rejects any unpaired peer" in prose
    assert "rollback means downgrading both sides" in prose
    assert "no data migration" in prose


def test_readme_documents_inbound_attachments_and_optional_outbound_delivery():
    text = readme_text().lower()
    prose = " ".join(text.split())

    assert "inbound attachments" in prose
    assert "users can send images and files for the current turn" in prose
    assert "replies remain streamed plain text" in prose
    # legacy clause remains for the unconfigured case
    assert "assistant-to-user file delivery is not supported" in prose
    # optional outbound path documented
    assert "serve_files" in prose
    assert "file_ref" in prose
    assert "blobs-out" in prose
    assert "blobs-in" in prose
    assert "attachment_transfer_failed" in prose
    assert "no attachments" not in prose
    assert "attachments are not supported" not in prose
