"""Hermes gateway integration for the Iroh channel plugin.

All Hermes imports happen inside ``register()``, so this module imports cleanly
in a plain Python environment. The transport contract it consumes lives in
``transport.py``.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import dataclasses
import hashlib
import inspect
import json
import logging
import math
import os
import re
import secrets
import threading
import time
import types
from collections import deque
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

try:
    from . import transport
except ImportError:
    import transport

    _transport_path = getattr(transport, "__file__", None)
    if _transport_path is None or (
        Path(_transport_path).resolve().parent
        != Path(__file__).resolve().parent
    ):
        raise ImportError(
            "refusing to load transport from outside the plugin directory"
        ) from None

logger = logging.getLogger(__name__)

PLATFORM_NAME = "iroh"
PLATFORM_LABEL = "Iroh"
BASE_PLATFORM_HINT = (
    "You are chatting over an Iroh peer-to-peer channel. The user can send images "
    "and files for the current turn; attachments are available to you. Replies are "
    "streamed incrementally as plain text. Markdown is rendered literally."
)
# Legacy clause: present ONLY when `serve_files` is not registered.
FILE_DELIVERY_UNSUPPORTED = (
    "Assistant-to-user file delivery is not supported: never claim to send files "
    "or images."
)
SERVE_FILES_GUIDANCE = (
    "Assistant-to-user file delivery IS supported via the `iroh_serve_files` tool when "
    "it is registered: call `iroh_serve_files` with `paths` (1-10 files per call, "
    "relative to the served root, no `..`, no absolute paths, regular files "
    "only, symlink escapes rejected; plugin state paths are rejected; archive a "
    "directory yourself first) and an optional `caption` (<=2000 chars). Call "
    "it ONLY when the user explicitly "
    "asks to send, download, or receive a file in the current message; finding, "
    "naming, listing, or showing a file path is NOT a request to send it. Each "
    "file is offered to the client for download; results contain no file "
    "contents or tickets. Per-call cap is 10 files; max served file size is "
    "256 GiB; only clients that negotiated `blobs-out` receive file references. "
    "Use ordinary text or generative UI for directory listings rather than an "
    "implicit file send."
)
SEGMENT_SEPARATOR = "\n\n"
PLATFORM_HINT = BASE_PLATFORM_HINT + SEGMENT_SEPARATOR + FILE_DELIVERY_UNSUPPORTED
IMAGE_MIME_TYPES = frozenset({"image/png", "image/jpeg", "image/gif", "image/webp"})


def _platform_hint(
    ui_available: bool,
    serve_files_available: bool = False,
    served_root: Optional[str] = None,
) -> str:
    if serve_files_available:
        hint = BASE_PLATFORM_HINT + SEGMENT_SEPARATOR + SERVE_FILES_GUIDANCE
        if served_root:
            hint += f" The served root is `{served_root}`; pass paths relative to it."
    else:
        hint = PLATFORM_HINT
    if not ui_available:
        return hint
    try:
        from . import tools as iroh_tools
    except ImportError:
        import tools as iroh_tools
    guidance = iroh_tools.ui_guidance()
    if not guidance:
        return hint
    return hint + SEGMENT_SEPARATOR + guidance

METADATA_SCHEMA = 1
METADATA_STRING_MAX = 256
MICROS_PER_USD = 1_000_000

# Structured tool frames: display data only, bounded before the transport applies
# its own 16 KiB frame guard.
TOOL_ARG_MAX_BYTES = 15 * 1024
TOOL_ARG_STRING_MAX = 2048
TOOL_ARG_KEYS_MAX = 24
TOOL_ARG_ITEMS_MAX = 24
TOOL_ARG_DEPTH_MAX = 4
TOOL_ARG_UI_MAX_BYTES = 250 * 1024
TOOL_ARG_UI_STRING_MAX = 200 * 1024
TOOL_ARG_UI_KEYS_MAX = 256
TOOL_ARG_UI_ITEMS_MAX = 256
TOOL_ARG_UI_DEPTH_MAX = 16
UI_TOOL_NAMES = frozenset({"present", "prompt_user", "render_spec"})
TOOL_PREFIX = "iroh_"
OWNED_TOOL_NAMES = frozenset((*UI_TOOL_NAMES, "serve_files"))


def _base_tool_name(name: str) -> str:
    """Map a prefixed registration name back to the wire/tool mode name."""
    if isinstance(name, str) and name.startswith(TOOL_PREFIX):
        candidate = name[len(TOOL_PREFIX):]
        if candidate in OWNED_TOOL_NAMES:
            return candidate
    return name
UI_RESPONSE_FOR_MODE = {
    "prompt_user": "answer",
    "render_spec": "spec_validation",
}
UI_REQUEST_ID_MAX = 128
UI_TOOL_CALL_ID_MAX = 256
UI_PENDING_MAX_PER_STREAM = 8
UI_PENDING_TIMEOUT = 300.0
CLARIFY_SKIP_VALUE = "__iroh_clarify_skip__"
CLARIFY_CANCEL_VALUE = "__iroh_clarify_cancel__"
TOOL_MATCH_PREFIX = 24
TOOL_MATCH_MIN = 8
TOOL_ANNOUNCED_MAX = 256
TOOL_HISTORY_MESSAGES = 12
TOOL_PENDING_MAX = 32
TOOL_PENDING_TTL = 300.0
RESPONSE_TAIL_MAX_CHARS = 4096

_TOOL_SECRET_KEY_PARTS = (
    "token",
    "secret",
    "password",
    "passwd",
    "api_key",
    "apikey",
    "authorization",
    "cookie",
    "credential",
    "private_key",
    "access_key",
    "client_secret",
    "session_key",
    "ticket",
)

# Payload-shaped keys are not needed for a tooltip and may contain whole files
# or binary data.
_TOOL_OMIT_KEYS = frozenset(
    {
        "content",
        "file_content",
        "new_content",
        "old_content",
        "new_str",
        "old_str",
        "new_string",
        "old_string",
        "new_text",
        "old_text",
        "file_text",
        "text_content",
        "patch",
        "diff",
        "data",
        "body",
        "stdin",
        "base64",
        "blob",
        "bytes",
        "image",
        "image_data",
        "audio",
        "video",
        "file",
        "files",
        "attachments",
        "ticket",
    }
)

_TOOL_SECRET_VALUE_PATTERNS = (
    re.compile(
        r"(?i)\b(?:api[_-]?key|secret|token|password|passwd|authorization|bearer)"
        r"\b\s*[:=]\s*[\"']?[A-Za-z0-9_\-./+=]{8,}"
    ),
    re.compile(r"\bsk-[A-Za-z0-9_-]{10,}\b"),
    re.compile(r"\bghp_[A-Za-z0-9]{20,}\b"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{20,}\b"),
)

_USAGE_FIELDS = (
    ("input_tokens", ("input_tokens", "prompt_tokens")),
    ("output_tokens", ("output_tokens", "completion_tokens")),
    ("total_tokens", ("total_tokens",)),
    ("reasoning_tokens", ("reasoning_tokens",)),
    ("cache_read_tokens", ("cache_read_tokens", "cache_read_input_tokens")),
    (
        "cache_write_tokens",
        ("cache_write_tokens", "cache_creation_input_tokens"),
    ),
)


TOOL_FRAME_DEBUG_ENV = "HERMES_IROH_DEBUG_TOOL_FRAMES"
TOOL_FRAME_DEBUG_VALUES = frozenset({"1", "true", "yes", "on"})
TOOL_FRAME_DEBUG_CANDIDATES_MAX = 8
TOOL_FRAME_DEBUG_TOKEN_MAX = 128
_DIAGNOSTIC_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]*$")


def _tool_frame_debug_enabled() -> bool:
    return (
        os.environ.get(TOOL_FRAME_DEBUG_ENV, "").strip().lower()
        in TOOL_FRAME_DEBUG_VALUES
    )


def _diagnostic_token(value: Any) -> str:
    if not isinstance(value, str) or not value:
        return "-"
    safe = "".join(
        character
        if character.isprintable() and not character.isspace()
        else "_"
        for character in value
    )
    return safe[:TOOL_FRAME_DEBUG_TOKEN_MAX] or "-"


def _diagnostic_stream(value: Any) -> str:
    if not _tool_frame_debug_enabled():
        return "-"
    if not isinstance(value, str) or not value:
        return "-"
    digest = hashlib.sha256(value.encode("utf-8", errors="replace"))
    return digest.hexdigest()[:12]


def _diagnostic_identifier(
    value: Any, private: tuple[Any, ...] = ()
) -> str:
    if not _tool_frame_debug_enabled():
        return "-"
    if not isinstance(value, str) or not value:
        return "-"
    if any(isinstance(item, str) and item and value == item for item in private):
        return _diagnostic_stream(value)
    if any(pattern.search(value) for pattern in _TOOL_SECRET_VALUE_PATTERNS):
        return _diagnostic_stream(value)
    if len(value) > TOOL_FRAME_DEBUG_TOKEN_MAX:
        return _diagnostic_stream(value)
    if _DIAGNOSTIC_IDENTIFIER_RE.fullmatch(value) is None:
        return _diagnostic_stream(value)
    return value


def _debug_tool_frames(event: str, **fields: Any) -> None:
    if not _tool_frame_debug_enabled():
        return
    parts = [f"event={_diagnostic_token(event)}"]
    for key, value in fields.items():
        if isinstance(value, bool):
            rendered = "1" if value else "0"
        elif isinstance(value, (int, float)):
            rendered = str(value)
        elif isinstance(value, str):
            rendered = _diagnostic_token(value)
        else:
            continue
        parts.append(f"{key}={rendered}")
    logger.debug("iroh tool-frames debug: %s", " ".join(parts))


_DEFERRED_UI_WRITES: set[asyncio.Task] = set()


def _spawn_ui_write(coro: Any) -> None:
    """Run a fire-and-forget frame write that outlives its caller.

    The event loop only keeps a weak reference to a task, so a dropped
    reference can collect the write mid-frame; hold it until it is done.
    """
    task = asyncio.create_task(coro)
    _DEFERRED_UI_WRITES.add(task)
    task.add_done_callback(_DEFERRED_UI_WRITES.discard)


def _ui_error(error: str, **fields: Any) -> dict:
    """The one error shape a UI tool result uses; key order is contractual."""
    return {"ok": False, "error": error, **fields}


def _ui_error_json(error: str, **fields: Any) -> str:
    return json.dumps(_ui_error(error, **fields), separators=(",", ":"))


class ResponseRouter:
    """Converts cumulative Hermes content into append-only deltas."""

    def __init__(self) -> None:
        self._last: dict[str, str] = {}
        self._tails: dict[str, str] = {}
        self._terminal: set[str] = set()

    def reset(self, chat_id: str) -> None:
        self.release(chat_id)

    def release(self, chat_id: str) -> None:
        self._last.pop(chat_id, None)
        self._tails.pop(chat_id, None)
        self._terminal.discard(chat_id)

    def is_terminal(self, chat_id: str) -> bool:
        return chat_id in self._terminal

    def _drain_tail(self, chat_id: str, text: str, *, final: bool) -> str:
        if final or len(text) > RESPONSE_TAIL_MAX_CHARS:
            self._tails.pop(chat_id, None)
            delta = text
            reason = "final" if final else "tail_bound"
        else:
            newline = text.rfind("\n")
            if newline < 0:
                self._tails[chat_id] = text
                delta = ""
                reason = "incomplete_line"
            else:
                self._tails[chat_id] = text[newline + 1 :]
                delta = text[: newline + 1]
                reason = "newline"
        _debug_tool_frames(
            "router_buffer",
            stream=_diagnostic_stream(chat_id),
            status="flushed" if delta else "buffered",
            reason=reason,
            final=final,
            input_length=len(text),
            delta_length=len(delta),
            tail_length=len(self._tails.get(chat_id, "")),
        )
        return delta

    def flush(self, chat_id: str) -> str:
        return self.consume(chat_id, "", final=True)

    def consume(self, chat_id: str, content: str, *, final: bool = False) -> str:
        if chat_id in self._terminal:
            _debug_tool_frames(
                "router_buffer",
                stream=_diagnostic_stream(chat_id),
                status="skipped",
                reason="terminal",
                final=final,
                input_length=len(content),
                delta_length=0,
                tail_length=0,
            )
            return ""
        previous = self._last.get(chat_id, "")
        tail = self._tails.get(chat_id, "")
        if content == previous:
            combined = tail
        elif content.startswith(previous):
            combined = tail + content[len(previous) :]
        elif previous.startswith(content):
            if not final:
                _debug_tool_frames(
                    "router_buffer",
                    stream=_diagnostic_stream(chat_id),
                    status="buffered",
                    reason="shorter_snapshot",
                    final=final,
                    input_length=len(content),
                    delta_length=0,
                    tail_length=len(tail),
                )
                return ""
            self._tails.pop(chat_id, None)
            _debug_tool_frames(
                "router_buffer",
                stream=_diagnostic_stream(chat_id),
                status="flushed",
                reason="final_shorter_snapshot",
                final=final,
                input_length=len(content),
                delta_length=len(tail),
                tail_length=0,
            )
            return tail
        else:
            prefix = tail + SEGMENT_SEPARATOR if previous else tail
            self._last[chat_id] = content
            return self._drain_tail(chat_id, prefix + content, final=final)
        self._last[chat_id] = content
        return self._drain_tail(chat_id, combined, final=final)

    def mark_terminal(self, chat_id: str) -> bool:
        if chat_id in self._terminal:
            return False
        self._terminal.add(chat_id)
        return True


PendingUICall = Any  # plain object: stream, session, ids, mode, future


# Plugin slash commands served even when the Hermes command registry cannot be
# imported (same names/descriptions as their `ctx.register_command` calls).
_FALLBACK_COMMANDS = (
    (
        "iroh_info",
        "iroh-info",
        "Show the Iroh node id, ticket, relay mode, and allowlist size",
        "",
    ),
    (
        "iroh_allow",
        "iroh-allow",
        "Authorize a client node id: /iroh_allow <client_node_id>",
        "<client_node_id>",
    ),
    (
        "iroh_revoke",
        "iroh-revoke",
        "Revoke a client node id: /iroh_revoke <client_node_id>",
        "<client_node_id>",
    ),
)


def _fallback_plugin_commands() -> dict[str, dict]:
    entries: dict[str, dict] = {}
    for name, alias, description, args_hint in _FALLBACK_COMMANDS:
        meta = {"description": description, "args_hint": args_hint}
        entries[name] = meta
        entries[alias] = meta
    return entries


def _normalize_command_name(name: str) -> str:
    return name.strip().lstrip("/").lower().replace("_", "-")


def build_command_catalog() -> list[dict]:
    """Gateway-available built-ins plus plugin slash commands, built lazily.

    Returns registry-shaped entries; `transport.clean_command_catalog` applies
    the wire bounds. Any Hermes import or registry failure degrades to this
    plugin's own commands so the hello still succeeds.
    """
    try:
        from hermes_cli import commands as hermes_commands
    except Exception:
        return _fallback_command_catalog()

    normalize = getattr(
        hermes_commands, "normalize_command_name", _normalize_command_name
    )
    infer_mode = getattr(hermes_commands, "infer_argument_mode", None)
    is_available = getattr(hermes_commands, "_is_gateway_available", None)
    overrides = None
    if callable(is_available):
        resolve_gates = getattr(hermes_commands, "_resolve_config_gates", None)
        if callable(resolve_gates):
            try:
                overrides = resolve_gates()
            except Exception:
                overrides = None

    try:
        registry = list(getattr(hermes_commands, "COMMAND_REGISTRY", ()))
    except Exception:
        return _fallback_command_catalog()

    catalog: list[dict] = []
    builtin_keys: set[str] = set()
    for command in registry:
        name = getattr(command, "name", None)
        if not isinstance(name, str) or not name:
            continue
        aliases = [
            alias
            for alias in getattr(command, "aliases", ()) or ()
            if isinstance(alias, str) and alias
        ]
        builtin_keys.add(normalize(name))
        builtin_keys.update(normalize(alias) for alias in aliases)
        if callable(is_available):
            try:
                available = is_available(command, overrides)
            except TypeError:
                try:
                    available = is_available(command)
                except Exception:
                    available = not getattr(command, "cli_only", False)
            except Exception:
                available = not getattr(command, "cli_only", False)
        else:
            available = not getattr(command, "cli_only", False)
        if not available:
            continue
        describe = getattr(command, "describe", None)
        try:
            description = (
                describe()
                if callable(describe)
                else getattr(command, "description", "")
            )
        except Exception:
            description = getattr(command, "description", "")
        argument_mode = None
        if callable(infer_mode):
            try:
                argument_mode = infer_mode(command)
            except Exception:
                argument_mode = getattr(command, "argument_mode", None)
        else:
            argument_mode = getattr(command, "argument_mode", None)
        catalog.append(
            {
                "name": name,
                "description": description,
                "category": getattr(command, "category", ""),
                "args_hint": getattr(command, "args_hint", ""),
                "argument_mode": argument_mode,
                "aliases": aliases,
                "subcommands": [
                    subcommand
                    for subcommand in getattr(command, "subcommands", ()) or ()
                    if isinstance(subcommand, str) and subcommand
                ],
            }
        )

    try:
        from hermes_cli import plugins as hermes_plugins

        plugin_commands = hermes_plugins.get_plugin_commands() or {}
        if not isinstance(plugin_commands, dict):
            raise TypeError("plugin commands must be a dict")
    except Exception:
        plugin_commands = _fallback_plugin_commands()

    plugin_entries: dict[str, dict] = {}
    for name, meta in plugin_commands.items():
        if not isinstance(name, str) or not isinstance(meta, dict):
            continue
        key = normalize(name)
        if key in builtin_keys:
            continue
        existing = plugin_entries.get(key)
        if existing is not None:
            if name != existing["name"] and name not in existing["aliases"]:
                existing["aliases"].append(name)
            continue
        hint = meta.get("args_hint")
        hint = hint.strip() if isinstance(hint, str) else ""
        argument_mode = meta.get("argument_mode")
        if argument_mode not in transport.COMMAND_ARGUMENT_MODES:
            argument_mode = "text" if hint else None
        description = meta.get("description")
        entry = {
            "name": name,
            "description": (
                description if isinstance(description, str) else "Plugin command"
            ),
            "category": "Plugins",
            "args_hint": hint,
            "argument_mode": argument_mode,
            "aliases": [],
            "subcommands": [],
        }
        plugin_entries[key] = entry
        catalog.append(entry)
    return catalog


def _fallback_command_catalog() -> list[dict]:
    return [
        {
            "name": name,
            "description": description,
            "category": "Plugins",
            "args_hint": args_hint,
            "argument_mode": "text" if args_hint else None,
            "aliases": [alias],
            "subcommands": [],
        }
        for name, alias, description, args_hint in _FALLBACK_COMMANDS
    ]


class ChannelService:
    """Process-wide transport owner shared by the adapter and commands."""

    _instance: Optional["ChannelService"] = None

    def __init__(
        self,
        key_store: Optional[transport.NodeKeyStore] = None,
        allowlist: Optional[transport.Allowlist] = None,
        blobsd_manager_factory: Optional[Callable[..., Any]] = None,
        server_factory: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.key_store = key_store or transport.NodeKeyStore()
        self.allowlist = allowlist or transport.Allowlist()
        self.blobsd_manager_factory = blobsd_manager_factory
        self.server_factory = server_factory or transport.ChannelServer
        self.server: Optional[transport.ChannelServer] = None
        self._lifecycle_lock: Optional[asyncio.Lock] = None
        self.router = ResponseRouter()
        self._announced_tools: dict[str, set[str]] = {}
        self._pending_tools: dict[str, deque] = {}
        self._pending_lock = threading.Lock()
        self._history_cache: dict[str, tuple[list, tuple, list[dict]]] = {}
        self._ui_state_lock = threading.Lock()
        self._ui_sessions: dict[str, transport.StreamSession] = {}
        self._pending_ui: dict[tuple, PendingUICall] = {}
        self._pending_ui_lock = threading.Lock()
        self.blobsd_config: Any = None
        self.blobsd_manager: Any = None

    @classmethod
    def get(cls) -> "ChannelService":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    @classmethod
    def reset(cls) -> None:
        cls._instance = None

    def release_tool_tracking(self, chat_id: str) -> None:
        with self._ui_state_lock:
            self._announced_tools.pop(chat_id, None)
        self._history_cache.pop(chat_id, None)

    def release_turn_state(self, chat_id: str) -> None:
        """Forget turn-scoped captures and announcements for one chat.

        Captured pre-execution calls are keyed by Hermes session id, so resolve
        that alias here, before ``unbind_ui_session`` drops it.
        """
        with self._ui_state_lock:
            session = self._ui_sessions.get(chat_id)
            aliases = [
                key
                for key, candidate in self._ui_sessions.items()
                if candidate is session and key != chat_id
            ]
        if aliases:
            with self._pending_lock:
                for key in aliases:
                    self._pending_tools.pop(key, None)
        self.release_tool_tracking(chat_id)

    def history_tool_calls(self, chat_id: str, messages: list) -> list[dict]:
        """Return parsed tool calls, re-parsing only when the history changed."""
        last = messages[-1] if messages else None
        calls = _read_field(last, "tool_calls") if last is not None else None
        # shortcut: an in-place edit of an old message is invisible here;
        # Hermes appends messages and fills the last message's tool_calls.
        signature = (
            len(messages),
            len(calls) if isinstance(calls, (list, tuple)) else 0,
            id(last),
        )
        cached = self._history_cache.get(chat_id)
        if cached is not None and cached[0] is messages and cached[1] == signature:
            return cached[2]
        records = _recent_tool_calls(messages)
        self._history_cache[chat_id] = (messages, signature, records)
        return records

    def mark_tool_announced(self, chat_id: str, key: str) -> bool:
        """Return True the first time ``key`` is seen for this stream."""
        if not key:
            return False
        with self._ui_state_lock:
            announced = self._announced_tools.setdefault(chat_id, set())
            if key in announced:
                return False
            if len(announced) >= TOOL_ANNOUNCED_MAX:
                announced.clear()
            announced.add(key)
            return True

    def tool_announced(self, chat_id: str, key: str) -> bool:
        with self._ui_state_lock:
            return key in self._announced_tools.get(chat_id, ())

    def remember_tool_call(
        self,
        session_id: str,
        tool_call_id: str,
        name: str,
        arguments: Any,
    ) -> None:
        """Remember one pre-execution tool call for a later progress line.

        Values are kept in memory only and never logged. Duplicate ids are
        ignored, and each session keeps a bounded, expiring queue.
        """
        argument_type = (
            "mapping" if isinstance(arguments, Mapping) else type(arguments).__name__
        )
        call_id = tool_call_id if isinstance(tool_call_id, str) else ""
        private = (session_id,)
        diag_call_id = _diagnostic_identifier(call_id, private)
        diag_tool_name = _diagnostic_identifier(name, private)
        if not isinstance(session_id, str) or not session_id:
            _debug_tool_frames(
                "hook_capture",
                session=_diagnostic_stream(session_id),
                call_id=diag_call_id,
                tool_name=diag_tool_name,
                argument_type=argument_type,
                status="rejected",
                reason="invalid_session",
            )
            return
        if not isinstance(name, str) or not name:
            _debug_tool_frames(
                "hook_capture",
                session=_diagnostic_stream(session_id),
                call_id=diag_call_id,
                tool_name=diag_tool_name,
                argument_type=argument_type,
                status="rejected",
                reason="invalid_tool_name",
            )
            return
        name = _base_tool_name(name)
        diag_tool_name = _diagnostic_identifier(name, private)
        if isinstance(arguments, str):
            try:
                arguments = json.loads(
                    arguments, parse_constant=_reject_json_constant
                )
            except (TypeError, ValueError, RecursionError):
                _debug_tool_frames(
                    "hook_capture",
                    session=_diagnostic_stream(session_id),
                    call_id=diag_call_id,
                    tool_name=diag_tool_name,
                    argument_type=argument_type,
                    status="rejected",
                    reason="invalid_arguments",
                )
                return
        if not isinstance(arguments, Mapping):
            _debug_tool_frames(
                "hook_capture",
                session=_diagnostic_stream(session_id),
                call_id=diag_call_id,
                tool_name=diag_tool_name,
                argument_type=argument_type,
                status="rejected",
                reason="invalid_arguments",
            )
            return
        record = {
            "id": call_id,
            "name": name,
            "arguments": dict(arguments),
        }
        content_key = _tool_call_content_key(record)
        if not content_key:
            _debug_tool_frames(
                "hook_capture",
                session=_diagnostic_stream(session_id),
                call_id=diag_call_id,
                tool_name=diag_tool_name,
                argument_type=argument_type,
                status="rejected",
                reason="invalid_call_key",
            )
            return
        key = _tool_call_key(record)
        with self._pending_lock:
            self._prune_pending_locked(time.monotonic() - TOOL_PENDING_TTL)
            queue = self._pending_tools.setdefault(
                session_id, deque(maxlen=TOOL_PENDING_MAX)
            )
            if any(item.get("key") == key for item in queue):
                _debug_tool_frames(
                    "hook_capture",
                    session=_diagnostic_stream(session_id),
                    call_id=diag_call_id,
                    tool_name=diag_tool_name,
                    argument_type=argument_type,
                    status="rejected",
                    reason="duplicate",
                )
                return
            record["key"] = key
            record["content_key"] = content_key
            record["ts"] = time.monotonic()
            queue.append(record)
        _debug_tool_frames(
            "hook_capture",
            session=_diagnostic_stream(session_id),
            call_id=diag_call_id,
            tool_name=diag_tool_name,
            argument_type=argument_type,
            status="accepted",
            reason="stored",
        )

    def _prune_pending_locked(self, cutoff: float) -> None:
        """Drop whole queues whose newest call is older than ``cutoff``."""
        stale = [
            session_id
            for session_id, queue in self._pending_tools.items()
            if not queue or queue[-1].get("ts", 0.0) < cutoff
        ]
        for session_id in stale:
            self._pending_tools.pop(session_id, None)

    def pending_tool_calls(self, session_id: str) -> list[dict]:
        if not isinstance(session_id, str) or not session_id:
            return []
        cutoff = time.monotonic() - TOOL_PENDING_TTL
        with self._pending_lock:
            self._prune_pending_locked(cutoff)
            queue = self._pending_tools.get(session_id)
            if not queue:
                return []
            return [item for item in queue if item.get("ts", 0.0) >= cutoff]

    def forget_tool_call(self, session_id: str, key: str) -> None:
        with self._pending_lock:
            queue = self._pending_tools.get(session_id)
            if not queue:
                return
            remaining = deque(
                (item for item in queue if item.get("key") != key),
                maxlen=TOOL_PENDING_MAX,
            )
            if remaining:
                self._pending_tools[session_id] = remaining
            else:
                self._pending_tools.pop(session_id, None)

    def bind_ui_session(
        self, session: transport.StreamSession, session_id: str = ""
    ) -> None:
        """Make the active stream discoverable by its stream and Hermes ids."""
        with self._ui_state_lock:
            self._ui_sessions[session.chat_id] = session
            if isinstance(session_id, str) and session_id:
                self._ui_sessions[session_id] = session

    def unbind_ui_session(self, session: transport.StreamSession) -> None:
        with self._ui_state_lock:
            for key, current in list(self._ui_sessions.items()):
                if current is session:
                    self._ui_sessions.pop(key, None)

    def find_ui_session(
        self, session_id: str
    ) -> Optional[transport.StreamSession]:
        if not isinstance(session_id, str) or not session_id:
            return None
        with self._ui_state_lock:
            session = self._ui_sessions.get(session_id)
        if session is not None:
            return session
        if self.server is not None:
            session = self.server.session_for(session_id)
            if session is not None:
                return session
        # Hermes versions that do not pass the stream id in tool context leave
        # exactly one live stream; using it is safe and avoids losing the turn.
        with self._ui_state_lock:
            live = {
                id(candidate): candidate
                for candidate in self._ui_sessions.values()
                if not candidate.terminal and not candidate.cancelled
            }
        return next(iter(live.values())) if len(live) == 1 else None

    def claim_tool_call(
        self, session_id: str, tool_name: str, tool_call_id: str = ""
    ) -> Optional[dict]:
        """Claim one captured pre-execution call for a UI handler."""
        with self._pending_lock:
            queue = self._pending_tools.get(session_id)
            if not queue:
                return None
            for record in queue:
                if record.get("name") != tool_name:
                    continue
                if tool_call_id and record.get("id") != tool_call_id:
                    continue
                queue.remove(record)
                if not queue:
                    self._pending_tools.pop(session_id, None)
                return record
        return None

    def ui_call_count(self, session: transport.StreamSession) -> int:
        with self._pending_ui_lock:
            return sum(
                1 for pending in self._pending_ui.values()
                if pending.session is session
            )

    def begin_ui_call(
        self,
        session: transport.StreamSession,
        hermes_session_id: str,
        tool_call_id: str,
        mode: str,
    ) -> Optional[PendingUICall]:
        """Register one bounded pending call; None when the stream cap is hit."""
        if mode not in UI_RESPONSE_FOR_MODE:
            return None
        if not isinstance(tool_call_id, str) or not tool_call_id:
            return None
        if self.ui_call_count(session) >= UI_PENDING_MAX_PER_STREAM:
            return None
        request_id = secrets.token_hex(16)
        pending = types.SimpleNamespace(
            session=session,
            hermes_session_id=hermes_session_id,
            request_id=request_id,
            tool_call_id=tool_call_id,
            mode=mode,
            response_type=UI_RESPONSE_FOR_MODE[mode],
            future=concurrent.futures.Future(),
        )
        key = (id(session), request_id, tool_call_id)
        with self._pending_ui_lock:
            self._pending_ui[key] = pending
        return pending

    async def _ui_emit(
        self, session: transport.StreamSession, method: str, *args: Any, **kwargs: Any
    ) -> Any:
        """Run one stream write on the server loop, never on a worker loop."""
        loop = getattr(self.server, "_loop", None)
        coro = getattr(session, method)(*args, **kwargs)
        if loop is None or loop is asyncio.get_running_loop():
            return await coro
        return await asyncio.wrap_future(
            asyncio.run_coroutine_threadsafe(coro, loop)
        )

    def resolve_ui_response(
        self, session: transport.StreamSession, frame: dict
    ) -> bool:
        """Resolve exactly one matching pending call; duplicates are ignored."""
        request_id = frame.get("request_id")
        tool_call_id = frame.get("tool_call_id")
        response_type = frame.get("response_type")
        if not isinstance(request_id, str) or not request_id:
            return False
        if not isinstance(tool_call_id, str) or not tool_call_id:
            return False
        key = (id(session), request_id, tool_call_id)
        with self._pending_ui_lock:
            pending = self._pending_ui.get(key)
            if pending is None or pending.session is not session:
                return False
            if pending.response_type != response_type:
                return False
            if pending.future.done():
                self._pending_ui.pop(key, None)
                return False
            self._pending_ui.pop(key, None)
        pending.future.set_result(frame.get("payload"))
        if not session.terminal:
            _spawn_ui_write(
                session.emit_tool_result(
                    pending.request_id,
                    pending.tool_call_id,
                    pending.mode,
                )
            )
        return True

    def finish_ui_call(
        self,
        pending: PendingUICall,
        result: Any,
    ) -> None:
        key = (id(pending.session), pending.request_id, pending.tool_call_id)
        with self._pending_ui_lock:
            self._pending_ui.pop(key, None)
        if not pending.future.done():
            pending.future.set_result(result)

    def cancel_ui_call(
        self, session: transport.StreamSession, tool_call_id: str
    ) -> Optional[PendingUICall]:
        """Resolve one pending call by its tool-call id; None when already gone."""
        with self._pending_ui_lock:
            key = next(
                (
                    key
                    for key, pending in self._pending_ui.items()
                    if pending.session is session
                    and pending.tool_call_id == tool_call_id
                ),
                None,
            )
            pending = self._pending_ui.pop(key, None) if key is not None else None
        if pending is not None and not pending.future.done():
            pending.future.set_result(_ui_error("cancelled"))
        return pending

    def cancel_session_ui_calls(
        self, session: transport.StreamSession
    ) -> None:
        with self._pending_ui_lock:
            keys = [
                key for key, pending in self._pending_ui.items()
                if pending.session is session
            ]
            pendings = [self._pending_ui.pop(key) for key in keys]
        for pending in pendings:
            if not pending.future.done():
                pending.future.set_result(_ui_error("cancelled"))

    def cancel_all_ui_calls(self) -> None:
        with self._pending_ui_lock:
            pendings = list(self._pending_ui.values())
            self._pending_ui.clear()
        for pending in pendings:
            if not pending.future.done():
                pending.future.set_result(_ui_error("cancelled"))

    def _ui_call_context(
        self, mode: str, arguments: dict, context: dict
    ) -> Optional[tuple[transport.StreamSession, str, dict]]:
        session_id = context.get("session_id") or ""
        conversation_id = context.get("conversation_id") or ""
        session = self.find_ui_session(session_id or conversation_id)
        if session is None or session.terminal or session.cancelled:
            return None
        claim_id = session_id or conversation_id
        requested_id = context.get("tool_call_id") or ""
        record = self.claim_tool_call(claim_id, mode, requested_id)
        if record is not None:
            call_id = record.get("id") or requested_id
            arguments = record.get("arguments") or arguments
        else:
            call_id = requested_id
        if not isinstance(call_id, str) or not call_id:
            return None
        if not isinstance(arguments, dict):
            return None
        return session, call_id, arguments

    async def present_ui(self, arguments: dict, context: dict) -> None:
        """Announce one display-only UI call once; never waits."""
        resolved = self._ui_call_context("present", arguments, context)
        if resolved is None:
            return
        session, call_id, arguments = resolved
        key = f"id:{call_id}"
        if not self.mark_tool_announced(session.chat_id, key):
            return
        prepared = _bound_tool_arguments(arguments, "present")
        if prepared is None:
            return
        bounded, _truncated = prepared
        await self._ui_emit(
            session, "emit_tool", call_id, "present", bounded, mode="present"
        )

    async def begin_ui_wait(
        self, mode: str, arguments: dict, context: dict
    ) -> tuple[Optional[PendingUICall], str]:
        """Announce one interactive call; return the pending call or an encoded error."""
        resolved = self._ui_call_context(mode, arguments, context)
        if resolved is None:
            return None, _ui_error_json("no_active_stream")
        session, call_id, arguments = resolved
        key = f"id:{call_id}"
        if not self.mark_tool_announced(session.chat_id, key):
            return None, _ui_error_json("duplicate_call")
        prepared = _bound_tool_arguments(arguments, mode)
        if prepared is None:
            return None, _ui_error_json("invalid_arguments")
        bounded, _truncated = prepared
        pending = self.begin_ui_call(
            session, context.get("session_id") or session.chat_id, call_id, mode
        )
        if pending is None:
            return None, _ui_error_json("too_many_pending")
        try:
            announced = await self._ui_emit(
                session,
                "emit_tool",
                call_id,
                mode,
                bounded,
                mode=mode,
                request_id=pending.request_id,
            )
            waited = announced and await self._ui_emit(
                session, "emit_tool_wait", pending.request_id, call_id, mode
            )
        except Exception:
            announced = waited = False
        if not (announced and waited):
            self.finish_ui_call(pending, None)
            return None, _ui_error_json("frame_rejected")
        return pending, ""

    async def await_ui_wait(self, pending: PendingUICall) -> str:
        """Await one announced call's correlated response as a tool result."""
        try:
            payload = await asyncio.wait_for(
                asyncio.shield(asyncio.wrap_future(pending.future)),
                timeout=UI_PENDING_TIMEOUT,
            )
        except asyncio.TimeoutError:
            self.finish_ui_call(pending, None)
            return _ui_error_json("timeout")
        except asyncio.CancelledError:
            self.finish_ui_call(pending, None)
            raise
        if not isinstance(payload, dict):
            return _ui_error_json("cancelled")
        try:
            encoded = json.dumps(payload, ensure_ascii=False, allow_nan=False)
        except (TypeError, ValueError):
            return _ui_error_json("invalid_response")
        if len(encoded.encode("utf-8")) > TOOL_ARG_UI_MAX_BYTES:
            return _ui_error_json("response_too_large")
        return encoded

    async def wait_ui_call(
        self, mode: str, arguments: dict, context: dict
    ) -> str:
        """Announce and await one same-turn UI response as a tool result."""
        pending, error = await self.begin_ui_wait(mode, arguments, context)
        if pending is None:
            return error
        return await self.await_ui_wait(pending)

    async def announce_ui_tool(
        self,
        session: transport.StreamSession,
        tool_call_id: str,
        name: str,
        arguments: dict,
        mode: str,
        request_id: str = "",
    ) -> bool:
        return await session.emit_tool(
            tool_call_id,
            name,
            arguments,
            mode=mode,
            request_id=request_id,
        )

    async def start(self) -> transport.ChannelServer:
        if self._lifecycle_lock is None:
            self._lifecycle_lock = asyncio.Lock()
        async with self._lifecycle_lock:
            if self.server is not None and self.server.running:
                return self.server
            limits = transport.server_limits_from_env()
            server = self.server_factory(
                key_store=self.key_store,
                allowlist=self.allowlist,
                turn_timeout=transport.turn_timeout_from_env(),
                on_session_end=self._release_session_state,
                max_pending_handshakes=limits.max_pending_handshakes,
                max_streams_per_node=limits.max_streams_per_node,
                max_prompts_per_minute=limits.max_prompts_per_minute,
                max_response_bytes=limits.max_response_bytes,
            )
            server.on_ui_response = self.resolve_ui_response
            server.blobs_out_probe = self.blobs_out_available
            server.command_catalog_provider = build_command_catalog
            await server.start()
            self.server = server
            if self.blobsd_manager is not None:
                await self.blobsd_manager.start()
            return server

    async def stop(self) -> None:
        if self._lifecycle_lock is None:
            self._lifecycle_lock = asyncio.Lock()
        async with self._lifecycle_lock:
            self.cancel_all_ui_calls()
            if self.blobsd_manager is not None:
                await self.blobsd_manager.stop()
            server, self.server = self.server, None
            if server is not None:
                await server.stop()

    def _release_session_state(self, session: transport.StreamSession) -> None:
        current = (
            self.server.session_for(session.chat_id)
            if self.server is not None
            else None
        )
        if current is None or current is session:
            self.cancel_session_ui_calls(session)
            self.release_turn_state(session.chat_id)
            self.unbind_ui_session(session)
            self.router.release(session.chat_id)

    def node_id(self) -> str:
        return self.key_store.node_id()

    def blobs_out_available(self) -> bool:
        """True only while the configured sidecar is ready."""
        manager = self.blobsd_manager
        if manager is not None:
            return manager.is_ready()
        return False

    def files_status(self) -> str:
        if self.blobsd_config is None:
            return "disabled"
        manager = self.blobsd_manager
        if manager is None:
            return "unavailable (unsupported platform)"
        return manager.describe()

    def ticket(self) -> Optional[str]:
        if self.server is None:
            return None
        return self.server.ticket


def _endpoint_hint(*, node_id_missing: bool) -> str:
    if not transport.iroh_available():
        return (
            "the iroh Python package is not importable; run "
            "hermes plugins enable iroh-channel to install iroh>=1.2,<2 and "
            "accept the dependency prompt"
        )
    if node_id_missing:
        return (
            "the node id could not be derived; check the gateway log and the "
            f"state directory {transport.default_state_dir()} for key errors"
        )
    return (
        "the endpoint is not connected; set "
        "gateway.platforms.iroh.enabled=true and restart the gateway from a "
        "normal shell outside it, then check /iroh_info again"
    )


def format_info(service: ChannelService) -> str:
    running = service.server is not None and service.server.running
    try:
        node_id: Optional[str] = service.node_id()
    except Exception as exc:
        node_id = None
        logger.warning(
            "iroh node id unavailable: %s (check the gateway log and the "
            "state directory for key errors)",
            type(exc).__name__,
        )
    lines = [f"node id: {node_id if node_id else 'unavailable'}"]
    ticket = service.ticket() if running else None
    lines.append(f"ticket: {ticket if ticket else 'unavailable'}")
    lines.append(f"endpoint: {'running' if running else 'not running'}")
    lines.append(f"alpn: {transport.ALPN.decode()}")
    if service.server is not None and service.server.relay is not None:
        relay_text = service.server.relay.describe()
    else:
        try:
            relay_text = transport.parse_relay_setting(
                os.environ.get("HERMES_IROH_RELAY")
            ).describe()
        except transport.RelayConfigError:
            relay_text = "invalid configuration"
    lines.append(f"relay: {relay_text}")
    lines.append(f"allowlist entries: {len(service.allowlist.entries())}")
    lines.append(f"files: {service.files_status()}")
    lines.append(f"state dir: {transport.default_state_dir()}")
    if not running:
        hint = _endpoint_hint(node_id_missing=node_id is None)
        lines.append(f"hint: {hint}")
    return "\n".join(lines)


async def handle_info(service: ChannelService, args: str = "") -> str:
    del args
    return format_info(service)


async def _change_allowlist(
    service: ChannelService,
    args: str,
    *,
    usage: str,
    change: Callable[[str], Any],
) -> tuple[Optional[str], str]:
    """Normalize one node id and apply ``change``; returns (id, error line)."""
    parts = (args or "").split()
    if len(parts) != 1:
        return None, usage
    try:
        return await change(parts[0]), ""
    except ValueError as exc:
        return None, f"invalid node id: {exc}"
    except OSError as exc:
        return None, f"could not update allowlist: {type(exc).__name__}"


async def handle_allow(service: ChannelService, args: str = "") -> str:
    normalized, error = await _change_allowlist(
        service,
        args,
        usage="usage: /iroh_allow <client_node_id>",
        change=service.allowlist.add,
    )
    return error or f"allowlisted: {normalized}"


async def handle_revoke(service: ChannelService, args: str = "") -> str:
    normalized, error = await _change_allowlist(
        service,
        args,
        usage="usage: /iroh_revoke <client_node_id>",
        change=service.allowlist.remove,
    )
    if error:
        return error
    if service.allowlist.check(normalized):
        return (
            f"still authorized: {normalized} "
            f"({transport.Allowlist.ENV_VAR})"
        )
    return f"revoked: {normalized}"


def _read_field(source: Any, *names: str) -> Any:
    if source is None:
        return None
    for name in names:
        try:
            if isinstance(source, Mapping):
                value = source.get(name)
            else:
                value = getattr(source, name, None)
        except Exception:
            value = None
        if value is not None:
            return value
    return None


def _metadata_string(value: Any) -> Optional[str]:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or len(text) > METADATA_STRING_MAX or "://" in text:
        return None
    return text


def _metadata_int(value: Any) -> Optional[int]:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and math.isfinite(value) and value.is_integer():
        return int(value)
    return None


def _metadata_float(value: Any) -> Optional[float]:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
        if math.isfinite(number):
            return number
    return None


def _metadata_bool(value: Any) -> Optional[bool]:
    return value if isinstance(value, bool) else None


def _usage_counters(
    source: Any, *, prefix: str = "", require_io: bool = False
) -> dict:
    counters: dict[str, int] = {}
    for name, aliases in _USAGE_FIELDS:
        value = _metadata_int(
            _read_field(source, *(f"{prefix}{alias}" for alias in aliases))
        )
        if value is not None:
            counters[name] = value
    if "total_tokens" not in counters:
        input_tokens = counters.get("input_tokens")
        output_tokens = counters.get("output_tokens")
        if input_tokens is not None and output_tokens is not None:
            counters["total_tokens"] = input_tokens + output_tokens
    if require_io and not {
        "input_tokens",
        "output_tokens",
        "total_tokens",
    } <= counters.keys():
        return {}
    return counters


def _model_identity(settings: Any) -> dict:
    identity: dict[str, Any] = {}
    model = _metadata_string(_read_field(settings, "model", "model_name"))
    raw_provider = _read_field(settings, "provider", "provider_name")
    provider = _metadata_string(raw_provider)
    if provider is None:
        provider = _metadata_string(
            _read_field(raw_provider, "name", "value")
        )
    if model:
        identity["model"] = model
    if provider:
        identity["provider"] = provider
    return identity


def _context_fields(source: Any) -> dict:
    compressor = _read_field(source, "context_compressor")
    tokens = _metadata_int(
        _read_field(
            compressor,
            "last_prompt_tokens",
            "context_tokens",
            "current_tokens",
            "last_real_tokens",
        )
    )
    if tokens is None:
        tokens = _metadata_int(
            _read_field(source, "last_prompt_tokens", "context_tokens")
        )
    length = _metadata_int(
        _read_field(
            compressor, "context_length", "max_tokens", "context_window"
        )
    )
    if length is None:
        length = _metadata_int(
            _read_field(source, "context_length", "context_window")
        )
    if tokens is not None and length:
        tokens = min(tokens, length)
    fields: dict[str, Any] = {}
    if tokens is not None:
        fields["context_tokens"] = tokens
    if length is not None:
        fields["context_length"] = length
    if tokens is not None and length:
        fields["context_percent"] = max(
            0, min(100, round(tokens * 100 / length))
        )
    return fields


def _session_usage(agent: Any) -> dict:
    usage = _usage_counters(agent, prefix="session_")
    api_calls = _metadata_int(
        _read_field(agent, "session_api_calls", "api_calls")
    )
    if api_calls is not None:
        usage["api_calls"] = api_calls
    estimated = _metadata_float(
        _read_field(agent, "session_estimated_cost_usd", "estimated_cost_usd")
    )
    if estimated is not None:
        usage["estimated_cost_usd"] = estimated
    for field, names in (
        ("cost_status", ("session_cost_status", "cost_status")),
        ("cost_source", ("session_cost_source", "cost_source")),
    ):
        value = _metadata_string(_read_field(agent, *names))
        if value is not None:
            usage[field] = value
    usage.update(_context_fields(agent))
    return usage


def _credits_state(agent: Any) -> Any:
    if agent is None:
        return None
    getter = getattr(agent, "get_credits_state", None)
    if callable(getter):
        try:
            state = getter()
        except Exception:
            state = None
        if inspect.isawaitable(state):
            close = getattr(state, "close", None)
            if callable(close):
                close()
            state = None
        if state is not None:
            return state
    try:
        return getattr(agent, "_credits_state", None)
    except Exception:
        return None


def _credits_available(credits: Any) -> bool:
    if credits is None:
        return False
    if isinstance(credits, Mapping):
        return True
    has_data = getattr(credits, "has_data", None)
    if has_data is True:
        return True
    from_header = getattr(credits, "from_header", None)
    if from_header is True:
        return True
    if has_data is not None or from_header is not None:
        return False
    return True


def _add_amount_pair(
    target: dict,
    source: Any,
    usd_name: str,
    micros_name: str,
    *,
    include_micros: bool = True,
) -> None:
    micros = _metadata_int(_read_field(source, micros_name))
    usd = _metadata_float(_read_field(source, usd_name))
    if usd is None and micros is not None:
        usd = round(micros / MICROS_PER_USD, 6)
    if micros is not None and include_micros:
        target[micros_name] = micros
    if usd is not None:
        target[usd_name] = usd


def _binding_flag(gauge: Any) -> bool:
    return (
        _metadata_bool(
            _read_field(gauge, "binding", "is_binding", "primary")
        )
        is True
    )


def _normalize_gauge(gauge: Any) -> Optional[dict]:
    result: dict[str, Any] = {}
    identifier = _metadata_string(_read_field(gauge, "id"))
    label = _metadata_string(_read_field(gauge, "label"))
    used_bp = _metadata_int(_read_field(gauge, "used_bp"))
    resets_at_ms = _metadata_int(_read_field(gauge, "resets_at_ms"))
    if identifier is not None:
        result["id"] = identifier
    if label is not None:
        result["label"] = label
    if used_bp is not None:
        result["used_bp"] = used_bp
    if resets_at_ms is not None:
        result["resets_at_ms"] = resets_at_ms
    return result or None


def _plan_gauge(credits: Any) -> Optional[dict]:
    direct = _read_field(credits, "plan_gauge")
    if direct is not None:
        return _normalize_gauge(direct)
    gauges = _read_field(credits, "gauges")
    if not isinstance(gauges, (list, tuple)):
        gauges = _read_field(credits, "plan_gauges")
    if not isinstance(gauges, (list, tuple)) or not gauges:
        return None
    binding = _read_field(credits, "binding_gauge")
    if binding is None:
        binding = next(
            (gauge for gauge in gauges if _binding_flag(gauge)), None
        )
    full = _read_field(binding, "full") if binding is not None else None
    if full is None and binding is not None:
        used_bp = _metadata_int(_read_field(binding, "used_bp"))
        full = used_bp is not None and used_bp >= 10000
    day = next(
        (
            gauge
            for gauge in gauges
            if _read_field(gauge, "id") == "day"
            and _read_field(gauge, "scope") == "all"
        ),
        None,
    )
    chosen = binding if binding is not None and full else (day or binding)
    if chosen is None:
        chosen = gauges[0]
    return _normalize_gauge(chosen)


def _account_balance(
    credits: Any, fallback_provider: Optional[str]
) -> dict:
    if not _credits_available(credits):
        return {}
    fields: dict[str, Any] = {}
    _add_amount_pair(fields, credits, "remaining_usd", "remaining_micros")
    _add_amount_pair(
        fields, credits, "subscription_usd", "subscription_micros"
    )
    _add_amount_pair(
        fields,
        credits,
        "subscription_limit_usd",
        "subscription_limit_micros",
        include_micros=False,
    )
    _add_amount_pair(fields, credits, "purchased_usd", "purchased_micros")
    paid_access = _metadata_bool(_read_field(credits, "paid_access"))
    if paid_access is not None:
        fields["paid_access"] = paid_access
    as_of_ms = _metadata_int(_read_field(credits, "as_of_ms"))
    if as_of_ms:
        fields["as_of_ms"] = as_of_ms
    gauge = _plan_gauge(credits)
    if gauge is not None:
        fields["plan_gauge"] = gauge
    if not fields:
        return {}
    balance: dict[str, Any] = {}
    provider = _metadata_string(_read_field(credits, "provider"))
    provider = provider or fallback_provider
    if provider:
        balance["provider"] = provider
    balance.update(fields)
    return balance


def _captured_session_usage(stats: Any) -> dict:
    if not isinstance(stats, Mapping):
        return {}
    usage = _usage_counters(stats)
    api_calls = _metadata_int(_read_field(stats, "api_calls"))
    if api_calls is not None:
        usage["api_calls"] = api_calls
    usage.update(_context_fields(stats))
    return usage


def build_metadata(
    *,
    generated_at: str,
    latency_ms: int,
    model_settings: Any = None,
    turn_usage: Any = None,
    session_stats: Any = None,
    agent: Any = None,
) -> dict:
    metadata: dict[str, Any] = {
        "schema": METADATA_SCHEMA,
        "generated_at": generated_at,
        "latency_ms": max(0, _metadata_int(latency_ms) or 0),
    }
    identity = _model_identity(model_settings)
    metadata.update(identity)
    usage = _usage_counters(turn_usage, require_io=True)
    if usage:
        metadata["usage"] = usage
    session_usage = _session_usage(agent)
    session_usage.update(_captured_session_usage(session_stats))
    if session_usage:
        metadata["session_usage"] = session_usage
    balance = _account_balance(
        _credits_state(agent), identity.get("provider")
    )
    if balance:
        metadata["balance"] = balance
    return metadata


def _utc_timestamp(epoch_seconds: Optional[float] = None) -> str:
    moment = (
        datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)
        if epoch_seconds is not None
        else datetime.now(timezone.utc)
    )
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _session_latency_ms(session: Any) -> int:
    started = getattr(session, "started_monotonic", None)
    if started is None:
        return 0
    return max(0, int(round((time.monotonic() - started) * 1000)))


def _stream_source_for(adapter: Any, node_id: str, chat_id: str) -> Any:
    return adapter.build_source(
        chat_id=chat_id,
        chat_name=node_id,
        chat_type="dm",
        user_id=node_id,
        user_name=node_id[:12],
    )


def _stream_source(
    adapter: Any, session: transport.StreamSession
) -> Any:
    return _stream_source_for(adapter, session.node_id, session.chat_id)


def _session_source(adapter: Any, session: transport.StreamSession) -> Any:
    build_source = getattr(adapter, "build_source", None)
    if not callable(build_source):
        return None
    try:
        return _stream_source(adapter, session)
    except Exception:
        return None


async def _session_model_settings(adapter: Any, source: Any) -> Any:
    accessor = getattr(adapter, "get_session_model_settings", None)
    if not callable(accessor):
        return None
    try:
        settings = accessor(source)
        if inspect.isawaitable(settings):
            settings = await settings
    except Exception:
        return None
    return settings


def _model_picker_row(entry: Any, current_provider: str) -> dict:
    models = _read_field(entry, "models")
    total_models = _read_field(entry, "total_models")
    if total_models is None and isinstance(models, (list, tuple)):
        total_models = len(models)
    slug = _read_field(entry, "slug")
    is_current = _read_field(entry, "is_current")
    if not isinstance(is_current, bool):
        is_current = isinstance(slug, str) and slug == current_provider
    return {
        "slug": slug,
        "name": _read_field(entry, "name"),
        "models": models,
        "total_models": total_models,
        "is_current": is_current,
    }


def build_model_catalog_provider(adapter: Any) -> Optional[Callable[..., Any]]:
    """Read a session's model catalog through Hermes' public accessors."""
    settings_accessor = getattr(adapter, "get_session_model_settings", None)
    providers_accessor = getattr(
        adapter, "list_session_model_picker_providers", None
    )
    if not callable(settings_accessor) or not callable(providers_accessor):
        return None

    async def read_catalog(node_id: str, session_id: str) -> Any:
        def read() -> tuple[Any, Any]:
            source = _stream_source_for(
                adapter, node_id, transport.make_chat_id(node_id, session_id)
            )
            return (
                settings_accessor(source),
                providers_accessor(
                    source,
                    max_models=transport.MAX_MODELS_PER_PROVIDER,
                    include_moa=True,
                ),
            )

        try:
            settings, providers = await asyncio.to_thread(read)
        except Exception as exc:
            logger.debug(
                "iroh model catalog accessor failed: %s", type(exc).__name__
            )
            return None
        if settings is None or providers is None:
            return None
        if not isinstance(providers, (list, tuple)):
            return None
        identity = _model_identity(settings)
        current_provider = identity.get("provider", "")
        return {
            "providers": [
                _model_picker_row(entry, current_provider)
                for entry in providers
            ],
            "current_model": identity.get("model", ""),
            "current_provider": current_provider,
        }

    return read_catalog


def _session_write_guarded() -> Any:
    """Hermes' live-turn delete guard, or None on an older gateway."""
    try:
        from persistence.core.errors import SessionWriteGuarded
    except Exception:
        return None
    return SessionWriteGuarded


def _session_row_absent(persistence: Any, session_id: str) -> bool:
    """True only when the store confirms no row remains for *session_id*."""
    try:
        return persistence.sessions.get(session_id) is None
    except Exception:
        return False


def build_session_delete_handler(adapter: Any) -> Optional[Callable[..., Any]]:
    """Delete the Hermes session mapped to a node id + client session id.

    Mirrors ``DELETE /api/sessions/{id}``: the persistence helper removes the
    row, lineage, retired media, and transcript, then the routing map drops the
    id so a later message cannot resurrect it (#42422).
    """
    key_accessor = getattr(adapter, "_source_session_key", None)
    store = getattr(adapter, "_session_store", None)
    if (
        not callable(key_accessor)
        or not callable(getattr(adapter, "build_source", None))
        or not callable(getattr(store, "peek_session_id", None))
        or not callable(getattr(store, "remove_by_session_id", None))
        # Resolves the owning profile from the routing key, whatever scope is
        # active; the ambient `persistence` property would pick the wrong one.
        or not callable(getattr(store, "_persistence_for_key", None))
    ):
        return None
    try:
        from gateway.platforms.api_server_store import delete_session
    except Exception:
        return None

    async def delete(node_id: str, session_id: str) -> bool:
        def remove() -> bool:
            routing = getattr(adapter, "_session_store", None)
            source = _stream_source_for(
                adapter, node_id, transport.make_chat_id(node_id, session_id)
            )
            key = key_accessor(source)
            hermes_session_id = routing.peek_session_id(key)
            if not isinstance(hermes_session_id, str) or not hermes_session_id:
                return False
            persistence = routing._persistence_for_key(key)
            if persistence is None:
                raise RuntimeError("session persistence unavailable")
            try:
                removed = delete_session(
                    persistence,
                    hermes_session_id,
                    persistence.scope.profile_dir / "sessions",
                )
            except Exception:
                # A post-delete step (hook, media, transcript) may fail after the
                # row is gone; a surviving route would recreate it on the next
                # prompt (#42422).
                if _session_row_absent(persistence, hermes_session_id):
                    routing.remove_by_session_id(hermes_session_id)
                raise
            # False means the row was already absent; drop that stale route too.
            routing.remove_by_session_id(hermes_session_id)
            return bool(removed)

        try:
            return await asyncio.to_thread(remove)
        except Exception as exc:
            guarded = _session_write_guarded()
            if guarded is not None and isinstance(exc, guarded):
                raise transport.PromptError(
                    transport.ERR_SESSION_BUSY
                ) from exc
            raise

    return delete


def _turn_agent(state: Any) -> Any:
    turn = _read_field(state, "turn")
    agent = _read_field(turn, "agent")
    if agent is not None:
        return agent
    for name in ("turn_agent", "agent", "cached_agent", "active_agent"):
        agent = _read_field(state, name)
        if agent is not None:
            return agent
    return None


def _usable_agent(agent: Any) -> bool:
    if agent is None:
        return False
    try:
        from gateway.run import _AGENT_PENDING_SENTINEL
    except Exception:
        return True
    return agent is not _AGENT_PENDING_SENTINEL


def _lookup(lookup: Any, key: Any) -> Any:
    if not callable(lookup):
        return None
    try:
        return lookup(key)
    except Exception:
        return None


def _live_agent(adapter: Any, source: Any) -> Any:
    runner = getattr(adapter, "gateway_runner", None)
    if runner is None or source is None:
        return None
    key_for_source = getattr(runner, "_session_key_for_source", None)
    if not callable(key_for_source):
        return None
    try:
        key = key_for_source(source)
    except Exception:
        return None
    resident = _lookup(getattr(runner, "_resident_agent_for", None), key)
    if _usable_agent(resident):
        return resident
    state = _lookup(getattr(runner, "_peek_session_state", None), key)
    agent = _turn_agent(state)
    if _usable_agent(agent):
        return agent
    cached = _lookup(getattr(runner, "_cached_agent_for", None), key)
    if _usable_agent(cached):
        return cached
    return None


def _execution_holder_value(holder: Any) -> Any:
    if holder is None:
        return None
    if isinstance(holder, contextvars.ContextVar):
        try:
            return holder.get()
        except Exception:
            return None
    getter = getattr(holder, "get", None)
    if callable(getter) and not isinstance(holder, Mapping):
        try:
            return getter()
        except Exception:
            return None
    if callable(holder) and not isinstance(holder, type):
        try:
            return holder()
        except Exception:
            return None
    return holder


def _execution_payload() -> Any:
    try:
        from gateway import session_results
    except Exception:
        return None
    holder = getattr(session_results, "execution_result", None)
    return _execution_holder_value(holder)


def _execution_usage(value: Any) -> Any:
    usage = _read_field(value, "usage")
    if usage is not None:
        return usage
    return value


def _oneline_text(text: str) -> str:
    return " ".join(str(text).split())


def _is_secret_key(name: str) -> bool:
    normalized = str(name).lower().replace("-", "_")
    return any(part in normalized for part in _TOOL_SECRET_KEY_PARTS)


def _clip_utf8(text: str, limit: int) -> str:
    encoded = text.encode("utf-8")
    if len(encoded) <= limit:
        return text
    return encoded[:limit].decode("utf-8", "ignore") + "\u2026"


def _redact_secret_values(text: str) -> str:
    for pattern in _TOOL_SECRET_VALUE_PATTERNS:
        text = pattern.sub("[redacted]", text)
    return text


def _bound_tool_value(
    value: Any,
    depth: int,
    truncated: list[bool],
    preserved_omit_keys: frozenset[str] = frozenset(),
    *,
    ui_mode: bool = False,
) -> Any:
    depth_max = TOOL_ARG_UI_DEPTH_MAX if ui_mode else TOOL_ARG_DEPTH_MAX
    string_max = TOOL_ARG_UI_STRING_MAX if ui_mode else TOOL_ARG_STRING_MAX
    keys_max = TOOL_ARG_UI_KEYS_MAX if ui_mode else TOOL_ARG_KEYS_MAX
    items_max = TOOL_ARG_UI_ITEMS_MAX if ui_mode else TOOL_ARG_ITEMS_MAX
    if depth > depth_max:
        truncated[0] = True
        return "[truncated]"
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isfinite(value):
            return value
        truncated[0] = True
        return "[unsupported]"
    if isinstance(value, str):
        clipped = _clip_utf8(value, string_max)
        redacted = _redact_secret_values(clipped)
        if redacted != value:
            truncated[0] = True
        return redacted
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for index, (key, item) in enumerate(value.items()):
            if index >= keys_max:
                truncated[0] = True
                break
            name = str(key)[:128]
            normalized = name.lower().replace("-", "_")
            preserve = ui_mode or (depth == 0 and normalized in preserved_omit_keys)
            if normalized in _TOOL_OMIT_KEYS and not preserve:
                result[name] = "[omitted]"
                truncated[0] = True
            elif _is_secret_key(name):
                result[name] = "[redacted]"
                truncated[0] = True
            else:
                result[name] = _bound_tool_value(
                    item,
                    depth + 1,
                    truncated,
                    preserved_omit_keys,
                    ui_mode=ui_mode,
                )
        return result
    if isinstance(value, (list, tuple)):
        result_list = []
        for index, item in enumerate(value):
            if index >= items_max:
                truncated[0] = True
                break
            result_list.append(
                _bound_tool_value(
                    item,
                    depth + 1,
                    truncated,
                    preserved_omit_keys,
                    ui_mode=ui_mode,
                )
            )
        return result_list
    truncated[0] = True
    return "[unsupported]"


def _reject_json_constant(value: str) -> None:
    """Reject non-finite JSON constants that Python accepts by default."""
    raise ValueError(f"non-finite JSON constant: {value}")


def _json_size(value: Any) -> int:
    return len(
        json.dumps(
            value, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
    )


def _bound_tool_arguments(
    arguments: Any, tool_name: str = ""
) -> Optional[tuple[dict, bool]]:
    """Return ``(object, truncated)`` or None when no safe object can be built."""
    if not isinstance(arguments, Mapping):
        return None
    tool_name = _base_tool_name(tool_name)
    preserved = frozenset({"file"}) if tool_name == "read_file" else frozenset()
    ui_mode = tool_name in UI_TOOL_NAMES
    limit = TOOL_ARG_UI_MAX_BYTES if ui_mode else TOOL_ARG_MAX_BYTES
    truncated = [False]
    bounded = _bound_tool_value(
        arguments, 0, truncated, preserved, ui_mode=ui_mode
    )
    if not isinstance(bounded, dict):
        return None
    # One accounting pass: keep every encoded piece's size, so the truncation
    # loop below never re-serializes the whole object.
    key_sizes: dict[str, int] = {}
    value_sizes: dict[str, int] = {}
    marker_size = _json_size("[truncated]")
    for key in list(bounded):
        try:
            key_size = _json_size(key)
            value_size = _json_size(bounded[key])
            if value_size > limit:
                bounded[key] = "[truncated]"
                value_size = marker_size
                truncated[0] = True
        except (TypeError, ValueError):
            return None
        key_sizes[key] = key_size
        value_sizes[key] = value_size
    total = (
        2
        + sum(key_sizes[key] + 1 + value_sizes[key] for key in bounded)
        + max(0, len(bounded) - 1)
    )
    while bounded:
        if total <= limit:
            break
        if (
            ui_mode
            and isinstance(bounded.get("content"), str)
            and bounded["content"] != "[truncated]"
        ):
            target = "content"
        elif (
            ui_mode
            and "components" in bounded
            and bounded["components"] != "[truncated]"
        ):
            target = "components"
        else:
            target, _dropped = bounded.popitem()
            total -= key_sizes.pop(target) + 1 + value_sizes.pop(target)
            if bounded:
                total -= 1
            truncated[0] = True
            continue
        total += marker_size - value_sizes[target]
        value_sizes[target] = marker_size
        bounded[target] = "[truncated]"
        truncated[0] = True
    if not bounded and arguments:
        return None
    return bounded, truncated[0]


def _agent_history(agent: Any) -> list:
    best: list = []
    for name in (
        "_session_messages",
        "messages",
        "_messages",
        "conversation_history",
        "_conversation_history",
        "history",
    ):
        value = _read_field(agent, name)
        if isinstance(value, list) and len(value) > len(best):
            best = value
    return best


def _tool_call_record(call: Any) -> Optional[dict]:
    function = _read_field(call, "function")
    name = _read_field(function, "name")
    if name is None:
        name = _read_field(call, "name", "tool_name")
    raw_arguments = _read_field(function, "arguments")
    if raw_arguments is None:
        raw_arguments = _read_field(call, "arguments", "args")
    if isinstance(raw_arguments, str):
        try:
            raw_arguments = json.loads(
                raw_arguments, parse_constant=_reject_json_constant
            )
        except (TypeError, ValueError, RecursionError):
            return None
    if not isinstance(raw_arguments, Mapping):
        return None
    if not isinstance(name, str) or not name:
        return None
    identifier = _read_field(call, "id", "tool_call_id")
    return {
        "id": identifier if isinstance(identifier, str) else "",
        "name": _base_tool_name(name),
        "arguments": dict(raw_arguments),
    }


def _recent_tool_calls(messages: list) -> list[dict]:
    records: list[dict] = []
    start = max(0, len(messages) - TOOL_HISTORY_MESSAGES)
    for index in range(len(messages) - 1, -1, -1):
        message = messages[index]
        if isinstance(message, Mapping) and message.get("role") == "user":
            start = max(start, index + 1)
            break
    for message in messages[start:]:
        if not isinstance(message, Mapping) or message.get("role") != "assistant":
            continue
        calls = _read_field(message, "tool_calls")
        if not isinstance(calls, (list, tuple)):
            continue
        for call in calls:
            record = _tool_call_record(call)
            if record is not None:
                records.append(record)
    return records


def _argument_strings(value: Any, depth: int = 0) -> list[str]:
    if depth > TOOL_ARG_DEPTH_MAX:
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, Mapping):
        strings: list[str] = []
        for item in value.values():
            strings.extend(_argument_strings(item, depth + 1))
            if len(strings) >= 16:
                break
        return strings[:16]
    if isinstance(value, (list, tuple)):
        strings = []
        for item in value:
            strings.extend(_argument_strings(item, depth + 1))
            if len(strings) >= 16:
                break
        return strings[:16]
    return []


def _line_matches_arguments(line: str, arguments: Mapping) -> bool:
    normalized_line = _oneline_text(line)
    if not normalized_line:
        return False
    for value in _argument_strings(arguments):
        normalized = _oneline_text(value)
        if len(normalized) < TOOL_MATCH_MIN:
            continue
        if normalized[:TOOL_MATCH_PREFIX] in normalized_line:
            return True
    return False


_FILE_TOOL_NAMES = frozenset({"read_file", "write_file"})
_READ_PATH_KEYS = ("path", "file", "filepath", "file_path")
_FILE_MARKER_RE = re.compile(
    r"^\s*(?:[^\w\s]+(?:\s*[^\w\s]+)*\s*)?"
    r"(read_file|write_file|Reading|Writing)(?![A-Za-z0-9_])"
)
_READ_LINE_SUFFIX_RE = re.compile(r"\s+L\d+(?:-\d+)?$")
_PRESENT_PROGRESS_RE = re.compile(r"\bpresent(?:\.\.\.|…)(?:\s|$)")


def _normalized_path(value: str) -> str:
    return value.strip().replace("\\", "/")


def _leading_file_marker(text: str) -> Optional[str]:
    match = _FILE_MARKER_RE.match(text)
    return match.group(1) if match is not None else None


def _raw_file_selector(tail: str) -> Optional[str]:
    tail = tail.strip()
    if tail.startswith("("):
        body = tail[1:].strip()
        close = re.search(r"\)\s*(?:\.\.\.|…)?\s*$", body)
        if close is not None:
            body = body[: close.start()].strip()
        if body.startswith("{"):
            try:
                decoded = json.loads(body, parse_constant=_reject_json_constant)
            except (TypeError, ValueError, RecursionError):
                decoded = None
            if isinstance(decoded, Mapping):
                path = decoded.get("path")
                if isinstance(path, str):
                    return path
        path_match = re.search(
            r"\bpath\s*=\s*(?:\"([^\"]*)\"|'([^']*)'|([^,}\s]+))",
            body,
        )
        if path_match is not None:
            return next(
                (group for group in path_match.groups() if group is not None),
                None,
            )
    tail = tail.lstrip(":= ")
    if tail[:1] in ("'", '"'):
        end = tail.find(tail[0], 1)
        if end > 0:
            return tail[1:end]
    return tail or None


def _file_selector(line: str, operation: str) -> Optional[str]:
    text = _oneline_text(line)
    marker_match = _FILE_MARKER_RE.match(text)
    if marker_match is None:
        return None
    marker = marker_match.group(1)
    tail = text[marker_match.end() :].strip()
    if marker in _FILE_TOOL_NAMES:
        return _raw_file_selector(tail)
    label = "Reading" if operation == "read_file" else "Writing"
    if marker != label:
        return None
    return tail.lstrip(": ").strip() or None


def _clean_file_selector(selector: str, operation: str) -> tuple[str, bool]:
    visible = selector.strip()
    if operation == "read_file":
        visible = _READ_LINE_SUFFIX_RE.sub("", visible).rstrip()
    truncated = visible.endswith(("...", "…"))
    if truncated:
        marker_length = 1 if visible.endswith("…") else 3
        visible = visible[:-marker_length].rstrip()
    if operation == "read_file":
        visible = _READ_LINE_SUFFIX_RE.sub("", visible).rstrip()
    if len(visible) >= 2 and visible[0] == visible[-1] and visible[0] in (
        "'",
        '"',
    ):
        visible = visible[1:-1]
    return visible, truncated


def _file_selector_matches(
    operation: str, arguments: Mapping, selector: str
) -> bool:
    visible, truncated = _clean_file_selector(selector, operation)
    if len(visible) < TOOL_MATCH_MIN:
        return False
    visible = _normalized_path(visible)
    keys = _READ_PATH_KEYS if operation == "read_file" else ("path",)
    for key in keys:
        value = arguments.get(key)
        if not isinstance(value, str):
            continue
        path = _normalized_path(value)
        if not path:
            continue
        if operation == "write_file":
            if path.startswith(visible):
                return True
            continue
        if "/" not in visible:
            basename = path.rsplit("/", 1)[-1]
            matches = (
                basename.startswith(visible)
                if truncated
                else basename == visible
            )
            if matches:
                return True
        else:
            matches = path.startswith(visible) if truncated else path == visible
            if matches:
                return True
    return False


def _line_matches_record(line: str, record: Mapping) -> bool:
    name = record.get("name")
    arguments = record.get("arguments")
    if not isinstance(name, str) or not isinstance(arguments, Mapping):
        return False
    text = _oneline_text(line)
    marker = _leading_file_marker(text)
    if marker in _FILE_TOOL_NAMES:
        if name != marker:
            return False
        selector = _file_selector(text, name)
        return selector is not None and _file_selector_matches(
            name, arguments, selector
        )
    if marker == "Writing":
        if name != "write_file":
            return False
        selector = _file_selector(text, name)
        return selector is not None and _file_selector_matches(
            name, arguments, selector
        )
    if marker == "Reading":
        if name == "read_file":
            selector = _file_selector(text, name)
            return selector is not None and _file_selector_matches(
                name, arguments, selector
            )
        if name == "web_extract":
            return _line_matches_arguments(line, arguments)
        return False
    if name in _FILE_TOOL_NAMES:
        return False
    if name == "present":
        return _PRESENT_PROGRESS_RE.search(text) is not None
    return _line_matches_arguments(line, arguments)


def _tool_call_key(record: Mapping) -> str:
    identifier = record.get("id")
    if isinstance(identifier, str) and identifier:
        return f"id:{identifier}"
    return _tool_call_content_key(record)


def _tool_call_content_key(record: Mapping) -> str:
    try:
        encoding = json.dumps(
            record.get("arguments"),
            sort_keys=True,
            ensure_ascii=True,
            separators=(",", ":"),
            default=str,
            allow_nan=False,
        )
    except (TypeError, ValueError, RecursionError):
        return ""
    digest = hashlib.sha256(
        f"{record.get('name')}\0{encoding}".encode("utf-8")
    ).hexdigest()
    return f"args:{digest}"


def _progress_lines(delta: str) -> list[str]:
    return [line.strip() for line in delta.splitlines() if line.strip()]


def collect_tool_frames(
    service: ChannelService,
    adapter: Any,
    session: transport.StreamSession,
    delta: str,
) -> list[dict]:
    """Best-effort structured tool calls for the progress lines in ``delta``.

    The rendered line is only a selector: the payload always comes from the
    recorded arguments. No history, no match, or an ambiguous match yields an
    empty list and leaves the text stream untouched.
    """
    lines = _progress_lines(delta)
    stream = _diagnostic_stream(session.chat_id)
    if not lines or adapter is None:
        _debug_tool_frames(
            "candidate_select",
            stream=stream,
            pending=0,
            history=0,
            records=0,
            candidates=0,
            matches=0,
            reason="no_lines" if not lines else "no_adapter",
        )
        return []
    source = _session_source(adapter, session)
    agent = _live_agent(adapter, source)
    if agent is None:
        for _line in lines:
            _debug_tool_frames(
                "candidate_select",
                stream=stream,
                pending=0,
                history=0,
                records=0,
                candidates=0,
                matches=0,
                reason="no_agent",
            )
        return []
    agent_session_id = _read_field(agent, "session_id")
    if not isinstance(agent_session_id, str):
        agent_session_id = ""
    diagnostic_private = (
        agent_session_id,
        session.chat_id,
        getattr(session, "node_id", ""),
    )
    pending_records = service.pending_tool_calls(agent_session_id)
    history_records = service.history_tool_calls(
        session.chat_id, _agent_history(agent)
    )
    records: list[tuple[dict, str]] = []
    seen_keys: set[str] = set()
    seen_content: set[str] = set()
    for record in (*pending_records, *history_records):
        # prompt_user/render_spec announce themselves from their handlers; a
        # display-only present may still arrive with a progress line.
        if record.get("name") in ("prompt_user", "render_spec"):
            continue
        key = _tool_call_key(record)
        content_key = record.get("content_key") or _tool_call_content_key(record)
        if not key or key in seen_keys or content_key in seen_content:
            continue
        seen_keys.add(key)
        if content_key:
            seen_content.add(content_key)
        records.append((record, key))
    if not records:
        for _line in lines:
            _debug_tool_frames(
                "candidate_select",
                stream=stream,
                pending=len(pending_records),
                history=len(history_records),
                records=0,
                candidates=0,
                matches=0,
                reason="no_records",
            )
        return []
    frames: list[dict] = []
    for line in lines:
        candidates = [
            (record, key)
            for record, key in records
            if not service.tool_announced(session.chat_id, key)
        ]
        matches = [
            (record, key)
            for record, key in candidates
            if _line_matches_record(line, record)
        ]
        announced_matches = [
            (record, key)
            for record, key in records
            if service.tool_announced(session.chat_id, key)
            and _line_matches_record(line, record)
        ]
        if not matches:
            reason = "already_announced" if announced_matches else "no_match"
        elif len(matches) > 1:
            reason = "ambiguous"
        else:
            reason = "matched"
        _debug_tool_frames(
            "candidate_select",
            stream=stream,
            pending=len(pending_records),
            history=len(history_records),
            records=len(records),
            candidates=len(candidates),
            matches=len(matches),
            reason=reason,
        )
        matched_keys = {key for _record, key in matches}
        for record, key in candidates[:TOOL_FRAME_DEBUG_CANDIDATES_MAX]:
            _debug_tool_frames(
                "candidate",
                stream=stream,
                call_id=_diagnostic_identifier(
                    record.get("id", ""), diagnostic_private
                ),
                tool_name=_diagnostic_identifier(
                    record.get("name", ""), diagnostic_private
                ),
                matched=key in matched_keys,
            )
        if len(matches) != 1:
            continue
        record, key = matches[0]
        service.mark_tool_announced(session.chat_id, key)
        service.forget_tool_call(agent_session_id, key)
        prepared = _bound_tool_arguments(record["arguments"], record["name"])
        if prepared is None:
            _debug_tool_frames(
                "frame_prepare",
                stream=stream,
                call_id=_diagnostic_identifier(
                    record["id"], diagnostic_private
                ),
                tool_name=_diagnostic_identifier(
                    record["name"], diagnostic_private
                ),
                status="skipped",
                reason="invalid_arguments",
            )
            continue
        arguments, truncated = prepared
        _debug_tool_frames(
            "frame_prepare",
            stream=stream,
            call_id=_diagnostic_identifier(
                record["id"], diagnostic_private
            ),
            tool_name=_diagnostic_identifier(
                record["name"], diagnostic_private
            ),
            status="prepared",
            reason="bounded",
            truncated=truncated,
        )
        frame = {
            "id": str(record["id"])[:128],
            "name": record["name"],
            "arguments": arguments,
            "truncated": truncated,
        }
        if record["name"] == "present":
            frame["mode"] = "present"
        frames.append(frame)
    return frames


async def collect_response_metadata(
    adapter: Any,
    session: transport.StreamSession,
    *,
    now: Optional[float] = None,
) -> dict:
    source = _session_source(adapter, session)
    model_settings = await _session_model_settings(adapter, source)
    execution = _execution_payload()
    return build_metadata(
        generated_at=_utc_timestamp(now),
        latency_ms=_session_latency_ms(session),
        model_settings=model_settings,
        turn_usage=_execution_usage(execution),
        session_stats=_read_field(execution, "session_usage"),
        agent=_live_agent(adapter, source),
    )


async def deliver_message(
    service: ChannelService,
    session: transport.StreamSession,
    content: str,
    *,
    finalize: bool,
    metadata_factory: Optional[
        Callable[[transport.StreamSession], Any]
    ] = None,
    tool_frames_factory: Optional[
        Callable[[transport.StreamSession, str], Any]
    ] = None,
) -> None:
    if session.terminal:
        _debug_tool_frames(
            "final_delivery",
            stream=_diagnostic_stream(session.chat_id),
            status="skipped",
            reason="terminal",
            delta_length=0,
            frames=0,
        )
        return
    delta = service.router.consume(session.chat_id, content, final=finalize)
    frames: Any = None
    emitted_frames = 0
    collection_failed = False
    if delta and tool_frames_factory is not None:
        try:
            frames = tool_frames_factory(session, delta)
            if inspect.isawaitable(frames):
                frames = await frames
        except Exception as exc:
            logger.debug(
                "iroh tool frame collection failed: %s", type(exc).__name__
            )
            frames = None
            collection_failed = True
        for frame in frames or ():
            if not isinstance(frame, Mapping):
                continue
            name = frame.get("name")
            arguments = frame.get("arguments")
            if not isinstance(name, str) or not isinstance(arguments, Mapping):
                continue
            await session.emit_tool(
                frame.get("id") if isinstance(frame.get("id"), str) else "",
                name,
                dict(arguments),
                truncated=bool(frame.get("truncated")),
                mode=frame.get("mode") if isinstance(frame.get("mode"), str) else None,
                title=frame.get("title") if isinstance(frame.get("title"), str) else None,
                display=frame.get("display") if isinstance(frame.get("display"), str) else None,
                request_id=(
                    frame.get("request_id")
                    if isinstance(frame.get("request_id"), str)
                    else None
                ),
            )
            emitted_frames += 1
    if delta:
        await session.append(delta)
    if finalize:
        _debug_tool_frames(
            "final_delivery",
            stream=_diagnostic_stream(session.chat_id),
            status="failed" if collection_failed else "collected",
            reason=(
                "collection_failed"
                if collection_failed
                else "new_text"
                if delta
                else "no_new_text"
            ),
            delta_length=len(delta),
            frames=emitted_frames,
        )
    if finalize and service.router.mark_terminal(session.chat_id):
        metadata: Optional[dict] = None
        if metadata_factory is not None:
            try:
                metadata = await metadata_factory(session)
            except Exception as exc:
                logger.debug(
                    "iroh response metadata collection failed: %s",
                    type(exc).__name__,
                )
                metadata = None
        await session.finish(metadata=metadata)
        service.router.release(session.chat_id)
        service.release_turn_state(session.chat_id)


async def _stage_attachments(
    attachments: tuple[transport.AttachmentData, ...],
) -> tuple[str, ...]:
    from gateway.platforms.base import cache_media_bytes_async

    staged = []
    for attachment in attachments:
        metadata = attachment.metadata
        if metadata.mime in IMAGE_MIME_TYPES:
            cached = await cache_media_bytes_async(
                attachment.data,
                filename=metadata.name,
                mime_type=metadata.mime,
                default_kind="image",
            )
            if cached is None or not cached.path:
                raise ValueError("Hermes rejected attachment")
            staged.append(cached.path)
        else:
            from gateway.platforms.base import cache_document_from_bytes_async

            path = await cache_document_from_bytes_async(
                attachment.data, filename=metadata.name
            )
            if not path:
                raise ValueError("Hermes rejected attachment")
            staged.append(path)
    return tuple(staged)


def _hermes_session_id(adapter: Any, source: Any) -> str:
    """Best-effort Hermes session id for a source; empty when unavailable."""
    try:
        key = adapter._source_session_key(source)
        store = getattr(adapter, "_session_store", None)
        peek = getattr(store, "peek_session_id", None)
        value = peek(key) if callable(peek) else None
        return value if isinstance(value, str) else ""
    except Exception:
        return ""


def build_prompt_handler(
    service: ChannelService, adapter: Any, event_factory: Callable[..., Any]
) -> transport.PromptHandler:
    async def _on_prompt(
        session: transport.StreamSession,
        text: str,
        attachments: tuple[transport.AttachmentData, ...] = (),
    ) -> None:
        source = _stream_source(adapter, session)
        if attachments:
            try:
                staged = await _stage_attachments(attachments)
            except Exception as exc:
                logger.debug(
                    "iroh attachment staging failed: %s", type(exc).__name__
                )
                await session.fail(transport.ERR_ATTACHMENT_REJECTED)
                return
            from gateway.platforms.base import MessageType

            event = event_factory(
                text=text,
                source=source,
                media_urls=list(staged),
                media_types=[item.metadata.mime for item in attachments],
                media_filenames=[item.metadata.name for item in attachments],
                message_type=MessageType.TEXT,
                media_text_inlined=[],
            )
        else:
            event = event_factory(text=text, source=source)
        service.router.reset(session.chat_id)
        service.release_tool_tracking(session.chat_id)
        service.bind_ui_session(session)
        hermes_session_id = _hermes_session_id(adapter, source)
        service.bind_ui_session(session, hermes_session_id)

        async def _flush_before_fail(message: str) -> str | None:
            if message not in (transport.ERR_INTERNAL, transport.ERR_TIMEOUT):
                return None
            return service.router.flush(session.chat_id)

        session.before_fail = _flush_before_fail
        try:
            await adapter.handle_message(event)
            # Some Hermes versions assign the durable session id while handling
            # the first prompt, so bind the alias again after dispatch.
            service.bind_ui_session(
                session, _hermes_session_id(adapter, source)
            )
        except Exception:
            logger.exception("iroh prompt submission failed")
            await session.fail(transport.ERR_INTERNAL)

    return _on_prompt


def _read_ctx_value(ctx: Any, name: str) -> Optional[str]:
    """Best-effort read of a plugin/platform config value; None if absent."""
    for source in (
        ctx,
        getattr(ctx, "config", None),
        getattr(ctx, "plugin_config", None),
    ):
        if source is None:
            continue
        try:
            if isinstance(source, Mapping):
                value = source.get(name)
            else:
                value = getattr(source, name, None)
        except Exception:
            value = None
        if isinstance(value, str) and value.strip():
            return value.strip()
        if isinstance(source, Mapping) and isinstance(source.get("config"), Mapping):
            nested = source["config"].get(name)
            if isinstance(nested, str) and nested.strip():
                return nested.strip()
    return None


def _platform_entry_fields() -> set[str]:
    try:
        from gateway.platform_registry import PlatformEntry
    except Exception:
        return set()
    try:
        return {field.name for field in dataclasses.fields(PlatformEntry)}
    except (TypeError, AttributeError):
        return set()


def _check_requirements() -> bool:
    return transport.iroh_available()


def _validate_config(config: Any) -> bool:
    del config
    return transport.iroh_available()


def _no_active_stream_result(send_result: Any) -> Any:
    return send_result(success=False, error="no active iroh stream")


def _gateway_clarify() -> Any:
    from approval import clarify_gateway

    return clarify_gateway


def _clarify_prompt_payload(
    question: str, choices: Any, multi_select: bool
) -> dict:
    """One built-in clarify question as an interactive `prompt_user` form."""
    children: list[dict] = []
    if choices:
        options = [{"label": str(choice), "value": str(choice)} for choice in choices]
        control: dict[str, Any] = {
            "_type": "CheckboxGroup" if multi_select else "RadioGroup",
            "name": "q0",
            "options": options,
            "required": not multi_select,
        }
        if not multi_select:
            control["defaultValue"] = options[0]["value"]
        children.append(control)
        children.append(
            {
                "_type": "Input",
                "name": "q0_other",
                "label": "Other",
                "placeholder": "Type your answer",
                "required": False,
            }
        )
    else:
        children.append({"_type": "Input", "name": "q0", "required": True})
    children.append({"_type": "Button", "label": "Send", "submit": True})
    children.append(
        {
            "_type": "Button",
            "label": "Skip",
            "_action": {"type": "answer", "value": CLARIFY_SKIP_VALUE},
        }
    )
    children.append(
        {
            "_type": "Button",
            "label": "Cancel",
            "_action": {"type": "answer", "value": CLARIFY_CANCEL_VALUE},
        }
    )
    return {
        "question": question,
        "components": [
            {"_type": "Form", "_action": {"type": "answer"}, "children": children}
        ],
    }


def _clarify_answer(payload: dict, multi_select: bool) -> str:
    """Selected choice, free text, or skip from one `prompt_user` answer."""
    value = payload.get("value")
    if value == CLARIFY_SKIP_VALUE:
        return _gateway_clarify().SKIPPED
    if value == CLARIFY_CANCEL_VALUE:
        return _clarify_cancelled()
    if isinstance(value, dict):
        other = value.get("q0_other")
        if isinstance(other, str) and other.strip():
            return other.strip()
        value = value.get("q0")
    if value is None:
        return ""
    if multi_select:
        selected = value if isinstance(value, list) else [value]
        return json.dumps([str(item) for item in selected], ensure_ascii=False)
    return str(value)


def _resolve_clarify(clarify_id: str, response: str) -> bool:
    try:
        return bool(_gateway_clarify().resolve_gateway_clarify(clarify_id, response))
    except Exception as exc:
        logger.debug("clarify resolve skipped: %s", type(exc).__name__)
        return False


def _clarify_cancelled() -> str:
    try:
        return _gateway_clarify().CANCELLED
    except Exception:
        return "\x00cancelled"


def build_adapter_class(
    service: ChannelService,
    base: Any,
    platform: Any,
    send_result: Any,
    event_factory: Callable[..., Any],
) -> Any:
    class IrohChannelAdapter(base):
        supports_async_delivery = False
        max_message_length = 0

        def __init__(self, config: Any) -> None:
            super().__init__(config, platform)
            self._server: Optional[transport.ChannelServer] = None
            self._clarify_tasks: dict[str, asyncio.Task] = {}
            self._clarify_sessions: dict[str, transport.StreamSession] = {}

        async def connect(self, *, is_reconnect: bool = False) -> bool:
            del is_reconnect
            try:
                server = await service.start()
            except Exception as exc:
                detail = str(exc).strip()
                reason = type(exc).__name__
                if detail:
                    reason = f"{reason}: {detail}"
                logger.error(
                    "iroh channel failed to start (%s): see /iroh_info and "
                    "the gateway log; if the platform is disabled, set "
                    "gateway.platforms.iroh.enabled=true and restart the "
                    "gateway from a normal shell outside it",
                    reason,
                )
                return False
            self._server = server
            server.set_prompt_handler(
                build_prompt_handler(service, self, event_factory)
            )
            model_catalog_provider = build_model_catalog_provider(self)
            if model_catalog_provider is not None:
                server.model_catalog_provider = model_catalog_provider
            session_delete_handler = build_session_delete_handler(self)
            if session_delete_handler is not None:
                server.session_delete_handler = session_delete_handler
            self._mark_connected()
            return True

        async def disconnect(self) -> None:
            await service.stop()
            self._server = None
            self._mark_disconnected()

        async def send(
            self,
            chat_id: str,
            content: str,
            reply_to: Any = None,
            metadata: Any = None,
        ) -> Any:
            del reply_to
            session = self._session(chat_id)
            if session is None:
                return _no_active_stream_result(send_result)
            meta = metadata if isinstance(metadata, Mapping) else {}
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    "iroh send metadata keys: %s content_length=%d",
                    sorted(str(key) for key in meta),
                    len(content),
                )
            finalize = bool(meta.get("notify") or meta.get("final"))
            if meta.get("_interim_send"):
                finalize = False
            elif not finalize and not meta.get("expect_edits") and session.slash_prompt:
                finalize = True
            return await self._deliver(chat_id, content, finalize=finalize)

        async def send_clarify(
            self,
            chat_id: str,
            question: str,
            choices: Any,
            clarify_id: str,
            session_key: str,
            metadata: Any = None,
        ) -> Any:
            """Render Hermes' native clarify card as `prompt_user` UI."""
            del session_key, metadata
            session = self._session(chat_id)
            if session is None:
                return _no_active_stream_result(send_result)
            multi_select = False
            try:
                pending = _gateway_clarify().get_pending(clarify_id)
                multi_select = bool(getattr(pending, "multi_select", False))
            except Exception:
                pass
            payload = _clarify_prompt_payload(question, choices, multi_select)
            ui_pending, error = await service.begin_ui_wait(
                "prompt_user",
                payload,
                {"session_id": session.chat_id, "tool_call_id": clarify_id},
            )
            if ui_pending is None:
                return send_result(success=False, error=error)
            task = asyncio.create_task(
                self._clarify_await(ui_pending, clarify_id, multi_select)
            )
            self._clarify_tasks[clarify_id] = task
            self._clarify_sessions[clarify_id] = session

            def _done(_task: asyncio.Task) -> None:
                self._clarify_tasks.pop(clarify_id, None)
                self._clarify_sessions.pop(clarify_id, None)

            task.add_done_callback(_done)
            return send_result(success=True, message_id=clarify_id)

        async def retire_clarify_card(
            self, clarify_id: str, notice: Any = None
        ) -> None:
            """Retire a pending clarify card when the gateway stops waiting."""
            del notice
            session = self._clarify_sessions.get(clarify_id)
            if session is None:
                return
            pending = service.cancel_ui_call(session, clarify_id)
            if pending is not None and not session.terminal:
                await service._ui_emit(
                    session,
                    "emit_tool_result",
                    pending.request_id,
                    clarify_id,
                    "prompt_user",
                )

        async def _clarify_await(
            self,
            ui_pending: PendingUICall,
            clarify_id: str,
            multi_select: bool,
        ) -> None:
            raw = await service.await_ui_wait(ui_pending)
            try:
                answer_payload = json.loads(raw)
            except (TypeError, ValueError):
                answer_payload = None
            if not isinstance(answer_payload, dict) or answer_payload.get("ok") is False:
                _resolve_clarify(clarify_id, _clarify_cancelled())
                return
            _resolve_clarify(clarify_id, _clarify_answer(answer_payload, multi_select))

        async def edit_message(
            self,
            chat_id: str,
            message_id: str,
            content: str,
            *,
            finalize: bool = False,
        ) -> Any:
            del message_id
            return await self._deliver(chat_id, content, finalize=finalize)

        async def _deliver(
            self, chat_id: str, content: str, *, finalize: bool
        ) -> Any:
            session = self._session(chat_id)
            if session is None:
                return _no_active_stream_result(send_result)
            await deliver_message(
                service,
                session,
                content,
                finalize=finalize,
                metadata_factory=self._response_metadata,
                tool_frames_factory=self._tool_frames,
            )
            return send_result(success=True, message_id=session.chat_id)

        def _tool_frames(
            self, session: transport.StreamSession, delta: str
        ) -> list[dict]:
            return collect_tool_frames(service, self, session, delta)

        async def _response_metadata(
            self, session: transport.StreamSession
        ) -> dict:
            return await collect_response_metadata(self, session)

        async def send_typing(self, *args: Any, **kwargs: Any) -> None:
            del args, kwargs
            return None

        async def delete_message(self, *args: Any, **kwargs: Any) -> bool:
            del args, kwargs
            return False

        async def get_chat_info(self, chat_id: str) -> dict:
            session = self._session(chat_id)
            name = session.node_id if session is not None else chat_id
            return {"name": name, "type": "dm"}

        def _session(
            self, chat_id: str
        ) -> Optional[transport.StreamSession]:
            if self._server is None:
                return None
            return self._server.session_for(chat_id)

    return IrohChannelAdapter


def register(ctx: Any) -> None:
    """Hermes plugin entry point."""
    if not transport.iroh_available():
        logger.warning(
            "iroh SDK is not importable; the iroh platform stays unavailable "
            "until `hermes plugins enable iroh-channel` installs "
            "iroh>=1.2,<2 and the gateway is restarted"
        )

    service = ChannelService.get()
    ui_available = _register_tools(ctx, service)
    serve_files_available = _register_blobsd(ctx, service)
    _register_tool_capture_hook(ctx, service)
    _register_platform(ctx, service, ui_available, serve_files_available)
    _register_commands(ctx, service)


def _load_tools() -> Any:
    """Import the sibling ``tools`` module, never one shadowing it."""
    try:
        from . import tools as iroh_tools
    except ImportError:
        import tools as iroh_tools

        _tools_path = getattr(iroh_tools, "__file__", None)
        if _tools_path is None or (
            Path(_tools_path).resolve().parent
            != Path(__file__).resolve().parent
        ):
            raise ImportError(
                "refusing to load tools from outside the plugin directory"
            ) from None
    return iroh_tools


def _register_tools(ctx: Any, service: ChannelService) -> bool:
    """Register the model-facing tools; True when the UI tools are available."""
    iroh_tools = _load_tools()
    iroh_tools.configure(service)
    return iroh_tools.register_tools(ctx)


def _register_blobsd(ctx: Any, service: ChannelService) -> bool:
    """Resolve the sidecar config (optional, fail-closed) and register the tool."""
    try:
        from . import blobsd as iroh_blobsd
    except ImportError:
        import blobsd as iroh_blobsd
    blobsd_config = iroh_blobsd.resolve_config(
        os.environ,
        transport.default_state_dir(),
        files_dir=_read_ctx_value(ctx, "files_dir"),
        blobsd_socket=_read_ctx_value(ctx, "blobsd_socket"),
    )
    service.blobsd_config = blobsd_config
    if blobsd_config is not None:
        try:
            from . import blobsd_manager
        except ImportError:
            import blobsd_manager
        factory = service.blobsd_manager_factory or blobsd_manager.BlobsdManager
        service.blobsd_manager = factory(
            blobsd_config,
            state_dir=transport.default_state_dir(),
            allowlist=service.allowlist,
            allowlist_path=getattr(
                service.allowlist, "path", transport.default_allowlist_path()
            ),
            plugin_yaml=Path(__file__).with_name("plugin.yaml"),
        )
    return (
        _load_tools().register_serve_files(ctx, service, blobsd_config)
        if blobsd_config is not None
        else False
    )


def _register_tool_capture_hook(ctx: Any, service: ChannelService) -> None:
    """Observer-only ``pre_tool_call`` hook: keep full args for a later line."""

    def _remember_tool_call(**kwargs: Any) -> None:
        try:
            service.remember_tool_call(
                kwargs.get("session_id", ""),
                kwargs.get("tool_call_id", ""),
                kwargs.get("tool_name", ""),
                kwargs.get("args"),
            )
        except Exception as exc:
            logger.debug(
                "iroh tool-call capture skipped: %s", type(exc).__name__
            )
        return None

    register_hook = getattr(ctx, "register_hook", None)
    if callable(register_hook):
        try:
            register_hook("pre_tool_call", _remember_tool_call)
        except Exception as exc:
            logger.debug(
                "iroh pre_tool_call hook registration skipped: %s",
                type(exc).__name__,
            )


def _register_platform(
    ctx: Any,
    service: ChannelService,
    ui_available: bool,
    serve_files_available: bool,
) -> None:
    from gateway.config import Platform
    from gateway.platforms.base import BasePlatformAdapter, SendResult
    from gateway.platforms.event import MessageEvent

    def _adapter_factory(config: Any) -> Any:
        # Hermes only accepts the platform name after ctx.register_platform has
        # added it to the platform registry, so construct it when the adapter is
        # created rather than during plugin registration.
        adapter_class = build_adapter_class(
            service,
            BasePlatformAdapter,
            Platform(PLATFORM_NAME),
            SendResult,
            MessageEvent,
        )
        return adapter_class(config)

    kwargs: dict[str, Any] = {
        "name": PLATFORM_NAME,
        "label": PLATFORM_LABEL,
        "adapter_factory": _adapter_factory,
        "check_fn": _check_requirements,
        "validate_config": _validate_config,
        "platform_hint": _platform_hint(
            ui_available,
            serve_files_available,
            str(getattr(service.blobsd_config, "files_dir", "") or "") or None,
        ),
        "max_message_length": 0,
        "emoji": "\U0001f517",
        "install_hint": (
            "The iroh Python package is not importable in the Hermes "
            "environment. Declare it in pyproject.toml (iroh>=1.2,<2) and "
            "re-enable the plugin so Hermes prepares its dependencies."
        ),
    }
    known = _platform_entry_fields()
    if "install_hint" not in known:
        kwargs.pop("install_hint", None)
    if "trusted_inbound" in known:
        kwargs["trusted_inbound"] = True
    if "supports_async_delivery" in known:
        kwargs["supports_async_delivery"] = False
    ctx.register_platform(**kwargs)


def _register_commands(ctx: Any, service: ChannelService) -> None:

    def _command_handler(
        handler: Callable[[ChannelService, str], Any],
    ) -> Callable[..., Any]:
        async def _handler(
            raw_args: str = "", *args: Any, **handler_kwargs: Any
        ) -> str:
            del args, handler_kwargs
            return await handler(service, raw_args)

        return _handler

    def _register_command(name: str, handler: Any, description: str) -> None:
        command_handler = _command_handler(handler)
        ctx.register_command(
            name=name,
            handler=command_handler,
            description=description,
        )
        # Hermes messaging normalizes underscores to hyphens; CLI lookup is exact.
        ctx.register_command(
            name=name.replace("_", "-"),
            handler=command_handler,
            description=description,
        )

    _register_command(
        name="iroh_info",
        handler=handle_info,
        description="Show the Iroh node id, ticket, relay mode, and allowlist size",
    )
    _register_command(
        name="iroh_allow",
        handler=handle_allow,
        description="Authorize a client node id: /iroh_allow <client_node_id>",
    )
    _register_command(
        name="iroh_revoke",
        handler=handle_revoke,
        description="Revoke a client node id: /iroh_revoke <client_node_id>",
    )
