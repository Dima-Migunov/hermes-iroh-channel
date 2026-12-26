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

from hermes_channel_common.adapter import (
    ChannelCore,
    ResponseRouter,
    build_adapter_class as _library_build_adapter_class,
    live_agent,
    read_field,
    turn_agent,
)
from hermes_channel_common.metadata import (
    MICROS_PER_USD,
    build_metadata,
    build_command_catalog as _library_build_command_catalog,
    build_model_catalog_provider as _library_model_catalog_provider,
    fallback_command_catalog as _library_fallback_command_catalog,
    normalize_command_name as _normalize_command_name,
    session_latency_ms,
    utc_timestamp,
)
from hermes_channel_common.names import base_tool_name
from hermes_channel_common.payload import (
    TOOL_ARG_DEPTH_MAX,
    TOOL_ARG_ITEMS_MAX,
    TOOL_ARG_KEYS_MAX,
    TOOL_ARG_MAX_BYTES,
    TOOL_ARG_STRING_MAX,
    TOOL_ARG_UI_DEPTH_MAX,
    TOOL_ARG_UI_ITEMS_MAX,
    TOOL_ARG_UI_KEYS_MAX,
    TOOL_ARG_UI_MAX_BYTES,
    TOOL_ARG_UI_STRING_MAX,
    bound_tool_arguments,
    clip_utf8,
    is_secret_key,
    json_size,
    redact_secret_values,
)
from hermes_channel_common.tool_stream import (
    FrameDebug,
    ToolStream,
    agent_history,
    argument_strings,
    line_matches_record,
    progress_lines,
    recent_tool_calls,
    tool_call_content_key,
    tool_call_key,
    tool_call_record,
)
from hermes_channel_common import ui_sessions as _ui_sessions_module

_DEFERRED_UI_WRITES = _ui_sessions_module._DEFERRED_WRITES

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

UI_TOOL_NAMES = frozenset({"present", "prompt_user", "render_spec"})
TOOL_PREFIX = "iroh_"
OWNED_TOOL_NAMES = frozenset((*UI_TOOL_NAMES, "serve_files"))


def _base_tool_name(name: str) -> str:
    """Map a prefixed registration name back to the wire/tool mode name."""
    return base_tool_name(name, TOOL_PREFIX)


def _bound_tool_arguments(
    arguments: Any, tool_name: str = ""
) -> Optional[tuple[dict, bool]]:
    return bound_tool_arguments(arguments, tool_name, tool_prefix=TOOL_PREFIX)


_json_size = json_size
_clip_utf8 = clip_utf8
_redact_secret_values = redact_secret_values
_is_secret_key = is_secret_key


def _tool_call_record(call: Any) -> Optional[dict]:
    return tool_call_record(call, TOOL_PREFIX)


def _recent_tool_calls(messages: list) -> list[dict]:
    return recent_tool_calls(messages, TOOL_PREFIX)


def _tool_call_key(record: Mapping) -> str:
    return tool_call_key(record)


_tool_call_content_key = tool_call_content_key
_turn_agent = turn_agent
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
DEFAULT_CANCEL_TIMEOUT = 5.0


class _ActiveTurn:
    def __init__(
        self,
        *,
        chat_id: str,
        adapter: Any,
        source: Any,
        session_key: Optional[str],
        event: Any,
        session: Any,
    ) -> None:
        self.chat_id = chat_id
        self.adapter = adapter
        self.source = source
        self.session_key = session_key
        self.event = event
        self.session = session
        self.completed = asyncio.Event()
        self.processing_started = False
        self.cancel_started = False
        self.cancel_done = asyncio.Event()
        self.cancel_result: Optional[str] = None


TOOL_FRAME_DEBUG_ENV = "HERMES_IROH_DEBUG_TOOL_FRAMES"
_debug = FrameDebug(logger, TOOL_FRAME_DEBUG_ENV, "iroh tool-frames")
_tool_frame_debug_enabled = _debug.enabled
_diagnostic_token = _debug.token
_diagnostic_stream = _debug.stream
_diagnostic_identifier = _debug.identifier
_debug_tool_frames = _debug.log


def _ui_error(error: str, **fields: Any) -> dict:
    """The one error shape a UI tool result uses; key order is contractual."""
    return {"ok": False, "error": error, **fields}


def _ui_error_json(error: str, **fields: Any) -> str:
    return json.dumps(_ui_error(error, **fields), separators=(",", ":"))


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


_PLUGIN_COMMANDS = {
    name: {"description": description, "args_hint": args_hint}
    for name, _alias, description, args_hint in _FALLBACK_COMMANDS
}


def build_command_catalog() -> list[dict]:
    """Gateway-available built-ins plus the plugin's slash commands."""
    return _library_build_command_catalog(_PLUGIN_COMMANDS)


def _fallback_command_catalog() -> list[dict]:
    return _library_fallback_command_catalog(_PLUGIN_COMMANDS)


def _readable_directory(raw: Any) -> Optional[Path]:
    if raw is None:
        return None
    try:
        text = os.fspath(raw)
    except TypeError:
        return None
    if not isinstance(text, str) or not text.strip() or "\x00" in text:
        return None
    try:
        path = Path(text).expanduser().resolve(strict=True)
        if not path.is_dir():
            return None
        if not os.access(path, os.R_OK | os.X_OK):
            return None
        with os.scandir(path):
            pass
        return path
    except (OSError, RuntimeError, ValueError):
        return None


def _served_files_root(service: "ChannelService") -> Optional[Path]:
    config = getattr(service, "blobsd_config", None)
    raw = getattr(config, "files_dir", None) if config is not None else None
    if raw is None:
        raw = os.environ.get("HERMES_IROH_FILES_DIR")
    return _readable_directory(raw)


def build_managed_files_handler(service: "ChannelService") -> Any:
    """Build the shared managed-files service; None keeps the feature hidden."""
    try:
        from hermes_channel_common.managed_files import ManagedFiles
    except Exception as exc:
        logger.warning(
            "iroh managed files unavailable: shared library import failed (%s)",
            type(exc).__name__,
        )
        return None
    try:
        return ManagedFiles.from_environment(
            served_root=_served_files_root(service)
        )
    except Exception as exc:
        logger.warning(
            "iroh managed files unavailable: root policy failed (%s)",
            type(exc).__name__,
        )
        return None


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
        self._server: Optional[transport.ChannelServer] = None
        self._lifecycle_lock: Optional[asyncio.Lock] = None
        self.core = ChannelCore(
            platform_name=PLATFORM_NAME,
            label=PLATFORM_LABEL,
            hint=PLATFORM_HINT,
            tool_prefix=TOOL_PREFIX,
            stream_source=_session_source,
            clarify_skip=CLARIFY_SKIP_VALUE,
            clarify_cancel=CLARIFY_CANCEL_VALUE,
            clarify_gateway=lambda: _gateway_clarify(),
            debug=_debug,
            binder=lambda arguments, name: _bound_tool_arguments(arguments, name),
            router_buffer_lines=False,
        )
        self.blobsd_config: Any = None
        self.blobsd_manager: Any = None
        self._active_turns: dict[str, _ActiveTurn] = {}
        self.cancel_timeout = DEFAULT_CANCEL_TIMEOUT

    @classmethod
    def get(cls) -> "ChannelService":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    @classmethod
    def reset(cls) -> None:
        cls._instance = None

    @property
    def router(self) -> ResponseRouter:
        return self.core.router

    @property
    def server(self) -> Optional[transport.ChannelServer]:
        return self._server

    @server.setter
    def server(self, value: Optional[transport.ChannelServer]) -> None:
        self._server = value
        core = getattr(self, "core", None)
        if core is not None:
            core.ui.server = value

    @property
    def _pending_tools(self) -> dict:
        return self.core.tools._pending

    def release_tool_tracking(self, chat_id: str) -> None:
        self.core.tools.release_tracking(chat_id)

    def release_turn_state(self, chat_id: str) -> None:
        self.core.release_turn_state(chat_id)

    def history_tool_calls(self, chat_id: str, messages: list) -> list[dict]:
        return self.core.tools.history_tool_calls(chat_id, messages)

    def mark_tool_announced(self, chat_id: str, key: str) -> bool:
        return self.core.tools.mark_announced(chat_id, key)

    def tool_announced(self, chat_id: str, key: str) -> bool:
        return self.core.tools.is_announced(chat_id, key)

    def remember_tool_call(
        self, session_id: str, tool_call_id: str, name: str, arguments: Any
    ) -> None:
        self.core.tools.remember_tool_call(session_id, tool_call_id, name, arguments)

    def pending_tool_calls(self, session_id: str) -> list[dict]:
        return self.core.tools.pending_tool_calls(session_id)

    def forget_tool_call(self, session_id: str, key: str) -> None:
        self.core.tools.forget_tool_call(session_id, key)

    def claim_tool_call(
        self, session_id: str, tool_name: str, tool_call_id: str = ""
    ) -> Optional[dict]:
        return self.core.tools.claim_tool_call(session_id, tool_name, tool_call_id)

    def bind_ui_session(
        self, session: transport.StreamSession, session_id: str = ""
    ) -> None:
        self.core.ui.bind(session, session_id)

    def unbind_ui_session(self, session: transport.StreamSession) -> None:
        self.core.ui.unbind(session)

    def find_ui_session(
        self, session_id: str
    ) -> Optional[transport.StreamSession]:
        return self.core.ui.find(session_id)

    def ui_call_count(self, session: transport.StreamSession) -> int:
        return self.core.ui.call_count(session)

    def begin_ui_call(
        self,
        session: transport.StreamSession,
        hermes_session_id: str,
        tool_call_id: str,
        mode: str,
    ) -> Optional[PendingUICall]:
        return self.core.ui.begin_call(session, hermes_session_id, tool_call_id, mode)

    async def _ui_emit(
        self, session: transport.StreamSession, method: str, *args: Any, **kwargs: Any
    ) -> Any:
        return await self.core.ui.emit(session, method, *args, **kwargs)

    def resolve_ui_response(
        self, session: transport.StreamSession, frame: dict
    ) -> bool:
        return self.core.ui.resolve_response(session, frame)

    def finish_ui_call(self, pending: PendingUICall, result: Any) -> None:
        self.core.ui.finish_call(pending, result)

    def cancel_ui_call(
        self, session: transport.StreamSession, tool_call_id: str
    ) -> Optional[PendingUICall]:
        return self.core.ui.cancel_call(session, tool_call_id)

    def cancel_session_ui_calls(self, session: transport.StreamSession) -> None:
        self.core.ui.cancel_session(session)

    def cancel_all_ui_calls(self) -> None:
        self.core.ui.cancel_all()

    async def present_ui(self, arguments: dict, context: dict) -> str:
        return await self.core.ui.present(arguments, context)

    async def begin_ui_wait(
        self, mode: str, arguments: dict, context: dict
    ) -> tuple[Optional[PendingUICall], str]:
        return await self.core.ui.begin_wait(mode, arguments, context)

    async def await_ui_wait(self, pending: PendingUICall) -> str:
        return await self.core.ui.await_wait(pending)

    async def wait_ui_call(
        self, mode: str, arguments: dict, context: dict
    ) -> str:
        return await self.core.ui.wait(mode, arguments, context)

    async def announce_ui_tool(
        self,
        session: transport.StreamSession,
        tool_call_id: str,
        name: str,
        arguments: dict,
        mode: str,
        request_id: str = "",
    ) -> bool:
        return await self.core.ui.emit(
            session,
            "emit_tool",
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
            transport.repair_state_permissions(
                key_path=self.key_store.path,
                allowlist_path=self.allowlist.path,
            )
            limits = transport.server_limits_from_env()
            server = self.server_factory(
                key_store=self.key_store,
                allowlist=self.allowlist,
                turn_timeout=transport.turn_timeout_from_env(),
                on_session_end=self._release_session_state,
                on_client_stop=self._on_client_stop,
                max_pending_handshakes=limits.max_pending_handshakes,
                max_streams_per_node=limits.max_streams_per_node,
                max_prompts_per_minute=limits.max_prompts_per_minute,
                max_response_bytes=limits.max_response_bytes,
            )
            server.on_ui_response = self.resolve_ui_response
            server.blobs_out_probe = self.blobs_out_available
            server.blobs_in_probe = self.blobs_in_probe
            server.blobs_receive = self.receive_inbound_blob
            server.command_catalog_provider = build_command_catalog
            server.managed_files_handler = await asyncio.to_thread(
                build_managed_files_handler, self
            )
            await server.start()
            self.server = server
            self.core.ui.server = server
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
            self.core.ui.server = None
            if server is not None:
                await server.stop()

    def _remember_active_turn(
        self,
        session: transport.StreamSession,
        adapter: Any,
        source: Any,
        event: Any,
    ) -> _ActiveTurn:
        turn = _ActiveTurn(
            chat_id=session.chat_id,
            adapter=adapter,
            source=source,
            session_key=_derive_session_key(adapter, source, event),
            event=event,
            session=session,
        )
        self._active_turns[session.chat_id] = turn
        return turn

    def _forget_active_turn(
        self,
        chat_id: str,
        *,
        session: Any = None,
        turn: Optional[_ActiveTurn] = None,
    ) -> None:
        current = self._active_turns.get(chat_id)
        if current is None:
            return
        if session is not None and current.session is not session:
            return
        if turn is not None and current is not turn:
            return
        current.completed.set()
        self._active_turns.pop(chat_id, None)

    def _find_turn_for_event(self, event: Any) -> Optional[_ActiveTurn]:
        for turn in self._active_turns.values():
            if turn.event is event:
                return turn
        chat_id = _event_chat_id(event)
        if chat_id:
            turn = self._active_turns.get(chat_id)
            if turn is not None and (
                turn.event is None
                or getattr(turn.event, "source", None)
                is getattr(event, "source", None)
            ):
                return turn
        return None

    def mark_processing_started(self, event: Any) -> None:
        turn = self._find_turn_for_event(event)
        if turn is not None:
            turn.processing_started = True

    def mark_processing_completed(self, event: Any, outcome: Any = None) -> None:
        del outcome
        turn = self._find_turn_for_event(event)
        if turn is not None:
            turn.completed.set()

    async def _on_client_stop(self, session: transport.StreamSession) -> None:
        self.core.ui.cancel_session(session)
        await self.cancel_active_turn(session.chat_id)

    async def cancel_active_turn(self, chat_id: str) -> Optional[str]:
        """Request cancellation of the active Hermes turn for *chat_id*.

        Bounded and idempotent: concurrent or repeated calls share one
        cancellation request and wait for the same completion result.
        """
        turn = self._active_turns.get(chat_id)
        if turn is None:
            return None
        if turn.cancel_started:
            if not turn.cancel_done.is_set():
                try:
                    await asyncio.wait_for(
                        turn.cancel_done.wait(), timeout=self.cancel_timeout
                    )
                except asyncio.TimeoutError:
                    pass
            return turn.cancel_result
        turn.cancel_started = True
        if turn.completed.is_set():
            turn.cancel_result = "completed"
            turn.cancel_done.set()
            return turn.cancel_result
        try:
            turn.cancel_result = await asyncio.wait_for(
                self._cancel_turn(turn), timeout=self.cancel_timeout
            )
        except asyncio.TimeoutError:
            logger.info("iroh audit: client stop cancel reason=timeout")
            turn.cancel_result = "timeout"
        except asyncio.CancelledError:
            logger.info("iroh audit: client stop cancel reason=cancelled")
            turn.cancel_result = "cancelled"
            raise
        except Exception as exc:
            logger.info(
                "iroh audit: client stop cancel reason=%s", type(exc).__name__
            )
            turn.cancel_result = "error"
        finally:
            if turn.cancel_result is None:
                turn.cancel_result = "error"
            turn.cancel_done.set()
        return turn.cancel_result

    async def _cancel_turn(self, turn: _ActiveTurn) -> str:
        if turn.completed.is_set():
            return "completed"
        adapter = turn.adapter
        source = turn.source
        agent = live_agent(adapter, source)
        if agent is not None:
            interrupt = getattr(agent, "interrupt", None)
            if callable(interrupt):
                try:
                    args, kwargs = _interrupt_call_arguments(interrupt)
                    await _await_if_needed(interrupt(*args, **kwargs))
                except Exception as exc:
                    logger.info(
                        "iroh audit: client stop interrupt reason=%s",
                        type(exc).__name__,
                    )
        session_key = turn.session_key
        source_chat_id = read_field(source, "chat_id")
        if not isinstance(source_chat_id, str) or not source_chat_id:
            source_chat_id = turn.chat_id
        activity = getattr(adapter, "interrupt_session_activity", None)
        if session_key and callable(activity):
            try:
                await _call_seam(
                    activity,
                    (
                        ((session_key, source_chat_id), {}),
                        ((session_key,), {"chat_id": source_chat_id}),
                        ((session_key,), {}),
                    ),
                )
            except Exception as exc:
                logger.info(
                    "iroh audit: client stop activity reason=%s",
                    type(exc).__name__,
                )
        if agent is None and session_key:
            cancel_processing = getattr(
                adapter, "cancel_session_processing", None
            )
            if callable(cancel_processing):
                try:
                    await _call_seam(
                        cancel_processing,
                        (
                            (
                                (session_key,),
                                {
                                    "release_guard": True,
                                    "discard_pending": False,
                                },
                            ),
                            ((session_key,), {}),
                        ),
                    )
                except Exception as exc:
                    logger.info(
                        "iroh audit: client stop processing reason=%s",
                        type(exc).__name__,
                    )
        if not turn.completed.is_set():
            await turn.completed.wait()
        return "cancelled"

    def _release_session_state(self, session: transport.StreamSession) -> None:
        current = (
            self.server.session_for(session.chat_id)
            if self.server is not None
            else None
        )
        if current is None or current is session:
            self._forget_active_turn(session.chat_id, session=session)
            self.core.ui.release_session(session)
            self.release_turn_state(session.chat_id)
            self.router.release(session.chat_id)

    def node_id(self) -> str:
        return self.key_store.node_id()

    def blobs_out_available(self) -> bool:
        """True only while the configured sidecar is ready."""
        manager = self.blobsd_manager
        if manager is not None:
            return manager.is_ready()
        return False

    def _sidecar_inbound_info(self) -> Optional[tuple[str, str]]:
        manager = self.blobsd_manager
        if manager is None:
            return None
        try:
            if not manager.is_ready():
                return None
        except Exception:
            return None
        info_getter = getattr(manager, "sidecar_info", None)
        if callable(info_getter):
            try:
                info = info_getter()
            except Exception:
                return None
        else:
            info = getattr(manager, "_info", {})
        if not isinstance(info, Mapping):
            return None
        try:
            from . import blobsd as iroh_blobsd
        except ImportError:
            import blobsd as iroh_blobsd
        if info.get("alpn") != iroh_blobsd.BLOBS_ALPN_EXPECTED:
            return None
        node_id = info.get("node_id")
        inbox = info.get("inbox")
        if not isinstance(node_id, str) or not isinstance(inbox, str):
            return None
        normalized = node_id.strip().lower()
        if not re.fullmatch(r"[0-9a-f]{64}", normalized) or not inbox:
            return None
        return normalized, inbox

    def blobs_in_probe(self) -> Optional[tuple[str, str]]:
        """(node_id, inbox) only while the sidecar is ready on the blobs ALPN."""
        return self._sidecar_inbound_info()

    def blobs_in_available(self) -> bool:
        return self._sidecar_inbound_info() is not None

    async def receive_inbound_blob(
        self,
        *,
        ticket: str,
        expected_node_id: str,
        expected_size: int,
        max_bytes: int,
        timeout: float,
        inbox: Optional[str] = None,
    ) -> bytes:
        try:
            from . import blobsd as iroh_blobsd
        except ImportError:
            import blobsd as iroh_blobsd
        if self.blobsd_config is None:
            raise iroh_blobsd.BlobsdReceiveError("fetch_failed")
        if not isinstance(inbox, str) or not inbox:
            info = self._sidecar_inbound_info()
            if info is None:
                raise iroh_blobsd.BlobsdReceiveError("fetch_failed")
            inbox = info[1]
        return await iroh_blobsd.receive(
            self.blobsd_config.socket_path,
            ticket=ticket,
            expected_node_id=expected_node_id,
            expected_size=expected_size,
            max_bytes=max_bytes,
            inbox=inbox,
            timeout=timeout,
        )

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


def _event_session_key(event: Any) -> Optional[str]:
    source = read_field(event, "source")
    for holder in (event, source):
        value = read_field(holder, "session_key")
        if isinstance(value, str) and value:
            return value
    metadata = read_field(event, "metadata")
    if isinstance(metadata, Mapping):
        value = metadata.get("session_key")
        if isinstance(value, str) and value:
            return value
    return None


def _event_chat_id(event: Any) -> Optional[str]:
    source = read_field(event, "source")
    value = read_field(source, "chat_id") or read_field(event, "chat_id")
    return value if isinstance(value, str) and value else None


def _derive_session_key(
    adapter: Any, source: Any, event: Any
) -> Optional[str]:
    accessor = getattr(adapter, "_source_session_key", None)
    if callable(accessor):
        try:
            value = accessor(source)
        except Exception:
            value = None
        if isinstance(value, str) and value:
            return value
    event_accessor = getattr(adapter, "_event_session_key", None)
    if callable(event_accessor):
        try:
            value = event_accessor(event)
        except Exception:
            value = None
        if isinstance(value, str) and value:
            return value
    return _event_session_key(event)


async def _await_if_needed(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _interrupt_call_arguments(
    interrupt: Any,
) -> tuple[tuple[Any, ...], dict[str, Any]]:
    try:
        parameters = inspect.signature(interrupt).parameters
    except (TypeError, ValueError):
        return (), {}
    has_var_kw = any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in parameters.values()
    )
    positional: list[Any] = []
    kwargs: dict[str, Any] = {}
    message = parameters.get("message")
    if message is not None:
        if message.kind is inspect.Parameter.POSITIONAL_ONLY:
            positional.append("")
        else:
            kwargs["message"] = ""
    elif has_var_kw:
        kwargs["message"] = ""
    hard_cancel = parameters.get("hard_cancel")
    if hard_cancel is not None:
        if hard_cancel.kind is not inspect.Parameter.POSITIONAL_ONLY:
            kwargs["hard_cancel"] = True
    elif has_var_kw:
        kwargs["hard_cancel"] = True
    return tuple(positional), kwargs


async def _call_seam(
    func: Any, variants: tuple[tuple[tuple[Any, ...], dict[str, Any]], ...]
) -> Any:
    try:
        signature = inspect.signature(func)
    except (TypeError, ValueError):
        args, kwargs = variants[0]
        return await _await_if_needed(func(*args, **kwargs))
    for args, kwargs in variants:
        try:
            signature.bind(*args, **kwargs)
        except TypeError:
            continue
        return await _await_if_needed(func(*args, **kwargs))
    args, kwargs = variants[0]
    return await _await_if_needed(func(*args, **kwargs))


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


def collect_tool_frames(
    service: ChannelService,
    adapter: Any,
    session: transport.StreamSession,
    delta: str,
) -> list[dict]:
    """Best-effort structured tool calls for the progress lines in ``delta``."""
    return service.core.tool_frames(adapter, session, delta)


async def collect_response_metadata(
    adapter: Any,
    session: transport.StreamSession,
    *,
    now: Optional[float] = None,
) -> dict:
    del now
    return await ChannelService.get().core.response_metadata(adapter, session)


async def deliver_message(
    service: ChannelService,
    session: transport.StreamSession,
    content: str,
    *,
    finalize: bool,
    metadata_factory: Optional[Callable[[transport.StreamSession], Any]] = None,
    tool_frames_factory: Optional[Callable[[transport.StreamSession, str], Any]] = None,
) -> None:
    await service.core.deliver(
        session,
        content,
        finalize=finalize,
        metadata_factory=metadata_factory,
        tool_frames_factory=tool_frames_factory,
    )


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
        turn = service._remember_active_turn(session, adapter, source, event)

        try:
            await adapter.handle_message(event)
            # Some Hermes versions assign the durable session id while handling
            # the first prompt, so bind the alias again after dispatch.
            service.bind_ui_session(
                session, _hermes_session_id(adapter, source)
            )
        except Exception:
            service._forget_active_turn(session.chat_id, turn=turn)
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


def build_model_catalog_provider(adapter: Any) -> Optional[Callable[..., Any]]:
    """Read a session's model catalog through Hermes' public accessors."""
    return _library_model_catalog_provider(
        adapter,
        source_for=lambda client_key, chat_id: _stream_source_for(
            adapter, client_key, chat_id
        ),
        make_chat_id=transport.make_chat_id,
        max_models=transport.MAX_MODELS_PER_PROVIDER,
        on_error=lambda exc: logger.debug(
            "iroh model catalog accessor failed: %s", type(exc).__name__
        ),
    )


def build_adapter_class(
    service: ChannelService,
    base: Any,
    platform: Any,
    send_result: Any,
    event_factory: Callable[..., Any],
) -> Any:
    Adapter = _library_build_adapter_class(
        service.core, base, platform, send_result
    )

    class IrohChannelAdapter(Adapter):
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

        async def _response_metadata(self, session: Any) -> dict:
            return await collect_response_metadata(self, session)

        async def on_processing_start(self, event: Any) -> None:
            service.mark_processing_started(event)
            parent = getattr(super(), "on_processing_start", None)
            if callable(parent):
                await _await_if_needed(parent(event))

        async def on_processing_complete(
            self, event: Any, outcome: Any = None
        ) -> None:
            try:
                parent = getattr(super(), "on_processing_complete", None)
                if callable(parent):
                    await _call_seam(
                        parent,
                        (
                            ((event, outcome), {}),
                            ((event,), {"outcome": outcome}),
                            ((event,), {}),
                        ),
                    )
            finally:
                service.mark_processing_completed(event, outcome)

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
