"""Python client for the ``blobsd`` sidecar + served-path validation.

The sidecar (``blobsd/`` Rust crate) runs its own Iroh endpoint serving a
read-only root over iroh-blobs, gated by the channel allowlist. This module is
pure protocol + filesystem logic (no Hermes imports); it talks to the sidecar
over a loopback-only Unix socket with length-prefixed JSON (4-byte BE length).

Tickets are bearer credentials: they are never logged and never returned to
the model; they are carried only inside protocol ``file_ref`` frames.
"""

from __future__ import annotations

import asyncio
import json
import mimetypes
import os
import secrets
import socket
import stat
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Optional

from hermes_channel_common import preview as _preview
from hermes_channel_common.state import plugin_state_dir

# iroh-blobs ALPN this plugin expects the sidecar to serve (`/iroh-bytes/4`).
BLOBS_ALPN_EXPECTED = "/iroh-bytes/4"
PLUGIN_DIR = Path(__file__).resolve().parent

SERVE_FILES_TOOL = "serve_files"
SERVE_FILES_MAX_PATHS = 10
SERVE_FILES_CAPTION_MAX = 2000
# Cap: max file size served (default 256 GiB, design D7).
SERVE_FILES_MAX_FILE_BYTES = 256 * 1024**3
# Cap recorded for operators; concurrency is app-enforced (per node, 2).
SERVE_FILES_MAX_CONCURRENT_PER_NODE = 2

FILES_DIR_ENV = "HERMES_IROH_FILES_DIR"
BLOBSD_SOCKET_ENV = "HERMES_IROH_BLOBSD_SOCKET"
DEFAULT_BLOBSD_SOCKET_NAME = "blobsd.sock"

CONTROL_MAX_BYTES = 256 * 1024
CONTROL_TIMEOUT = 5.0
RECEIVE_TIMEOUT = 120.0
MAX_TICKET_BYTES = 4096
MAX_INBOUND_RECEIVE_BYTES = 25 * 1024 * 1024

MIME_DEFAULT = "application/octet-stream"

RECEIVE_ERROR_CODES = frozenset(
    {
        "invalid_ticket",
        "node_mismatch",
        "size_mismatch",
        "hash_mismatch",
        "too_large",
        "timeout",
        "busy",
        "unsafe_scratch",
        "fetch_failed",
        "io_error",
        "invalid_response",
    }
)


class BlobsdError(Exception):
    """Sidecar control-channel or configuration error (no secrets in message)."""


def _reject_socket_inside_plugin(setting: str, path: Path) -> Path:
    expanded = path.expanduser()
    resolved = expanded.resolve(strict=False)
    plugin = PLUGIN_DIR.resolve(strict=False)
    try:
        inside = resolved == plugin or resolved.is_relative_to(plugin)
    except ValueError:
        inside = False
    if inside:
        raise BlobsdError(
            f"{setting}={expanded} resolves inside the plugin directory "
            f"({plugin}); set it to a location outside the plugin checkout"
        )
    return expanded


class BlobsdReceiveError(BlobsdError):
    """Inbound receive failure carrying a stable code (never a ticket)."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class BlobsdConfig:
    files_dir: Path
    socket_path: Path


def default_socket_path(state_dir: Optional[Path] = None) -> Path:
    base = (
        Path(state_dir)
        if state_dir is not None
        else plugin_state_dir(PLUGIN_DIR, env_var="HERMES_IROH_STATE_DIR")
    )
    return base / DEFAULT_BLOBSD_SOCKET_NAME


def resolve_config(
    env: Optional[dict] = None,
    state_dir: Optional[Path] = None,
    *,
    files_dir: Optional[str] = None,
    blobsd_socket: Optional[str] = None,
) -> Optional[BlobsdConfig]:
    """Resolve `files_dir` + `blobsd_socket`; None ⇒ serving disabled (fail-closed).

    `files_dir` is required; `blobsd_socket` defaults to
    ``<state_dir>/blobsd.sock``. Explicit args win over env.
    """
    environ = os.environ if env is None else env
    root = (files_dir or environ.get(FILES_DIR_ENV) or environ.get("files_dir") or "").strip()
    if not root:
        return None
    setting = "blobsd_socket"
    socket_raw = (blobsd_socket or "").strip()
    if not socket_raw:
        setting = BLOBSD_SOCKET_ENV
        socket_raw = (environ.get(BLOBSD_SOCKET_ENV) or "").strip()
    if not socket_raw:
        setting = "blobsd_socket"
        socket_raw = (environ.get("blobsd_socket") or "").strip()
    if socket_raw:
        socket_path = _reject_socket_inside_plugin(
            setting, Path(socket_raw).expanduser()
        )
    else:
        if state_dir is None:
            state_dir = plugin_state_dir(
                PLUGIN_DIR,
                env_var="HERMES_IROH_STATE_DIR",
                environ=environ,
            )
        socket_path = (
            _reject_socket_inside_plugin("HERMES_IROH_STATE_DIR", Path(state_dir))
            / DEFAULT_BLOBSD_SOCKET_NAME
        )
    return BlobsdConfig(files_dir=Path(root).expanduser(), socket_path=socket_path)


# ---------------------------------------------------------------------------
# Length-prefixed JSON control channel
# ---------------------------------------------------------------------------

def _encode_request(request: dict) -> bytes:
    payload = json.dumps(request, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return len(payload).to_bytes(4, "big") + payload


def _decode_response(header: bytes, body: bytes) -> dict:
    if len(header) != 4:
        raise BlobsdError("short control header")
    length = int.from_bytes(header, "big")
    if length == 0 or length > CONTROL_MAX_BYTES or len(body) != length:
        raise BlobsdError("invalid control frame length")
    try:
        message = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise BlobsdError("invalid control response") from exc
    if not isinstance(message, dict):
        raise BlobsdError("invalid control response")
    return message


async def control_request(socket_path: Path, request: dict, *, timeout: float = CONTROL_TIMEOUT) -> dict:
    """One async request/response over the loopback control socket."""
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_unix_connection(str(socket_path)), timeout
        )
    except (OSError, asyncio.TimeoutError) as exc:
        raise BlobsdError("sidecar unreachable") from exc
    try:
        writer.write(_encode_request(request))
        await writer.drain()
        header = await asyncio.wait_for(reader.readexactly(4), timeout)
        length = int.from_bytes(header, "big")
        if length == 0 or length > CONTROL_MAX_BYTES:
            raise BlobsdError("invalid control frame length")
        body = await asyncio.wait_for(reader.readexactly(length), timeout)
        return _decode_response(header, body)
    except (asyncio.IncompleteReadError, asyncio.TimeoutError, OSError) as exc:
        raise BlobsdError("sidecar control error") from exc
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


def _control_request_sync(socket_path: Path, request: dict, *, timeout: float = CONTROL_TIMEOUT) -> dict:
    """Blocking variant for synchronous registration-time health checks."""
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect(str(socket_path))
        sock.sendall(_encode_request(request))
        header = _recv_exactly(sock, 4)
        length = int.from_bytes(header, "big")
        if length == 0 or length > CONTROL_MAX_BYTES:
            raise BlobsdError("invalid control frame length")
        body = _recv_exactly(sock, length)
        return _decode_response(header, body)
    except OSError as exc:
        raise BlobsdError("sidecar unreachable") from exc
    finally:
        try:
            sock.close()
        except Exception:
            pass


def _recv_exactly(sock: socket.socket, count: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < count:
        chunk = sock.recv(count - len(chunks))
        if not chunk:
            raise BlobsdError("short control read")
        chunks.extend(chunk)
    return bytes(chunks)


async def ping(socket_path: Path, *, timeout: float = CONTROL_TIMEOUT) -> dict:
    resp = await control_request(socket_path, {"type": "ping"}, timeout=timeout)
    if resp.get("ok") is not True:
        raise BlobsdError("sidecar ping refused")
    return resp


def ping_sync(socket_path: Path, *, timeout: float = CONTROL_TIMEOUT) -> dict:
    resp = _control_request_sync(socket_path, {"type": "ping"}, timeout=timeout)
    if resp.get("ok") is not True:
        raise BlobsdError("sidecar ping refused")
    return resp


async def ticket(socket_path: Path, relpath: str, *, timeout: float = CONTROL_TIMEOUT) -> dict:
    resp = await control_request(socket_path, {"type": "ticket", "relpath": relpath}, timeout=timeout)
    if resp.get("ok") is not True:
        raise BlobsdError("sidecar ticket refused")
    ticket_value = resp.get("ticket")
    if not isinstance(ticket_value, str) or not ticket_value:
        raise BlobsdError("sidecar returned no ticket")
    return resp


# ---------------------------------------------------------------------------
# Inbound blob receive (scratch confinement + cleanup)
# ---------------------------------------------------------------------------

def _check_private_stat(info: os.stat_result) -> None:
    if hasattr(os, "getuid"):
        if info.st_uid != os.getuid():
            raise BlobsdReceiveError("invalid_response")
        if info.st_mode & 0o077:
            raise BlobsdReceiveError("invalid_response")


def _resolve_private_inbox(inbox: Path | str) -> Path:
    try:
        info = os.lstat(inbox)
    except (OSError, TypeError, ValueError) as exc:
        raise BlobsdReceiveError("invalid_response") from exc
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise BlobsdReceiveError("invalid_response")
    _check_private_stat(info)
    try:
        resolved = Path(inbox).resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise BlobsdReceiveError("invalid_response") from exc
    return resolved


def _resolve_scratch_path(value: Any, inbox: Path) -> Path:
    if (
        not isinstance(value, str)
        or not value
        or "\x00" in value
        or len(value) > 4096
    ):
        raise BlobsdReceiveError("invalid_response")
    candidate = Path(value)
    if not candidate.is_absolute():
        raise BlobsdReceiveError("invalid_response")
    try:
        info = os.lstat(candidate)
    except OSError as exc:
        raise BlobsdReceiveError("invalid_response") from exc
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        raise BlobsdReceiveError("invalid_response")
    try:
        resolved = candidate.resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise BlobsdReceiveError("invalid_response") from exc
    try:
        relative = resolved.relative_to(inbox)
    except ValueError as exc:
        raise BlobsdReceiveError("invalid_response") from exc
    if not relative.parts:
        raise BlobsdReceiveError("invalid_response")
    try:
        resolved_info = os.lstat(resolved)
    except OSError as exc:
        raise BlobsdReceiveError("invalid_response") from exc
    if (
        stat.S_ISLNK(resolved_info.st_mode)
        or not stat.S_ISREG(resolved_info.st_mode)
        or (resolved_info.st_dev, resolved_info.st_ino)
        != (info.st_dev, info.st_ino)
    ):
        raise BlobsdReceiveError("invalid_response")
    try:
        _check_private_stat(resolved_info)
    except BlobsdReceiveError:
        # The path is a regular file inside the private inbox; remove it on
        # refusal so no scratch data is left behind.
        try:
            os.unlink(str(resolved))
        except OSError:
            pass
        raise
    return resolved


def _read_and_delete_scratch(
    path: Path, *, expected_size: int, max_bytes: int
) -> bytes:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(path), flags)
    except OSError as exc:
        raise BlobsdReceiveError("invalid_response") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise BlobsdReceiveError("invalid_response")
        _check_private_stat(info)
        if info.st_size > max_bytes:
            raise BlobsdReceiveError("size_mismatch")
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, min(65536, max_bytes + 1 - total))
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise BlobsdReceiveError("size_mismatch")
            chunks.append(chunk)
    finally:
        os.close(fd)
    data = b"".join(chunks)
    if total != expected_size or len(data) != expected_size:
        raise BlobsdReceiveError("size_mismatch")
    return data


async def receive(
    socket_path: Path,
    ticket: str,
    expected_node_id: str,
    expected_size: int,
    max_bytes: int,
    inbox: Path | str,
    *,
    timeout: float = RECEIVE_TIMEOUT,
) -> bytes:
    """Fetch one ticket blob through the sidecar and return its verified bytes.

    The returned scratch path is confined to the sidecar-reported private inbox,
    read with owner-only checks, and deleted on every exit path. Tickets never
    appear in exceptions or logs.
    """
    if (
        not isinstance(ticket, str)
        or not ticket
        or len(ticket) > MAX_TICKET_BYTES
        or any(ord(char) < 0x21 or ord(char) > 0x7E for char in ticket)
    ):
        raise BlobsdReceiveError("invalid_ticket")
    if not isinstance(expected_node_id, str):
        raise BlobsdReceiveError("node_mismatch")
    normalized_node = expected_node_id.strip().lower()
    if len(normalized_node) != 64 or any(
        char not in "0123456789abcdef" for char in normalized_node
    ):
        raise BlobsdReceiveError("node_mismatch")
    if (
        type(expected_size) is not int
        or type(max_bytes) is not int
        or expected_size <= 0
        or max_bytes <= 0
        or expected_size > max_bytes
        or max_bytes > MAX_INBOUND_RECEIVE_BYTES
    ):
        raise BlobsdReceiveError("too_large")
    try:
        request_timeout = float(timeout)
    except (TypeError, ValueError) as exc:
        raise BlobsdReceiveError("timeout") from exc
    if not request_timeout > 0:
        raise BlobsdReceiveError("timeout")
    timeout_ms = max(1, min(int(request_timeout * 1000), 120_000))
    request = {
        "type": "receive",
        "ticket": ticket,
        "expected_node_id": normalized_node,
        "expected_size": expected_size,
        "max_bytes": max_bytes,
        "timeout_ms": timeout_ms,
    }
    try:
        resp = await asyncio.wait_for(
            control_request(socket_path, request, timeout=request_timeout + 1.0),
            timeout=request_timeout,
        )
    except asyncio.TimeoutError as exc:
        raise BlobsdReceiveError("timeout") from exc
    except BlobsdError as exc:
        raise BlobsdReceiveError("fetch_failed") from exc
    if resp.get("ok") is not True:
        error = resp.get("error")
        code = error if isinstance(error, str) and error in RECEIVE_ERROR_CODES else "fetch_failed"
        raise BlobsdReceiveError(code)
    inbox_real = _resolve_private_inbox(inbox)
    scratch = _resolve_scratch_path(resp.get("path"), inbox_real)
    try:
        size_value = resp.get("size")
        if (
            type(size_value) is not int
            or size_value <= 0
            or size_value > max_bytes
            or size_value != expected_size
        ):
            raise BlobsdReceiveError("size_mismatch")
        return _read_and_delete_scratch(
            scratch, expected_size=expected_size, max_bytes=max_bytes
        )
    finally:
        try:
            os.unlink(str(scratch))
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Served-path validation (mirrors blobsd::resolve_under_root, spec D7)
# ---------------------------------------------------------------------------

def _reject_absolute_and_traversal(relpath: str) -> None:
    if not isinstance(relpath, str) or not relpath:
        raise BlobsdError("empty path")
    if "\x00" in relpath:
        raise BlobsdError("invalid path")
    pure = PurePosixPath(relpath.replace("\\", "/"))
    if pure.is_absolute() or relpath.startswith(("/", "\\")) or relpath.startswith("//"):
        raise BlobsdError("absolute paths are not allowed")
    if len(relpath) >= 2 and relpath[1] == ":" and relpath[0].isalpha():
        raise BlobsdError("absolute paths are not allowed")
    # Lexical `..` rejection on both separator styles (checked pre-resolution).
    for part in relpath.replace("\\", "/").split("/"):
        if part == "..":
            raise BlobsdError("`..` components are not allowed")


def _max_file_bytes(env: Optional[dict] = None) -> int:
    raw = ((os.environ if env is None else env).get("HERMES_IROH_SERVE_FILES_MAX_FILE_BYTES") or "").strip()
    if raw.isdigit() and int(raw) > 0:
        return int(raw)
    return SERVE_FILES_MAX_FILE_BYTES


def validate_served_path(root: Path, relpath: str, *, max_bytes: Optional[int] = None) -> Path:
    """Resolve `relpath` under canonical `root`; reject escape + non-regular.

    Realpath confinement, symlink-escape rejection, regular-files-only,
    size cap. Raises `BlobsdError` naming only the caller's display basename
    upstream; the message here carries no absolute host paths.
    """
    _reject_absolute_and_traversal(relpath)
    try:
        real_root = root.resolve(strict=True)
    except OSError as exc:
        raise BlobsdError("served root unavailable") from exc
    candidate = real_root / relpath
    try:
        # `Path.resolve` follows symlinks; strict=True raises if missing.
        resolved = candidate.resolve(strict=True)
    except OSError as exc:
        raise BlobsdError("not found") from exc
    try:
        resolved.relative_to(real_root)
    except ValueError as exc:
        raise BlobsdError("path resolves outside the served root") from exc
    # `resolve` canonicalizes symlinks; escape is rejected above. Target must
    # still be a regular file.
    try:
        info = resolved.stat()
    except OSError as exc:
        raise BlobsdError("not found") from exc
    if not stat.S_ISREG(info.st_mode):
        raise BlobsdError("not a regular file")
    if info.st_size <= 0:
        raise BlobsdError("empty file cannot be served")
    limit = SERVE_FILES_MAX_FILE_BYTES if max_bytes is None else max_bytes
    if info.st_size > limit:
        raise BlobsdError("file exceeds size cap")
    return resolved


def display_basename(relpath: str) -> str:
    """Display-only basename for results/errors (no separators, no `..`)."""
    name = relpath.replace("\\", "/").rstrip("/").rsplit("/", 1)[-1]
    if name in ("", ".", ".."):
        name = "file"
    return name


def guess_mime(name: str) -> str:
    guessed, _ = mimetypes.guess_type(name)
    if not guessed:
        return MIME_DEFAULT
    if any(ord(c) < 0x20 or ord(c) == 0x7F for c in guessed):
        return MIME_DEFAULT
    return guessed[:255] or MIME_DEFAULT


async def _preview_for(path: Path, mime: str) -> Optional[str]:
    """Bounded JPEG preview for supported raster images; failures omit it."""
    try:
        if mime not in _preview.SUPPORTED_PREVIEW_MIMES:
            return None
        preview = await asyncio.to_thread(_preview.image_preview_base64, path, mime)
    except Exception:
        return None
    return preview if isinstance(preview, str) and preview else None


# ---------------------------------------------------------------------------
# serve_files tool implementation
# ---------------------------------------------------------------------------


def _failure(message: str, name: Optional[str] = None) -> str:
    """Generic error result; names only a display basename, never a path."""
    body: dict[str, Any] = {"ok": False, "error": message}
    if name:
        body["name"] = name
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False)


def validate_serve_files_args(args: Any) -> tuple[list[str], Optional[str]]:
    """Validate tool args; raises `BlobsdError`. paths 1-10 relative strings."""
    if not isinstance(args, dict):
        raise BlobsdError("invalid arguments")
    paths = args.get("paths")
    if not isinstance(paths, list) or not paths:
        raise BlobsdError("paths must be a non-empty array")
    if len(paths) > SERVE_FILES_MAX_PATHS:
        raise BlobsdError(f"at most {SERVE_FILES_MAX_PATHS} paths per call")
    cleaned: list[str] = []
    for entry in paths:
        if not isinstance(entry, str) or not entry.strip():
            raise BlobsdError("each path must be a non-empty string")
        cleaned.append(entry)
    # Absolute-path + `..` rejection happens per-path in `validate_served_path`
    # so errors can name only the offending display basename.
    caption = args.get("caption")
    if caption is not None:
        if not isinstance(caption, str):
            raise BlobsdError("caption must be a string")
        if len(caption) > SERVE_FILES_CAPTION_MAX:
            raise BlobsdError(f"caption exceeds {SERVE_FILES_CAPTION_MAX} chars")
    return cleaned, caption


def _resolved_path(value: Any) -> Optional[Path]:
    if value is None:
        return None
    try:
        path = Path(value).expanduser()
        try:
            path.lstat()
        except FileNotFoundError:
            return path.resolve()
        return path.resolve(strict=True)
    except (OSError, RuntimeError, TypeError, ValueError):
        return None


def _protected_state_paths(
    service: Any, config: BlobsdConfig
) -> Optional[list[Path]]:
    """Configured plugin state that must never be served through `files_dir`.

    None means a configured path could not be resolved; serving fails closed.
    """
    candidates: list[Any] = []
    for name in ("key_store", "allowlist"):
        candidates.append(getattr(getattr(service, name, None), "path", None))
    candidates.append(getattr(getattr(service, "blobsd_manager", None), "managed_dir", None))
    candidates.append(getattr(getattr(service, "blobsd_config", None), "socket_path", None))
    candidates.append(getattr(config, "socket_path", None))
    protected: list[Path] = []
    for candidate in candidates:
        if candidate is None:
            continue
        resolved = _resolved_path(candidate)
        if resolved is None:
            return None
        protected.append(resolved)
    return protected


def _is_protected_state(path: Path, protected: list[Path]) -> bool:
    for entry in protected:
        if path == entry or entry in path.parents:
            return True
        try:
            if os.path.samefile(path, entry):
                return True
        except OSError:
            pass
    return False


def _session_id(kwargs: dict) -> str:
    for key in ("session_id", "conversation_id", "chat_id"):
        value = kwargs.get(key)
        if isinstance(value, str) and value:
            return value
    return ""


async def serve_files(service: Any, args: Any, kwargs: dict, config: BlobsdConfig) -> str:
    """Model-facing `serve_files`. No tickets/absolute paths in the result."""
    try:
        paths, caption = validate_serve_files_args(args)
    except BlobsdError as exc:
        return _failure(str(exc))

    tool_call_id = kwargs.get("tool_call_id")
    tool_call_id = tool_call_id if isinstance(tool_call_id, str) else ""

    manager = getattr(service, "blobsd_manager", None)
    if manager is not None and not manager.is_ready():
        return _failure("file serving is starting; try again")

    try:
        ping_info = await ping(config.socket_path)
    except BlobsdError:
        return _failure("file serving unavailable")

    node_id = ping_info.get("node_id")
    if manager is not None:
        allowlisted = manager.trusts_node(node_id)
    else:
        allowlist = getattr(service, "allowlist", None)
        allowlisted = (
            isinstance(node_id, str)
            and allowlist is not None
            and allowlist.check(node_id)
        )
    if not allowlisted:
        return _failure("file serving unavailable")
    if ping_info.get("alpn") != BLOBS_ALPN_EXPECTED:
        return _failure("file serving unavailable")

    session = None
    finder = getattr(service, "find_ui_session", None)
    if callable(finder):
        try:
            session = finder(_session_id(kwargs))
        except Exception:
            session = None
    if session is None or not getattr(session, "blobs_out_negotiated", False):
        return _failure("client does not support file delivery")

    # Authoritative served root from the sidecar (canonical); fall back to config.
    root_raw = ping_info.get("root")
    root = Path(root_raw) if isinstance(root_raw, str) and root_raw else config.files_dir
    try:
        root = root.resolve(strict=True)
    except OSError:
        return _failure("served root unavailable")

    # Validate every path and prefetch every ticket first. Emission failures
    # below are partial by nature: already-written file_ref frames stay.
    protected = _protected_state_paths(service, config)
    if protected is None:
        return _failure("file serving unavailable")
    planned = []
    for relpath in paths:
        name = display_basename(relpath)
        try:
            resolved = validate_served_path(root, relpath, max_bytes=_max_file_bytes())
        except BlobsdError as exc:
            return _failure(str(exc), name)
        if _is_protected_state(resolved, protected):
            return _failure("plugin state cannot be served", name)
        try:
            size_probe = resolved.stat().st_size
        except OSError:
            return _failure("not found", name)
        rel_posix = resolved.relative_to(root).as_posix()
        mime = guess_mime(name)
        preview = await _preview_for(resolved, mime)
        planned.append((name, mime, size_probe, rel_posix, preview))

    entries = []
    emissions = []  # (frame kwargs); emit only after all tickets succeed
    for name, mime, _size, rel_posix, preview in planned:
        try:
            resp = await ticket(config.socket_path, rel_posix)
        except BlobsdError:
            return _failure("file serving unavailable", name)
        size = resp.get("size", _size)
        if type(size) is not int or size <= 0:
            return _failure("file serving unavailable", name)
        ticket_value = resp["ticket"]
        emission = {
            "frame_id": secrets.token_hex(8),
            "tool_call_id": tool_call_id or "serve_files",
            "name": name,
            "mime": mime,
            "size": size,
            "ticket": ticket_value,  # secret: never returned to model, never logged
        }
        if preview:
            emission["preview"] = preview
        emissions.append(emission)
        entries.append({
            "name": name,
            "mime": mime,
            "size": size,
            "offered_for_download": True,
            "state": "offered",
        })

    emitted: list[dict[str, Any]] = []
    for index, emission in enumerate(emissions):
        try:
            ok = await session.emit_file_ref(**emission)
        except Exception:
            ok = False
        if not ok:
            result: dict[str, Any] = {
                "ok": False,
                "error": "could not deliver file reference",
                "name": emission["name"],
            }
            if emitted:
                result["files"] = emitted
                result["offered"] = len(emitted)
            return json.dumps(result, separators=(",", ":"), ensure_ascii=False)
        emitted.append(entries[index])

    result: dict[str, Any] = {
        "ok": True,
        "files": entries,
        "offered": len(entries),
        "statement": "offered for download; no inline content included",
    }
    if caption:
        result["caption"] = caption
    return json.dumps(result, separators=(",", ":"), ensure_ascii=False)
