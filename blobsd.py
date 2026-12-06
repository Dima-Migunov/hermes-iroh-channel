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
import socket
import stat
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Optional

# iroh-blobs ALPN this plugin expects the sidecar to serve (`/iroh-bytes/4`).
BLOBS_ALPN_EXPECTED = "/iroh-bytes/4"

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

MIME_DEFAULT = "application/octet-stream"


class BlobsdError(Exception):
    """Sidecar control-channel or configuration error (no secrets in message)."""


@dataclass(frozen=True)
class BlobsdConfig:
    files_dir: Path
    socket_path: Path


def default_socket_path(state_dir: Optional[Path] = None) -> Path:
    base = state_dir if state_dir is not None else Path.home() / ".hermes" / "plugins" / "iroh-channel"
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
    socket_raw = (blobsd_socket or environ.get(BLOBSD_SOCKET_ENV) or environ.get("blobsd_socket") or "").strip()
    socket_path = Path(socket_raw).expanduser() if socket_raw else default_socket_path(state_dir)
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


# ---------------------------------------------------------------------------
# serve_files tool implementation
# ---------------------------------------------------------------------------

import secrets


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
        planned.append((name, guess_mime(name), size_probe, rel_posix))

    entries = []
    emissions = []  # (frame kwargs); emit only after all tickets succeed
    for name, mime, _size, rel_posix in planned:
        try:
            resp = await ticket(config.socket_path, rel_posix)
        except BlobsdError:
            return _failure("file serving unavailable", name)
        size = resp.get("size", _size)
        if type(size) is not int or size <= 0:
            return _failure("file serving unavailable", name)
        ticket_value = resp["ticket"]
        emissions.append({
            "frame_id": secrets.token_hex(8),
            "tool_call_id": tool_call_id or "serve_files",
            "name": name,
            "mime": mime,
            "size": size,
            "ticket": ticket_value,  # secret: never returned to model, never logged
        })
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
