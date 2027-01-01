"""Iroh transport for the Hermes Agent Iroh channel plugin.

The module is independent of Hermes: it owns the node identity, relay
configuration, client allowlist, frame codec, and the QUIC endpoint. The
Hermes gateway adapter lives in ``gateway_adapter.py``.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import inspect
import json
import logging
import math
import os
import re
import signal
import stat
import tempfile
import threading
import time
import unicodedata
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, AsyncIterator, Awaitable, Callable, Iterable, Optional
from urllib.parse import urlsplit, urlunsplit

from hermes_channel_common import state as _shared_state
from hermes_channel_common.state import PrivateStateError, ensure_private_path

PLUGIN_DIR = Path(__file__).resolve().parent
_STATE_OVERRIDE_ENV = "HERMES_IROH_STATE_DIR"
_KEY_OVERRIDE_ENV = "HERMES_IROH_KEY_PATH"
_SOCKET_OVERRIDE_ENV = "HERMES_IROH_BLOBSD_SOCKET"
_LEGACY_ENTRIES = ("node.key", "allowlist.json", "blobsd")
_LEGACY_MARKER = "blobsd.managed.json"
_REQUIRED_SHARED_HELPERS = (
    "plugin_state_dir",
    "claim_plugin_state",
    "migrate_legacy_state",
)
_layout_lock = threading.Lock()

logger = logging.getLogger(__name__)

ALPN = b"iroh-channel/3"
HELLO_PROTOCOL = 4
HELLO_FEATURES = ("attachments", "generative-ui", "ui-control")
# Server-advertised capability (and client-advertised opt-in) for outbound
# file delivery over the `serve_files` tool + `file_ref` frames.
BLOBS_OUT_FEATURE = "blobs-out"
# Server-advertised capability (and client-advertised opt-in) for inbound
# attachments fetched by the sidecar over iroh-blobs.
BLOBS_IN_FEATURE = "blobs-in"
DEFAULT_SESSION_ID = "default"

MAX_PROMPT_BYTES = 64 * 1024
MAX_DELTA_BYTES = 16 * 1024
MAX_TOOL_FRAME_BYTES = 16 * 1024
# `file_ref` outbound-file frames share the ordinary 64 KiB JSON-line cap.
MAX_FILE_REF_BYTES = 64 * 1024
FILE_REF_ID_MAX = 64
FILE_REF_NAME_MAX = 255
FILE_REF_MIME_MAX = 255
FILE_REF_PREVIEW_MAX_CHARS = 32768
FILE_REF_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
# UI tool/wait/result and client ui_response frames use a separate 256 KiB cap.
MAX_UI_FRAME_BYTES = 256 * 1024
UI_TOOL_MODES = frozenset({"present", "prompt_user", "render_spec"})
UI_RESPONSE_TYPES = frozenset({"answer", "spec_validation"})
MAX_METADATA_BYTES = 4096
MAX_ATTACHMENTS = 10
MAX_ATTACHMENT_BYTES = 10 * 1024 * 1024
# Command catalog bounds: the opt-in hello never spends more than the ordinary
# 64 KiB line, and malformed registry fields are dropped instead of encoded.
MAX_COMMANDS = 200
MAX_COMMAND_NAME = 64
MAX_COMMAND_DESCRIPTION = 300
MAX_COMMAND_CATEGORY = 64
MAX_COMMAND_ARGS_HINT = 512
MAX_COMMAND_ALIASES = 16
MAX_COMMAND_SUBCOMMANDS = 64
COMMAND_ARGUMENT_MODES = frozenset({"options", "text", "mixed"})
# Model catalog bounds: one `models` response gets its own larger line cap and
# keeps provider/model order while trimming excess from the tail.
MODEL_CATALOG_FEATURE = "models"
# Licenses the optional mode fields in the `models` response; advertised
# exactly when the catalog feature is.
MODEL_MODES_FEATURE = "model_modes"
# Server-advertised capability for the dedicated-stream `delete_session` frame.
SESSION_DELETE_FEATURE = "session-delete"
# Server-advertised capability (and client opt-in) for managed-files requests.
MANAGED_FILES_FEATURE = "managed-files"
FILES_LIST = "files_list"
FILES_READ = "files_read"
FILES_READ_START = "files_read_start"
FILES_UPLOAD = "files_upload"
FILES_UPLOAD_READY = "files_upload_ready"
FILES_MKDIR = "files_mkdir"
FILES_DELETE = "files_delete"
MANAGED_FILES_REQUEST_TYPES = frozenset(
    {FILES_LIST, FILES_READ, FILES_UPLOAD, FILES_MKDIR, FILES_DELETE}
)
MAX_FILES_FRAME_BYTES = 256 * 1024
MAX_FILES_ENTRIES = 1000
MAX_MANAGED_FILE_BYTES = 100 * 1024 * 1024
MAX_MANAGED_PATH_BYTES = 4096
FILE_TRANSFER_CHUNK_BYTES = 256 * 1024
FILE_TRANSFER_IDLE_TIMEOUT = 30.0
MAX_MODEL_PROVIDERS = 100
MAX_MODELS_PER_PROVIDER = 500
MAX_MODEL_IDS = 5000
MAX_MODEL_CATALOG_BYTES = 1024 * 1024
MAX_MODEL_PROVIDER_SLUG = 128
MAX_MODEL_PROVIDER_NAME = 200
MAX_MODEL_ID = 256
MAX_MODEL_CURRENT = 256
MAX_MODEL_MODE_NAME = 32
MAX_MODES_PER_MODEL = 8
MAX_MODEL_TOTAL = 1_000_000
MAX_ATTACHMENT_TOTAL_BYTES = 25 * 1024 * 1024
MAX_ATTACHMENT_TICKET_BYTES = 4096
ATTACHMENT_CLIENT_CHUNK_BYTES = 36 * 1024
PROMPT_READ_CHUNK = 4096

PROMPT_TIMEOUT = 30.0
ATTACHMENT_IDLE_TIMEOUT = 30.0
ATTACHMENT_UPLOAD_TIMEOUT = 120.0
DEFAULT_TURN_TIMEOUT = 600.0
MIN_TURN_TIMEOUT = 1.0
MAX_TURN_TIMEOUT = 86400.0
DEFAULT_CLIENT_STOP_TIMEOUT = 5.0
DEFAULT_MAX_CONNECTIONS = 64
DEFAULT_MAX_STREAMS_PER_CONNECTION = 8
DEFAULT_MAX_TOTAL_STREAMS = 64
DEFAULT_MAX_PENDING_HANDSHAKES = 32
DEFAULT_MAX_STREAMS_PER_NODE = 2
DEFAULT_MAX_PROMPTS_PER_MINUTE = 30
DEFAULT_MAX_RESPONSE_BYTES = 4 * 1024 * 1024
MAX_RECORDED_REJECTIONS = 32
PROMPT_RATE_WINDOW = 60.0
REJECTION_LOG_INTERVAL = 5.0
ACCEPT_BACKOFF_MIN = 0.05
ACCEPT_BACKOFF_MAX = 5.0

ERR_INVALID_PROMPT = "invalid_prompt"
ERR_PROMPT_TOO_LARGE = "prompt_too_large"
ERR_SESSION_BUSY = "session_busy"
ERR_TIMEOUT = "timeout"
ERR_UNAUTHORIZED = "unauthorized"
ERR_INTERNAL = "internal_error"
ERR_TOO_MANY_STREAMS = "too_many_streams"
ERR_RATE_LIMITED = "rate_limited"
ERR_RESPONSE_TOO_LARGE = "response_too_large"
ERR_INVALID_ATTACHMENT = "invalid_attachment"
ERR_ATTACHMENT_TOO_LARGE = "attachment_too_large"
ERR_ATTACHMENT_TRANSFER_FAILED = "attachment_transfer_failed"
ERR_ATTACHMENT_REJECTED = "attachment_rejected"
ERR_MODEL_CATALOG_UNAVAILABLE = "model_catalog_unavailable"
ERR_SESSION_DELETE_UNAVAILABLE = "session_delete_unavailable"
ERR_MANAGED_FILES_UNAVAILABLE = "managed_files_unavailable"
ERR_INVALID_PATH = "invalid_path"
ERR_PATH_FORBIDDEN = "path_forbidden"
ERR_NOT_FOUND = "not_found"
ERR_NOT_A_FILE = "not_a_file"
ERR_NOT_A_DIRECTORY = "not_a_directory"
ERR_CONFLICT = "conflict"
ERR_DIRECTORY_NOT_EMPTY = "directory_not_empty"
ERR_FILE_TOO_LARGE = "file_too_large"
ERR_IO_ERROR = "io_error"
MANAGED_FILES_ERROR_CODES = frozenset(
    {
        ERR_INVALID_PATH,
        ERR_PATH_FORBIDDEN,
        ERR_NOT_FOUND,
        ERR_NOT_A_FILE,
        ERR_NOT_A_DIRECTORY,
        ERR_CONFLICT,
        ERR_DIRECTORY_NOT_EMPTY,
        ERR_FILE_TOO_LARGE,
        ERR_IO_ERROR,
    }
)

ERROR_VALUES = frozenset(
    {
        ERR_INVALID_PROMPT,
        ERR_PROMPT_TOO_LARGE,
        ERR_SESSION_BUSY,
        ERR_TIMEOUT,
        ERR_UNAUTHORIZED,
        ERR_INTERNAL,
        ERR_TOO_MANY_STREAMS,
        ERR_RATE_LIMITED,
        ERR_RESPONSE_TOO_LARGE,
        ERR_INVALID_ATTACHMENT,
        ERR_ATTACHMENT_TOO_LARGE,
        ERR_ATTACHMENT_TRANSFER_FAILED,
        ERR_ATTACHMENT_REJECTED,
        ERR_MODEL_CATALOG_UNAVAILABLE,
        ERR_SESSION_DELETE_UNAVAILABLE,
        ERR_MANAGED_FILES_UNAVAILABLE,
        *MANAGED_FILES_ERROR_CODES,
    }
)

SECRET_KEY_BYTES = 32
ALLOWLIST_MAX_BYTES = 1024 * 1024
MAX_KEY_READ_BYTES = SECRET_KEY_BYTES + 1

_NODE_ID_RE = re.compile(r"^[0-9a-f]{64}$")
_SESSION_ID_RE = re.compile(r"^(?!.*\.\.)[A-Za-z0-9_.-]{1,128}$")
_ATTACHMENT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_DISABLED_RELAY_VALUES = frozenset({"disabled", "off", "none"})


class TransportError(Exception):
    """Base class for transport configuration and runtime failures."""


class KeyStoreError(TransportError):
    """The node key file exists but cannot be used."""


class RelayConfigError(TransportError):
    """The relay override cannot be parsed."""


class FileSafetyError(TransportError):
    """A state file failed the ownership, mode, or size checks."""


class PromptError(TransportError):
    """A prompt was rejected; carries a stable protocol error code."""

    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(detail or code)
        self.code = code
        self.detail = detail


def iroh_available() -> bool:
    try:
        import iroh  # noqa: F401
    except Exception:
        return False
    return True


def _plugin_directory() -> Path:
    return Path(PLUGIN_DIR).expanduser().resolve(strict=False)


def _shared_state_helpers():
    missing = [
        name
        for name in _REQUIRED_SHARED_HELPERS
        if not callable(getattr(_shared_state, name, None))
    ]
    if missing:
        raise TransportError(
            "hermes-channel-common is missing external state helpers "
            f"({', '.join(missing)}); update the shared dependency "
            "(floating git source) and restart the gateway"
        )
    return _shared_state


def _reject_inside_plugin(setting: str, path: Path) -> Path:
    expanded = path.expanduser()
    try:
        resolved = expanded.resolve(strict=False)
    except (OSError, RuntimeError, ValueError) as exc:
        raise TransportError(
            f"{setting} path cannot be resolved ({type(exc).__name__})"
        ) from None
    plugin = _plugin_directory()
    try:
        inside = resolved == plugin or resolved.is_relative_to(plugin)
    except ValueError:
        inside = False
    if inside:
        raise TransportError(
            f"{setting}={expanded} resolves inside the plugin directory "
            f"({plugin}); set it to a private location outside the plugin "
            "checkout"
        )
    return expanded


def default_state_dir() -> Path:
    shared = _shared_state_helpers()
    override = os.environ.get(_STATE_OVERRIDE_ENV, "").strip()
    path = shared.plugin_state_dir(
        PLUGIN_DIR, env_var=_STATE_OVERRIDE_ENV
    )
    if override:
        return _reject_inside_plugin(_STATE_OVERRIDE_ENV, path)
    return path


def default_key_path() -> Path:
    override = os.environ.get(_KEY_OVERRIDE_ENV, "").strip()
    if override:
        return _reject_inside_plugin(
            _KEY_OVERRIDE_ENV, Path(override).expanduser()
        )
    return default_state_dir() / "node.key"


def default_allowlist_path() -> Path:
    return default_state_dir() / "allowlist.json"


def repair_state_permissions(
    *,
    state_dir: Optional[Path] = None,
    key_path: Optional[Path] = None,
    allowlist_path: Optional[Path] = None,
) -> None:
    """Tighten owned plugin/sidecar state after an install or update."""
    directory = (
        Path(state_dir).expanduser()
        if state_dir is not None
        else default_state_dir()
    )
    ensure_private_path(directory)
    ensure_private_path(
        Path(key_path).expanduser()
        if key_path is not None
        else default_key_path()
    )
    ensure_private_path(
        Path(allowlist_path).expanduser()
        if allowlist_path is not None
        else default_allowlist_path()
    )
    managed = directory / "blobsd"
    ensure_private_path(managed)
    for name in ("bin", "store", "blobsd-inbox", "blobsd-inbound-store"):
        ensure_private_path(managed / name, recursive=True)
    for name in (
        "files.key",
        "blobsd.trust",
        "blobsd.log",
        "blobsd.managed.json",
    ):
        ensure_private_path(managed / name)


def _legacy_pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _legacy_process_start_time(pid: int) -> Optional[int]:
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        fields = raw.rsplit(")", 1)[1].split()
        return int(fields[19])
    except (OSError, ValueError, IndexError):
        return None


def _terminate_legacy_pid(pid: int, timeout: float = 5.0) -> None:
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        return
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _legacy_pid_alive(pid):
            return
        time.sleep(0.05)
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        pass


def _unlink_owned_legacy_socket(path: Path) -> None:
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return
    except OSError as exc:
        raise TransportError(
            f"{path}: cannot inspect legacy socket ({type(exc).__name__})"
        ) from None
    if not stat.S_ISSOCK(info.st_mode):
        return
    if hasattr(os, "getuid") and info.st_uid != os.getuid():
        return
    try:
        os.unlink(path)
    except FileNotFoundError:
        return
    except OSError as exc:
        raise TransportError(
            f"{path}: cannot remove legacy socket ({type(exc).__name__})"
        ) from None


def _stop_legacy_blobsd(legacy_dir: Path) -> None:
    marker_path = legacy_dir / "blobsd" / _LEGACY_MARKER
    legacy_socket = legacy_dir / "blobsd.sock"
    if marker_path.is_symlink():
        raise TransportError(
            f"{marker_path}: legacy blobsd marker is a symbolic link"
        )
    try:
        raw = marker_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        _unlink_owned_legacy_socket(legacy_socket)
        return
    except OSError as exc:
        raise TransportError(
            f"{marker_path}: cannot read legacy blobsd marker "
            f"({type(exc).__name__})"
        ) from None
    try:
        marker = json.loads(raw)
    except ValueError:
        raise TransportError(
            f"{marker_path}: legacy blobsd marker is malformed; stop the "
            "legacy sidecar and remove the marker before starting"
        ) from None
    if not isinstance(marker, dict):
        raise TransportError(
            f"{marker_path}: legacy blobsd marker is malformed; stop the "
            "legacy sidecar and remove the marker before starting"
        )
    if marker.get("socket") != str(legacy_socket):
        raise TransportError(
            f"{marker_path}: legacy blobsd marker socket does not match "
            f"{legacy_socket}; stop the legacy sidecar and remove the marker "
            "before starting"
        )
    pid = marker.get("pid")
    started = marker.get("start_time")
    if (
        isinstance(pid, int)
        and _legacy_pid_alive(pid)
        and isinstance(started, int)
        and _legacy_process_start_time(pid) == started
    ):
        _terminate_legacy_pid(pid)
    try:
        marker_path.unlink()
    except FileNotFoundError:
        pass
    except OSError as exc:
        raise TransportError(
            f"{marker_path}: cannot remove legacy blobsd marker "
            f"({type(exc).__name__})"
        ) from None
    _unlink_owned_legacy_socket(legacy_socket)


def _check_override_owner(path: Path, scope: str) -> None:
    marker = path.parent / getattr(
        _shared_state, "STATE_OWNER_MARKER", ".hermes-state-owner.json"
    )
    try:
        os.lstat(marker)
    except FileNotFoundError:
        return
    except OSError as exc:
        raise PrivateStateError(
            f"{marker}: cannot inspect state ownership marker "
            f"({type(exc).__name__})"
        ) from None
    _shared_state.claim_plugin_state(path.parent, scope)


def ensure_state_layout() -> None:
    """Claim, migrate, and repair the external plugin state layout."""
    with _layout_lock:
        shared = _shared_state_helpers()
        state_dir = default_state_dir()
        key_path = default_key_path()
        allowlist_path = default_allowlist_path()
        socket_override = os.environ.get(_SOCKET_OVERRIDE_ENV, "").strip()
        socket_path = None
        if socket_override:
            socket_path = _reject_inside_plugin(
                _SOCKET_OVERRIDE_ENV, Path(socket_override).expanduser()
            )
        scope = str(_plugin_directory())
        try:
            shared.claim_plugin_state(state_dir, scope)
            if key_path.parent.resolve(strict=False) != state_dir.resolve(
                strict=False
            ):
                _check_override_owner(key_path, scope)
            if socket_path is not None:
                _check_override_owner(socket_path, scope)
        except PrivateStateError as exc:
            raise TransportError(
                f"state directory ownership check failed: {exc}"
            ) from exc
        overridden = any(
            os.environ.get(name, "").strip()
            for name in (
                _STATE_OVERRIDE_ENV,
                _KEY_OVERRIDE_ENV,
                _SOCKET_OVERRIDE_ENV,
            )
        )
        legacy_dir = Path(PLUGIN_DIR)
        if not overridden and state_dir.resolve(
            strict=False
        ) != legacy_dir.resolve(strict=False):
            _stop_legacy_blobsd(legacy_dir)
            try:
                shared.migrate_legacy_state(
                    legacy_dir, state_dir, _LEGACY_ENTRIES
                )
            except (PrivateStateError, OSError) as exc:
                raise TransportError(
                    f"legacy state migration failed: {exc}"
                ) from exc
        try:
            repair_state_permissions(
                state_dir=state_dir,
                key_path=key_path,
                allowlist_path=allowlist_path,
            )
        except PrivateStateError as exc:
            raise TransportError(
                f"state permission repair failed: {exc}"
            ) from exc


def turn_timeout_from_env(default: float = DEFAULT_TURN_TIMEOUT) -> float:
    raw = os.environ.get("HERMES_IROH_TURN_TIMEOUT", "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise TransportError(
            f"HERMES_IROH_TURN_TIMEOUT is not a number: {raw!r}"
        ) from exc
    if not math.isfinite(value):
        raise TransportError(
            f"HERMES_IROH_TURN_TIMEOUT must be finite: {raw!r}"
        )
    if value < MIN_TURN_TIMEOUT or value > MAX_TURN_TIMEOUT:
        raise TransportError(
            "HERMES_IROH_TURN_TIMEOUT must be between "
            f"{MIN_TURN_TIMEOUT:g} and {MAX_TURN_TIMEOUT:g} seconds: {raw!r}"
        )
    return value


@dataclass(frozen=True)
class ServerLimits:
    """Admission and quota limits applied by ``ChannelServer``."""

    max_pending_handshakes: int = DEFAULT_MAX_PENDING_HANDSHAKES
    max_streams_per_node: int = DEFAULT_MAX_STREAMS_PER_NODE
    max_prompts_per_minute: int = DEFAULT_MAX_PROMPTS_PER_MINUTE
    max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES


def _positive_int_from_env(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise TransportError(f"{name} is not an integer: {raw!r}") from exc
    if value <= 0:
        raise TransportError(f"{name} must be positive: {raw!r}")
    return value


def server_limits_from_env() -> ServerLimits:
    return ServerLimits(
        max_pending_handshakes=_positive_int_from_env(
            "HERMES_IROH_MAX_PENDING_HANDSHAKES",
            DEFAULT_MAX_PENDING_HANDSHAKES,
        ),
        max_streams_per_node=_positive_int_from_env(
            "HERMES_IROH_MAX_STREAMS_PER_NODE",
            DEFAULT_MAX_STREAMS_PER_NODE,
        ),
        max_prompts_per_minute=_positive_int_from_env(
            "HERMES_IROH_MAX_PROMPTS_PER_MINUTE",
            DEFAULT_MAX_PROMPTS_PER_MINUTE,
        ),
        max_response_bytes=_positive_int_from_env(
            "HERMES_IROH_MAX_RESPONSE_BYTES",
            DEFAULT_MAX_RESPONSE_BYTES,
        ),
    )


def _sync_directory(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _file_safety_problem(
    info: os.stat_result, *, require_owner_only: bool
) -> Optional[str]:
    if not stat.S_ISREG(info.st_mode):
        return "is not a regular file"
    if not hasattr(os, "getuid"):
        return None
    if info.st_uid != os.getuid():
        return "is not owned by the current user"
    if require_owner_only:
        if info.st_mode & 0o077:
            return "must not grant group or other permissions (require 0600)"
    elif info.st_mode & 0o022:
        return "must not be group- or world-writable"
    return None


def _read_safe_bytes(
    path: Path, *, max_bytes: int, require_owner_only: bool
) -> bytes:
    if path.is_symlink():
        raise FileSafetyError("is a symbolic link")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(path), flags)
    except OSError as exc:
        raise FileSafetyError(
            f"{type(exc).__name__} while opening"
        ) from exc
    try:
        info = os.fstat(fd)
        problem = _file_safety_problem(
            info, require_owner_only=require_owner_only
        )
        if problem is not None:
            raise FileSafetyError(problem)
        if info.st_size > max_bytes:
            raise FileSafetyError(f"exceeds the {max_bytes}-byte limit")
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, min(65536, max_bytes + 1 - total))
            if not chunk:
                return b"".join(chunks)
            total += len(chunk)
            if total > max_bytes:
                raise FileSafetyError(f"exceeds the {max_bytes}-byte limit")
            chunks.append(chunk)
    finally:
        os.close(fd)


def _require_safe_state_directory(path: Path) -> None:
    resolved = path.resolve()
    try:
        info = resolved.stat()
    except OSError as exc:
        raise PermissionError(
            f"{path}: state directory cannot be checked "
            f"({type(exc).__name__}); set HERMES_IROH_STATE_DIR to a private "
            "directory"
        ) from exc
    if not stat.S_ISDIR(info.st_mode):
        raise PermissionError(
            f"{path}: state directory is not a directory; set "
            "HERMES_IROH_STATE_DIR to a private directory"
        )
    if not hasattr(os, "getuid"):
        return
    if info.st_uid != os.getuid():
        raise PermissionError(
            f"{path}: state directory is not owned by the current user; "
            f"set HERMES_IROH_STATE_DIR to a private directory"
        )
    if info.st_mode & 0o022:
        raise PermissionError(
            f"{path}: state directory must not be group- or world-writable; "
            f"run chmod 700 {path} or set HERMES_IROH_STATE_DIR to a private "
            "directory"
        )


def _write_file_atomic(path: Path, payload: bytes, *, prefix: str) -> None:
    parent = path.parent
    created = not parent.exists()
    parent.mkdir(parents=True, exist_ok=True)
    if created:
        try:
            os.chmod(parent, 0o700)
        except OSError:
            logger.debug("could not set 0700 on %s", parent)
    _require_safe_state_directory(parent)
    fd, tmp = tempfile.mkstemp(dir=str(parent), prefix=prefix, suffix=".tmp")
    try:
        try:
            os.fchmod(fd, 0o600)
            handle = os.fdopen(fd, "wb")
            fd = -1
            with handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, path)
        except BaseException:
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass
            raise
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    _sync_directory(parent)


class IrohSecretBackend:
    """Thin adapter over the iroh secret-key API."""

    def generate(self) -> Any:
        import iroh

        return iroh.SecretKey.generate()

    def load(self, raw: bytes) -> Any:
        import iroh

        return iroh.SecretKey.from_bytes(raw)

    def to_bytes(self, secret: Any) -> bytes:
        return secret.to_bytes()

    def node_id(self, secret: Any) -> str:
        return str(secret.public())


class NodeKeyStore:
    """Persistent Ed25519 node identity."""

    def __init__(
        self,
        path: Optional[os.PathLike[str] | str] = None,
        backend: Any = None,
    ) -> None:
        self.path = Path(path).expanduser() if path is not None else default_key_path()
        self.backend = backend if backend is not None else IrohSecretBackend()
        self._secret: Any = None

    def load_or_create(self) -> Any:
        if self._secret is not None:
            return self._secret
        if self.path.exists() or self.path.is_symlink():
            try:
                raw = _read_safe_bytes(
                    self.path,
                    max_bytes=MAX_KEY_READ_BYTES,
                    require_owner_only=True,
                )
            except FileSafetyError as exc:
                raise KeyStoreError(
                    f"{self.path}: cannot read node key ({exc})"
                ) from exc
            if len(raw) != SECRET_KEY_BYTES:
                raise KeyStoreError(
                    f"{self.path}: expected a {SECRET_KEY_BYTES}-byte node key, "
                    f"found {len(raw)} bytes"
                )
            try:
                secret = self.backend.load(raw)
            except Exception as exc:
                raise KeyStoreError(
                    f"{self.path}: not a valid node key ({type(exc).__name__})"
                ) from exc
        else:
            secret = self.backend.generate()
            raw = self.backend.to_bytes(secret)
            if len(raw) != SECRET_KEY_BYTES:
                raise KeyStoreError(
                    f"generated node key has {len(raw)} bytes, expected "
                    f"{SECRET_KEY_BYTES}"
                )
            self._write_atomic(raw)
        self._secret = secret
        return secret

    def node_id(self) -> str:
        return self.backend.node_id(self.load_or_create())

    def _write_atomic(self, raw: bytes) -> None:
        _write_file_atomic(self.path, raw, prefix=".node.key.")


@dataclass(frozen=True)
class RelayConfig:
    """Parsed ``HERMES_IROH_RELAY`` value."""

    value: Optional[str]
    kind: str
    urls: tuple[str, ...] = ()

    def describe(self) -> str:
        if self.kind == "disabled":
            return "disabled"
        if self.kind == "custom":
            return ",".join(_redacted_relay_url(url) for url in self.urls)
        return "default"


def _redacted_relay_url(url: str) -> str:
    parsed = urlsplit(url)
    host = parsed.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    port = parsed.port
    netloc = f"{host}:{port}" if port is not None else host
    return urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))


def _validate_relay_url(url: str, position: int) -> None:
    if any(
        character.isspace() or ord(character) < 0x20 or ord(character) == 0x7F
        for character in url
    ):
        raise RelayConfigError(
            f"HERMES_IROH_RELAY entry {position} contains whitespace or "
            "control characters"
        )
    try:
        parsed = urlsplit(url)
    except ValueError as exc:
        raise RelayConfigError(
            f"HERMES_IROH_RELAY entry {position} is not a valid URL "
            f"({type(exc).__name__})"
        ) from exc
    if parsed.scheme not in ("http", "https"):
        raise RelayConfigError(
            f"HERMES_IROH_RELAY entry {position} must use the http or https "
            "scheme"
        )
    if parsed.username is not None or parsed.password is not None:
        raise RelayConfigError(
            f"HERMES_IROH_RELAY entry {position} must not include userinfo"
        )
    if not parsed.hostname:
        raise RelayConfigError(
            f"HERMES_IROH_RELAY entry {position} has no hostname"
        )
    try:
        parsed.port
    except ValueError as exc:
        raise RelayConfigError(
            f"HERMES_IROH_RELAY entry {position} has an invalid port"
        ) from exc


def parse_relay_setting(value: Optional[str]) -> RelayConfig:
    raw = (value or "").strip()
    if not raw:
        return RelayConfig(None, "default")
    if raw.lower() in _DISABLED_RELAY_VALUES:
        return RelayConfig(raw, "disabled")
    urls = tuple(part.strip() for part in raw.split(","))
    for position, url in enumerate(urls, start=1):
        if not url:
            raise RelayConfigError(
                f"HERMES_IROH_RELAY entry {position} is empty"
            )
        _validate_relay_url(url, position)
    return RelayConfig(raw, "custom", urls)


def build_relay_mode(config: RelayConfig) -> Any:
    import iroh

    if config.kind == "disabled":
        return iroh.RelayMode.disabled()
    if config.kind == "custom":
        try:
            return iroh.RelayMode.custom_from_urls(list(config.urls))
        except Exception as exc:
            raise RelayConfigError(
                "HERMES_IROH_RELAY could not be applied "
                f"({type(exc).__name__})"
            ) from exc
    return iroh.RelayMode.default_mode()


def normalize_node_id(value: str) -> str:
    return value.strip().lower()


def validate_node_id(value: str) -> str:
    normalized = normalize_node_id(value)
    if not _NODE_ID_RE.match(normalized):
        raise ValueError(
            "expected a 64-character hexadecimal node id"
        )
    if iroh_available():
        import iroh

        try:
            iroh.EndpointId.from_string(normalized)
        except Exception as exc:
            raise ValueError("not a valid Iroh node id") from exc
    return normalized


class Allowlist:
    """Fail-closed client allowlist backed by a JSON file and an env var."""

    ENV_VAR = "HERMES_IROH_ALLOWLIST"

    def __init__(
        self,
        path: Optional[os.PathLike[str] | str] = None,
        env_reader: Optional[Callable[[], str]] = None,
        validate: Optional[Callable[[str], str]] = None,
    ) -> None:
        self.path = (
            Path(path).expanduser()
            if path is not None
            else default_allowlist_path()
        )
        self._env_reader = env_reader or self._read_env
        self._validate = validate or validate_node_id
        self._lock = asyncio.Lock()
        self._file_entries: frozenset[str] = frozenset()
        self._file_stamp: Optional[tuple[int, int, int, int]] = None
        self._file_unsafe: Optional[str] = None
        self._env_raw: Optional[str] = None
        self._env_cache: Optional[frozenset[str]] = None
        self._loaded = False

    def _read_env(self) -> str:
        return os.environ.get(self.ENV_VAR, "")

    def _file_stamp_now(self) -> Optional[tuple[int, int, int, int]]:
        try:
            info = os.lstat(self.path)
        except OSError:
            return None
        # ctime and mode change on chmod even when content/size do not.
        return (info.st_mtime_ns, info.st_size, info.st_ctime_ns, info.st_mode)

    @staticmethod
    def _valid_entry(entry: Any) -> Optional[str]:
        if not isinstance(entry, str):
            return None
        value = normalize_node_id(entry)
        return value if _NODE_ID_RE.match(value) else None

    def _audit_reload(
        self, previous: frozenset[str], current: frozenset[str]
    ) -> None:
        added = sorted(current - previous)
        removed = sorted(previous - current)
        if not added and not removed:
            return
        logger.info(
            "iroh audit: allowlist reload added=%s removed=%s entries=%d",
            ",".join(added) or "-",
            ",".join(removed) or "-",
            len(current),
        )

    def _apply_file_entries(
        self,
        entries: frozenset[str],
        *,
        was_loaded: bool,
        previous: frozenset[str],
    ) -> None:
        """Install reloaded entries and audit them only after a first load."""
        self._file_entries = entries
        if was_loaded:
            self._audit_reload(previous, entries)

    def _reload_if_changed(self) -> None:
        stamp = self._file_stamp_now()
        if self._loaded and stamp == self._file_stamp:
            return
        previous = self._file_entries
        was_loaded = self._loaded
        self._loaded = True
        self._file_stamp = stamp
        self._file_unsafe = None
        if stamp is None:
            self._apply_file_entries(
                frozenset(), was_loaded=was_loaded, previous=previous
            )
            return
        try:
            raw = _read_safe_bytes(
                self.path,
                max_bytes=ALLOWLIST_MAX_BYTES,
                require_owner_only=False,
            )
        except FileSafetyError as exc:
            self._file_unsafe = str(exc)
            logger.warning(
                "iroh allowlist file %s is unusable (%s); no file entries active",
                self.path,
                exc,
            )
            self._apply_file_entries(
                frozenset(), was_loaded=was_loaded, previous=previous
            )
            return
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            logger.warning(
                "iroh allowlist file %s is unusable (%s); no file entries active",
                self.path,
                type(exc).__name__,
            )
            self._apply_file_entries(
                frozenset(), was_loaded=was_loaded, previous=previous
            )
            return
        entries = payload.get("allowed_node_ids") if isinstance(payload, dict) else None
        if not isinstance(entries, list):
            logger.warning(
                "iroh allowlist file %s is unusable (invalid schema); "
                "no file entries active",
                self.path,
            )
            self._apply_file_entries(
                frozenset(), was_loaded=was_loaded, previous=previous
            )
            return
        normalized: set[str] = set()
        invalid = 0
        for entry in entries:
            value = self._valid_entry(entry)
            if value is None:
                invalid += 1
            else:
                normalized.add(value)
        if invalid:
            logger.warning(
                "iroh allowlist file %s has %d invalid entries; "
                "they authorize no client",
                self.path,
                invalid,
            )
        self._apply_file_entries(
            frozenset(normalized), was_loaded=was_loaded, previous=previous
        )

    def _env_entries(self) -> frozenset[str]:
        raw = self._env_reader() or ""
        if raw == self._env_raw and self._env_cache is not None:
            return self._env_cache
        parts = re.split(r"[,\s]+", raw.strip())
        entries = frozenset(
            value
            for value in (self._valid_entry(part) for part in parts if part.strip())
            if value is not None
        )
        self._env_raw = raw
        self._env_cache = entries
        return entries

    def entries(self) -> frozenset[str]:
        self._reload_if_changed()
        return self._file_entries | self._env_entries()

    def check(self, node_id: str) -> bool:
        return normalize_node_id(node_id) in self.entries()

    def _refuse_unsafe_write(self) -> None:
        if self._file_unsafe is None:
            return
        raise PermissionError(
            f"allowlist file {self.path} {self._file_unsafe}; fix the file "
            "permissions or set HERMES_IROH_STATE_DIR to a private directory"
        )

    async def add(self, node_id: str) -> str:
        normalized = self._validate(node_id)
        async with self._lock:
            self._reload_if_changed()
            self._refuse_unsafe_write()
            current = set(self._file_entries)
            current.add(normalized)
            self._write_atomic(sorted(current))
            self._file_entries = frozenset(current)
            self._file_stamp = self._file_stamp_now()
            self._file_unsafe = None
            self._loaded = True
            logger.info(
                "iroh audit: allowlist added node_id=%s entries=%d",
                normalized,
                len(current),
            )
        return normalized

    async def remove(self, node_id: str) -> str:
        normalized = self._validate(node_id)
        async with self._lock:
            self._reload_if_changed()
            self._refuse_unsafe_write()
            current = set(self._file_entries)
            if normalized not in current:
                return normalized
            current.discard(normalized)
            self._write_atomic(sorted(current))
            self._file_entries = frozenset(current)
            self._file_stamp = self._file_stamp_now()
            self._file_unsafe = None
            self._loaded = True
            logger.info(
                "iroh audit: allowlist removed node_id=%s entries=%d",
                normalized,
                len(current),
            )
        return normalized

    def _write_atomic(self, entries: Iterable[str]) -> None:
        payload = json.dumps(
            {"allowed_node_ids": list(entries)}, indent=2, ensure_ascii=False
        ) + "\n"
        _write_file_atomic(
            self.path, payload.encode("utf-8"), prefix=".allowlist."
        )


@dataclass(frozen=True)
class Attachment:
    id: str
    name: str
    mime: str
    size: int
    ticket: Optional[str] = None


@dataclass(frozen=True)
class AttachmentData:
    metadata: Attachment
    data: bytes


@dataclass(frozen=True)
class Prompt:
    session_id: str
    text: str
    attachments: tuple[Attachment, ...] = ()


def encode_frame(frame: dict) -> bytes:
    return (
        json.dumps(
            frame, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
        + b"\n"
    )


def start_frame(session_id: str) -> dict:
    return {"type": "start", "session_id": session_id}


def delta_frame(content: str) -> dict:
    return {"type": "delta", "content": content}


def _build_tool_frame(
    tool_id: str,
    name: str,
    arguments: dict,
    *,
    truncated: bool = False,
    mode: Optional[str] = None,
    title: Optional[str] = None,
    display: Optional[str] = None,
    request_id: Optional[str] = None,
) -> Optional[tuple[dict, bytes]]:
    """Build one bounded ``tool`` frame and its encoded bytes, or None."""
    if not isinstance(name, str) or not name:
        return None
    if not isinstance(arguments, dict):
        return None
    frame: dict = {"type": "tool"}
    if isinstance(tool_id, str) and tool_id:
        frame["id"] = tool_id
    frame["name"] = name
    frame["arguments"] = arguments
    is_ui = mode in UI_TOOL_MODES
    if is_ui:
        frame["mode"] = mode
    if isinstance(title, str) and title:
        frame["title"] = title
    if display in ("inline", "standalone"):
        frame["display"] = display
    if isinstance(request_id, str) and request_id:
        frame["request_id"] = request_id
    if truncated:
        frame["truncated"] = True
    try:
        encoded = encode_frame(frame)
    except (TypeError, ValueError):
        return None
    if len(encoded) > (MAX_UI_FRAME_BYTES if is_ui else MAX_TOOL_FRAME_BYTES):
        return None
    return frame, encoded


def tool_frame(
    tool_id: str,
    name: str,
    arguments: dict,
    *,
    truncated: bool = False,
) -> Optional[dict]:
    """Build one bounded ``tool`` frame, or None when it cannot be sent safely.

    Arguments are display data: an oversized, non-object, or unencodable payload
    is dropped rather than split, because a client must never see a partial JSON
    object. Values are not logged.
    """
    built = _build_tool_frame(tool_id, name, arguments, truncated=truncated)
    return None if built is None else built[0]


def ui_tool_frame(
    tool_id: str,
    name: str,
    arguments: dict,
    *,
    mode: str,
    request_id: str,
    title: Optional[str] = None,
    display: Optional[str] = None,
    truncated: bool = False,
) -> Optional[dict]:
    """Build one bounded UI ``tool`` frame (256 KiB), or None."""
    if mode not in UI_TOOL_MODES:
        return None
    built = _build_tool_frame(
        tool_id,
        name,
        arguments,
        truncated=truncated,
        mode=mode,
        title=title,
        display=display,
        request_id=request_id,
    )
    return None if built is None else built[0]


def _ui_control_frame(
    kind: str, request_id: str, tool_call_id: str, mode: str
) -> dict:
    return {
        "type": kind,
        "request_id": request_id,
        "tool_call_id": tool_call_id,
        "mode": mode,
    }


def tool_wait_frame(request_id: str, tool_call_id: str, mode: str) -> dict:
    return _ui_control_frame("tool_wait", request_id, tool_call_id, mode)


def tool_result_frame(request_id: str, tool_call_id: str, mode: str) -> dict:
    return _ui_control_frame("tool_result", request_id, tool_call_id, mode)


def _valid_file_ref_name(name: Any) -> bool:
    """Display-only basename: 1-255 chars, no separators, no `.`/`..`, no control."""
    if not isinstance(name, str) or not name:
        return False
    if len(name) > FILE_REF_NAME_MAX:
        return False
    if name in (".", ".."):
        return False
    if "/" in name or "\\" in name or "\x00" in name:
        return False
    if _contains_control_characters(name):
        return False
    return True


def _valid_file_ref_preview(preview: Any) -> bool:
    if not isinstance(preview, str) or not preview:
        return False
    if len(preview) > FILE_REF_PREVIEW_MAX_CHARS:
        return False
    if any(character.isspace() for character in preview):
        return False
    try:
        decoded = base64.b64decode(preview, validate=True)
    except (binascii.Error, ValueError):
        return False
    if not decoded:
        return False
    return base64.b64encode(decoded).decode("ascii") == preview


def file_ref_frame(
    *,
    frame_id: str,
    tool_call_id: str,
    name: str,
    mime: str,
    size: int,
    ticket: str,
    preview: Optional[str] = None,
) -> Optional[dict]:
    """Build one bounded ``file_ref`` frame, or None when it cannot be sent safely.

    The ticket is a bearer credential carried ONLY inside this frame; it is
    never logged. `name` is a display basename; no absolute paths are included.
    """
    frame = {
        "type": "file_ref",
        "id": frame_id,
        "tool_call_id": tool_call_id,
        "name": name,
        "mime": mime,
        "size": size,
        "ticket": ticket,
    }
    if preview is not None:
        frame["preview"] = preview
    if not validate_file_ref(frame):
        return None
    try:
        encoded = encode_frame(frame)
    except (TypeError, ValueError):
        return None
    if len(encoded) > MAX_FILE_REF_BYTES:
        return None
    return frame


def validate_file_ref(frame: Any) -> bool:
    """Validate a `file_ref` frame against the protocol field table."""
    if not isinstance(frame, dict):
        return False
    if frame.get("type") != "file_ref":
        return False
    frame_id = frame.get("id")
    if not isinstance(frame_id, str) or not FILE_REF_ID_RE.match(frame_id):
        return False
    tool_call_id = frame.get("tool_call_id")
    if not isinstance(tool_call_id, str) or not tool_call_id:
        return False
    if len(tool_call_id) > 256 or _contains_control_characters(tool_call_id):
        return False
    if not _valid_file_ref_name(frame.get("name")):
        return False
    mime = frame.get("mime")
    if not isinstance(mime, str) or not mime or len(mime) > FILE_REF_MIME_MAX:
        return False
    if _contains_control_characters(mime):
        return False
    size = frame.get("size")
    if type(size) is not int or size <= 0:
        return False
    ticket = frame.get("ticket")
    if not isinstance(ticket, str) or not ticket:
        return False
    if "preview" in frame and not _valid_file_ref_preview(frame["preview"]):
        return False
    return True


def _decode_json_object(
    raw: bytes,
    *,
    limit: int,
    what: str,
    code: str = ERR_INVALID_PROMPT,
    object_error: str = "",
) -> dict:
    """Decode one bounded JSON line that must be an object.

    Size, encoding, line-strip, JSON and object-shape errors all become a
    ``PromptError``; parsers that tolerate garbage catch it and return their
    empty value. ``object_error`` overrides the non-object message where a
    caller's existing wording differs from ``<what> must be a JSON object``.
    """
    if len(raw) > limit:
        raise PromptError(ERR_PROMPT_TOO_LARGE, f"{what} exceeds the size limit")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PromptError(code, f"{what} is not valid UTF-8") from exc
    if text.endswith("\n"):
        text = text[:-1]
    if text.endswith("\r"):
        text = text[:-1]
    try:
        payload = json.loads(text)
    except (ValueError, RecursionError) as exc:
        raise PromptError(code, f"{what} is not valid JSON") from exc
    if not isinstance(payload, dict):
        raise PromptError(code, object_error or f"{what} must be a JSON object")
    return payload


def parse_file_ref(raw: bytes) -> Optional[dict]:
    """Parse one `file_ref` line; None on malformed/oversized (turn unaffected)."""
    try:
        payload = _decode_json_object(
            raw, limit=MAX_FILE_REF_BYTES, what="file_ref"
        )
    except PromptError:
        return None
    if "preview" in payload and not _valid_file_ref_preview(payload["preview"]):
        payload = {key: value for key, value in payload.items() if key != "preview"}
    if not validate_file_ref(payload):
        return None
    # `id` uniqueness is enforced per-stream by the emitter; here just shape.
    return payload


def parse_ui_response(raw: bytes) -> Optional[dict]:
    """Parse one client ``ui_response`` control frame; None when malformed."""
    try:
        payload = _decode_json_object(
            raw, limit=MAX_UI_FRAME_BYTES, what="ui response"
        )
    except PromptError:
        return None
    if payload.get("type") != "ui_response":
        return None
    request_id = payload.get("request_id")
    tool_call_id = payload.get("tool_call_id")
    response_type = payload.get("response_type")
    body = payload.get("payload")
    if not isinstance(request_id, str) or not request_id:
        return None
    if not isinstance(tool_call_id, str) or not tool_call_id:
        return None
    if response_type not in UI_RESPONSE_TYPES:
        return None
    if not isinstance(body, dict):
        return None
    return {
        "type": "ui_response",
        "request_id": request_id,
        "tool_call_id": tool_call_id,
        "response_type": response_type,
        "payload": body,
    }


def clean_metadata(metadata: Any) -> Optional[dict]:
    """Validate the recognized ``done`` metadata fields and bound their size."""
    if not isinstance(metadata, dict):
        return None
    if type(metadata.get("schema")) is not int:
        return None
    generated_at = metadata.get("generated_at")
    if not isinstance(generated_at, str) or not generated_at.endswith("Z"):
        return None
    try:
        datetime.fromisoformat(generated_at[:-1] + "+00:00")
    except ValueError:
        return None
    latency_ms = metadata.get("latency_ms")
    if type(latency_ms) is not int or latency_ms < 0:
        return None
    try:
        encoded = json.dumps(
            metadata, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
    except (TypeError, ValueError):
        return None
    if len(encoded) > MAX_METADATA_BYTES:
        return None
    return metadata


def done_frame(metadata: Optional[dict] = None) -> dict:
    cleaned = clean_metadata(metadata) if metadata is not None else None
    if cleaned is None:
        return {"type": "done"}
    return {"type": "done", "metadata": cleaned}


def error_frame(message: str) -> dict:
    return {"type": "error", "message": message}


def clean_command_entry(entry: Any) -> Optional[dict]:
    """One bounded catalog entry, or None when the registry field is malformed."""
    if not isinstance(entry, dict):
        return None
    name = entry.get("name")
    if not isinstance(name, str) or not name or len(name) > MAX_COMMAND_NAME:
        return None
    description = entry.get("description", "")
    category = entry.get("category", "")
    args_hint = entry.get("args_hint", "")
    if not isinstance(description, str) or len(description) > MAX_COMMAND_DESCRIPTION:
        return None
    if not isinstance(category, str) or len(category) > MAX_COMMAND_CATEGORY:
        return None
    if not isinstance(args_hint, str) or len(args_hint) > MAX_COMMAND_ARGS_HINT:
        return None
    argument_mode = entry.get("argument_mode")
    if argument_mode is not None and argument_mode not in COMMAND_ARGUMENT_MODES:
        return None

    cleaned: dict = {
        "name": name,
        "description": description,
        "category": category,
        "argument_mode": argument_mode,
    }
    if args_hint:
        cleaned["args_hint"] = args_hint
    for field, limit in (
        ("aliases", MAX_COMMAND_ALIASES),
        ("subcommands", MAX_COMMAND_SUBCOMMANDS),
    ):
        value = entry.get(field)
        if not isinstance(value, (list, tuple)):
            continue
        names = [
            item
            for item in value[:limit]
            if isinstance(item, str) and 0 < len(item) <= MAX_COMMAND_NAME
        ]
        if names:
            cleaned[field] = names
    return cleaned


def clean_command_catalog(entries: Any) -> list[dict]:
    """Bounded, valid catalog in registry order; invalid entries are omitted."""
    if not isinstance(entries, (list, tuple)):
        return []
    catalog: list[dict] = []
    for entry in entries:
        if len(catalog) >= MAX_COMMANDS:
            break
        cleaned = clean_command_entry(entry)
        if cleaned is not None:
            catalog.append(cleaned)
    return catalog


def clean_model_provider(entry: Any) -> Optional[dict]:
    """One bounded provider row, or None when a required field is malformed."""
    if not isinstance(entry, dict):
        return None
    slug = entry.get("slug")
    if not isinstance(slug, str) or not slug or len(slug) > MAX_MODEL_PROVIDER_SLUG:
        return None
    name = entry.get("name")
    if not isinstance(name, str) or len(name) > MAX_MODEL_PROVIDER_NAME:
        return None
    models = entry.get("models")
    if not isinstance(models, (list, tuple)):
        return None
    total_models = entry.get("total_models")
    if (
        type(total_models) is not int
        or not 0 <= total_models <= MAX_MODEL_TOTAL
    ):
        return None
    is_current = entry.get("is_current")
    if not isinstance(is_current, bool):
        return None
    cleaned_models = [
        model
        for model in models
        if isinstance(model, str) and 0 < len(model) <= MAX_MODEL_ID
    ]
    row = {
        "slug": slug,
        "name": name,
        "models": cleaned_models,
        "total_models": total_models,
        "is_current": is_current,
    }
    modes = clean_model_modes(entry.get("modes"), cleaned_models)
    if modes:
        row["modes"] = modes
    return row


def clean_model_modes(raw: Any, models: list[str]) -> Optional[dict]:
    """Bounded per-model modes mapping; invalid entries drop, not the row."""
    if not isinstance(raw, dict):
        return None
    listed = set(models)
    cleaned: dict[str, list[str]] = {}
    for model, modes in raw.items():
        if not isinstance(model, str) or model not in listed:
            continue
        if not isinstance(modes, (list, tuple)):
            continue
        names = [
            name
            for name in modes
            if isinstance(name, str) and 0 < len(name) <= MAX_MODEL_MODE_NAME
        ]
        if names:
            cleaned[model] = names[:MAX_MODES_PER_MODEL]
    return cleaned or None


def clean_model_catalog(catalog: Any) -> Optional[dict]:
    """Bounded `models` frame, or None when the catalog source is unavailable."""
    if not isinstance(catalog, dict):
        return None
    rows = catalog.get("providers")
    if not isinstance(rows, (list, tuple)):
        return None
    current_model = catalog.get("current_model")
    current_provider = catalog.get("current_provider")
    current_model = (
        current_model[:MAX_MODEL_CURRENT] if isinstance(current_model, str) else ""
    )
    current_provider = (
        current_provider[:MAX_MODEL_CURRENT]
        if isinstance(current_provider, str)
        else ""
    )
    current_mode = catalog.get("current_mode")
    current_mode = (
        current_mode[:MAX_MODEL_MODE_NAME]
        if isinstance(current_mode, str)
        else ""
    )

    providers: list[dict] = []
    remaining = MAX_MODEL_IDS
    for entry in rows:
        if len(providers) >= MAX_MODEL_PROVIDERS or remaining <= 0:
            break
        cleaned = clean_model_provider(entry)
        if cleaned is None:
            continue
        cleaned["models"] = cleaned["models"][:MAX_MODELS_PER_PROVIDER][:remaining]
        remaining -= len(cleaned["models"])
        providers.append(cleaned)

    frame = {
        "type": "models",
        "providers": providers,
        "current_model": current_model,
        "current_provider": current_provider,
    }
    if current_mode:
        frame["current_mode"] = current_mode
    while True:
        try:
            encoded = encode_frame(frame)
        except (TypeError, ValueError):
            return None
        if len(encoded) <= MAX_MODEL_CATALOG_BYTES:
            return frame
        if not providers:
            return None
        # One provider cannot exceed the line cap (500 model ids × 256 chars),
        # so dropping providers from the tail always converges.
        providers.pop()


def parse_hello(
    raw: bytes,
    *,
    blobs_out: bool = False,
    blobs_in_node_id: Optional[str] = None,
    blobs_in: Any = None,
    blobs_node_id: Optional[str] = None,
    models: bool = False,
    session_delete: bool = False,
    managed_files: bool = False,
) -> dict:
    payload = _decode_json_object(
        raw,
        limit=MAX_PROMPT_BYTES,
        what="hello",
        object_error='hello type must be "hello"',
    )
    if payload.get("type") != "hello":
        raise PromptError(ERR_INVALID_PROMPT, 'hello type must be "hello"')
    protocol = payload.get("protocol")
    if type(protocol) is not int or protocol != HELLO_PROTOCOL:
        raise PromptError(ERR_INVALID_PROMPT, "unsupported hello protocol")
    features = list(HELLO_FEATURES)
    # `blobs-out` advertised exactly when a healthy sidecar backs it.
    if blobs_out:
        features.append(BLOBS_OUT_FEATURE)
    hello: dict = {
        "type": "hello",
        "protocol": HELLO_PROTOCOL,
        "features": features,
    }
    candidate: Any = blobs_in_node_id
    if blobs_in is False:
        candidate = None
    elif candidate is None and isinstance(blobs_in, str):
        candidate = blobs_in
    elif candidate is None and isinstance(blobs_node_id, str):
        candidate = blobs_node_id
    if isinstance(candidate, str):
        normalized = candidate.strip().lower()
        if _NODE_ID_RE.fullmatch(normalized):
            features.append(BLOBS_IN_FEATURE)
            hello["blobs_node_id"] = normalized
    if models:
        features.append(MODEL_CATALOG_FEATURE)
        features.append(MODEL_MODES_FEATURE)
    if session_delete:
        features.append(SESSION_DELETE_FEATURE)
    if managed_files:
        features.append(MANAGED_FILES_FEATURE)
    return hello


def hello_requests_commands(raw: bytes) -> bool:
    """True when a protocol-4 hello opts in to the command catalog."""
    try:
        payload = _decode_json_object(raw, limit=MAX_PROMPT_BYTES, what="hello")
    except PromptError:
        return False
    return payload.get("commands") is True


def parse_hello_client_features(raw: bytes) -> tuple[str, ...]:
    """Features a protocol-4 client advertises in its hello; unknown ignored."""
    try:
        payload = _decode_json_object(raw, limit=MAX_PROMPT_BYTES, what="hello")
    except PromptError:
        return ()
    value = payload.get("features")
    if not isinstance(value, list):
        return ()
    # Bound work and ignore non-string/unknown entries; extra fields tolerated.
    return tuple(
        entry for entry in value[:64] if isinstance(entry, str) and entry
    )


def _contains_control_characters(value: str) -> bool:
    return any(unicodedata.category(char) in {"Cc", "Cs"} for char in value)


def _parse_attachments(value: Any) -> tuple[Attachment, ...]:
    if not isinstance(value, list) or not value:
        raise PromptError(
            ERR_INVALID_ATTACHMENT, "attachments must be a non-empty array"
        )
    if len(value) > MAX_ATTACHMENTS:
        raise PromptError(
            ERR_ATTACHMENT_TOO_LARGE, "too many attachments declared"
        )

    attachments: list[Attachment] = []
    seen_ids: set[str] = set()
    total_size = 0
    for item in value:
        if not isinstance(item, dict):
            raise PromptError(
                ERR_INVALID_ATTACHMENT, "attachment metadata must be an object"
            )
        attachment_id = item.get("id")
        name = item.get("name")
        mime = item.get("mime")
        size = item.get("size")
        if not isinstance(attachment_id, str) or not _ATTACHMENT_ID_RE.fullmatch(
            attachment_id
        ):
            raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment id")
        if attachment_id in seen_ids:
            raise PromptError(ERR_INVALID_ATTACHMENT, "duplicate attachment id")
        if (
            not isinstance(name, str)
            or not 1 <= len(name) <= 255
            or name in {".", ".."}
            or "/" in name
            or "\\" in name
            or _contains_control_characters(name)
        ):
            raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment name")
        if (
            not isinstance(mime, str)
            or not 1 <= len(mime) <= 255
            or _contains_control_characters(mime)
        ):
            raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment MIME type")
        if type(size) is not int or size <= 0:
            raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment size")
        if size > MAX_ATTACHMENT_BYTES:
            raise PromptError(
                ERR_ATTACHMENT_TOO_LARGE, "attachment exceeds the per-file size limit"
            )
        total_size += size
        if total_size > MAX_ATTACHMENT_TOTAL_BYTES:
            raise PromptError(
                ERR_ATTACHMENT_TOO_LARGE, "attachments exceed the total size limit"
            )
        ticket: Optional[str] = None
        if "ticket" in item:
            ticket_value = item["ticket"]
            if (
                not isinstance(ticket_value, str)
                or not ticket_value
                or len(ticket_value) > MAX_ATTACHMENT_TICKET_BYTES
                or any(
                    ord(character) < 0x21 or ord(character) > 0x7E
                    for character in ticket_value
                )
            ):
                raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment ticket")
            ticket = ticket_value
        seen_ids.add(attachment_id)
        attachments.append(
            Attachment(
                id=attachment_id,
                name=name,
                mime=mime,
                size=size,
                ticket=ticket,
            )
        )
    return tuple(attachments)


def _parse_session_id(payload: dict) -> str:
    session_id = payload.get("session_id", DEFAULT_SESSION_ID)
    if session_id is None:
        session_id = DEFAULT_SESSION_ID
    if not isinstance(session_id, str):
        raise PromptError(ERR_INVALID_PROMPT, "session_id must be a string")
    if not session_id.strip():
        return DEFAULT_SESSION_ID
    if not _SESSION_ID_RE.fullmatch(session_id):
        raise PromptError(
            ERR_INVALID_PROMPT,
            "session_id must match ^(?!.*\\.\\.)[A-Za-z0-9_.-]{1,128}$",
        )
    return session_id


def parse_models_request(raw: bytes) -> Optional[str]:
    """Session id for a `models` request, or None when the frame is not one."""
    payload = _decode_json_object(
        raw, limit=MAX_PROMPT_BYTES, what="models request"
    )
    if payload.get("type") != "models":
        return None
    return _parse_session_id(payload)


def parse_delete_request(raw: bytes) -> Optional[str]:
    """Session id for a `delete_session` request, or None when not one.

    Unlike a prompt or `models`, the session id is required: there is no
    default conversation to delete.
    """
    payload = _decode_json_object(
        raw, limit=MAX_PROMPT_BYTES, what="delete session request"
    )
    if payload.get("type") != "delete_session":
        return None
    session_id = payload.get("session_id")
    if not isinstance(session_id, str) or not _SESSION_ID_RE.fullmatch(
        session_id
    ):
        raise PromptError(
            ERR_INVALID_PROMPT,
            "session_id must match ^(?!.*\\.\\.)[A-Za-z0-9_.-]{1,128}$",
        )
    return session_id


def _managed_field(obj: Any, name: str) -> Any:
    """Read one field from a dict-like or attribute-backed service value."""
    try:
        if isinstance(obj, dict):
            return obj.get(name)
        try:
            return obj[name]
        except Exception:
            return getattr(obj, name, None)
    except Exception:
        return None


def _safe_managed_frame(
    builder: Callable[..., Optional[dict]], *args: Any
) -> Optional[dict]:
    try:
        return builder(*args)
    except Exception:
        return None


def _validate_managed_path(path: str) -> str:
    try:
        encoded = path.encode("utf-8")
    except UnicodeEncodeError:
        raise PromptError(ERR_INVALID_PATH, "path is not valid UTF-8") from None
    if "\x00" in path or len(encoded) > MAX_MANAGED_PATH_BYTES:
        raise PromptError(ERR_INVALID_PATH, "invalid path")
    return path


def _managed_path_value(payload: dict, *, required: bool) -> Optional[str]:
    if "path" not in payload:
        if required:
            raise PromptError(ERR_INVALID_PROMPT, "path is required")
        return None
    path = payload["path"]
    if not isinstance(path, str):
        raise PromptError(ERR_INVALID_PROMPT, "path must be a string")
    return _validate_managed_path(path)


def managed_files_request_type(raw: bytes) -> Optional[str]:
    """The managed-files request type on a line, or None when not one."""
    try:
        payload = _decode_json_object(
            raw, limit=MAX_PROMPT_BYTES, what="managed files request"
        )
    except PromptError:
        return None
    request_type = payload.get("type")
    if isinstance(request_type, str) and request_type in MANAGED_FILES_REQUEST_TYPES:
        return request_type
    return None


def parse_managed_files_request(raw: bytes) -> Optional[dict]:
    """Parse one managed-files request line; None when it is another frame."""
    payload = _decode_json_object(
        raw, limit=MAX_PROMPT_BYTES, what="managed files request"
    )
    request_type = payload.get("type")
    if not isinstance(request_type, str) or request_type not in MANAGED_FILES_REQUEST_TYPES:
        return None
    if request_type == FILES_LIST:
        return {
            "type": FILES_LIST,
            "path": _managed_path_value(payload, required=False),
        }
    if request_type == FILES_READ:
        return {
            "type": FILES_READ,
            "path": _managed_path_value(payload, required=True),
        }
    if request_type == FILES_UPLOAD:
        path = _managed_path_value(payload, required=True)
        if "size" not in payload:
            raise PromptError(ERR_INVALID_PROMPT, "size is required")
        size = payload["size"]
        if type(size) is not int or size <= 0:
            raise PromptError(ERR_INVALID_PROMPT, "size must be a positive integer")
        if size > MAX_MANAGED_FILE_BYTES:
            raise PromptError(ERR_FILE_TOO_LARGE, "upload exceeds the size limit")
        return {"type": FILES_UPLOAD, "path": path, "size": size}
    if request_type == FILES_MKDIR:
        return {
            "type": FILES_MKDIR,
            "path": _managed_path_value(payload, required=True),
        }
    if request_type == FILES_DELETE:
        path = _managed_path_value(payload, required=True)
        recursive = payload.get("recursive")
        if "recursive" not in payload or not isinstance(recursive, bool):
            raise PromptError(ERR_INVALID_PROMPT, "recursive must be a boolean")
        return {"type": FILES_DELETE, "path": path, "recursive": recursive}
    return None


def validate_files_entry(entry: Any) -> Optional[dict]:
    """Clean one listing entry, or None when any required field is malformed."""
    if not isinstance(entry, dict):
        return None
    name = entry.get("name")
    path = entry.get("path")
    if not isinstance(name, str) or not name:
        return None
    if not isinstance(path, str) or not path:
        return None
    is_directory = entry.get("is_directory")
    if not isinstance(is_directory, bool):
        return None
    if not all(field in entry for field in ("size", "mtime", "mime_type")):
        return None
    size = entry.get("size")
    if size is not None and (type(size) is not int or size < 0):
        return None
    mtime = entry.get("mtime")
    if mtime is not None:
        if isinstance(mtime, bool) or not isinstance(mtime, (int, float)):
            return None
        if not math.isfinite(mtime):
            return None
    mime_type = entry.get("mime_type")
    if mime_type is not None and (not isinstance(mime_type, str) or not mime_type):
        return None
    broken_link = entry.get("broken_link", False)
    if not isinstance(broken_link, bool):
        return None
    cleaned: dict[str, Any] = {
        "name": name,
        "path": path,
        "is_directory": is_directory,
    }
    if broken_link:
        cleaned["broken_link"] = True
    cleaned["size"] = size
    cleaned["mtime"] = mtime
    cleaned["mime_type"] = mime_type
    return cleaned


def _clean_files_roots(value: Any) -> Optional[list[dict]]:
    if not isinstance(value, (list, tuple)):
        return None
    roots: list[dict] = []
    for root in value:
        if not isinstance(root, dict):
            return None
        label = root.get("label")
        path = root.get("path")
        if not isinstance(label, str) or not label:
            return None
        if not isinstance(path, str) or not path:
            return None
        roots.append({"label": label, "path": path})
    return roots or None


def _bounded_files_frame(frame: dict) -> Optional[dict]:
    try:
        encoded = encode_frame(frame)
    except (TypeError, ValueError):
        return None
    if len(encoded) > MAX_FILES_FRAME_BYTES:
        return None
    return frame


def files_list_frame(listing: Any) -> Optional[dict]:
    """Validate and bound one listing frame to 256 KiB and 1000 entries."""
    if not isinstance(listing, dict):
        return None
    path = listing.get("path")
    if not isinstance(path, str) or not path:
        return None
    if "parent" not in listing:
        return None
    parent = listing.get("parent")
    if parent is not None and (not isinstance(parent, str) or not parent):
        return None
    can_change_path = listing.get("can_change_path")
    if not isinstance(can_change_path, bool):
        return None
    roots = _clean_files_roots(listing.get("roots"))
    if roots is None:
        return None
    raw_entries = listing.get("entries")
    if not isinstance(raw_entries, (list, tuple)):
        return None
    truncated = listing.get("truncated", False)
    if not isinstance(truncated, bool):
        return None
    entries: list[dict] = []
    for raw_entry in raw_entries:
        if len(entries) >= MAX_FILES_ENTRIES:
            truncated = True
            break
        entry = validate_files_entry(raw_entry)
        if entry is None:
            return None
        entries.append(entry)
    frame: dict[str, Any] = {
        "type": FILES_LIST,
        "path": path,
        "parent": parent,
        "can_change_path": can_change_path,
        "roots": roots,
        "entries": entries,
    }
    if truncated:
        frame["truncated"] = True
    while True:
        try:
            encoded = encode_frame(frame)
        except (TypeError, ValueError):
            return None
        if len(encoded) <= MAX_FILES_FRAME_BYTES:
            return frame
        if not entries:
            return None
        entries.pop()
        truncated = True
        frame["truncated"] = True


def files_read_start_frame(
    path: Any, name: Any, size: Any, mime_type: Any
) -> Optional[dict]:
    if not isinstance(path, str) or not path:
        return None
    if not isinstance(name, str) or not name:
        return None
    if type(size) is not int or size < 0 or size > MAX_MANAGED_FILE_BYTES:
        return None
    if not isinstance(mime_type, str) or not mime_type:
        return None
    return _bounded_files_frame(
        {
            "type": FILES_READ_START,
            "path": path,
            "name": name,
            "size": size,
            "mime_type": mime_type,
        }
    )


def files_upload_ready_frame(path: Any) -> Optional[dict]:
    if not isinstance(path, str) or not path:
        return None
    return _bounded_files_frame({"type": FILES_UPLOAD_READY, "path": path})


def _files_entry_result_frame(
    frame_type: str, path: Any, entry: Any
) -> Optional[dict]:
    if not isinstance(path, str) or not path:
        return None
    cleaned = validate_files_entry(entry)
    if cleaned is None:
        return None
    return _bounded_files_frame(
        {"type": frame_type, "path": path, "entry": cleaned}
    )


def files_upload_frame(path: Any, entry: Any) -> Optional[dict]:
    return _files_entry_result_frame(FILES_UPLOAD, path, entry)


def files_mkdir_frame(path: Any, entry: Any) -> Optional[dict]:
    return _files_entry_result_frame(FILES_MKDIR, path, entry)


def files_delete_frame(path: Any) -> Optional[dict]:
    if not isinstance(path, str) or not path:
        return None
    return _bounded_files_frame(
        {"type": FILES_DELETE, "path": path, "deleted": True}
    )


def _managed_files_error_code(exc: BaseException) -> str:
    if isinstance(exc, PromptError):
        return exc.code
    try:
        code = getattr(exc, "code", None)
    except Exception:
        code = None
    if isinstance(code, str) and code in MANAGED_FILES_ERROR_CODES:
        return code
    if isinstance(exc, OSError):
        return ERR_IO_ERROR
    return ERR_INTERNAL


def parse_prompt(raw: bytes) -> Prompt:
    payload = _decode_json_object(
        raw, limit=MAX_PROMPT_BYTES, what="prompt"
    )
    if payload.get("type") != "prompt":
        raise PromptError(ERR_INVALID_PROMPT, 'prompt type must be "prompt"')
    attachments = (
        _parse_attachments(payload["attachments"])
        if "attachments" in payload
        else ()
    )
    body = payload.get("text")
    if not isinstance(body, str) or (body == "" and not attachments):
        raise PromptError(
            ERR_INVALID_PROMPT,
            "prompt text must be a string and non-empty without attachments",
        )
    return Prompt(
        session_id=_parse_session_id(payload),
        text=body,
        attachments=attachments,
    )


class LineReader:
    """Read bounded lines without discarding bytes after the first newline."""

    def __init__(self, recv: Any) -> None:
        self._recv = recv
        self._buffer = bytearray()

    def has_buffered_line(self) -> bool:
        return self._buffer.find(b"\n") >= 0

    async def read_line(
        self,
        *,
        limit: int = MAX_PROMPT_BYTES,
        timeout: float = PROMPT_TIMEOUT,
        empty_error: str = ERR_INVALID_PROMPT,
        require_newline: bool = False,
    ) -> bytes:
        async def _read() -> bytes:
            while True:
                newline = self._buffer.find(b"\n")
                if newline >= 0:
                    if newline > limit:
                        raise PromptError(
                            ERR_PROMPT_TOO_LARGE, "line exceeds the size limit"
                        )
                    line = bytes(self._buffer[:newline])
                    del self._buffer[: newline + 1]
                    return line
                if len(self._buffer) > limit:
                    raise PromptError(
                        ERR_PROMPT_TOO_LARGE, "line exceeds the size limit"
                    )
                chunk = await self._recv.read(PROMPT_READ_CHUNK)
                if not chunk:
                    if not self._buffer:
                        raise PromptError(empty_error, "stream ended before a line")
                    if require_newline:
                        raise PromptError(
                            empty_error, "stream ended before a line terminator"
                        )
                    line = bytes(self._buffer)
                    self._buffer.clear()
                    return line
                self._buffer.extend(chunk)

        try:
            return await asyncio.wait_for(_read(), timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise PromptError(ERR_TIMEOUT, "line was not received in time") from exc

    async def read_exact(
        self,
        count: int,
        *,
        timeout: Optional[float] = None,
        chunk_size: Optional[int] = None,
    ) -> AsyncIterator[bytes]:
        """Yield exactly ``count`` bytes, draining buffered line leftovers first."""
        if count < 0:
            raise ValueError("count must be non-negative")
        idle_timeout = (
            FILE_TRANSFER_IDLE_TIMEOUT if timeout is None else timeout
        )
        chunk_limit = (
            FILE_TRANSFER_CHUNK_BYTES if chunk_size is None else chunk_size
        )
        if chunk_limit <= 0:
            raise ValueError("chunk_size must be positive")
        remaining = count
        while remaining > 0:
            if not self._buffer:
                try:
                    received = await asyncio.wait_for(
                        self._recv.read(min(remaining, chunk_limit)),
                        timeout=idle_timeout,
                    )
                except asyncio.TimeoutError as exc:
                    raise PromptError(
                        ERR_TIMEOUT, "stream idle timeout"
                    ) from exc
                if not received:
                    raise PromptError(
                        ERR_INVALID_PROMPT,
                        "stream ended before the declared size",
                    )
                if not isinstance(received, (bytes, bytearray, memoryview)):
                    raise PromptError(
                        ERR_INVALID_PROMPT, "invalid stream chunk"
                    )
                self._buffer.extend(received)
            take = min(len(self._buffer), remaining, chunk_limit)
            chunk = bytes(self._buffer[:take])
            del self._buffer[:take]
            remaining -= take
            yield chunk


async def read_attachment_line(
    reader: LineReader,
    deadline: float,
    *,
    limit: int = MAX_PROMPT_BYTES,
    idle_timeout: float = ATTACHMENT_IDLE_TIMEOUT,
) -> bytes:
    remaining = deadline - asyncio.get_running_loop().time()
    if remaining <= 0:
        raise PromptError(ERR_TIMEOUT, "attachment upload deadline exceeded")
    return await reader.read_line(
        limit=limit,
        timeout=min(idle_timeout, remaining),
        empty_error=ERR_INVALID_ATTACHMENT,
        require_newline=True,
    )


def parse_attachment_chunk(raw: bytes) -> tuple[str, bytes]:
    if raw.endswith(b"\n"):
        raw = raw[:-1]
        if raw.endswith(b"\r"):
            raw = raw[:-1]
    if len(raw) > MAX_PROMPT_BYTES:
        raise PromptError(ERR_PROMPT_TOO_LARGE, "attachment line exceeds the size limit")
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment chunk") from exc
    if not isinstance(payload, dict) or payload.get("type") != "attachment":
        raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment frame type")
    attachment_id = payload.get("id")
    if not isinstance(attachment_id, str) or not _ATTACHMENT_ID_RE.fullmatch(
        attachment_id
    ):
        raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment id")
    data = payload.get("data")
    if not isinstance(data, str) or not data:
        raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment data")
    try:
        encoded = data.encode("ascii")
        decoded = base64.b64decode(encoded, validate=True)
    except (UnicodeEncodeError, ValueError, binascii.Error) as exc:
        raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment base64") from exc
    if not decoded or base64.b64encode(decoded) != encoded:
        raise PromptError(ERR_INVALID_ATTACHMENT, "non-canonical attachment base64")
    return attachment_id, decoded


_INVALID_BLOB_ERROR_CODES = frozenset(
    {"invalid_ticket", "node_mismatch", "size_mismatch", "hash_mismatch"}
)


def _blob_fetch_error_code(exc: BaseException) -> str:
    code = getattr(exc, "code", None)
    if not isinstance(code, str):
        text = str(exc).strip()
        code = text if len(text) <= 64 else ""
    if code in _INVALID_BLOB_ERROR_CODES:
        return ERR_INVALID_ATTACHMENT
    if code == "timeout":
        return ERR_TIMEOUT
    if code == "too_large":
        return ERR_ATTACHMENT_TOO_LARGE
    return ERR_ATTACHMENT_TRANSFER_FAILED


async def _fetch_blob_attachment(
    attachment: Attachment,
    deadline: float,
    fetch_blob: Optional[Callable[[Attachment, float], Awaitable[bytes]]],
) -> bytes:
    if fetch_blob is None:
        raise PromptError(
            ERR_ATTACHMENT_TRANSFER_FAILED, "blob attachment fetch unavailable"
        )
    remaining = deadline - asyncio.get_running_loop().time()
    if remaining <= 0:
        raise PromptError(ERR_TIMEOUT, "attachment upload deadline exceeded")
    try:
        data = await asyncio.wait_for(
            fetch_blob(attachment, remaining), timeout=remaining
        )
    except PromptError:
        raise
    except asyncio.TimeoutError as exc:
        raise PromptError(
            ERR_TIMEOUT, "blob attachment fetch deadline exceeded"
        ) from exc
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        raise PromptError(
            _blob_fetch_error_code(exc), "blob attachment fetch failed"
        ) from None
    if not isinstance(data, (bytes, bytearray)) or len(data) != attachment.size:
        raise PromptError(ERR_INVALID_ATTACHMENT, "blob attachment size mismatch")
    return bytes(data)


async def assemble_attachments(
    reader: LineReader,
    attachments: tuple[Attachment, ...],
    deadline: float,
    *,
    fetch_blob: Optional[Callable[[Attachment, float], Awaitable[bytes]]] = None,
) -> tuple[AttachmentData, ...]:
    if not attachments:
        return ()
    inline = tuple(item for item in attachments if item.ticket is None)
    blob_ids = {item.id for item in attachments if item.ticket is not None}
    by_id = {item.id: item for item in inline}
    buffers = {item.id: bytearray() for item in inline}
    completed: set[str] = set()
    while len(completed) < len(inline):
        raw = await read_attachment_line(reader, deadline)
        attachment_id, data = parse_attachment_chunk(raw)
        if attachment_id in blob_ids:
            raise PromptError(
                ERR_INVALID_ATTACHMENT,
                "inline chunk for blob attachment",
            )
        if attachment_id not in by_id or attachment_id in completed:
            raise PromptError(ERR_INVALID_ATTACHMENT, "unknown or completed attachment id")
        buffer = buffers[attachment_id]
        if len(buffer) + len(data) > by_id[attachment_id].size:
            raise PromptError(ERR_INVALID_ATTACHMENT, "attachment exceeds declared size")
        buffer.extend(data)
        if len(buffer) == by_id[attachment_id].size:
            completed.add(attachment_id)
    result: list[AttachmentData] = []
    if blob_ids and reader.has_buffered_line():
        raise PromptError(
            ERR_INVALID_ATTACHMENT,
            "unexpected frame before blob attachments completed",
        )
    for item in attachments:
        if item.ticket is not None:
            data = await _fetch_blob_attachment(item, deadline, fetch_blob)
            if blob_ids and reader.has_buffered_line():
                raise PromptError(
                    ERR_INVALID_ATTACHMENT,
                    "unexpected frame before blob attachments completed",
                )
        else:
            data = bytes(buffers[item.id])
        metadata = Attachment(
            id=item.id, name=item.name, mime=item.mime, size=item.size
        )
        result.append(AttachmentData(metadata=metadata, data=data))
    # Protocol 4: after the complete attachment set, the client may send
    # correlated ui_response control frames on the same stream, so no EOF is
    # required here. Trailing garbage is handled by the control reader
    # (unknown frames are ignored); unknown/invalid chunks are rejected above.
    return tuple(result)


async def read_prompt_line(
    recv: Any,
    *,
    limit: int = MAX_PROMPT_BYTES,
    timeout: float = PROMPT_TIMEOUT,
) -> bytes:
    return await LineReader(recv).read_line(limit=limit, timeout=timeout)


def chunk_text(text: str, limit: int = MAX_DELTA_BYTES) -> list[str]:
    limit = max(limit, 1)
    encoded = text.encode("utf-8")
    if len(encoded) <= limit:
        return [text] if text else []
    chunks: list[str] = []
    size = len(encoded)
    start = 0
    while start < size:
        end = min(start + limit, size)
        if end < size:
            while end > start and (encoded[end] & 0xC0) == 0x80:
                end -= 1
            if end == start:
                end = start + limit
                while end < size and (encoded[end] & 0xC0) == 0x80:
                    end += 1
        chunks.append(encoded[start:end].decode("utf-8"))
        start = end
    return chunks


def make_chat_id(node_id: str, session_id: str) -> str:
    return f"{node_id}:{session_id}"


class StreamSession:
    """Server side of one prompt/response stream."""

    def __init__(
        self,
        send: Any,
        *,
        node_id: str,
        session_id: str,
        chat_id: str,
        max_delta_bytes: int = MAX_DELTA_BYTES,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
        negotiated_features: frozenset[str] = frozenset(),
    ) -> None:
        if max_response_bytes <= 0:
            raise ValueError("max_response_bytes must be positive")
        self._send = send
        # Tool handlers run on their own worker loop; iroh's uniffi bridge is
        # configured with the gateway loop, so writes must stay on it.
        self._loop = asyncio.get_running_loop()
        self.node_id = node_id
        self.session_id = session_id
        self.chat_id = chat_id
        self.max_delta_bytes = max_delta_bytes
        self.max_response_bytes = max_response_bytes
        self.negotiated_features = frozenset(negotiated_features)
        self.finished = asyncio.Event()
        self.started = False
        self.terminal = False
        self._terminal_pending = False
        self._terminal_done = asyncio.Event()
        self._terminal_done.set()
        self._write_lock = asyncio.Lock()
        self.slash_prompt = False
        self.cancelled = False
        self.deltas_sent = 0
        self.tool_frames_sent = 0
        self.bytes_sent = 0
        self.tool_bytes_sent = 0
        self.file_refs_sent = 0
        self._file_ref_ids: set = set()
        # `blobs-out` negotiated mutually at hello time for this stream.
        self.blobs_out_negotiated = False
        self.started_monotonic = time.monotonic()

    def _can_write(self) -> bool:
        return (
            not self.terminal
            and not self.cancelled
            and not self._terminal_pending
        )

    async def start(self) -> None:
        if self.started or not self._can_write():
            return
        self.started = True
        await self._write(start_frame(self.session_id))

    async def append(self, text: str) -> None:
        if not self._can_write() or not text:
            return
        if not await self._write_deltas(text):
            await self.fail(ERR_RESPONSE_TOO_LARGE)

    async def _write_deltas(self, text: str) -> bool:
        for chunk in chunk_text(text, self.max_delta_bytes):
            size = len(chunk.encode("utf-8"))
            async with self._write_lock:
                if (
                    self.cancelled
                    or self.terminal
                    or self._terminal_pending
                ):
                    return True
                if self.bytes_sent + size > self.max_response_bytes:
                    logger.info(
                        "iroh audit: prompt rejected reason=%s node_id=%s "
                        "session_id=%s bytes=%d limit=%d",
                        ERR_RESPONSE_TOO_LARGE,
                        self.node_id,
                        self.session_id,
                        self.bytes_sent + size,
                        self.max_response_bytes,
                    )
                    return False
                await self._write_locked(delta_frame(chunk))
                if self.cancelled or self.terminal:
                    return True
                self.deltas_sent += 1
                self.bytes_sent += size
        return True

    async def emit_tool(
        self,
        tool_id: str,
        name: str,
        arguments: dict,
        *,
        truncated: bool = False,
        mode: Optional[str] = None,
        title: Optional[str] = None,
        display: Optional[str] = None,
        request_id: Optional[str] = None,
    ) -> bool:
        """Write one optional ``tool`` frame before the terminal frame.

        Returns False when the session is closed or the payload cannot be encoded
        within the 16 KiB ordinary or 256 KiB UI frame limit. A skipped frame is
        presentation data only: the text stream keeps going, and frames do not
        consume its byte budget.
        """
        if not self._can_write():
            return False
        is_ui = mode in UI_TOOL_MODES
        required = "ui-control" if is_ui else "generative-ui"
        if required not in self.negotiated_features:
            return False
        built = _build_tool_frame(
            tool_id,
            name,
            arguments,
            truncated=truncated,
            mode=mode,
            title=title,
            display=display,
            request_id=request_id,
        )
        if built is None:
            return False
        frame, encoded = built
        await self._write(frame, encoded=encoded)
        if self.cancelled:
            return False
        self.tool_frames_sent += 1
        self.tool_bytes_sent += len(encoded)
        return True

    async def emit_file_ref(
        self,
        *,
        frame_id: str,
        tool_call_id: str,
        name: str,
        mime: str,
        size: int,
        ticket: str,
        preview: Optional[str] = None,
    ) -> bool:
        """Offer one file from any event loop.

        ``serve_files`` runs on a worker loop (``tools.context.run_async``);
        iroh's uniffi bridge is bound to the loop the endpoint was created on,
        so a direct cross-loop ``write_all`` raises ``RuntimeError`` and ends
        the turn. Hop to the session's loop and return the result.
        """
        if asyncio.get_running_loop() is self._loop:
            return await self._emit_file_ref(
                frame_id=frame_id,
                tool_call_id=tool_call_id,
                name=name,
                mime=mime,
                size=size,
                ticket=ticket,
                preview=preview,
            )
        future = asyncio.run_coroutine_threadsafe(
            self._emit_file_ref(
                frame_id=frame_id,
                tool_call_id=tool_call_id,
                name=name,
                mime=mime,
                size=size,
                ticket=ticket,
                preview=preview,
            ),
            self._loop,
        )
        return await asyncio.wrap_future(future)

    async def _emit_file_ref(
        self,
        *,
        frame_id: str,
        tool_call_id: str,
        name: str,
        mime: str,
        size: int,
        ticket: str,
        preview: Optional[str] = None,
    ) -> bool:
        """Write one bounded ``file_ref`` frame before the terminal frame.

        Only sent when `blobs-out` was negotiated; `id` is unique on the
        stream. The ticket is never logged. Frame bytes do not consume the
        text byte budget.
        """
        if not self._can_write() or not self.blobs_out_negotiated:
            return False
        if frame_id in self._file_ref_ids:
            return False
        frame = None
        encoded = b""
        candidates = (preview, None) if preview is not None else (None,)
        for candidate in candidates:
            frame = file_ref_frame(
                frame_id=frame_id,
                tool_call_id=tool_call_id,
                name=name,
                mime=mime,
                size=size,
                ticket=ticket,
                preview=candidate,
            )
            if frame is None:
                continue
            encoded = encode_frame(frame)
            if len(encoded) <= MAX_FILE_REF_BYTES:
                break
            frame = None
        if frame is None:
            return False
        async with self._write_lock:
            written = await self._write_locked(frame, encoded=encoded)
        if not written:
            return False
        # The frame is on the wire; a concurrent cancel or finish after the
        # write does not make the offer undelivered.
        self._file_ref_ids.add(frame_id)
        self.file_refs_sent += 1
        return True

    async def emit_tool_wait(
        self, request_id: str, tool_call_id: str, mode: str
    ) -> bool:
        """Announce one pending UI call; non-terminal and bounded."""
        return await self._emit_ui_control(
            "tool_wait", request_id, tool_call_id, mode
        )

    async def emit_tool_result(
        self, request_id: str, tool_call_id: str, mode: str
    ) -> bool:
        """Confirm one accepted UI response; non-terminal and bounded."""
        return await self._emit_ui_control(
            "tool_result", request_id, tool_call_id, mode
        )

    async def _emit_ui_control(
        self, kind: str, request_id: str, tool_call_id: str, mode: str
    ) -> bool:
        if not self._can_write() or "ui-control" not in self.negotiated_features:
            return False
        if not request_id or not tool_call_id or mode not in UI_TOOL_MODES:
            return False
        frame = _ui_control_frame(kind, request_id, tool_call_id, mode)
        encoded = encode_frame(frame)
        if len(encoded) > MAX_UI_FRAME_BYTES:
            return False
        await self._write(frame, encoded=encoded)
        return not self.cancelled

    async def finish(self, metadata: Optional[dict] = None) -> None:
        while self._terminal_pending:
            if self.terminal or self.cancelled:
                return
            await self._terminal_done.wait()
        if not self._can_write():
            return
        self._terminal_pending = True
        self._terminal_done.clear()
        try:
            await self._write(done_frame(metadata), terminal=True)
            if self.cancelled:
                return
            self.terminal = True
            await self._close_send()
            self.finished.set()
        finally:
            self._terminal_pending = False
            self._terminal_done.set()

    async def fail(self, message: str) -> None:
        while self._terminal_pending:
            if self.terminal or self.cancelled:
                return
            await self._terminal_done.wait()
        if not self._can_write():
            return
        self._terminal_pending = True
        self._terminal_done.clear()
        try:
            await self._write(error_frame(message), terminal=True)
            if self.cancelled:
                return
            self.terminal = True
            await self._close_send()
            self.finished.set()
        finally:
            self._terminal_pending = False
            self._terminal_done.set()

    def cancel(self) -> None:
        if self.terminal:
            return
        self.cancelled = True
        self.finished.set()

    async def close_quietly(self) -> None:
        """FIN the send side so an abandoned client stream sees EOF at once.

        A cancelled session writes no terminal frame. Without this FIN the
        client keeps waiting for a frame that will never come until its own
        idle timeout, which can be minutes.
        """
        await self._close_send()
        self.finished.set()

    async def _write(
        self,
        frame: dict,
        *,
        terminal: bool = False,
        encoded: Optional[bytes] = None,
    ) -> bool:
        async with self._write_lock:
            return await self._write_locked(frame, terminal=terminal, encoded=encoded)

    async def _write_locked(
        self,
        frame: dict,
        *,
        terminal: bool = False,
        encoded: Optional[bytes] = None,
    ) -> bool:
        if self.cancelled:
            return False
        if self.terminal and not terminal:
            return False
        try:
            await self._send.write_all(
                encode_frame(frame) if encoded is None else encoded
            )
        except asyncio.CancelledError:
            if terminal:
                # The frame may already be on the wire; never write another.
                self.cancelled = True
                self.finished.set()
            raise
        except Exception as exc:
            logger.debug("iroh stream write failed: %s", type(exc).__name__)
            self.cancelled = True
            self.finished.set()
            return False
        return True

    async def _close_send(self) -> None:
        try:
            await self._send.finish()
        except Exception as exc:
            logger.debug("iroh stream close failed: %s", type(exc).__name__)

    async def wait_terminal(self, timeout: Optional[float] = None) -> bool:
        try:
            await asyncio.wait_for(self.finished.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            return False
        return self.terminal


PromptHandler = Callable[..., Awaitable[None]]


class ChannelServer:
    """Iroh endpoint, accept loop, and per-stream session registry."""

    def __init__(
        self,
        *,
        key_store: Optional[NodeKeyStore] = None,
        allowlist: Optional[Allowlist] = None,
        relay: Optional[RelayConfig] = None,
        prompt_handler: Optional[PromptHandler] = None,
        on_session_end: Optional[Callable[[StreamSession], None]] = None,
        on_client_stop: Optional[
            Callable[[StreamSession], Awaitable[Any]]
        ] = None,
        managed_files_handler: Any = None,
        bind_addr: Optional[str] = None,
        preset: Any = None,
        turn_timeout: float = DEFAULT_TURN_TIMEOUT,
        client_stop_timeout: float = DEFAULT_CLIENT_STOP_TIMEOUT,
        prompt_timeout: float = PROMPT_TIMEOUT,
        max_prompt_bytes: int = MAX_PROMPT_BYTES,
        max_connections: int = DEFAULT_MAX_CONNECTIONS,
        max_streams_per_connection: int = DEFAULT_MAX_STREAMS_PER_CONNECTION,
        max_total_streams: int = DEFAULT_MAX_TOTAL_STREAMS,
        max_pending_handshakes: int = DEFAULT_MAX_PENDING_HANDSHAKES,
        max_streams_per_node: int = DEFAULT_MAX_STREAMS_PER_NODE,
        max_prompts_per_minute: int = DEFAULT_MAX_PROMPTS_PER_MINUTE,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
    ) -> None:
        for name, value in (
            ("max_pending_handshakes", max_pending_handshakes),
            ("max_streams_per_node", max_streams_per_node),
            ("max_prompts_per_minute", max_prompts_per_minute),
            ("max_response_bytes", max_response_bytes),
        ):
            if value <= 0:
                raise ValueError(f"{name} must be positive")
        if not math.isfinite(client_stop_timeout) or client_stop_timeout <= 0:
            raise ValueError("client_stop_timeout must be positive")
        self.key_store = key_store if key_store is not None else NodeKeyStore()
        self.allowlist = allowlist if allowlist is not None else Allowlist()
        self.relay = relay
        self.prompt_handler = prompt_handler
        self.on_session_end = on_session_end
        self.on_client_stop = on_client_stop
        self.client_stop_timeout = client_stop_timeout
        # Protocol-4 control channel: called with (session, ui_response) for
        # valid correlated client frames; unknown/malformed frames are dropped.
        self.on_ui_response: Optional[Callable[[StreamSession, dict], None]] = None
        # Called at each hello; True ⇒ advertise `blobs-out` + serve_files.
        self.blobs_out_probe: Optional[Callable[[], bool]] = None
        # Called at each hello; returns (node_id, inbox) while the inbound
        # sidecar is ready over the expected blobs ALPN, else None.
        self.blobs_in_probe: Optional[Callable[[], Any]] = None
        # Fetches one declared blob attachment through the sidecar client.
        self.blobs_receive: Optional[Callable[..., Awaitable[bytes]]] = None
        # Called only for a hello that opts in with `"commands":true`; returns
        # registry-shaped entries. The transport bounds and trims them.
        self.command_catalog_provider: Optional[Callable[[], Any]] = None
        # Called with (node_id, session_id) for a `models` request; returns
        # provider rows plus current model/provider. Absent hides the feature.
        self.model_catalog_provider: Optional[
            Callable[[str, str], Awaitable[Any]]
        ] = None
        # Called with (node_id, session_id) for a `delete_session` request;
        # returns True when a Hermes session was removed. Absent hides the
        # feature and answers `session_delete_unavailable`.
        self.session_delete_handler: Optional[
            Callable[[str, str], Awaitable[bool]]
        ] = None
        # Shared ManagedFiles service (or compatible object). Absent hides
        # the `managed-files` feature and answers `managed_files_unavailable`.
        self.managed_files_handler: Any = managed_files_handler
        self.bind_addr = bind_addr
        self.preset = preset
        self.turn_timeout = turn_timeout
        self.prompt_timeout = prompt_timeout
        self.max_prompt_bytes = max_prompt_bytes
        self.max_connections = max_connections
        self.max_streams_per_connection = max_streams_per_connection
        self.max_total_streams = max_total_streams
        self.max_pending_handshakes = max_pending_handshakes
        self.max_streams_per_node = max_streams_per_node
        self.max_prompts_per_minute = max_prompts_per_minute
        self.max_response_bytes = max_response_bytes

        self.node_id: Optional[str] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._ticket: Optional[str] = None
        self._endpoint: Any = None
        self._accept_task: Optional[asyncio.Task] = None
        self._lifecycle_lock: Optional[asyncio.Lock] = None
        self._connections: set[Any] = set()
        self._connection_tasks: set[asyncio.Task] = set()
        self._stream_tasks: set[asyncio.Task] = set()
        self._sessions: dict[str, StreamSession] = {}
        self._upload_reservations: set[str] = set()
        self._active_connections = 0
        self._active_streams = 0
        self._node_streams: dict[str, int] = {}
        self._node_prompt_times: dict[str, deque[float]] = {}
        self._blobs_out_clients: dict[str, set[int]] = {}
        self._blobs_in_clients: dict[str, set[int]] = {}
        # Mutual hello features per node id: connection key -> negotiated set.
        self._feature_clients: dict[str, dict[int, frozenset[str]]] = {}
        self._handshake_semaphore: Optional[asyncio.Semaphore] = None
        self.rejection_count = 0
        self._last_rejection_log = 0.0
        self._suppressed_rejections = 0
        self.rejections: deque[str] = deque(maxlen=MAX_RECORDED_REJECTIONS)
        self._rejection_event = asyncio.Event()

    @property
    def running(self) -> bool:
        return self._endpoint is not None

    @property
    def ticket(self) -> Optional[str]:
        return self._ticket if self._endpoint is not None else None

    def set_prompt_handler(self, handler: PromptHandler) -> None:
        self.prompt_handler = handler

    def session_for(self, chat_id: str) -> Optional[StreamSession]:
        return self._sessions.get(chat_id)

    async def wait_for_rejection(self, timeout: float = 5.0) -> Optional[str]:
        try:
            await asyncio.wait_for(self._rejection_event.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            return None
        self._rejection_event.clear()
        return self.rejections[-1] if self.rejections else None

    def _record_rejection(self, remote_id: Optional[str]) -> None:
        if remote_id:
            self.rejections.append(remote_id)
        self._rejection_event.set()

    def _log_rejection(self, reason: str, *, node_id: Optional[str] = None) -> None:
        self.rejection_count += 1
        now = time.monotonic()
        if (
            self._last_rejection_log
            and now - self._last_rejection_log < REJECTION_LOG_INTERVAL
        ):
            self._suppressed_rejections += 1
            return
        suppressed, self._suppressed_rejections = (
            self._suppressed_rejections,
            0,
        )
        self._last_rejection_log = now
        logger.info(
            "iroh audit: rejected reason=%s node_id=%s suppressed=%d",
            reason,
            node_id or "-",
            suppressed,
        )

    @staticmethod
    async def _refuse_incoming(incoming: Any) -> None:
        for name in ("close", "refuse", "abort"):
            method = getattr(incoming, name, None)
            if method is None:
                continue
            try:
                result = method()
                if inspect.isawaitable(result):
                    await result
                return
            except Exception as exc:
                logger.debug(
                    "iroh incoming %s failed: %s", name, type(exc).__name__
                )

    @staticmethod
    async def _close_endpoint_quietly(endpoint: Any) -> None:
        try:
            await endpoint.close()
        except Exception as exc:
            logger.debug("iroh endpoint close failed: %s", type(exc).__name__)

    async def start(self) -> None:
        import iroh

        if self._lifecycle_lock is None:
            self._lifecycle_lock = asyncio.Lock()
        async with self._lifecycle_lock:
            if self._endpoint is not None:
                return
            self._loop = asyncio.get_running_loop()
            self._handshake_semaphore = asyncio.Semaphore(
                self.max_pending_handshakes
            )
            self._node_streams.clear()
            self._node_prompt_times.clear()
            self._upload_reservations.clear()
            self.rejection_count = 0
            self._suppressed_rejections = 0
            self._last_rejection_log = 0.0
            iroh.iroh_ffi.uniffi_set_default_event_loop(asyncio.get_running_loop())
            secret = self.key_store.load_or_create()
            relay_config = self.relay
            if relay_config is None:
                relay_config = parse_relay_setting(
                    os.environ.get("HERMES_IROH_RELAY")
                )
            relay_mode = build_relay_mode(relay_config)
            self.relay = relay_config
            options: dict[str, Any] = {
                "preset": self.preset if self.preset is not None else iroh.preset_n0(),
                "secret_key": secret.to_bytes(),
                "alpns": [ALPN],
                "relay_mode": relay_mode,
            }
            if self.bind_addr:
                options["bind_addr"] = self.bind_addr
            try:
                endpoint = await iroh.Endpoint.bind(
                    iroh.EndpointOptions(**options)
                )
            except Exception as exc:
                raise TransportError(
                    f"could not bind the Iroh endpoint ({type(exc).__name__})"
                ) from exc
            try:
                node_id = str(endpoint.id())
                ticket = str(iroh.EndpointTicket.from_addr(endpoint.addr()))
                accept_task = asyncio.create_task(self._accept_loop())
            except asyncio.CancelledError:
                await self._close_endpoint_quietly(endpoint)
                raise
            except BaseException as exc:
                await self._close_endpoint_quietly(endpoint)
                raise TransportError(
                    f"could not start the Iroh endpoint ({type(exc).__name__})"
                ) from exc
            self._endpoint = endpoint
            self.node_id = node_id
            self._ticket = ticket
            self._accept_task = accept_task
            logger.info(
                "iroh channel listening: node_id=%s relay=%s",
                self.node_id,
                relay_config.describe(),
            )

    async def stop(self) -> None:
        if self._lifecycle_lock is None:
            self._lifecycle_lock = asyncio.Lock()
        async with self._lifecycle_lock:
            task, self._accept_task = self._accept_task, None
            if task is not None:
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
            for session in list(self._sessions.values()):
                session.cancel()
            self._sessions.clear()
            for connection in list(self._connections):
                try:
                    connection.close(0, b"server shutting down")
                except Exception:
                    pass
            self._connections.clear()
            endpoint, self._endpoint = self._endpoint, None
            if endpoint is not None:
                await self._close_endpoint_quietly(endpoint)
            self._ticket = None
            self._loop = None
            pending = [t for t in self._connection_tasks if not t.done()]
            pending.extend(t for t in self._stream_tasks if not t.done())
            for pending_task in pending:
                pending_task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            self._connection_tasks.clear()
            self._stream_tasks.clear()
            self._upload_reservations.clear()
            self._active_connections = 0
            self._active_streams = 0
            self._node_streams.clear()
            self._node_prompt_times.clear()
            self._blobs_out_clients.clear()
            self._blobs_in_clients.clear()
            self._feature_clients.clear()
            self._handshake_semaphore = None

    async def _accept_loop(self) -> None:
        backoff = ACCEPT_BACKOFF_MIN
        while self._endpoint is not None:
            try:
                incoming = await self._endpoint.accept_next()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._endpoint is None:
                    return
                logger.debug(
                    "iroh accept_next failed: %s", type(exc).__name__
                )
                self._log_rejection("accept_failed")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, ACCEPT_BACKOFF_MAX)
                continue
            backoff = ACCEPT_BACKOFF_MIN
            if incoming is None:
                await asyncio.sleep(ACCEPT_BACKOFF_MIN)
                continue
            if not await self._acquire_handshake_slot(incoming):
                continue
            task = asyncio.create_task(self._handle_incoming(incoming))
            self._connection_tasks.add(task)
            task.add_done_callback(self._connection_tasks.discard)

    async def _acquire_handshake_slot(self, incoming: Any) -> bool:
        semaphore = self._handshake_semaphore
        if semaphore is not None and semaphore.locked():
            self._log_rejection("admission_limit")
            await self._refuse_incoming(incoming)
            return False
        if semaphore is not None:
            await semaphore.acquire()
        return True

    async def _handle_incoming(self, incoming: Any) -> None:
        try:
            connection, remote_id = await self._handshake(incoming)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("iroh handshake failed: %s", type(exc).__name__)
            return
        finally:
            semaphore = self._handshake_semaphore
            if semaphore is not None:
                semaphore.release()
        if connection is None:
            return
        try:
            await self._serve_connection(connection, remote_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug(
                "iroh connection ended with error: %s", type(exc).__name__
            )
        finally:
            self._active_connections -= 1
            self._connections.discard(connection)

    async def _handshake(self, incoming: Any) -> tuple[Any, Optional[str]]:
        try:
            accepting = await incoming.accept()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("iroh incoming accept failed: %s", type(exc).__name__)
            return None, None
        try:
            connection = await accepting.connect()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("iroh connect failed: %s", type(exc).__name__)
            return None, None
        remote_id = str(connection.remote_id())
        alpn = connection.alpn()
        if alpn != ALPN:
            self._log_rejection("invalid_alpn", node_id=remote_id)
            self._close_connection(connection, 1, b"invalid alpn")
            return None, None
        if not self.allowlist.check(remote_id):
            self._record_rejection(remote_id)
            self._log_rejection("unauthorized", node_id=remote_id)
            self._close_connection(connection, 2, b"unauthorized")
            return None, None
        if self._active_connections >= self.max_connections:
            self._log_rejection("connection_limit", node_id=remote_id)
            self._close_connection(connection, 3, b"connection limit")
            return None, None
        self._active_connections += 1
        self._connections.add(connection)
        return connection, remote_id

    @staticmethod
    def _close_connection(connection: Any, code: int, reason: bytes) -> None:
        try:
            connection.close(code, reason)
        except Exception:
            pass

    def _drop_blobs_out_client(self, remote_id: str, connection_key: int) -> None:
        clients = self._blobs_out_clients.get(remote_id)
        if clients is None:
            return
        clients.discard(connection_key)
        if not clients:
            self._blobs_out_clients.pop(remote_id, None)

    def _drop_blobs_in_client(self, remote_id: str, connection_key: int) -> None:
        clients = self._blobs_in_clients.get(remote_id)
        if clients is None:
            return
        clients.discard(connection_key)
        if not clients:
            self._blobs_in_clients.pop(remote_id, None)

    def _drop_feature_client(self, remote_id: str, connection_key: int) -> None:
        clients = self._feature_clients.get(remote_id)
        if clients is None:
            return
        clients.pop(connection_key, None)
        if not clients:
            self._feature_clients.pop(remote_id, None)

    def _record_feature_client(
        self,
        remote_id: str,
        connection_key: int,
        features: frozenset[str],
    ) -> None:
        if features:
            self._feature_clients.setdefault(remote_id, {})[
                connection_key
            ] = features
        else:
            self._drop_feature_client(remote_id, connection_key)

    def _active_features(self, remote_id: str) -> frozenset[str]:
        clients = self._feature_clients.get(remote_id)
        if not clients:
            return frozenset()
        return frozenset().union(*clients.values())

    async def _serve_connection(self, connection: Any, remote_id: str) -> None:
        stream_semaphore = asyncio.Semaphore(self.max_streams_per_connection)
        connection_state = {"key": id(connection), "closed": False}
        try:
            while True:
                try:
                    bi_stream = await connection.accept_bi()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    return
                if self._endpoint is None:
                    return
                node_streams = self._node_streams.get(remote_id, 0)
                if (
                    self._active_streams >= self.max_total_streams
                    or stream_semaphore.locked()
                    or node_streams >= self.max_streams_per_node
                ):
                    if node_streams >= self.max_streams_per_node:
                        self._log_rejection(
                            ERR_TOO_MANY_STREAMS, node_id=remote_id
                        )
                    await self._reject_stream(bi_stream)
                    continue
                await stream_semaphore.acquire()
                self._active_streams += 1
                self._node_streams[remote_id] = node_streams + 1
                task = asyncio.create_task(
                    self._serve_stream_task(
                        bi_stream,
                        remote_id,
                        connection_state,
                        stream_semaphore,
                    )
                )
                self._stream_tasks.add(task)
                task.add_done_callback(self._stream_tasks.discard)
        finally:
            connection_state["closed"] = True
            self._drop_blobs_out_client(remote_id, connection_state["key"])
            self._drop_blobs_in_client(remote_id, connection_state["key"])
            self._drop_feature_client(remote_id, connection_state["key"])

    async def _reject_stream(self, bi_stream: Any) -> None:
        await self._send_error(bi_stream.send(), ERR_TOO_MANY_STREAMS)

    async def _serve_stream_task(
        self,
        bi_stream: Any,
        remote_id: str,
        connection_state: dict,
        semaphore: asyncio.Semaphore,
    ) -> None:
        try:
            await self._serve_stream(bi_stream, remote_id, connection_state)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("iroh stream failed: %s", type(exc).__name__)
        finally:
            self._active_streams -= 1
            remaining = self._node_streams.get(remote_id, 0) - 1
            if remaining > 0:
                self._node_streams[remote_id] = remaining
            else:
                self._node_streams.pop(remote_id, None)
            semaphore.release()

    def _blobs_out_available(self) -> bool:
        probe = self.blobs_out_probe
        if probe is None:
            return False
        try:
            return bool(probe())
        except Exception:
            return False

    def _blobs_in_available(self) -> Optional[tuple[str, str]]:
        probe = self.blobs_in_probe
        if probe is None:
            return None
        try:
            result = probe()
        except Exception:
            return None
        if result is None:
            return None
        node_id: Any = None
        inbox: Any = None
        if isinstance(result, dict):
            node_id = result.get("node_id")
            inbox = result.get("inbox")
        elif isinstance(result, (tuple, list)) and len(result) == 2:
            node_id, inbox = result
        else:
            return None
        if not isinstance(node_id, str) or not isinstance(inbox, str):
            return None
        normalized = node_id.strip().lower()
        if not _NODE_ID_RE.fullmatch(normalized) or not inbox:
            return None
        return normalized, inbox

    async def _assemble_with_upload_cancel(
        self,
        reader: LineReader,
        attachments: tuple[Attachment, ...],
        deadline: float,
        *,
        fetch_blob: Optional[Callable[[Attachment, float], Awaitable[bytes]]],
        send: Any,
    ) -> Optional[tuple[AttachmentData, ...]]:
        assemble_task = asyncio.create_task(
            assemble_attachments(
                reader, attachments, deadline, fetch_blob=fetch_blob
            )
        )
        stopped_task = asyncio.create_task(self._watch_send_stopped(send))
        try:
            done, _pending = await asyncio.wait(
                {assemble_task, stopped_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stopped_task in done and not stopped_task.cancelled():
                logger.debug(
                    "iroh client stopped during attachment upload; discarding"
                )
                return None
            if assemble_task in done:
                return assemble_task.result()
            return None
        finally:
            for task in (assemble_task, stopped_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(
                assemble_task, stopped_task, return_exceptions=True
            )

    async def _fetch_blob_for_node(
        self,
        attachment: Attachment,
        timeout: float,
        remote_id: str,
    ) -> bytes:
        receive = self.blobs_receive
        if receive is None:
            raise PromptError(
                ERR_ATTACHMENT_TRANSFER_FAILED,
                "blob attachment fetch unavailable",
            )
        blobs_in = self._blobs_in_available()
        if blobs_in is None:
            raise PromptError(
                ERR_ATTACHMENT_TRANSFER_FAILED,
                "blob sidecar unavailable",
            )
        inbox = blobs_in[1]
        kwargs = {
            "ticket": attachment.ticket,
            "expected_node_id": remote_id,
            "expected_size": attachment.size,
            "max_bytes": attachment.size,
            "timeout": timeout,
            "inbox": inbox,
        }
        try:
            signature = inspect.signature(receive)
        except (TypeError, ValueError):
            return await receive(**kwargs)
        parameters = signature.parameters
        if not any(
            parameter.kind is inspect.Parameter.VAR_KEYWORD
            for parameter in parameters.values()
        ):
            kwargs = {
                name: value
                for name, value in kwargs.items()
                if name in parameters
            }
        return await receive(**kwargs)

    def _bounded_command_catalog(self, features: list[str]) -> list[dict]:
        provider = self.command_catalog_provider
        if provider is None:
            return []
        try:
            catalog = clean_command_catalog(provider())
        except Exception as exc:
            logger.debug(
                "iroh command catalog provider failed: %s", type(exc).__name__
            )
            return []
        frame = {
            "type": "hello",
            "protocol": HELLO_PROTOCOL,
            "features": features,
            "commands": catalog,
        }
        while catalog:
            try:
                if len(encode_frame(frame)) <= MAX_PROMPT_BYTES:
                    break
            except (TypeError, ValueError):
                return []
            catalog.pop()
        return catalog

    def _authorize_stream(self, remote_id: str) -> bool:
        if self.allowlist.check(remote_id):
            return True
        self._record_rejection(remote_id)
        self._log_rejection(ERR_UNAUTHORIZED, node_id=remote_id)
        return False

    def _trim_prompt_window(self, remote_id: str) -> Optional[deque[float]]:
        """Drop expired timestamps; forget a node whose window is now empty."""
        window = self._node_prompt_times.get(remote_id)
        if window is None:
            return None
        now = time.monotonic()
        while window and now - window[0] >= PROMPT_RATE_WINDOW:
            window.popleft()
        if not window:
            self._node_prompt_times.pop(remote_id, None)
            return None
        return window

    def _record_prompt_attempt(self, remote_id: str) -> bool:
        now = time.monotonic()
        window = self._trim_prompt_window(remote_id)
        if window is None:
            window = self._node_prompt_times[remote_id] = deque()
        window.append(now)
        if len(window) > self.max_prompts_per_minute:
            self._log_rejection(ERR_RATE_LIMITED, node_id=remote_id)
            return False
        return True

    async def _serve_model_catalog(
        self, send: Any, remote_id: str, session_id: str
    ) -> None:
        provider = self.model_catalog_provider
        catalog: Any = None
        if provider is not None:
            try:
                catalog = await provider(remote_id, session_id)
            except Exception as exc:
                logger.debug(
                    "iroh model catalog provider failed: %s", type(exc).__name__
                )
        frame = clean_model_catalog(catalog)
        if frame is None:
            await self._send_error(send, ERR_MODEL_CATALOG_UNAVAILABLE)
            return
        await self._send_final(send, frame)

    async def _serve_session_delete(
        self, send: Any, remote_id: str, session_id: str
    ) -> None:
        handler = self.session_delete_handler
        if handler is None:
            await self._send_error(send, ERR_SESSION_DELETE_UNAVAILABLE)
            return
        chat_id = make_chat_id(remote_id, session_id)
        existing = self._sessions.get(chat_id)
        if (
            existing is not None and not existing.terminal
        ) or chat_id in self._upload_reservations:
            await self._send_error(send, ERR_SESSION_BUSY)
            return
        deleted = False
        try:
            deleted = bool(await handler(remote_id, session_id))
        except PromptError as exc:
            await self._send_error(send, exc.code)
            return
        except Exception as exc:
            logger.debug(
                "iroh session deletion failed: %s", type(exc).__name__
            )
            await self._send_error(send, ERR_INTERNAL)
            return
        frame = {
            "type": "delete_session",
            "session_id": session_id,
            "deleted": deleted,
        }
        await self._send_final(send, frame)

    @staticmethod
    def _log_managed_files_failure(exc: BaseException, code: str) -> None:
        if code in MANAGED_FILES_ERROR_CODES:
            return
        logger.debug(
            "iroh managed files failed: code=%s type=%s",
            code,
            type(exc).__name__,
        )

    async def _serve_managed_files(
        self, send: Any, reader: LineReader, request: dict
    ) -> None:
        handler = self.managed_files_handler
        if handler is None:
            await self._send_error(send, ERR_MANAGED_FILES_UNAVAILABLE)
            return
        request_type = request["type"]
        if request_type == FILES_LIST:
            await self._serve_files_list(send, handler, request.get("path"))
        elif request_type == FILES_READ:
            await self._serve_files_read(send, handler, request["path"])
        elif request_type == FILES_UPLOAD:
            await self._serve_files_upload(
                send, reader, handler, request["path"], request["size"]
            )
        elif request_type == FILES_MKDIR:
            await self._serve_files_mkdir(send, handler, request["path"])
        elif request_type == FILES_DELETE:
            await self._serve_files_delete(
                send, handler, request["path"], request["recursive"]
            )
        else:
            await self._send_error(send, ERR_INVALID_PROMPT)

    async def _serve_files_list(
        self, send: Any, handler: Any, path: Optional[str]
    ) -> None:
        try:
            listing = await asyncio.to_thread(handler.list_directory, path)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            code = _managed_files_error_code(exc)
            self._log_managed_files_failure(exc, code)
            await self._send_error(send, code)
            return
        frame = _safe_managed_frame(files_list_frame, listing)
        if frame is None:
            await self._send_error(send, ERR_INTERNAL)
            return
        await self._send_final(send, frame)

    async def _serve_files_mkdir(
        self, send: Any, handler: Any, path: str
    ) -> None:
        try:
            entry = await asyncio.to_thread(handler.create_directory, path)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            code = _managed_files_error_code(exc)
            self._log_managed_files_failure(exc, code)
            await self._send_error(send, code)
            return
        entry_path = _managed_field(entry, "path")
        frame = _safe_managed_frame(files_mkdir_frame, entry_path, entry)
        if frame is None:
            await self._send_error(send, ERR_INTERNAL)
            return
        await self._send_final(send, frame)

    async def _serve_files_delete(
        self, send: Any, handler: Any, path: str, recursive: bool
    ) -> None:
        try:
            result = await asyncio.to_thread(
                handler.delete_path, path, recursive=recursive
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            code = _managed_files_error_code(exc)
            self._log_managed_files_failure(exc, code)
            await self._send_error(send, code)
            return
        deleted = _managed_field(result, "deleted")
        result_path = _managed_field(result, "path")
        frame = (
            _safe_managed_frame(files_delete_frame, result_path)
            if deleted is True
            else None
        )
        if frame is None:
            await self._send_error(send, ERR_INTERNAL)
            return
        await self._send_final(send, frame)

    @staticmethod
    async def _close_managed_handle(handle: Any) -> None:
        try:
            close = getattr(handle, "close", None)
        except Exception as exc:
            logger.debug(
                "iroh managed files handle lookup failed: %s",
                type(exc).__name__,
            )
            return
        if not callable(close):
            return
        try:
            await asyncio.to_thread(close)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug(
                "iroh managed files handle close failed: %s",
                type(exc).__name__,
            )

    @staticmethod
    async def _write_files_bytes(send: Any, data: bytes) -> bool:
        try:
            await asyncio.wait_for(
                send.write_all(data), timeout=FILE_TRANSFER_IDLE_TIMEOUT
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug(
                "iroh managed files write failed: %s", type(exc).__name__
            )
            return False
        return True

    @staticmethod
    async def _finish_files_send(send: Any) -> None:
        try:
            await asyncio.wait_for(
                send.finish(), timeout=FILE_TRANSFER_IDLE_TIMEOUT
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug(
                "iroh managed files stream close failed: %s",
                type(exc).__name__,
            )

    @staticmethod
    async def _abort_files_send(send: Any) -> None:
        """Abort a failed download without waiting another idle window."""
        candidate = None
        try:
            for name in ("reset", "abort", "stop"):
                method = getattr(send, name, None)
                if callable(method):
                    candidate = (name, method)
                    break
        except Exception as exc:
            logger.debug(
                "iroh managed files stream abort lookup failed: %s",
                type(exc).__name__,
            )
            return
        if candidate is None:
            return
        name, method = candidate
        try:
            try:
                signature = inspect.signature(method)
                required = [
                    parameter
                    for parameter in signature.parameters.values()
                    if parameter.default is inspect.Parameter.empty
                    and parameter.kind
                    in (
                        inspect.Parameter.POSITIONAL_ONLY,
                        inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    )
                ]
                args: tuple[Any, ...] = (0,) * len(required)
            except (TypeError, ValueError):
                args = ()
            result = method(*args)
            if inspect.isawaitable(result):
                await asyncio.wait_for(
                    result,
                    timeout=min(FILE_TRANSFER_IDLE_TIMEOUT, 0.5),
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug(
                "iroh managed files stream %s failed: %s",
                name,
                type(exc).__name__,
            )

    async def _serve_files_read(
        self, send: Any, handler: Any, path: str
    ) -> None:
        try:
            opened = await asyncio.to_thread(handler.open_read, path)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            code = _managed_files_error_code(exc)
            self._log_managed_files_failure(exc, code)
            await self._send_error(send, code)
            return
        handle: Any = None
        try:
            handle = _managed_field(opened, "handle")
            reader = getattr(handle, "read", None)
            closer = getattr(handle, "close", None)
            meta_path = _managed_field(opened, "path")
            name = _managed_field(opened, "name")
            size = _managed_field(opened, "size")
            mime_type = _managed_field(opened, "mime_type")
        except Exception as exc:
            logger.debug(
                "iroh managed files metadata failed: %s",
                type(exc).__name__,
            )
            await self._close_managed_handle(handle)
            await self._send_error(send, ERR_INTERNAL)
            return
        if not callable(reader) or not callable(closer):
            await self._close_managed_handle(handle)
            await self._send_error(send, ERR_INTERNAL)
            return
        if type(size) is int and size > MAX_MANAGED_FILE_BYTES:
            await self._close_managed_handle(handle)
            await self._send_error(send, ERR_FILE_TOO_LARGE)
            return
        header = _safe_managed_frame(
            files_read_start_frame, meta_path, name, size, mime_type
        )
        if header is None:
            await self._close_managed_handle(handle)
            await self._send_error(send, ERR_INTERNAL)
            return
        completed = False
        try:
            if not await self._write_files_bytes(send, encode_frame(header)):
                return
            remaining = size
            while remaining > 0:
                try:
                    chunk = await asyncio.to_thread(
                        handle.read,
                        min(FILE_TRANSFER_CHUNK_BYTES, remaining),
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.debug(
                        "iroh managed files read failed: %s",
                        type(exc).__name__,
                    )
                    return
                if not isinstance(chunk, (bytes, bytearray)) or not chunk:
                    logger.debug(
                        "iroh managed files read ended before the declared size"
                    )
                    return
                data = bytes(chunk)
                if len(data) > remaining:
                    data = data[:remaining]
                if not data:
                    logger.debug(
                        "iroh managed files read ended before the declared size"
                    )
                    return
                remaining -= len(data)
                for start in range(0, len(data), FILE_TRANSFER_CHUNK_BYTES):
                    piece = data[start : start + FILE_TRANSFER_CHUNK_BYTES]
                    if not await self._write_files_bytes(send, piece):
                        return
            completed = True
        finally:
            await self._close_managed_handle(handle)
            if completed:
                await self._finish_files_send(send)
            else:
                await self._abort_files_send(send)

    @staticmethod
    async def _abort_upload(upload: Any) -> None:
        try:
            abort = getattr(upload, "abort", None)
        except Exception as exc:
            logger.debug(
                "iroh managed files upload abort lookup failed: %s",
                type(exc).__name__,
            )
            return
        if not callable(abort):
            return
        try:
            await asyncio.to_thread(abort)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug(
                "iroh managed files upload abort failed: %s",
                type(exc).__name__,
            )

    async def _serve_files_upload(
        self,
        send: Any,
        reader: LineReader,
        handler: Any,
        path: str,
        size: int,
    ) -> None:
        try:
            upload = await asyncio.to_thread(handler.begin_upload, path, size)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            code = _managed_files_error_code(exc)
            self._log_managed_files_failure(exc, code)
            await self._send_error(send, code)
            return
        try:
            write = getattr(upload, "write", None)
            commit = getattr(upload, "commit", None)
            abort = getattr(upload, "abort", None)
            ready_path = _managed_field(upload, "path")
        except Exception as exc:
            logger.debug(
                "iroh managed files upload metadata failed: %s",
                type(exc).__name__,
            )
            await self._abort_upload(upload)
            await self._send_error(send, ERR_INTERNAL)
            return
        if not callable(write) or not callable(commit) or not callable(abort):
            await self._abort_upload(upload)
            await self._send_error(send, ERR_INTERNAL)
            return
        ready = _safe_managed_frame(files_upload_ready_frame, ready_path)
        if ready is None:
            await self._abort_upload(upload)
            await self._send_error(send, ERR_INTERNAL)
            return
        committed = False
        aborted = False

        async def abort_once() -> None:
            nonlocal aborted
            if aborted:
                return
            aborted = True
            await self._abort_upload(upload)

        try:
            if not await self._write_files_bytes(send, encode_frame(ready)):
                return
            try:
                async for chunk in reader.read_exact(
                    size, timeout=FILE_TRANSFER_IDLE_TIMEOUT
                ):
                    await asyncio.to_thread(write, chunk)
            except PromptError as exc:
                await abort_once()
                await self._send_error(send, exc.code)
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                code = _managed_files_error_code(exc)
                self._log_managed_files_failure(exc, code)
                await abort_once()
                await self._send_error(send, code)
                return
            try:
                entry = await asyncio.to_thread(commit)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                code = _managed_files_error_code(exc)
                self._log_managed_files_failure(exc, code)
                await abort_once()
                await self._send_error(send, code)
                return
            committed = True
            entry_path = _managed_field(entry, "path")
            frame = _safe_managed_frame(
                files_upload_frame, entry_path, entry
            )
            if frame is None:
                await self._send_error(send, ERR_INTERNAL)
                return
            await self._send_final(send, frame)
        finally:
            if not committed:
                await abort_once()

    async def _serve_stream(
        self, bi_stream: Any, remote_id: str, connection_state: Any = None
    ) -> None:
        send = bi_stream.send()
        if not self._authorize_stream(remote_id):
            await self._send_error(send, ERR_UNAUTHORIZED)
            return
        recv = bi_stream.recv()
        reader = LineReader(recv)
        try:
            raw = await reader.read_line(
                limit=self.max_prompt_bytes,
                timeout=self.prompt_timeout,
            )
        except PromptError as exc:
            await self._send_error(send, exc.code)
            return
        prompt_received_at = asyncio.get_running_loop().time()
        try:
            blobs_out = self._blobs_out_available()
            blobs_in = self._blobs_in_available()
            hello = parse_hello(
                raw,
                blobs_out=blobs_out,
                blobs_in_node_id=blobs_in[0] if blobs_in is not None else None,
                models=self.model_catalog_provider is not None,
                session_delete=self.session_delete_handler is not None,
                managed_files=self.managed_files_handler is not None,
            )
        except PromptError as exc:
            if exc.code != ERR_INVALID_PROMPT:
                await self._send_error(send, exc.code)
                return
        else:
            # Opt-in catalog: the provider is never called for a plain probe.
            if hello_requests_commands(raw):
                hello["commands"] = self._bounded_command_catalog(hello["features"])
            client_features = parse_hello_client_features(raw)
            offered = frozenset(hello["features"])
            negotiated = frozenset(
                feature for feature in client_features if feature in offered
            )
            # The stream task may outlive its connection; never record an
            # opt-in for a connection that has already closed.
            if connection_state is None or not connection_state["closed"]:
                key = 0 if connection_state is None else connection_state["key"]
                self._record_feature_client(remote_id, key, negotiated)
            else:
                self._drop_feature_client(remote_id, connection_state["key"])
            # Mutual `blobs-out` negotiation, tracked per authenticated node.
            if blobs_out and BLOBS_OUT_FEATURE in client_features:
                if connection_state is None or not connection_state["closed"]:
                    key = 0 if connection_state is None else connection_state["key"]
                    self._blobs_out_clients.setdefault(remote_id, set()).add(key)
            elif connection_state is not None:
                self._drop_blobs_out_client(remote_id, connection_state["key"])
            else:
                self._drop_blobs_out_client(remote_id, 0)
            # Mutual `blobs-in` opt-in, tracked per authenticated node.
            if blobs_in is not None and BLOBS_IN_FEATURE in client_features:
                if connection_state is None or not connection_state["closed"]:
                    key = 0 if connection_state is None else connection_state["key"]
                    self._blobs_in_clients.setdefault(remote_id, set()).add(key)
            elif connection_state is not None:
                self._drop_blobs_in_client(remote_id, connection_state["key"])
            else:
                self._drop_blobs_in_client(remote_id, 0)
            await self._send_final(send, hello)
            return
        # Re-check after reading the request line: a peer revoked while its
        # request was in flight must not get control or prompt requests served.
        if not self._authorize_stream(remote_id):
            await self._send_error(send, ERR_UNAUTHORIZED)
            return
        try:
            model_session_id = parse_models_request(raw)
        except PromptError as exc:
            await self._send_error(send, exc.code)
            return
        if model_session_id is not None:
            await self._serve_model_catalog(send, remote_id, model_session_id)
            return
        try:
            delete_session_id = parse_delete_request(raw)
        except PromptError as exc:
            await self._send_error(send, exc.code)
            return
        if delete_session_id is not None:
            await self._serve_session_delete(send, remote_id, delete_session_id)
            return
        if managed_files_request_type(raw) is not None:
            if (
                self.managed_files_handler is None
                or MANAGED_FILES_FEATURE not in self._active_features(remote_id)
            ):
                await self._send_error(send, ERR_MANAGED_FILES_UNAVAILABLE)
                return
            try:
                managed_request = parse_managed_files_request(raw)
            except PromptError as exc:
                await self._send_error(send, exc.code)
                return
            if managed_request is not None:
                await self._serve_managed_files(send, reader, managed_request)
                return
        try:
            prompt = parse_prompt(raw)
        except PromptError as exc:
            await self._send_error(send, exc.code)
            return
        has_blob_attachments = any(
            attachment.ticket is not None for attachment in prompt.attachments
        )
        if has_blob_attachments and not self._blobs_in_clients.get(remote_id):
            await self._send_error(send, ERR_INVALID_ATTACHMENT)
            return
        if not self._record_prompt_attempt(remote_id):
            await self._send_error(send, ERR_RATE_LIMITED)
            return
        chat_id = make_chat_id(remote_id, prompt.session_id)
        existing = self._sessions.get(chat_id)
        if (
            existing is not None and not existing.terminal
        ) or chat_id in self._upload_reservations:
            await self._send_error(send, ERR_SESSION_BUSY)
            return
        attachment_data: tuple[AttachmentData, ...] = ()
        if prompt.attachments:
            self._upload_reservations.add(chat_id)
            try:
                fetch_blob = None
                if has_blob_attachments:
                    async def fetch_blob(attachment, timeout):
                        return await self._fetch_blob_for_node(
                            attachment, timeout, remote_id
                        )

                try:
                    assembled = await self._assemble_with_upload_cancel(
                        reader,
                        prompt.attachments,
                        prompt_received_at + ATTACHMENT_UPLOAD_TIMEOUT,
                        fetch_blob=fetch_blob,
                        send=send,
                    )
                    if assembled is None:
                        return
                    attachment_data = assembled
                except PromptError as exc:
                    await self._send_error(send, exc.code)
                    return
            finally:
                self._upload_reservations.discard(chat_id)
        handler = self.prompt_handler
        if prompt.attachments:
            if handler is None:
                await self._send_error(send, ERR_ATTACHMENT_REJECTED)
                return
            try:
                inspect.signature(handler).bind(None, "", ())
            except (TypeError, ValueError):
                await self._send_error(send, ERR_ATTACHMENT_REJECTED)
                return
        session = StreamSession(
            send,
            node_id=remote_id,
            session_id=prompt.session_id,
            chat_id=chat_id,
            max_response_bytes=self.max_response_bytes,
            negotiated_features=self._active_features(remote_id),
        )
        session.slash_prompt = prompt.text.lstrip().startswith("/")
        session.blobs_out_negotiated = (
            bool(self._blobs_out_clients.get(remote_id))
            and self._blobs_out_available()
        )
        self._sessions[chat_id] = session
        client_stopped = False
        try:
            await session.start()
            if handler is None:
                await session.fail(ERR_INTERNAL)
                return
            handler_task = asyncio.create_task(
                self._run_handler(
                    handler, session, prompt.text, attachment_data
                )
            )
            stopped_task = asyncio.create_task(self._watch_send_stopped(send))
            finished_task = asyncio.create_task(session.finished.wait())
            # Protocol-4 control reader: starts only after the complete request
            # and attachment upload; stops at terminal/disconnect/cancel/timeout.
            if "ui-control" in session.negotiated_features:
                control_task = asyncio.create_task(
                    self._control_reader(reader, session)
                )
            else:
                control_task = asyncio.create_task(
                    self._drain_until_eof(recv, session)
                )
            try:
                client_stopped = await self._wait_for_session_end(
                    session, finished_task, stopped_task
                )
            finally:
                for task in (finished_task, stopped_task, control_task):
                    task.cancel()
                if not handler_task.done():
                    handler_task.cancel()
                if client_stopped:
                    # Suppress every write before awaiting cancellation, while
                    # the slot stays reserved for this stopped session.
                    session.cancel()
                await asyncio.gather(
                    handler_task,
                    finished_task,
                    stopped_task,
                    control_task,
                    return_exceptions=True,
                )
                if client_stopped:
                    await self._notify_client_stop(session)
        finally:
            if self._sessions.get(chat_id) is session:
                self._sessions.pop(chat_id, None)
            self._trim_prompt_window(session.node_id)
            if not session.terminal:
                session.cancel()
                # No terminal frame was written: FIN the send side so the
                # client fails fast instead of waiting for its idle timeout.
                logger.info(
                    "iroh stream ended before a terminal frame; closing send side"
                )
                await session.close_quietly()
            if self.on_session_end is not None:
                try:
                    self.on_session_end(session)
                except Exception as exc:
                    logger.debug(
                        "iroh session-end cleanup failed: %s",
                        type(exc).__name__,
                    )

    async def _drain_until_eof(self, recv: Any, session: "StreamSession") -> None:
        """Drain a client that never negotiates ui-control."""
        while not session.terminal and not session.cancelled:
            try:
                chunk = await recv.read(PROMPT_READ_CHUNK)
            except (ConnectionError, OSError):
                return
            if not chunk:
                return
            await asyncio.sleep(0)

    async def _control_reader(
        self, reader: "LineReader", session: "StreamSession"
    ) -> None:
        """Read correlated client ``ui_response`` frames after the request.

        Only valid ``ui_response`` frames on this authenticated stream are
        routed; unknown, malformed, stale, or oversized frames are ignored.
        Stops on terminal frame, client EOF, cancellation, or timeout.
        """
        try:
            while not session.terminal and not session.cancelled:
                try:
                    raw = await reader.read_line(
                        limit=MAX_UI_FRAME_BYTES,
                        timeout=self.turn_timeout,
                        empty_error=ERR_INVALID_PROMPT,
                    )
                except PromptError:
                    return
                frame = parse_ui_response(raw)
                if frame is None:
                    # Ignore unknown/malformed frames, but yield so a client
                    # streaming garbage cannot starve the turn timer.
                    await asyncio.sleep(0)
                    continue
                if session.terminal or session.cancelled:
                    return
                callback = self.on_ui_response
                if callback is None:
                    continue
                try:
                    callback(session, frame)
                except Exception as exc:
                    logger.debug(
                        "iroh ui_response routing failed: %s",
                        type(exc).__name__,
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("iroh control reader stopped: %s", type(exc).__name__)

    @staticmethod
    async def _watch_send_stopped(send: Any) -> None:
        """Resolve as soon as the peer stops reading or drops the stream.

        This also resolves after our own ``finish()``, so callers must check
        ``session.terminal`` to tell a normal ending from a client stop.
        """
        stopped = getattr(send, "stopped", None)
        if stopped is None:
            await asyncio.Event().wait()
            return
        try:
            await stopped()
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

    async def _wait_for_session_end(
        self,
        session: "StreamSession",
        finished_task: asyncio.Task,
        stopped_task: asyncio.Task,
    ) -> bool:
        """End the turn on a terminal frame, a client stop, or the turn timeout.

        A client that closes the receive side sends no protocol frame, so the
        send stream is the only signal it left. Returns True only for a client
        stop, which the caller answers by holding the slot while the async
        cancellation hook settles within its bound.
        """
        done, _pending = await asyncio.wait(
            {finished_task, stopped_task},
            timeout=self.turn_timeout,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if finished_task in done or session.terminal:
            return False
        if stopped_task in done:
            logger.debug("iroh client stopped the stream; cancelling session")
            return True
        await session.fail(ERR_TIMEOUT)
        return False

    async def _notify_client_stop(self, session: StreamSession) -> None:
        hook = self.on_client_stop
        if hook is None:
            return

        async def _invoke() -> Any:
            result = hook(session)
            if inspect.isawaitable(result):
                return await result
            return result

        hook_task = asyncio.create_task(_invoke())
        try:
            done, _pending = await asyncio.wait(
                {hook_task}, timeout=self.client_stop_timeout
            )
        except asyncio.CancelledError:
            hook_task.cancel()
            await asyncio.gather(hook_task, return_exceptions=True)
            logger.info("iroh audit: client stop hook reason=cancelled")
            raise
        if not done:
            hook_task.cancel()
            await asyncio.gather(hook_task, return_exceptions=True)
            logger.info("iroh audit: client stop hook reason=timeout")
            return
        if hook_task.cancelled():
            logger.info("iroh audit: client stop hook reason=cancelled")
            return
        exc = hook_task.exception()
        if exc is not None:
            logger.info(
                "iroh audit: client stop hook reason=%s", type(exc).__name__
            )

    async def _run_handler(
        self,
        handler: PromptHandler,
        session: StreamSession,
        text: str,
        attachments: tuple[AttachmentData, ...],
    ) -> None:
        try:
            if attachments:
                await handler(session, text, attachments)
            else:
                try:
                    inspect.signature(handler).bind(session, text, attachments)
                except (TypeError, ValueError):
                    await handler(session, text)
                else:
                    await handler(session, text, attachments)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("iroh prompt handler failed")
            await session.fail(ERR_INTERNAL)

    @staticmethod
    async def _send_final(send: Any, frame: dict) -> None:
        """Write one final frame and finish; a broken stream stays silent."""
        try:
            await send.write_all(encode_frame(frame))
            await send.finish()
        except Exception:
            pass

    @staticmethod
    async def _send_error(send: Any, code: str) -> None:
        await ChannelServer._send_final(send, error_frame(code))
