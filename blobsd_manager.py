"""Managed ``blobsd`` sidecar: install, trust, supervision, status.

The plugin owns the sidecar lifecycle when ``files_dir`` is configured and no
external sidecar answers on the control socket. Downloads come from the same
GitHub Release as the plugin, verified against ``SHA256SUMS.txt``; tickets are
never logged or written to status.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import platform as _platform
import random
import re
import secrets
import signal
import stat
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional

try:
    from . import _sibling
except ImportError:
    import _sibling

    _sibling_path = getattr(_sibling, "__file__", None)
    if _sibling_path is None or (
        Path(_sibling_path).resolve().parent
        != Path(__file__).resolve().parent
    ):
        raise ImportError(
            "refusing to load _sibling from outside the plugin directory"
        ) from None

iroh_blobsd = _sibling.import_sibling("blobsd", __package__, __file__)

from hermes_channel_common.state import PrivateStateError, ensure_private_path

logger = logging.getLogger(__name__)

BINARY_OVERRIDE_ENV = "HERMES_IROH_BLOBSD_BIN"
RELEASE_BASE_ENV = "HERMES_IROH_BLOBSD_RELEASE_BASE"
DEFAULT_RELEASE_BASE = (
    "https://github.com/Dima-Migunov/hermes-iroh-channel/releases/download"
)
PLUGIN_VERSION_PATTERN = re.compile(r"(?m)^version\s*:\s*([^\s#]+)\s*$")

ASSET_NAMES = {
    ("Linux", "x86_64"): "blobsd-linux-x86_64",
    ("Linux", "aarch64"): "blobsd-linux-aarch64",
    ("Darwin", "x86_64"): "blobsd-macos-x86_64",
    ("Darwin", "arm64"): "blobsd-macos-arm64",
}
MAX_ASSET_BYTES = 128 * 1024 * 1024
MAX_SUMS_BYTES = 64 * 1024
QUICK_DELAYS = (1.0, 2.0, 4.0, 8.0)
SLOW_RETRY_SECONDS = 300.0
READY_TIMEOUT = 10.0
EXTERNAL_PING_TIMEOUT = 1.0
STOP_GRACE_SECONDS = 5.0
EXTERNAL_POLL_SECONDS = 5.0
LOG_MAX_BYTES = 1 * 1024 * 1024
MANAGED_MARKER = "blobsd.managed.json"
TRUST_FILE = "blobsd.trust"
LOG_FILE = "blobsd.log"
BIN_DIR = "bin"
KEY_FILE = "files.key"
STORE_DIR = "store"
MANAGED_DIR = "blobsd"

_TICKET_PATTERN = re.compile(
    r"(?i)ticket[\"']?\s*[:=]\s*[\"']?[A-Za-z0-9_-]{16,}"
)


class BlobsdError(Exception):
    """Base error; messages never contain host paths or tickets."""


class UnsupportedPlatform(BlobsdError):
    """Windows (and unknown platforms) fail closed."""


class InstallError(BlobsdError):
    """A download/install attempt failed."""

    def __init__(self, message: str, *, retryable: bool = False) -> None:
        super().__init__(message)
        self.retryable = retryable


@dataclass
class BlobsdStatus:
    state: str = "disabled"
    mode: str = ""
    version: str = ""
    alpn: str = ""
    reason: str = ""
    progress: Optional[int] = None

    def describe(self) -> str:
        if self.state == "ready":
            return (
                f"ready ({self.mode}, version {self.version or 'unknown'}, "
                f"alpn {self.alpn or 'unknown'})"
            )
        if self.state == "starting":
            detail = self.mode or "managed"
            if self.progress is not None:
                detail += f", downloading {self.progress}%"
            return f"starting ({detail})"
        if self.state == "unavailable":
            return f"unavailable ({self.reason or 'not ready'})"
        return "disabled"


def asset_name(
    system: Optional[str] = None, machine: Optional[str] = None
) -> str:
    """Release asset for this host; raises `UnsupportedPlatform`."""
    host_system = system if system is not None else _platform.system()
    host_machine = (machine if machine is not None else _platform.machine()).lower()
    if host_system == "Linux":
        arch = {
            "x86_64": "x86_64",
            "amd64": "x86_64",
            "aarch64": "aarch64",
            "arm64": "aarch64",
        }.get(host_machine)
    elif host_system == "Darwin":
        arch = {
            "x86_64": "x86_64",
            "arm64": "arm64",
            "aarch64": "arm64",
        }.get(host_machine)
    else:
        arch = None
    if arch is None:
        raise UnsupportedPlatform("unsupported platform")
    return ASSET_NAMES[(host_system, arch)]


def platform_supported() -> bool:
    try:
        asset_name()
    except UnsupportedPlatform:
        return False
    return True


def read_plugin_version(plugin_yaml: Path) -> str:
    try:
        text = Path(plugin_yaml).read_text(encoding="utf-8")
    except OSError as exc:
        raise InstallError("plugin version unavailable") from exc
    match = PLUGIN_VERSION_PATTERN.search(text)
    if not match:
        raise InstallError("plugin version unavailable")
    return match.group(1)


def release_base(env: Optional[dict] = None) -> str:
    raw = ((os.environ if env is None else env).get(RELEASE_BASE_ENV) or "").strip()
    return (raw or DEFAULT_RELEASE_BASE).rstrip("/")


def parse_sums(text: str) -> dict[str, str]:
    """Parse ``SHA256SUMS.txt``; malformed lines are an error."""
    sums: dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        match = re.match(r"^([0-9a-fA-F]{64})\s+\*?(.+)$", line)
        if not match:
            raise InstallError("malformed checksum file")
        sums[match.group(2).strip()] = match.group(1).lower()
    if not sums:
        raise InstallError("empty checksum file")
    return sums


def _require_https(url: str) -> None:
    if not url.startswith("https://"):
        raise InstallError("release URL must be HTTPS")


def _open(url: str, timeout: float):
    _require_https(url)
    request = urllib.request.Request(
        url, headers={"User-Agent": "iroh-channel-blobsd"}
    )
    return urllib.request.build_opener().open(request, timeout=timeout)


def _http_error(exc: urllib.error.HTTPError) -> InstallError:
    retryable = exc.code in (403, 404, 408, 429) or exc.code >= 500
    return InstallError(f"download failed ({exc.code})", retryable=retryable)


def fetch_bytes(url: str, max_bytes: int, timeout: float = 30.0) -> bytes:
    try:
        with _open(url, timeout) as response:
            length = response.headers.get("Content-Length")
            if length and int(length) > max_bytes:
                raise InstallError("download exceeds size cap")
            chunks = bytearray()
            while True:
                chunk = response.read(64 * 1024)
                if not chunk:
                    break
                chunks.extend(chunk)
                if len(chunks) > max_bytes:
                    raise InstallError("download exceeds size cap")
            return bytes(chunks)
    except urllib.error.HTTPError as exc:
        raise _http_error(exc) from None
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise InstallError("download failed", retryable=True) from exc


def fetch_to_file(
    url: str,
    destination: Path,
    max_bytes: int,
    *,
    timeout: float = 60.0,
    progress: Optional[Callable[[int], None]] = None,
) -> str:
    """Stream `url` into `destination`, returning the SHA-256 hex digest."""
    try:
        with _open(url, timeout) as response:
            length = response.headers.get("Content-Length")
            expected_length = int(length) if length and length.isdigit() else 0
            if expected_length > max_bytes:
                raise InstallError("download exceeds size cap")
            digest = hashlib.sha256()
            total = 0
            fd = os.open(
                destination,
                os.O_CREAT | os.O_EXCL | os.O_WRONLY,
                0o700,
            )
            with os.fdopen(fd, "wb") as output:
                while True:
                    chunk = response.read(64 * 1024)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > max_bytes:
                        raise InstallError("download exceeds size cap")
                    digest.update(chunk)
                    output.write(chunk)
                    if progress and expected_length:
                        progress(min(99, total * 100 // expected_length))
                output.flush()
                os.fsync(output.fileno())
            return digest.hexdigest()
    except urllib.error.HTTPError as exc:
        raise _http_error(exc) from None
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise InstallError("download failed", retryable=True) from exc
    except InstallError:
        try:
            destination.unlink()
        except OSError:
            pass
        raise
    except BaseException:
        try:
            destination.unlink()
        except OSError:
            pass
        raise


def _ensure_private_dir(path: Path) -> None:
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        info = None
    if info is not None:
        if not stat.S_ISDIR(info.st_mode):
            raise InstallError("state directory is not a private directory")
    else:
        try:
            missing = []
            current = path
            while not current.exists():
                missing.append(current)
                parent = current.parent
                if parent == current:
                    raise OSError("no existing parent")
                current = parent
            # Create each missing level with 0700; `parents=True` would leave
            # intermediate directories at the process umask (commonly 0755/0775).
            for directory in reversed(missing):
                os.mkdir(directory, 0o700)
            if hasattr(os, "chmod"):
                os.chmod(path, 0o700)
        except OSError as exc:
            raise InstallError("state directory is not private") from exc
    try:
        ensure_private_path(path)
    except PrivateStateError as exc:
        raise InstallError("state directory is not private") from exc


def _write_private(path: Path, data: bytes) -> None:
    tmp = path.with_name(f".{path.name}-{secrets.token_hex(6)}")
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        os.chmod(path, 0o600)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise


def install_once(
    state_dir: Path,
    *,
    version: str,
    env: Optional[dict] = None,
    fetch: Callable[[str, int, float], bytes] = fetch_bytes,
    fetch_file: Callable[..., str] = fetch_to_file,
    progress: Optional[Callable[[int], None]] = None,
) -> Path:
    """One install attempt; returns the executable path. Atomic and private."""
    environ = os.environ if env is None else env
    override = (environ.get(BINARY_OVERRIDE_ENV) or "").strip()
    if override:
        candidate = Path(override).expanduser()
        try:
            info = candidate.stat()
        except OSError as exc:
            raise InstallError("override binary unavailable") from exc
        if not stat.S_ISREG(info.st_mode) or not os.access(candidate, os.X_OK):
            raise InstallError("override binary is not executable")
        return candidate

    managed_dir = Path(state_dir)
    _ensure_private_dir(managed_dir)
    bin_dir = managed_dir / BIN_DIR
    _ensure_private_dir(bin_dir)
    target = bin_dir / "blobsd"
    marker = bin_dir / "blobsd.version"

    if target.is_file() and os.access(target, os.X_OK):
        try:
            if marker.read_text(encoding="utf-8").strip() == version:
                return target
        except OSError:
            pass

    asset = asset_name()
    base = release_base(environ)
    sums_url = f"{base}/v{version}/SHA256SUMS.txt"
    asset_url = f"{base}/v{version}/{asset}"
    try:
        sums = parse_sums(
            fetch(sums_url, MAX_SUMS_BYTES, 30.0).decode("utf-8")
        )
    except UnicodeDecodeError as exc:
        raise InstallError("malformed checksum file") from exc
    expected = sums.get(asset)
    if expected is None:
        raise InstallError("checksum entry missing")

    temp = bin_dir / f".blobsd-{secrets.token_hex(8)}"
    try:
        digest = fetch_file(
            asset_url,
            temp,
            MAX_ASSET_BYTES,
            progress=progress,
        )
        if not hmac.compare_digest(digest, expected):
            raise InstallError("checksum failed")
        os.replace(temp, target)
        os.chmod(target, 0o700)
        _write_private(marker, version.encode("utf-8"))
    finally:
        try:
            temp.unlink()
        except OSError:
            pass
    return target


async def _sleep_or_stop(seconds: float, stop: Optional[asyncio.Event]) -> None:
    if stop is None:
        await asyncio.sleep(seconds)
        return
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        return
    raise asyncio.CancelledError


async def install_with_retries(
    state_dir: Path,
    *,
    version: str,
    env: Optional[dict] = None,
    stop: Optional[asyncio.Event] = None,
    progress: Optional[Callable[[int], None]] = None,
    quick_delays: tuple[float, ...] = QUICK_DELAYS,
    slow_delay: float = SLOW_RETRY_SECONDS,
    max_slow_attempts: Optional[int] = None,
    installer: Callable[..., Path] = install_once,
) -> Path:
    """Five quick attempts, then one attempt every five minutes."""
    for delay in quick_delays:
        try:
            return await asyncio.to_thread(
                installer,
                state_dir,
                version=version,
                env=env,
                progress=progress,
            )
        except InstallError as exc:
            if not exc.retryable:
                raise
            await _sleep_or_stop(delay, stop)
    attempts = 0
    while True:
        await _sleep_or_stop(slow_delay, stop)
        attempts += 1
        try:
            return await asyncio.to_thread(
                installer,
                state_dir,
                version=version,
                env=env,
                progress=progress,
            )
        except InstallError as exc:
            if not exc.retryable:
                raise
            if max_slow_attempts is not None and attempts >= max_slow_attempts:
                raise


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _process_start_time(pid: int) -> Optional[int]:
    """Linux `/proc` start time, used to avoid signalling a recycled pid."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        fields = raw.rsplit(")", 1)[1].split()
        return int(fields[19])
    except (OSError, ValueError, IndexError):
        return None


def _terminate_pid(pid: int, timeout: float = STOP_GRACE_SECONDS) -> None:
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        return
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            return
        time.sleep(0.05)
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        pass


class BlobsdManager:
    """Supervises an external or plugin-managed sidecar; safe fail-closed."""

    def __init__(
        self,
        config: Any,
        *,
        state_dir: Path,
        allowlist: Any,
        allowlist_path: Path,
        plugin_yaml: Path,
        scope_token: Optional[str] = None,
        env: Optional[dict] = None,
    ) -> None:
        self.config = config
        self.state_dir = Path(state_dir)
        self.managed_dir = self.state_dir / MANAGED_DIR
        self.allowlist = allowlist
        self.allowlist_path = Path(allowlist_path)
        self.plugin_yaml = Path(plugin_yaml)
        self.scope_token = (
            str(scope_token)
            if scope_token is not None
            else str(self.plugin_yaml.resolve().parent)
        )
        self._env = os.environ if env is None else env
        self._version: Optional[str] = None
        self._stop: Optional[asyncio.Event] = None
        self._task: Optional[asyncio.Task] = None
        self._child: Optional[asyncio.subprocess.Process] = None
        self._adopted_pid: Optional[int] = None
        self._pump: Optional[asyncio.Task] = None
        self._status = BlobsdStatus(state="starting", mode="managed")
        if not platform_supported():
            self._status = BlobsdStatus(
                state="unavailable",
                mode="managed",
                reason="unsupported platform",
            )
        self._info: dict = {}
        self._fatal = False
        # Bytes in the current private log; None until read from stat().
        self._log_bytes: Optional[int] = None

    # -- public state ------------------------------------------------------

    def is_ready(self) -> bool:
        if self._status.state != "ready":
            return False
        if self._status.mode == "managed":
            if self._child is not None and self._child.returncode is None:
                return True
            return self._adopted_pid is not None and _pid_alive(self._adopted_pid)
        return True

    def describe(self) -> str:
        return self._status.describe()

    def sidecar_info(self) -> dict:
        """Last successful ping info (never contains tickets)."""
        return dict(self._info) if isinstance(self._info, dict) else {}

    def trusts_node(self, node_id: Any) -> bool:
        if not isinstance(node_id, str) or not node_id:
            return False
        if self._status.mode == "external":
            return bool(self.allowlist.check(node_id))
        trust = self._read_trust()
        return bool(
            trust
            and isinstance(trust.get("node_id"), str)
            and trust["node_id"].lower() == node_id.lower()
        )

    # -- lifecycle ---------------------------------------------------------

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        if not platform_supported():
            self._status = BlobsdStatus(
                state="unavailable",
                mode="managed",
                reason="unsupported platform",
            )
            return
        self._stop = asyncio.Event()
        self._fatal = False
        self._status = BlobsdStatus(state="starting", mode="managed")
        self._task = asyncio.create_task(self._run(), name="iroh-blobsd")

    async def stop(self) -> None:
        stop, self._stop = self._stop, None
        if stop is not None:
            stop.set()
        await self._terminate_child()
        task, self._task = self._task, None
        if task is not None:
            try:
                await asyncio.wait_for(task, STOP_GRACE_SECONDS + 1)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
        self._status = BlobsdStatus(state="disabled")

    async def _run(self) -> None:
        backoff = 1.0
        while self._stop is not None and not self._stop.is_set() and not self._fatal:
            permanent = False
            try:
                await self._ensure_sidecar()
            except asyncio.CancelledError:
                raise
            except UnsupportedPlatform:
                self._status = BlobsdStatus(
                    state="unavailable",
                    mode="managed",
                    reason="unsupported platform",
                )
                self._fatal = True
            except InstallError as exc:
                permanent = not exc.retryable
                self._status = BlobsdStatus(
                    state="unavailable",
                    mode="managed",
                    reason=str(exc) or "install failed",
                )
            except Exception as exc:  # noqa: BLE001 - fail closed, keep text generic
                logger.warning(
                    "iroh blobsd supervisor error: %s", type(exc).__name__
                )
                self._status = BlobsdStatus(
                    state="unavailable",
                    mode="managed",
                    reason="sidecar error",
                )
            if self._stop is None or self._stop.is_set() or self._fatal:
                return
            if permanent:
                delay = SLOW_RETRY_SECONDS
            else:
                delay = min(60.0, backoff) + random.uniform(0, backoff / 4)
            try:
                await _sleep_or_stop(delay, self._stop)
            except asyncio.CancelledError:
                return
            if not permanent:
                backoff = min(60.0, backoff * 2)

    def _repair_managed_permissions(self) -> None:
        try:
            ensure_private_path(self.managed_dir)
            for name in ("bin", STORE_DIR, "blobsd-inbox", "blobsd-inbound-store"):
                ensure_private_path(self.managed_dir / name, recursive=True)
            for name in (
                KEY_FILE,
                TRUST_FILE,
                LOG_FILE,
                MANAGED_MARKER,
            ):
                ensure_private_path(self.managed_dir / name)
        except PrivateStateError as exc:
            raise InstallError("state directory is not private") from exc

    async def _ensure_sidecar(self) -> None:
        marker = self._read_marker()
        if marker and marker.get("scope") != self.scope_token:
            await self._unavailable("state directory ownership conflict")
            return
        self._repair_managed_permissions()
        ours = (
            bool(marker)
            and marker.get("scope") == self.scope_token
            and marker.get("socket") == str(self.config.socket_path)
        )
        if ours:
            adopted = await asyncio.to_thread(self._probe_managed_marker)
            if adopted is not None:
                await self._adopt_managed(adopted)
                return
            if not await self._reclaim_stale():
                await self._unavailable("control socket occupied")
                return
        else:
            kind, info = await asyncio.to_thread(self._probe_socket)
            if kind == "external":
                await self._use_external(info)
                return
            if kind == "invalid":
                await self._unavailable("control socket occupied")
                return

        self._status = BlobsdStatus(state="starting", mode="managed")
        version = self._plugin_version()
        binary = await install_with_retries(
            self.managed_dir,
            version=version,
            env=self._env,
            stop=self._stop,
            progress=self._set_progress,
        )
        if self._stop is not None and self._stop.is_set():
            return
        self._status = BlobsdStatus(state="starting", mode="managed")
        await self._start_managed(binary)

    async def _unavailable(self, reason: str) -> None:
        self._status = BlobsdStatus(
            state="unavailable", mode="managed", reason=reason
        )
        try:
            await _sleep_or_stop(30.0, self._stop)
        except asyncio.CancelledError:
            return

    async def _adopt_managed(self, info: dict) -> None:
        marker = self._read_marker()
        pid = marker.get("pid")
        if not isinstance(pid, int):
            return
        self._pin_trust(info)
        self._info = info
        self._adopted_pid = pid
        self._status = BlobsdStatus(
            state="ready",
            mode="managed",
            version=str(info.get("version") or ""),
            alpn=str(info.get("alpn") or ""),
        )
        while self._stop is not None and not self._stop.is_set():
            try:
                await _sleep_or_stop(EXTERNAL_POLL_SECONDS, self._stop)
            except asyncio.CancelledError:
                return
            if not _pid_alive(pid):
                self._status = BlobsdStatus(
                    state="unavailable", mode="managed", reason="sidecar exited"
                )
                self._adopted_pid = None
                self._remove_marker()
                return
            try:
                refreshed = await asyncio.to_thread(
                    iroh_blobsd.ping_sync,
                    Path(self.config.socket_path),
                    timeout=EXTERNAL_PING_TIMEOUT,
                )
                if isinstance(refreshed, dict):
                    self._info = refreshed
            except Exception:
                self._status = BlobsdStatus(
                    state="unavailable", mode="managed", reason="sidecar unreachable"
                )
                self._adopted_pid = None
                return

    async def _use_external(self, info: dict) -> None:
        if info.get("alpn") != iroh_blobsd.BLOBS_ALPN_EXPECTED:
            self._status = BlobsdStatus(
                state="unavailable",
                mode="external",
                reason="alpn mismatch",
            )
            try:
                await _sleep_or_stop(30.0, self._stop)
            except asyncio.CancelledError:
                return
            return
        node_id = info.get("node_id")
        if not (isinstance(node_id, str) and self.allowlist.check(node_id)):
            self._status = BlobsdStatus(
                state="unavailable",
                mode="external",
                reason="sidecar not allowlisted",
            )
            try:
                await _sleep_or_stop(30.0, self._stop)
            except asyncio.CancelledError:
                return
            return
        self._info = info
        self._status = BlobsdStatus(
            state="ready",
            mode="external",
            version=str(info.get("version") or ""),
            alpn=str(info.get("alpn") or ""),
        )
        while self._stop is not None and not self._stop.is_set():
            try:
                await _sleep_or_stop(EXTERNAL_POLL_SECONDS, self._stop)
            except asyncio.CancelledError:
                return
            try:
                refreshed = await asyncio.to_thread(
                    iroh_blobsd.ping_sync,
                    Path(self.config.socket_path),
                    timeout=EXTERNAL_PING_TIMEOUT,
                )
                if isinstance(refreshed, dict):
                    self._info = refreshed
            except Exception:
                self._status = BlobsdStatus(
                    state="unavailable",
                    mode="external",
                    reason="sidecar unreachable",
                )
                return

    async def _start_managed(self, binary: Path) -> None:
        self._repair_managed_permissions()
        _ensure_private_dir(self.managed_dir)
        key_path = self.managed_dir / KEY_FILE
        store_dir = self.managed_dir / STORE_DIR
        socket_path = Path(self.config.socket_path)
        if self._log_size() > LOG_MAX_BYTES:
            self._rotate_log()
        env = {
            "PATH": self._env.get("PATH", "/usr/bin:/bin"),
            "HOME": self._env.get("HOME", ""),
        }
        if self._env.get("HERMES_IROH_ALLOWLIST"):
            env["HERMES_IROH_ALLOWLIST"] = self._env["HERMES_IROH_ALLOWLIST"]
        try:
            child = await asyncio.create_subprocess_exec(
                str(binary),
                "--root",
                str(self.config.files_dir),
                "--key",
                str(key_path),
                "--socket",
                str(socket_path),
                "--store",
                str(store_dir),
                "--allowlist",
                str(self.allowlist_path),
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                cwd=str(self.managed_dir),
                env=env,
            )
        except OSError as exc:
            raise InstallError("could not start sidecar", retryable=True) from exc
        self._child = child
        self._pump = asyncio.create_task(self._pump_log(child))
        self._write_marker(child.pid, socket_path)
        info = await self._wait_ready(child)
        if info is None:
            self._status = BlobsdStatus(
                state="starting", mode="managed", reason="sidecar starting"
            )
            await self._terminate_child()
            raise InstallError("sidecar did not become ready", retryable=True)
        if info.get("alpn") != iroh_blobsd.BLOBS_ALPN_EXPECTED:
            self._status = BlobsdStatus(
                state="unavailable", mode="managed", reason="alpn mismatch"
            )
            await self._terminate_child()
            self._fatal = True
            return
        self._pin_trust(info)
        self._info = info
        self._status = BlobsdStatus(
            state="ready",
            mode="managed",
            version=str(info.get("version") or ""),
            alpn=str(info.get("alpn") or ""),
        )
        code = await child.wait()
        await self._stop_pump()
        self._unlink_socket()
        self._remove_marker()
        self._child = None
        if self._stop is not None and self._stop.is_set():
            return
        logger.info("iroh blobsd exited with code %s; restarting", code)
        self._status = BlobsdStatus(
            state="starting", mode="managed", reason="sidecar restarting"
        )

    async def _wait_ready(
        self, child: asyncio.subprocess.Process
    ) -> Optional[dict]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + READY_TIMEOUT
        socket_path = Path(self.config.socket_path)
        while loop.time() < deadline:
            if child.returncode is not None:
                return None
            try:
                return await asyncio.to_thread(
                    iroh_blobsd.ping_sync,
                    socket_path,
                    timeout=EXTERNAL_PING_TIMEOUT,
                )
            except Exception:
                await asyncio.sleep(0.25)
        return None

    async def _terminate_child(self) -> None:
        child, self._child = self._child, None
        adopted, self._adopted_pid = self._adopted_pid, None
        marker = self._read_marker()
        marker_owned = bool(marker) and marker.get("scope") == self.scope_token
        owned = child is not None or adopted is not None or marker_owned
        if child is not None and child.returncode is None:
            try:
                child.terminate()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(child.wait(), STOP_GRACE_SECONDS)
            except asyncio.TimeoutError:
                try:
                    child.kill()
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(child.wait(), STOP_GRACE_SECONDS)
                except asyncio.TimeoutError:
                    pass
        await self._stop_pump()
        if adopted is not None and _pid_alive(adopted):
            await asyncio.to_thread(_terminate_pid, adopted)
        if owned:
            self._unlink_socket()
        if marker_owned:
            self._remove_marker()

    async def _stop_pump(self) -> None:
        pump, self._pump = self._pump, None
        if pump is not None:
            try:
                await asyncio.wait_for(pump, STOP_GRACE_SECONDS)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pump.cancel()

    # -- helpers -----------------------------------------------------------

    def _plugin_version(self) -> str:
        if self._version is None:
            self._version = read_plugin_version(self.plugin_yaml)
        return self._version

    def _set_progress(self, percent: int) -> None:
        self._status = BlobsdStatus(
            state="starting", mode="managed", progress=max(0, min(100, percent))
        )

    def _probe_socket(self) -> tuple[str, dict]:
        socket_path = Path(self.config.socket_path)
        if not os.path.lexists(socket_path):
            return "none", {}
        try:
            info = iroh_blobsd.ping_sync(
                socket_path, timeout=EXTERNAL_PING_TIMEOUT
            )
        except Exception:
            return "invalid", {}
        return "external", info

    def _probe_managed_marker(self) -> Optional[dict]:
        marker = self._read_marker()
        if (
            not marker
            or marker.get("scope") != self.scope_token
            or marker.get("socket") != str(self.config.socket_path)
        ):
            return None
        pid = marker.get("pid")
        if not isinstance(pid, int) or not _pid_alive(pid):
            return None
        started = marker.get("start_time")
        if started is not None and _process_start_time(pid) != started:
            return None
        try:
            info = iroh_blobsd.ping_sync(
                Path(self.config.socket_path), timeout=EXTERNAL_PING_TIMEOUT
            )
        except Exception:
            return None
        return info

    async def _reclaim_stale(self) -> bool:
        socket_path = Path(self.config.socket_path)
        marker = self._read_marker()
        if marker and marker.get("scope") != self.scope_token:
            return False
        if not marker or marker.get("socket") != str(socket_path):
            return not os.path.lexists(socket_path)
        if not os.path.lexists(socket_path):
            self._remove_marker()
            return True
        pid = marker.get("pid")
        started = marker.get("start_time")
        if (
            isinstance(pid, int)
            and _pid_alive(pid)
            and (started is None or _process_start_time(pid) == started)
        ):
            await asyncio.to_thread(_terminate_pid, pid)
        self._unlink_socket()
        self._remove_marker()
        return True

    def _write_marker(self, pid: int, socket_path: Path) -> None:
        try:
            self.managed_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            _write_private(
                self.managed_dir / MANAGED_MARKER,
                json.dumps(
                    {
                        "pid": pid,
                        "started_at": time.time(),
                        "start_time": _process_start_time(pid),
                        "socket": str(socket_path),
                        "scope": self.scope_token,
                    },
                    separators=(",", ":"),
                ).encode("utf-8"),
            )
        except OSError:
            logger.debug("iroh blobsd marker write skipped")

    def _read_marker(self) -> dict:
        try:
            raw = (self.managed_dir / MANAGED_MARKER).read_text(encoding="utf-8")
            data = json.loads(raw)
        except (OSError, ValueError):
            return {}
        return data if isinstance(data, dict) else {}

    def _remove_marker(self) -> None:
        try:
            (self.managed_dir / MANAGED_MARKER).unlink()
        except OSError:
            pass

    def _unlink_socket(self) -> None:
        try:
            Path(self.config.socket_path).unlink()
        except OSError:
            pass

    def _pin_trust(self, info: dict) -> None:
        node_id = info.get("node_id")
        if not isinstance(node_id, str) or not node_id:
            return
        previous = self._read_trust()
        if previous and previous.get("node_id") != node_id:
            logger.warning("iroh blobsd node id changed; re-pinning trust")
        try:
            self.managed_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            _write_private(
                self.managed_dir / TRUST_FILE,
                json.dumps(
                    {
                        "node_id": node_id,
                        "version": info.get("version", ""),
                        "alpn": info.get("alpn", ""),
                    },
                    separators=(",", ":"),
                ).encode("utf-8"),
            )
        except OSError:
            logger.debug("iroh blobsd trust write skipped")

    def _read_trust(self) -> dict:
        try:
            raw = (self.managed_dir / TRUST_FILE).read_text(encoding="utf-8")
            data = json.loads(raw)
        except (OSError, ValueError):
            return {}
        return data if isinstance(data, dict) else {}

    # -- private log -------------------------------------------------------

    def _log_path(self) -> Path:
        return self.managed_dir / LOG_FILE

    def _log_size(self) -> int:
        """Current log size, initialised once from the file on disk."""
        if self._log_bytes is None:
            try:
                self._log_bytes = self._log_path().stat().st_size
            except OSError:
                self._log_bytes = 0
        return self._log_bytes

    def _rotate_log(self) -> None:
        """Move the current log to its single previous generation."""
        try:
            os.replace(self._log_path(), self._log_path().with_suffix(".log.1"))
        except OSError:
            pass
        self._log_bytes = 0

    def _write_log(self, text: str) -> None:
        self.managed_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        chunk = text.encode("utf-8", "replace")
        # Rotate before the oversized line so no output is lost.
        if self._log_size() + len(chunk) > LOG_MAX_BYTES:
            self._rotate_log()
        fd = os.open(
            self._log_path(),
            os.O_CREAT | os.O_APPEND | os.O_WRONLY,
            0o600,
        )
        try:
            os.chmod(self._log_path(), 0o600)
            self._log_bytes += os.write(fd, chunk)
        finally:
            os.close(fd)

    def _redact(self, text: str) -> str:
        for secret in (
            str(self.config.files_dir),
            str(self.config.socket_path),
            str(self.state_dir),
            str(self.managed_dir),
            str(self.managed_dir / KEY_FILE),
            str(self.managed_dir / STORE_DIR),
            str(self.allowlist_path),
        ):
            if secret:
                text = text.replace(secret, "<path>")
        return _TICKET_PATTERN.sub("ticket=<redacted>", text)

    async def _pump_log(self, child: asyncio.subprocess.Process) -> None:
        stream = child.stdout
        if stream is None:
            return
        while True:
            line = await stream.readline()
            if not line:
                return
            self._write_log(self._redact(line.decode("utf-8", "replace")))
