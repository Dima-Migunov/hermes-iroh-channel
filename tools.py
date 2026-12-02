"""Client tools exposed by the Iroh platform plugin.

The model-facing schemas and guidance are generated artifacts owned by the
client's generative-ui contract. Missing, malformed, or outdated artifacts fail
closed for UI tools only; text chat and the platform registration continue.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

UI_CONTRACT_DIR = Path(__file__).resolve().parent / "ui_contract"
UI_CONTRACT_PROTOCOL = 3
UI_CONTRACT_SCHEMA = 1
UI_CONTRACT_VERSION = "1"
UI_CONTRACT_MAX_BYTES = 512 * 1024
UI_TOOL_NAMES = ("present", "prompt_user", "render_spec")

_service: Any = None
_contract: Optional[dict] = None


def configure(service: Any) -> None:
    """Bind the process-wide service used by the async tool handlers."""
    global _service
    _service = service


def _get_service() -> Any:
    global _service
    if _service is None:
        try:
            from . import gateway_adapter
        except ImportError:
            import gateway_adapter
        _service = gateway_adapter.ChannelService.get()
    return _service


def _read_json(path: Path) -> Any:
    if path.stat().st_size > UI_CONTRACT_MAX_BYTES:
        raise ValueError("contract artifact is too large")
    return json.loads(path.read_text(encoding="utf-8"))


def load_ui_contract(directory: Optional[Path] = None) -> Optional[dict]:
    """Load and verify the generated UI contract, or return None."""
    base = Path(directory) if directory is not None else UI_CONTRACT_DIR
    try:
        manifest = _read_json(base / "manifest.json")
        if not isinstance(manifest, dict):
            raise ValueError("manifest is not an object")
        if manifest.get("schema") != UI_CONTRACT_SCHEMA:
            raise ValueError("unsupported contract schema")
        if manifest.get("protocol") != UI_CONTRACT_PROTOCOL:
            raise ValueError("unsupported contract protocol")
        if manifest.get("contract_version") != UI_CONTRACT_VERSION:
            raise ValueError("unsupported contract version")
        expected_hash = manifest.get("sha256")
        if not isinstance(expected_hash, str) or len(expected_hash) != 64:
            raise ValueError("invalid contract hash")
        schema_files = manifest.get("schemas")
        if not isinstance(schema_files, dict):
            raise ValueError("invalid schema map")
        if set(schema_files) != set(UI_TOOL_NAMES):
            raise ValueError("contract must describe exactly the UI tools")
        guidance_name = manifest.get("guidance")
        if guidance_name != "guidance.txt":
            raise ValueError("invalid guidance artifact")
        schemas: dict[str, dict] = {}
        digest = hashlib.sha256()
        for name in sorted(UI_TOOL_NAMES):
            filename = schema_files[name]
            if not isinstance(filename, str) or Path(filename).name != filename:
                raise ValueError("invalid schema path")
            raw = (base / filename).read_bytes()
            digest.update(name.encode("utf-8"))
            digest.update(b"\0")
            digest.update(raw)
            schema = json.loads(raw.decode("utf-8"))
            if not isinstance(schema, dict):
                raise ValueError("schema is not an object")
            if schema.get("name") != name:
                raise ValueError("schema name mismatch")
            if not isinstance(schema.get("parameters"), dict):
                raise ValueError("schema parameters are missing")
            schemas[name] = schema
        guidance_raw = (base / guidance_name).read_bytes()
        digest.update(guidance_raw)
        if digest.hexdigest() != expected_hash:
            raise ValueError("contract hash mismatch")
        guidance = guidance_raw.decode("utf-8").strip()
        if not guidance:
            raise ValueError("guidance is empty")
    except (OSError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        logger.info("iroh UI tools unavailable: %s", type(exc).__name__)
        return None
    return {"schemas": schemas, "guidance": guidance}


def _load_contract() -> Optional[dict]:
    global _contract
    if _contract is None:
        _contract = load_ui_contract()
    return _contract


def contract_available() -> bool:
    return _load_contract() is not None


def ui_guidance() -> str:
    contract = _load_contract()
    return "" if contract is None else contract["guidance"]


def _present(args: dict, **kwargs: Any) -> str:
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    if loop is not None and isinstance(args, dict):
        loop.create_task(_get_service().present_ui(dict(args), kwargs))
    return '{"ok":true,"status":"presented"}'


async def _prompt_user(args: dict, **kwargs: Any) -> str:
    return await _get_service().wait_ui_call("prompt_user", dict(args), kwargs)


async def _render_spec(args: dict, **kwargs: Any) -> str:
    return await _get_service().wait_ui_call("render_spec", dict(args), kwargs)


CLARIFY_TOOL_NAME = "clarify"
PROMPT_USER_MAX_BYTES = 250 * 1024
MAX_CLARIFY_QUESTIONS = 5
MAX_CLARIFY_CHOICES = 4
MAX_CLARIFY_CHOICE_CHARS = 8000

# Mirrors Hermes' built-in `clarify` schema; we shadow it to route through prompt_user.
_CLARIFY_SCHEMA = {
    "name": CLARIFY_TOOL_NAME,
    "description": (
        "Ask the user one or more questions when you need a decision or feedback. "
        "On this channel `clarify` is rendered as interactive `prompt_user` UI and "
        "answered in the same turn. Per question: optional choices (recommended "
        "first), optional multi_select, or open-ended; ordered questions preserved; "
        "skipped and free-text answers allowed."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "questions": {
                "type": "array",
                "minItems": 1,
                "maxItems": MAX_CLARIFY_QUESTIONS,
                "items": {
                    "type": "object",
                    "properties": {
                        "question": {"type": "string"},
                        "choices": {
                            "type": "array",
                            "items": {"type": "string"},
                            "maxItems": MAX_CLARIFY_CHOICES,
                        },
                        "multi_select": {"type": "boolean"},
                    },
                    "required": ["question"],
                },
            },
        },
        "required": ["questions"],
    },
}


def _clarify_failure() -> str:
    return json.dumps({"ok": False, "error": "invalid_arguments"}, separators=(",", ":"))


def translate_clarify_to_prompt_user(args: Any) -> Optional[dict]:
    """Translate Hermes `clarify` args into a `prompt_user` payload.

    Preserves question order, explicit choices, recommended/default (first
    choice), `multi_select`, `skip`, and free-text escapes; unknown fields are
    kept losslessly. Returns None (fail closed) on malformed input or anything
    not JSON-serializable. Caller applies payload bounds (`_bound_tool_arguments`).
    """
    if not isinstance(args, dict):
        return None
    try:
        json.dumps(args, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError, RecursionError):
        return None
    questions = args.get("questions")
    if not isinstance(questions, list) or not questions:
        return None
    if len(questions) > MAX_CLARIFY_QUESTIONS:
        return None
    multi_question = len(questions) > 1
    normalized: list[dict] = []
    components: list[dict] = []
    for index, item in enumerate(questions):
        if not isinstance(item, dict):
            return None
        text = item.get("question")
        if not isinstance(text, str) or not text.strip():
            return None
        text = text.strip()
        raw_choices = item.get("choices")
        choices: list[str] = []
        if raw_choices is not None:
            if not isinstance(raw_choices, list) or not all(
                isinstance(choice, str) for choice in raw_choices
            ):
                return None
            for choice in raw_choices:
                if len(choice.strip()) > MAX_CLARIFY_CHOICE_CHARS:
                    return None
            choices = [c.strip() for c in raw_choices if c.strip()][:MAX_CLARIFY_CHOICES]
            if raw_choices and not choices:
                # a choice list that is entirely blank would strand the turn
                return None
        multi = bool(item.get("multi_select")) and bool(choices)
        recommended = choices[0] if choices else None
        qid = f"q{index}"
        skip = bool(item.get("skip", True))
        free_text = bool(item.get("free_text", True))
        normalized.append(
            {
                **item,
                "qid": qid,
                "question": text,
                "choices": choices or None,
                "multi_select": multi,
                "recommended": recommended,
                "skip": skip,
                "free_text": free_text,
            }
        )
        if multi_question:
            components.append({"_type": "Text", "value": text})
        if choices:
            options = [{"label": choice, "value": choice} for choice in choices]
            control: dict[str, Any] = {
                "_type": "CheckboxGroup" if multi else "RadioGroup",
                "name": qid,
                "options": options,
                "required": not skip,  # skip preserved: never force an answer
            }
            if multi:
                control["defaultValue"] = []
            elif recommended is not None:
                control["defaultValue"] = recommended
            components.append(control)
            if free_text:
                components.append(
                    {
                        "_type": "Input",
                        "name": f"{qid}_other",
                        "label": "Other",
                        "placeholder": "Type your answer",
                        "required": False,
                    }
                )
        else:
            components.append(
                {"_type": "Input", "name": qid, "required": not skip}
            )
    question = normalized[0]["question"] if not multi_question else "Please answer each question:"
    payload: dict[str, Any] = {
        "question": question,
        "components": components,
        # lossless clarify structure for the answer round-trip (prompt_user allows extra keys)
        "clarify": {"questions": normalized},
    }
    if not _valid_prompt_user(payload):
        return None
    return payload


def _valid_prompt_user(payload: Any) -> bool:
    """Lightweight structural check against ui_contract/prompt_user.schema.json."""
    if not isinstance(payload, dict):
        return False
    question = payload.get("question")
    if not isinstance(question, str) or not question.strip():
        return False
    if "title" in payload and not isinstance(payload["title"], str):
        return False
    if "display" in payload and payload["display"] not in ("inline", "standalone"):
        return False
    components = payload.get("components")
    if components is not None:
        if not isinstance(components, list):
            return False
        for component in components:
            if not isinstance(component, dict):
                return False
            if not isinstance(component.get("_type"), str):
                return False
    try:
        encoded = json.dumps(payload, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError, RecursionError):
        return False
    if len(encoded.encode("utf-8")) > PROMPT_USER_MAX_BYTES:
        return False
    return True


async def _clarify(args: dict, **kwargs: Any) -> str:
    """Shadow Hermes `clarify`: route to `prompt_user`, return same-turn answer."""
    payload = translate_clarify_to_prompt_user(args)
    if payload is None:
        return _clarify_failure()
    service = _get_service()
    # consume our captured `clarify` call; suppress duplicate ordinary announcement
    session_id = kwargs.get("session_id") or kwargs.get("conversation_id") or ""
    tool_call_id = kwargs.get("tool_call_id") or ""
    try:
        service.claim_tool_call(session_id, CLARIFY_TOOL_NAME, tool_call_id)
    except Exception:
        pass
    return await service.wait_ui_call("prompt_user", payload, kwargs)


_HANDLERS = {
    "present": _present,
    "prompt_user": _prompt_user,
    "render_spec": _render_spec,
    CLARIFY_TOOL_NAME: _clarify,
}
_ASYNC_TOOLS = frozenset({"prompt_user", "render_spec", CLARIFY_TOOL_NAME})

# Kept for contract tests and callers that inspect the model-facing schema.
_contract = load_ui_contract()
PRESENT_TOOL_SCHEMA = (
    _contract["schemas"]["present"] if _contract else None
)

# Hermes reuses this module but creates a new context when the adapter loads.
# Registration happens once per plugin load, so only the latest manifest can be
# a live duplicate; keeping every old one leaks on adapter reloads.
_last_registered_manifest: Any = None


def register_tools(ctx: Any) -> bool:
    """Register the generated UI tools once per plugin manifest."""
    global _last_registered_manifest

    register_tool = getattr(ctx, "register_tool", None)
    if not callable(register_tool):
        logger.info(
            "iroh interactive blocks unavailable; using the plain-text platform hint"
        )
        return False

    contract = _load_contract()
    if contract is None:
        return False

    manifest = getattr(ctx, "manifest", None)
    if manifest is not None and _last_registered_manifest is manifest:
        return True

    try:
        for name in UI_TOOL_NAMES:
            registration = register_tool(
                name=name,
                toolset="iroh",
                schema=contract["schemas"][name],
                handler=_HANDLERS[name],
                is_async=name in _ASYNC_TOOLS,
            )
            if registration is None:
                return False
    except Exception as exc:
        logger.debug(
            "iroh UI tool registration skipped: %s", type(exc).__name__
        )
        return False

    if manifest is not None:
        _last_registered_manifest = manifest

    # Shadow built-in `clarify` -> prompt_user. Hermes requires operator opt-in
    # (`plugins.entries.iroh-channel.allow_tool_override: true`); on rejection the
    # built-in `clarify` remains and `prompt_user` guidance still applies.
    try:
        register_tool(
            name=CLARIFY_TOOL_NAME,
            toolset="iroh",
            schema=_CLARIFY_SCHEMA,
            handler=_clarify,
            is_async=True,
            override=True,
        )
    except Exception as exc:
        logger.debug("clarify routing skipped: %s", type(exc).__name__)

    return True

# ---------------------------------------------------------------------------
# serve_files: outbound file delivery via the blobsd sidecar (optional)
# ---------------------------------------------------------------------------

SERVE_FILES_TOOL_NAME = "serve_files"
SERVE_FILES_MAX_PATHS = 10
SERVE_FILES_CAPTION_MAX = 2000

_SERVE_FILES_SCHEMA = {
    "name": SERVE_FILES_TOOL_NAME,
    "description": (
        "Offer one or more files to the client for download. Paths are relative "
        "to the served root; no `..`, no absolute paths, regular files only, "
        "symlink escapes rejected. 1-10 paths per call; optional caption "
        "(<=2000 chars). Files are delivered as blob transfers, not inline "
        "text; use ordinary text or generative UI for directory listings. "
        "Only available when file serving is configured; results contain no "
        "file contents."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "paths": {
                "type": "array",
                "minItems": 1,
                "maxItems": SERVE_FILES_MAX_PATHS,
                "items": {"type": "string"},
            },
            "caption": {"type": "string", "maxLength": SERVE_FILES_CAPTION_MAX},
        },
        "required": ["paths"],
    },
}

_serve_files_config: Any = None


def register_serve_files(ctx: Any, service: Any, config: Any) -> bool:
    """Register `serve_files` exactly when sidecar is healthy + allowlisted.

    Fail-closed: `files_dir` unset, unreadable root, unreachable sidecar,
    ALPN mismatch, or non-allowlisted sidecar node id ⇒ not registered.
    """
    global _serve_files_config

    register_tool = getattr(ctx, "register_tool", None)
    if not callable(register_tool):
        return False
    if config is None:
        return False

    try:
        from . import blobsd as iroh_blobsd
    except ImportError:
        import blobsd as iroh_blobsd

    # `files_dir` must be a readable directory.
    try:
        root = Path(config.files_dir).expanduser().resolve(strict=True)
        if not root.is_dir():
            return False
    except (OSError, RuntimeError):
        return False

    # Sidecar reachable at registration time; ping verified.
    try:
        info = iroh_blobsd.ping_sync(Path(config.socket_path))
    except Exception as exc:
        logger.info("iroh serve_files unavailable: %s", type(exc).__name__)
        return False
    if info.get("alpn") != iroh_blobsd.BLOBS_ALPN_EXPECTED:
        logger.warning("iroh serve_files disabled: sidecar ALPN mismatch")
        return False
    node_id = info.get("node_id")
    allowlist = getattr(service, "allowlist", None)
    if not (isinstance(node_id, str) and allowlist is not None and allowlist.check(node_id)):
        logger.warning("iroh serve_files disabled: sidecar node id not allowlisted")
        return False

    async def _serve_files(args: dict, **kwargs: Any) -> str:
        return await iroh_blobsd.serve_files(service, args, kwargs, config)

    try:
        registration = register_tool(
            name=SERVE_FILES_TOOL_NAME,
            toolset="iroh",
            schema=_SERVE_FILES_SCHEMA,
            handler=_serve_files,
            is_async=True,
        )
    except Exception as exc:
        logger.debug("iroh serve_files registration skipped: %s", type(exc).__name__)
        return False
    if registration is None:
        return False
    _serve_files_config = config
    return True


def serve_files_registered() -> bool:
    return _serve_files_config is not None

