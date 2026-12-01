"""Routing Hermes `clarify` to the interactive `prompt_user` contract."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import tools as iroh_tools


# --- pure translation -------------------------------------------------------


def test_translate_single_question_with_choices_preserves_order_and_default():
    payload = iroh_tools.translate_clarify_to_prompt_user(
        {"questions": [{"question": "Pick", "choices": ["a", "b", "c"]}]}
    )

    assert payload is not None
    assert payload["question"] == "Pick"
    control = payload["components"][0]
    assert control["options"] == [
        {"label": "a", "value": "a"},
        {"label": "b", "value": "b"},
        {"label": "c", "value": "c"},
    ]
    # recommended/default = first choice, preserved
    assert control["defaultValue"] == "a"
    assert control["required"] is False


def test_translate_preserves_question_order_and_multi_select():
    payload = iroh_tools.translate_clarify_to_prompt_user(
        {
            "questions": [
                {"question": "first", "choices": ["x", "y"]},
                {"question": "second", "multi_select": True, "choices": ["m", "n"]},
                {"question": "third"},
            ]
        }
    )

    assert payload is not None
    questions = payload["clarify"]["questions"]
    assert [q["question"] for q in questions] == ["first", "second", "third"]
    assert questions[1]["multi_select"] is True
    types = [c["_type"] for c in payload["components"]]
    assert types.count("CheckboxGroup") == 1
    assert "Input" in types  # open-ended question


def test_translate_preserves_skip_and_free_text_escapes():
    payload = iroh_tools.translate_clarify_to_prompt_user(
        {"questions": [{"question": "q", "choices": ["a"], "skip": True}]}
    )

    assert payload is not None
    q = payload["clarify"]["questions"][0]
    assert q["skip"] is True
    assert q["free_text"] is True
    assert payload["components"][0]["required"] is False


@pytest.mark.parametrize(
    "args",
    [
        None,
        {},
        {"questions": []},
        {"questions": "no"},
        {"questions": [{"question": ""}]},
        {"questions": [{"question": "q", "choices": "no"}]},
        {"questions": [{"question": "q", "choices": [1]}]},
        {"questions": [{"question": "q", "choices": ["  ", ""]}]},
        {"questions": [{"question": "q"}, {"question": "q"}] * 3},  # > 5 questions
        {"questions": [{"question": "x"}], "extra": object()},
    ],
)
def test_translate_malformed_fails_closed(args):
    assert iroh_tools.translate_clarify_to_prompt_user(args) is None


# --- same-turn routing ------------------------------------------------------


class _FakeService:
    def __init__(self, answer):
        self.answer = answer
        self.calls = []
        self.claims = []

    def claim_tool_call(self, session_id, name, tool_call_id=""):
        self.claims.append((session_id, name, tool_call_id))
        return None

    async def wait_ui_call(self, mode, arguments, context):
        self.calls.append((mode, arguments, context))
        return json.dumps(self.answer)


async def test_clarify_routes_to_prompt_user_same_turn(monkeypatch, tmp_path):
    service = _FakeService({"value": "b"})
    monkeypatch.setattr(iroh_tools, "_service", service)

    result = await iroh_tools._clarify(
        {"questions": [{"question": "Pick", "choices": ["a", "b"]}]},
        session_id="s1",
        tool_call_id="c1",
    )

    assert json.loads(result) == {"value": "b"}
    mode, arguments, _context = service.calls[0]
    assert mode == "prompt_user"
    assert arguments["question"] == "Pick"
    # duplicate ordinary `clarify` announcement suppressed: claim consumed
    assert ("s1", "clarify", "c1") in service.claims


async def test_clarify_malformed_emits_no_frame_and_fails_closed(monkeypatch):
    service = _FakeService({"value": "x"})
    monkeypatch.setattr(iroh_tools, "_service", service)

    result = await iroh_tools._clarify({"questions": []}, session_id="s", tool_call_id="c")

    assert json.loads(result)["ok"] is False
    assert service.calls == []


async def test_clarify_propagates_prompt_user_failure(monkeypatch):
    service = _FakeService({"ok": False, "error": "cancelled"})
    monkeypatch.setattr(iroh_tools, "_service", service)

    result = await iroh_tools._clarify(
        {"questions": [{"question": "q"}]}, session_id="s", tool_call_id="c"
    )

    assert json.loads(result) == {"ok": False, "error": "cancelled"}


def test_register_tools_registers_async_clarify_shadow():
    class Ctx:
        def __init__(self):
            self.registrations = []
            self.manifest = object()

        def register_tool(self, **kwargs):
            self.registrations.append(kwargs)
            return object()

    ctx = Ctx()
    assert iroh_tools.register_tools(ctx) is True
    names = [r["name"] for r in ctx.registrations]
    assert "clarify" in names
    clarify = next(r for r in ctx.registrations if r["name"] == "clarify")
    assert clarify["is_async"] is True
    assert clarify["handler"] is iroh_tools._clarify
    assert clarify["schema"]["name"] == "clarify"
    # shadowing a built-in must not poison UI registration
    assert {"present", "prompt_user", "render_spec"}.issubset(set(names))


def test_clarify_shadow_failure_does_not_disable_prompt_user():
    class Ctx:
        def __init__(self):
            self.registrations = []
            self.manifest = object()

        def register_tool(self, **kwargs):
            if kwargs["name"] == "clarify":
                raise PermissionError("override not allowed")
            self.registrations.append(kwargs)
            return object()

    ctx = Ctx()
    assert iroh_tools.register_tools(ctx) is True
    names = {r["name"] for r in ctx.registrations}
    assert "prompt_user" in names
    assert "clarify" not in names


# --- integration with the real pending-call lifecycle -----------------------


class _UISession:
    def __init__(self, chat_id="node:default"):
        self.chat_id = chat_id
        self.session_id = chat_id.split(":")[-1]
        self.node_id = "a" * 64
        self.terminal = False
        self.cancelled = False
        self.frames = []

    async def emit_tool(self, tool_id, name, arguments, **kwargs):
        self.frames.append(("tool", tool_id, name, kwargs))
        return True

    async def emit_tool_wait(self, request_id, tool_call_id, mode):
        self.frames.append(("wait", request_id, tool_call_id, mode))
        return True

    async def emit_tool_result(self, request_id, tool_call_id, mode):
        self.frames.append(("result", request_id, tool_call_id, mode))
        return True


def _real_service(tmp_path):
    import transport
    import gateway_adapter

    allowlist = transport.Allowlist(path=tmp_path / "allowlist.json")
    allowlist._file_entries = frozenset({"a" * 64})
    allowlist._loaded = True
    return gateway_adapter.ChannelService(
        key_store=transport.NodeKeyStore(tmp_path / "key"),
        allowlist=allowlist,
    )


async def test_clarify_end_to_end_prompt_user_same_turn_answer(tmp_path, monkeypatch):
    import asyncio

    service = _real_service(tmp_path)
    session = _UISession()
    service.bind_ui_session(session)
    monkeypatch.setattr(iroh_tools, "_service", service)

    task = asyncio.create_task(
        iroh_tools._clarify(
            {"questions": [{"question": "Pick", "choices": ["a", "b"]}]},
            session_id=session.chat_id,
            tool_call_id="c1",
        )
    )
    await asyncio.sleep(0)
    wait = next(frame for frame in session.frames if frame[0] == "wait")
    tool = next(frame for frame in session.frames if frame[0] == "tool")

    # prompt_user UI, not prose; no ordinary `clarify` tool line
    assert tool[2] == "prompt_user"
    assert tool[3]["mode"] == "prompt_user"
    assert tool[1] == "c1"
    assert not any(frame[0] == "tool" and frame[2] == "clarify" for frame in session.frames)

    assert service.resolve_ui_response(
        session,
        {
            "request_id": wait[1],
            "tool_call_id": "c1",
            "response_type": "answer",
            "payload": {"value": "b"},
        },
    )
    result = json.loads(await asyncio.wait_for(task, timeout=1))
    assert result == {"value": "b"}


async def test_clarify_no_active_stream_fails_closed(monkeypatch, tmp_path):
    service = _real_service(tmp_path)
    monkeypatch.setattr(iroh_tools, "_service", service)

    result = await iroh_tools._clarify(
        {"questions": [{"question": "q"}]}, session_id="none", tool_call_id="c1"
    )
    assert json.loads(result) == {"ok": False, "error": "no_active_stream"}


async def test_clarify_cancellation_resolves_not_blocking(tmp_path, monkeypatch):
    import asyncio

    service = _real_service(tmp_path)
    session = _UISession()
    service.bind_ui_session(session)
    monkeypatch.setattr(iroh_tools, "_service", service)

    task = asyncio.create_task(
        iroh_tools._clarify(
            {"questions": [{"question": "q"}]},
            session_id=session.chat_id,
            tool_call_id="c1",
        )
    )
    await asyncio.sleep(0)
    service.cancel_session_ui_calls(session)
    result = json.loads(await asyncio.wait_for(task, timeout=1))
    assert result == {"ok": False, "error": "cancelled"}
    assert service.ui_call_count(session) == 0


async def test_clarify_timeout_resolves_not_blocking(tmp_path, monkeypatch):
    import asyncio
    import gateway_adapter

    monkeypatch.setattr(gateway_adapter, "UI_PENDING_TIMEOUT", 0.01)
    service = _real_service(tmp_path)
    session = _UISession()
    service.bind_ui_session(session)
    monkeypatch.setattr(iroh_tools, "_service", service)

    result = json.loads(
        await asyncio.wait_for(
            iroh_tools._clarify(
                {"questions": [{"question": "q"}]},
                session_id=session.chat_id,
                tool_call_id="c1",
            ),
            timeout=1,
        )
    )
    assert result == {"ok": False, "error": "timeout"}
    assert service.ui_call_count(session) == 0


async def test_prompt_user_unaffected_by_clarify_routing(tmp_path, monkeypatch):
    import asyncio

    service = _real_service(tmp_path)
    session = _UISession()
    service.bind_ui_session(session)
    monkeypatch.setattr(iroh_tools, "_service", service)

    task = asyncio.create_task(
        iroh_tools._prompt_user(
            {"question": "direct"}, session_id=session.chat_id, tool_call_id="c1"
        )
    )
    await asyncio.sleep(0)
    wait = next(frame for frame in session.frames if frame[0] == "wait")
    assert next(f for f in session.frames if f[0] == "tool")[2] == "prompt_user"

    assert service.resolve_ui_response(
        session,
        {"request_id": wait[1], "tool_call_id": "c1", "response_type": "answer", "payload": {"value": "ok"}},
    )
    assert json.loads(await asyncio.wait_for(task, timeout=1)) == {"value": "ok"}
