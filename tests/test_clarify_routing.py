"""Hermes `clarify` renders as interactive `prompt_user` UI on this channel."""

from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import gateway_adapter
import tools as iroh_tools

from test_gateway_adapter import (  # noqa: E402
    NODE_A,
    make_adapter,
    make_session,
    register_session,
)


class FakeClarifyGateway:
    """Stand-in for Hermes' `approval.clarify_gateway` module."""

    CANCELLED = "\x00cancelled"
    SKIPPED = "\x00skipped"

    def __init__(self, multi_select: bool = False) -> None:
        self.pending = SimpleNamespace(multi_select=multi_select)
        self.resolved: list[tuple[str, str]] = []

    def get_pending(self, clarify_id: str):
        return self.pending

    def resolve_gateway_clarify(self, clarify_id: str, response: str) -> bool:
        self.resolved.append((clarify_id, response))
        return True


def _fake_gateway(monkeypatch, *, multi_select: bool = False) -> FakeClarifyGateway:
    fake = FakeClarifyGateway(multi_select=multi_select)
    monkeypatch.setattr(gateway_adapter, "_gateway_clarify", lambda: fake, raising=False)
    return fake


async def _wait_until(predicate, timeout: float = 1.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition was not reached before the timeout")


def _tool_frame(send) -> dict:
    return next(
        frame
        for frame in send.frames()
        if frame.get("type") == "tool" and frame.get("name") == "prompt_user"
    )


def _wait_frame(send) -> dict:
    return next(frame for frame in send.frames() if frame.get("type") == "tool_wait")


def _form_children(frame: dict) -> list[dict]:
    components = frame["arguments"]["components"]
    form = next(component for component in components if component["_type"] == "Form")
    return form["children"]


def _control(frame: dict, control_type: str) -> dict:
    return next(
        child for child in _form_children(frame) if child["_type"] == control_type
    )


async def _send_and_answer(monkeypatch, tmp_path, payload, **kwargs):
    fake = _fake_gateway(monkeypatch, multi_select=kwargs.pop("multi_select", False))
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    service.bind_ui_session(session)

    result = await adapter.send_clarify(
        chat_id=session.chat_id,
        question=kwargs.pop("question", "Pick a color"),
        choices=kwargs.pop("choices", ["Red", "Blue"]),
        clarify_id="clarify-1",
        session_key="session-1",
    )
    await _wait_until(lambda: any(f.get("type") == "tool_wait" for f in send.frames()))

    frame = _tool_frame(send)
    wait = _wait_frame(send)
    assert service.resolve_ui_response(
        session,
        {
            "request_id": wait["request_id"],
            "tool_call_id": wait["tool_call_id"],
            "response_type": "answer",
            "payload": payload,
        },
    )
    await _wait_until(lambda: fake.resolved)
    return result, frame, send, fake


async def test_send_clarify_renders_prompt_user_and_resolves_choice(monkeypatch, tmp_path):
    result, frame, send, fake = await _send_and_answer(
        monkeypatch, tmp_path, {"value": {"q0": "Blue"}}
    )

    assert result.success is True
    assert result.message_id == "clarify-1"
    assert frame["mode"] == "prompt_user"
    control = _control(frame, "RadioGroup")
    assert control["name"] == "q0"
    assert [option["value"] for option in control["options"]] == ["Red", "Blue"]
    assert fake.resolved == [("clarify-1", "Blue")]
    assert not any(frame.get("type") == "delta" for frame in send.frames())


async def test_send_clarify_open_ended_returns_typed_text(monkeypatch, tmp_path):
    result, frame, _send, fake = await _send_and_answer(
        monkeypatch,
        tmp_path,
        {"value": {"q0": "hello there"}},
        question="What do you want?",
        choices=None,
    )

    assert result.success is True
    control = _control(frame, "Input")
    assert control["name"] == "q0"
    assert fake.resolved == [("clarify-1", "hello there")]


async def test_send_clarify_prefers_other_free_text(monkeypatch, tmp_path):
    _result, _frame, _send, fake = await _send_and_answer(
        monkeypatch,
        tmp_path,
        {"value": {"q0": "Red", "q0_other": "Green"}},
    )

    assert fake.resolved == [("clarify-1", "Green")]


async def test_send_clarify_multi_select_serializes_list(monkeypatch, tmp_path):
    _result, frame, _send, fake = await _send_and_answer(
        monkeypatch,
        tmp_path,
        {"value": {"q0": ["Red", "Blue"]}},
        multi_select=True,
    )

    control = _control(frame, "CheckboxGroup")
    assert control["name"] == "q0"
    assert json.loads(fake.resolved[0][1]) == ["Red", "Blue"]


async def test_send_clarify_skip_is_preserved(monkeypatch, tmp_path):
    _result, frame, _send, fake = await _send_and_answer(
        monkeypatch,
        tmp_path,
        {"value": gateway_adapter.CLARIFY_SKIP_VALUE},
    )

    skip = next(
        child
        for child in _form_children(frame)
        if child["_type"] == "Button"
        and child.get("_action", {}).get("value") == gateway_adapter.CLARIFY_SKIP_VALUE
    )
    assert skip["label"] == "Skip"
    assert fake.resolved == [("clarify-1", "\x00skipped")]


async def test_send_clarify_cancel_button_is_preserved(monkeypatch, tmp_path):
    _result, _frame, _send, fake = await _send_and_answer(
        monkeypatch,
        tmp_path,
        {"value": gateway_adapter.CLARIFY_CANCEL_VALUE},
    )

    assert fake.resolved == [("clarify-1", "\x00cancelled")]


async def test_retire_clarify_card_cancels_pending_ui(monkeypatch, tmp_path):
    fake = _fake_gateway(monkeypatch)
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    service.bind_ui_session(session)

    await adapter.send_clarify(
        chat_id=session.chat_id,
        question="Pick",
        choices=["Red", "Blue"],
        clarify_id="clarify-1",
        session_key="session-1",
    )
    await _wait_until(lambda: service.ui_call_count(session) == 1)

    await adapter.retire_clarify_card("clarify-1", "expired")
    assert service.ui_call_count(session) == 0
    assert any(frame.get("type") == "tool_result" for frame in send.frames())
    await _wait_until(lambda: fake.resolved)
    assert fake.resolved == [("clarify-1", "\x00cancelled")]


async def test_send_clarify_announce_failure_falls_back(monkeypatch, tmp_path):
    fake = _fake_gateway(monkeypatch)
    adapter, service = make_adapter(tmp_path)
    session, _send = make_session(tmp_path)
    await register_session(adapter, service, session)
    service.bind_ui_session(session)

    async def _reject(*_args, **_kwargs):
        return False

    session.emit_tool = _reject

    result = await adapter.send_clarify(
        chat_id=session.chat_id,
        question="Pick",
        choices=["Red", "Blue"],
        clarify_id="clarify-1",
        session_key="session-1",
    )

    assert result.success is False
    assert service.ui_call_count(session) == 0
    assert fake.resolved == []


async def test_send_clarify_without_active_stream_fails_closed(monkeypatch, tmp_path):
    _fake_gateway(monkeypatch)
    adapter, _service = make_adapter(tmp_path)

    result = await adapter.send_clarify(
        chat_id="missing",
        question="Pick",
        choices=["Red"],
        clarify_id="clarify-1",
        session_key="session-1",
    )

    assert result.success is False
    assert result.error == "no active iroh stream"


async def test_send_clarify_cancellation_resolves_gateway(monkeypatch, tmp_path):
    fake = _fake_gateway(monkeypatch)
    adapter, service = make_adapter(tmp_path)
    session, _send = make_session(tmp_path)
    await register_session(adapter, service, session)
    service.bind_ui_session(session)

    await adapter.send_clarify(
        chat_id=session.chat_id,
        question="Pick",
        choices=["Red", "Blue"],
        clarify_id="clarify-1",
        session_key="session-1",
    )
    await _wait_until(lambda: service.ui_call_count(session) == 1)

    service.cancel_session_ui_calls(session)
    await _wait_until(lambda: fake.resolved)

    assert fake.resolved == [("clarify-1", "\x00cancelled")]


class FakeApprovalGate:
    """Stand-in for Hermes' `approval.gate` module."""

    def __init__(self) -> None:
        self.resolved: list[tuple] = []
        self.observers: list[tuple] = []

    def resolve_gateway_approval_card(
        self, session_key, choice, request_id, *, actor_id=None
    ):
        self.resolved.append((session_key, choice, request_id, actor_id))
        return 1

    def observe_gateway_settle(self, session_key, request_id, callback):
        self.observers.append((session_key, request_id, callback))
        return True


async def test_exec_approval_renders_prompt_user_and_resolves_choice(tmp_path):
    adapter, service = make_adapter(tmp_path)
    gate = FakeApprovalGate()
    service.core.approval_gateway = lambda: gate
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    service.bind_ui_session(session)
    prompt = SimpleNamespace(
        chat_id=session.chat_id,
        session_key="session-1",
        text=(
            "⚠️ Hermes wants to run a command that needs your OK\n\n"
            "```\nhermes mcp add producthunt https://mcp.producthunt.com/mcp\n```\n\n"
            "Why it was flagged: Install MCP server 'producthunt'"
        ),
        actions=[
            ("Allow Once", "once", "primary"),
            ("Allow Session", "session", ""),
            ("Always Allow", "always", ""),
            ("Deny", "deny", "danger"),
        ],
        request_id="approval-req-1",
        command="hermes mcp add producthunt https://mcp.producthunt.com/mcp",
        description="Install MCP server 'producthunt'",
        smart_denied=False,
    )

    result = await adapter._send_exec_approval_prompt(prompt)

    assert result.success is True
    assert result.message_id == "approval-req-1"
    await _wait_until(lambda: any(f.get("type") == "tool_wait" for f in send.frames()))
    frame = _tool_frame(send)
    wait = _wait_frame(send)
    assert frame["arguments"]["question"] == "⚠️ Hermes wants to run a command that needs your OK"
    buttons = next(
        component
        for component in frame["arguments"]["components"]
        if component["_type"] == "Col"
    )["children"]
    assert [
        (button["label"], button["_action"]["value"]) for button in buttons
    ] == [
        ("Allow Once", "once"),
        ("Allow Session", "session"),
        ("Always Allow", "always"),
        ("Deny", "deny"),
    ]
    assert service.resolve_ui_response(
        session,
        {
            "request_id": wait["request_id"],
            "tool_call_id": wait["tool_call_id"],
            "response_type": "answer",
            "payload": {"value": "session"},
        },
    )
    await _wait_until(lambda: gate.resolved)
    assert gate.resolved == [("session-1", "session", "approval-req-1", NODE_A)]
    await _wait_until(
        lambda: any(
            f.get("type") == "tool_result"
            and f.get("tool_call_id") == "approval-req-1"
            for f in send.frames()
        )
    )


def test_register_tools_does_not_shadow_clarify():
    class Ctx:
        def __init__(self):
            self.registrations = []
            self.manifest = object()

        def register_tool(self, **kwargs):
            self.registrations.append(kwargs)
            return object()

    ctx = Ctx()
    assert iroh_tools.register_tools(ctx) is True
    names = [registration["name"] for registration in ctx.registrations]
    assert {"iroh_present", "iroh_prompt_user", "iroh_render_spec"}.issubset(set(names))
    assert "clarify" not in names
