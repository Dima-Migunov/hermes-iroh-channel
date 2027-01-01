"""Gateway adapter tests using fakes; no Hermes installation required."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import sys
from enum import Enum
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import gateway_adapter
import transport

NODE_A = "a" * 64
NODE_B = "b" * 64


class FakeMessageType(Enum):
    TEXT = "TEXT"


# --------------------------------------------------------------------------- #
# ResponseRouter
# --------------------------------------------------------------------------- #


def test_prefix_extension_emits_only_the_suffix():
    router = gateway_adapter.ResponseRouter()

    assert router.consume("c", "Hello", final=True) == "Hello"
    assert router.consume("c", "Hello world", final=True) == " world"
    assert router.consume("c", "Hello world!", final=True) == "!"


def test_identical_content_emits_nothing():
    router = gateway_adapter.ResponseRouter()
    router.consume("c", "same", final=True)

    assert router.consume("c", "same", final=True) == ""


def test_shorter_content_emits_nothing_and_keeps_the_longer_prefix():
    router = gateway_adapter.ResponseRouter()
    router.consume("c", "abcdef", final=True)

    assert router.consume("c", "abc") == ""
    assert router.consume("c", "abcdefgh", final=True) == "gh"


def test_non_prefix_segment_is_separated_by_a_blank_line():
    router = gateway_adapter.ResponseRouter()
    router.consume("c", "first segment", final=True)

    assert router.consume("c", "second segment", final=True) == (
        "\n\nsecond segment"
    )
    assert router.consume("c", "second segment!", final=True) == "!"


def test_first_content_after_segment_has_no_separator():
    router = gateway_adapter.ResponseRouter()

    assert router.consume("c", "only", final=True) == "only"


def test_chats_are_isolated():
    router = gateway_adapter.ResponseRouter()
    router.consume("a", "alpha", final=True)

    assert router.consume("b", "beta", final=True) == "beta"
    assert router.consume("a", "alphabet", final=True) == "bet"


def test_terminal_delivery_is_deduplicated():
    router = gateway_adapter.ResponseRouter()

    assert router.mark_terminal("c") is True
    assert router.mark_terminal("c") is False


def test_consume_after_terminal_emits_nothing():
    router = gateway_adapter.ResponseRouter()
    router.consume("c", "text")
    router.mark_terminal("c")

    assert router.consume("c", "text plus more") == ""


def test_reset_clears_both_state_maps():
    router = gateway_adapter.ResponseRouter()
    router.consume("c", "text\n")
    router.mark_terminal("c")

    router.reset("c")

    assert router.is_terminal("c") is False
    assert router.consume("c", "fresh", final=True) == "fresh"


def test_non_streamed_single_send_emits_full_text():
    router = gateway_adapter.ResponseRouter()
    reply = "one complete reply"

    delta = router.consume("c", reply, final=True)

    assert delta == reply
    assert router.mark_terminal("c") is True


def test_split_trailing_line_is_withheld_until_completed():
    router = gateway_adapter.ResponseRouter()
    first = '🔍 Searching the web for "heavy lift project'
    complete = first + ' cargo vessel voyage analysis..."\n'

    assert router.consume("c", first) == ""
    assert router.consume("c", complete) == complete


def test_final_consume_flushes_an_incomplete_line():
    router = gateway_adapter.ResponseRouter()

    assert router.consume("c", "unfinished progress") == ""
    assert router.consume("c", "unfinished progress", final=True) == (
        "unfinished progress"
    )


def test_duplicate_final_consume_does_not_repeat_text():
    router = gateway_adapter.ResponseRouter()

    assert router.consume("c", "final fragment", final=True) == "final fragment"
    assert router.mark_terminal("c") is True
    assert router.mark_terminal("c") is False
    assert router.consume("c", "final fragment", final=True) == ""


def test_non_prefix_replacement_flushes_the_old_tail_before_separator():
    router = gateway_adapter.ResponseRouter()

    assert router.consume("c", "old fragment") == ""
    assert router.consume("c", "new fragment") == "old fragment\n\n"
    assert router.consume("c", "new fragment", final=True) == "new fragment"


def test_oversized_trailing_fragment_is_flushed_without_loss():
    router = gateway_adapter.ResponseRouter()
    oversized = "x" * 4097

    assert router.consume("c", oversized) == oversized
    assert router.consume("c", oversized + "y\n") == "y\n"
    assert router.consume("c", oversized + "y\n", final=True) == ""


# --------------------------------------------------------------------------- #
# Response metadata
# --------------------------------------------------------------------------- #

GENERATED_AT = "2026-11-21T12:00:00.000Z"


def metadata_from(**kwargs) -> dict:
    return gateway_adapter.build_metadata(
        generated_at=GENERATED_AT, latency_ms=812, **kwargs
    )


def assert_done_frame(frame: dict) -> None:
    assert frame["type"] == "done"
    metadata = frame.get("metadata")
    if metadata is not None:
        assert metadata["schema"] == 1
        assert metadata["generated_at"].endswith("Z")
        assert metadata["latency_ms"] >= 0


def test_metadata_without_sources_has_only_the_required_fields():
    assert metadata_from() == {
        "schema": 1,
        "generated_at": GENERATED_AT,
        "latency_ms": 812,
    }


def test_metadata_reads_model_settings_mapping():
    metadata = metadata_from(
        model_settings={"model": "gpt-5.1", "provider": "openai"}
    )

    assert metadata["model"] == "gpt-5.1"
    assert metadata["provider"] == "openai"


def test_metadata_reads_model_settings_attributes_and_provider_objects():
    settings = SimpleNamespace(
        model="claude", provider=SimpleNamespace(name="anthropic")
    )

    metadata = metadata_from(model_settings=settings)

    assert metadata["model"] == "claude"
    assert metadata["provider"] == "anthropic"


def test_metadata_normalizes_turn_usage_and_computes_the_total():
    metadata = metadata_from(
        turn_usage={
            "input_tokens": 1200,
            "output_tokens": 300,
            "reasoning_tokens": 40,
            "cache_read_tokens": 50,
            "cache_write_tokens": 10,
        }
    )

    assert metadata["usage"] == {
        "input_tokens": 1200,
        "output_tokens": 300,
        "total_tokens": 1500,
        "reasoning_tokens": 40,
        "cache_read_tokens": 50,
        "cache_write_tokens": 10,
    }


def test_metadata_accepts_prompt_and_completion_usage_aliases():
    metadata = metadata_from(
        turn_usage={"prompt_tokens": 7, "completion_tokens": 5}
    )

    assert metadata["usage"] == {
        "input_tokens": 7,
        "output_tokens": 5,
        "total_tokens": 12,
    }


def test_metadata_omits_incomplete_turn_usage():
    metadata = metadata_from(turn_usage={"total_tokens": 10})

    assert "usage" not in metadata


def test_metadata_reads_live_agent_counters_cost_and_context():
    agent = SimpleNamespace(
        session_input_tokens=10200,
        session_output_tokens=2400,
        session_total_tokens=12600,
        session_api_calls=8,
        session_estimated_cost_usd=0.42,
        session_cost_status="estimated",
        session_cost_source="model_catalog",
        context_compressor=SimpleNamespace(
            last_prompt_tokens=8400, context_length=128000
        ),
    )

    metadata = metadata_from(agent=agent)

    assert metadata["session_usage"] == {
        "input_tokens": 10200,
        "output_tokens": 2400,
        "total_tokens": 12600,
        "api_calls": 8,
        "estimated_cost_usd": 0.42,
        "cost_status": "estimated",
        "cost_source": "model_catalog",
        "context_tokens": 8400,
        "context_length": 128000,
        "context_percent": 7,
    }


def test_metadata_clamps_context_usage_to_the_window():
    agent = SimpleNamespace(
        context_compressor=SimpleNamespace(
            last_prompt_tokens=200000,
            context_length=128000,
        )
    )

    metadata = metadata_from(agent=agent)

    assert metadata["session_usage"] == {
        "context_tokens": 128000,
        "context_length": 128000,
        "context_percent": 100,
    }


def test_metadata_omits_session_usage_without_agent_counters():
    metadata = metadata_from(agent=object())

    assert "session_usage" not in metadata


def test_metadata_reads_balance_from_the_live_credit_state():
    credits = {
        "provider": "nous",
        "remaining_micros": 12_500_000,
        "subscription_micros": 2_000_000,
        "subscription_limit_micros": 10_000_000,
        "purchased_micros": 1_000_000,
        "paid_access": True,
        "as_of_ms": 1763726400000,
        "plan_gauges": [
            {
                "id": "monthly",
                "label": "Monthly",
                "used_bp": 1250,
                "resets_at_ms": 1,
                "binding": False,
            },
            {
                "id": "weekly",
                "label": "Weekly",
                "used_bp": 400,
                "resets_at_ms": 2,
                "binding": True,
            },
        ],
    }
    agent = SimpleNamespace(_credits_state=credits)

    metadata = metadata_from(agent=agent)

    assert metadata["balance"] == {
        "provider": "nous",
        "remaining_micros": 12500000,
        "remaining_usd": 12.5,
        "subscription_micros": 2000000,
        "subscription_usd": 2.0,
        "subscription_limit_usd": 10.0,
        "purchased_micros": 1000000,
        "purchased_usd": 1.0,
        "paid_access": True,
        "as_of_ms": 1763726400000,
        "plan_gauge": {
            "id": "weekly",
            "label": "Weekly",
            "used_bp": 400,
            "resets_at_ms": 2,
        },
    }


def test_metadata_prefers_get_credits_state_over_the_private_attribute():
    agent = SimpleNamespace(
        get_credits_state=lambda: {"remaining_micros": 5_000_000},
        _credits_state={"remaining_micros": 1},
    )

    metadata = metadata_from(agent=agent)

    assert metadata["balance"]["remaining_micros"] == 5_000_000
    assert metadata["balance"]["remaining_usd"] == 5.0


def test_metadata_uses_the_turn_provider_when_credits_omit_it():
    agent = SimpleNamespace(_credits_state={"as_of_ms": 1763726400000})

    metadata = metadata_from(
        model_settings={"provider": "openai"}, agent=agent
    )

    assert metadata["balance"]["provider"] == "openai"
    assert metadata["balance"]["as_of_ms"] == 1763726400000


def test_metadata_reads_a_hermes_credits_state_and_gauge():
    day = SimpleNamespace(
        id="day",
        scope="all",
        label="Daily",
        used_bp=2500,
        resets_at_ms=4102444800000,
    )
    binding = SimpleNamespace(
        id="month",
        scope="all",
        label="Monthly",
        used_bp=9000,
        resets_at_ms=4102444800000,
        full=False,
    )
    credits = SimpleNamespace(
        remaining_micros=12_500_000,
        subscription_micros=2_000_000,
        subscription_limit_micros=10_000_000,
        purchased_micros=1_000_000,
        paid_access=True,
        as_of_ms=1763726400000,
        has_data=True,
        from_header=False,
        gauges=(day, binding),
        binding_gauge=binding,
    )

    metadata = metadata_from(agent=SimpleNamespace(_credits_state=credits))

    assert metadata["balance"]["remaining_usd"] == 12.5
    assert metadata["balance"]["subscription_limit_usd"] == 10.0
    assert metadata["balance"]["plan_gauge"] == {
        "id": "day",
        "label": "Daily",
        "used_bp": 2500,
        "resets_at_ms": 4102444800000,
    }


def test_metadata_prefers_a_full_binding_gauge():
    day = SimpleNamespace(
        id="day", scope="all", label="Daily", used_bp=2500
    )
    binding = SimpleNamespace(
        id="month",
        scope="all",
        label="Monthly",
        used_bp=10000,
        resets_at_ms=4102444800000,
        full=True,
    )
    credits = SimpleNamespace(
        remaining_micros=1_000_000,
        has_data=True,
        gauges=(day, binding),
        binding_gauge=binding,
    )

    metadata = metadata_from(agent=SimpleNamespace(_credits_state=credits))

    assert metadata["balance"]["plan_gauge"] == {
        "id": "month",
        "label": "Monthly",
        "used_bp": 10000,
        "resets_at_ms": 4102444800000,
    }


def test_metadata_omits_balance_before_credits_are_captured():
    credits = SimpleNamespace(
        remaining_micros=0,
        subscription_micros=0,
        purchased_micros=0,
        paid_access=True,
        as_of_ms=0,
        has_data=False,
        from_header=False,
    )

    metadata = metadata_from(agent=SimpleNamespace(_credits_state=credits))

    assert "balance" not in metadata


def test_metadata_omits_unavailable_and_invalid_values():
    metadata = metadata_from(
        model_settings={"model": "", "provider": None},
        turn_usage={"input_tokens": None, "output_tokens": "3"},
        agent=SimpleNamespace(
            session_input_tokens=None,
            session_output_tokens="many",
            session_api_calls=False,
            context_compressor=SimpleNamespace(
                last_prompt_tokens=None, context_length=None
            ),
            _credits_state={
                "remaining_micros": None,
                "paid_access": "yes",
            },
        ),
    )

    assert metadata == {
        "schema": 1,
        "generated_at": GENERATED_AT,
        "latency_ms": 812,
    }

    def assert_no_null_values(value) -> None:
        if isinstance(value, dict):
            for item in value.values():
                assert item is not None
                assert_no_null_values(item)

    assert_no_null_values(metadata)


def test_metadata_drops_long_strings_and_non_finite_numbers():
    metadata = metadata_from(
        model_settings={"model": "m" * 300, "provider": "openai"},
        turn_usage={
            "input_tokens": 1,
            "output_tokens": 2,
            "reasoning_tokens": float("inf"),
        },
        agent=SimpleNamespace(session_estimated_cost_usd=float("nan")),
    )

    assert "model" not in metadata
    assert metadata["provider"] == "openai"
    assert metadata["usage"] == {
        "input_tokens": 1,
        "output_tokens": 2,
        "total_tokens": 3,
    }
    assert "session_usage" not in metadata


def test_metadata_drops_url_like_strings():
    metadata = metadata_from(
        model_settings={
            "model": "https://models.example.com/v1",
            "provider": "openai",
        },
        agent=SimpleNamespace(
            session_cost_source="https://gateway.example.com/usage"
        ),
    )

    assert "model" not in metadata
    assert metadata["provider"] == "openai"
    assert "session_usage" not in metadata


# --------------------------------------------------------------------------- #
# Fakes
# --------------------------------------------------------------------------- #


class FakeSecret:
    def __init__(self, raw: bytes) -> None:
        self.raw = raw

    def to_bytes(self) -> bytes:
        return self.raw

    def public(self) -> str:
        return hashlib.sha256(self.raw).hexdigest()


class FakeBackend:
    def generate(self) -> FakeSecret:
        return FakeSecret(b"\x2a" * transport.SECRET_KEY_BYTES)

    def load(self, raw: bytes) -> FakeSecret:
        return FakeSecret(raw)

    def to_bytes(self, secret: FakeSecret) -> bytes:
        return secret.raw

    def node_id(self, secret: FakeSecret) -> str:
        return secret.public()


class FakeSend:
    def __init__(self) -> None:
        self.chunks: list[bytes] = []
        self.closed = False

    async def write_all(self, data: bytes) -> None:
        self.chunks.append(data)

    async def finish(self) -> None:
        self.closed = True

    def frames(self) -> list[dict]:
        return [json.loads(chunk.decode("utf-8")) for chunk in self.chunks]


class StoppableFakeSend(FakeSend):
    def __init__(self) -> None:
        super().__init__()
        self._stopped = asyncio.Event()

    async def stopped(self) -> None:
        await self._stopped.wait()

    def stop(self) -> None:
        self._stopped.set()


class OneShotRecv:
    def __init__(self, payload: bytes) -> None:
        self.payload: bytes | None = payload

    async def read(self, size_limit: int) -> bytes:
        if self.payload is None:
            return b""
        data, self.payload = self.payload, None
        assert len(data) <= size_limit
        return data


class OneShotBi:
    def __init__(self, send, recv) -> None:
        self._send = send
        self._recv = recv

    def send(self):
        return self._send

    def recv(self):
        return self._recv


class FakeSource:
    def __init__(self, **kwargs) -> None:
        self.__dict__.update(kwargs)


class FakeEvent:
    def __init__(self, **kwargs) -> None:
        self.__dict__.update(kwargs)


class FakeAdapterBase:
    def __init__(self, config, platform) -> None:
        self.config = config
        self.platform = platform
        self.connected = False
        self.submitted: list[FakeEvent] = []

    def _mark_connected(self) -> None:
        self.connected = True

    def _mark_disconnected(self) -> None:
        self.connected = False

    def build_source(self, **kwargs):
        return FakeSource(**kwargs)

    async def handle_message(self, event) -> None:
        self.submitted.append(event)


class CancellationFakeAdapterBase(FakeAdapterBase):
    """Contract-shaped Hermes adapter seams for client-stop cancellation."""

    def __init__(self, config, platform) -> None:
        super().__init__(config, platform)
        self.activity_calls: list[tuple] = []
        self.cancel_processing_calls: list[tuple] = []
        self.processing_starts: list = []
        self.processing_completes: list[tuple] = []

    def _source_session_key(self, source) -> str:
        return "agent:main:iroh:dm:" + source.chat_id

    async def interrupt_session_activity(
        self, session_key, chat_id, metadata=None
    ) -> None:
        self.activity_calls.append((session_key, chat_id, metadata))

    async def cancel_session_processing(
        self, session_key, release_guard=True, discard_pending=True
    ) -> None:
        self.cancel_processing_calls.append(
            (session_key, release_guard, discard_pending)
        )

    async def on_processing_start(self, event) -> None:
        self.processing_starts.append(event)

    async def on_processing_complete(self, event, outcome=None) -> None:
        self.processing_completes.append((event, outcome))


class InterruptAgent:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    def interrupt(
        self,
        message=None,
        *,
        hard_cancel=False,
        tool_reason=None,
        require_generation=None,
    ) -> None:
        self.calls.append(
            {
                "message": message,
                "hard_cancel": hard_cancel,
                "tool_reason": tool_reason,
                "require_generation": require_generation,
            }
        )


class LegacyInterruptAgent:
    def __init__(self) -> None:
        self.calls: list[tuple] = []

    def interrupt(self) -> None:
        self.calls.append(())


async def wait_until(predicate, timeout: float = 2.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("condition was not met in time")


class FakeSendResult:
    def __init__(self, success: bool, message_id=None, error=None) -> None:
        self.success = success
        self.message_id = message_id
        self.error = error

    def __repr__(self) -> str:
        return f"SendResult({self.success}, {self.message_id!r}, {self.error!r})"


class FakeAllowlist(transport.Allowlist):
    def __init__(self, path=None) -> None:
        super().__init__(path=path, env_reader=lambda: "")


def make_service(tmp_path) -> gateway_adapter.ChannelService:
    return gateway_adapter.ChannelService(
        key_store=transport.NodeKeyStore(
            path=tmp_path / "node.key", backend=FakeBackend()
        ),
        allowlist=FakeAllowlist(path=tmp_path / "allowlist.json"),
    )


def make_adapter(tmp_path, base=FakeAdapterBase):
    service = make_service(tmp_path)
    adapter_class = gateway_adapter.build_adapter_class(
        service,
        base,
        "iroh",
        FakeSendResult,
        FakeEvent,
    )
    return adapter_class(None), service


def allow_node_allowlist(tmp_path) -> transport.Allowlist:
    return transport.Allowlist(
        path=tmp_path / "allowlist.json", env_reader=lambda: NODE_A
    )


def make_session(
    tmp_path,
    node_id: str = NODE_A,
    session_id: str = "default",
    negotiated_features: frozenset[str] = frozenset(
        {"generative-ui", "ui-control"}
    ),
):
    send = FakeSend()
    session = transport.StreamSession(
        send,
        node_id=node_id,
        session_id=session_id,
        chat_id=transport.make_chat_id(node_id, session_id),
        negotiated_features=negotiated_features,
    )
    return session, send


async def register_session(adapter, service, session) -> None:
    service.router.reset(session.chat_id)
    await session.start()
    server = type(
        "_FakeServer",
        (),
        {"session_for": lambda self, chat_id: session if chat_id == session.chat_id else None},
    )()
    adapter._server = server


class FakeRunner:
    def __init__(self, agents: dict) -> None:
        self.agents = agents
        self.keys: list[str] = []

    def _session_key_for_source(self, source) -> str:
        self.keys.append(source.chat_id)
        return source.chat_id

    def _peek_session_state(self, key: str):
        return {"turn_agent": self.agents.get(key)}


class MultiSessionServer:
    def __init__(self, sessions) -> None:
        self.sessions = {
            session.chat_id: session for session in sessions
        }

    def session_for(self, chat_id):
        return self.sessions.get(chat_id)


class ProbeAgent:
    """Records unknown attribute reads and rejects credential-style names."""

    FORBIDDEN = {"api_key", "credentials", "access_token", "provider_client"}

    def __init__(self) -> None:
        self.accessed: set[str] = set()
        self.requests: list[str] = []
        self.session_input_tokens = 12
        self.session_output_tokens = 3
        self.session_total_tokens = 15
        self.session_api_calls = 1
        self.context_compressor = SimpleNamespace(
            last_prompt_tokens=120, context_length=1000
        )
        self._credits_state = {"remaining_micros": 1_000_000}

    def __getattr__(self, name: str):
        self.accessed.add(name)
        raise AttributeError(name)


# --------------------------------------------------------------------------- #
# Tool-call frames
# --------------------------------------------------------------------------- #


def tool_agent(*calls, session_id="s1"):
    messages = [
        {"role": "user", "content": "find it"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": call_id,
                    "type": "function",
                    "function": {
                        "name": name,
                        "arguments": json.dumps(arguments),
                    },
                }
                for call_id, name, arguments in calls
            ],
        },
    ]
    return SimpleNamespace(_session_messages=messages, session_id=session_id)


QUERY = "heavy lift project cargo vessel voyage analysis"
PROGRESS = '🔍 Searching the web for "heavy lift project cargo vessel voya..."\n'


async def test_tool_frame_carries_the_full_query_before_the_progress_delta(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_1", "web_search", {"query": QUERY}))}
    )

    await adapter.send(session.chat_id, PROGRESS)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1] == {
        "type": "tool",
        "id": "call_1",
        "name": "web_search",
        "arguments": {"query": QUERY},
    }
    assert frames[2] == {"type": "delta", "content": PROGRESS}


async def test_missing_history_keeps_the_text_stream_unchanged(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner({session.chat_id: SimpleNamespace()})

    await adapter.send(session.chat_id, PROGRESS)

    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]
    assert send.frames()[1] == {"type": "delta", "content": PROGRESS}


async def test_no_live_agent_keeps_the_text_stream_unchanged(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    await adapter.send(session.chat_id, PROGRESS)

    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]


async def test_malformed_tool_arguments_are_ignored(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    agent = SimpleNamespace(
        _session_messages=[
            {"role": "user", "content": "find it"},
            {
                "role": "assistant",
                "tool_calls": [
                    {
                        "id": "call_1",
                        "function": {
                            "name": "web_search",
                            "arguments": "{not valid json",
                        },
                    }
                ],
            },
        ]
    )
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})

    await adapter.send(session.chat_id, PROGRESS)

    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]


async def test_secret_shaped_arguments_are_redacted_and_not_logged(
    tmp_path, caplog
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                (
                    "call_1",
                    "web_search",
                    {"query": QUERY, "api_key": "sk-live-secret-value"},
                )
            )
        }
    )
    caplog.set_level(logging.DEBUG, logger="gateway_adapter")

    await adapter.send(session.chat_id, PROGRESS)

    tool = next(frame for frame in send.frames() if frame["type"] == "tool")
    assert tool["arguments"]["query"] == QUERY
    assert tool["arguments"]["api_key"] == "[redacted]"
    assert "sk-live-secret-value" not in caplog.text


async def test_oversized_arguments_are_bounded_and_marked_truncated(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                (
                    "call_1",
                    "execute_code",
                    {"code": "x" * (transport.MAX_TOOL_FRAME_BYTES * 2)},
                )
            )
        }
    )
    line = "🐍 Running code from " + ("x" * 30) + "...\n"

    await adapter.send(session.chat_id, line)

    tool = next(frame for frame in send.frames() if frame["type"] == "tool")
    assert tool["truncated"] is True
    assert len(transport.encode_frame(tool)) <= transport.MAX_UI_FRAME_BYTES


async def test_present_progress_line_emits_tool_frame(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    arguments = {
        "content": "Choose a result",
        "components": [{"type": "button", "label": "Yes"}],
    }
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_present", "present", arguments))}
    )
    progress = "⚙️ present...\n"

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1] == {
        "type": "tool",
        "id": "call_present",
        "name": "present",
        "mode": "present",
        "arguments": arguments,
    }
    assert frames[2] == {"type": "delta", "content": progress}


async def test_oversized_present_arguments_are_truncated_without_logging_values(
    tmp_path, caplog
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    private_value = "private-ui-value-that-must-never-reach-the-logs"
    arguments = {
        "content": "Presenting a decision",
        "components": [
            {"type": "text", "content": private_value * 200} for _ in range(64)
        ],
    }
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_present", "present", arguments))}
    )
    progress = "⚙️ present...\n"
    caplog.set_level(logging.DEBUG, logger="gateway_adapter")

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    tool = frames[1]
    assert tool["name"] == "present"
    assert tool["arguments"] == {
        "content": "Presenting a decision",
        "components": "[truncated]",
    }
    assert tool["truncated"] is True
    assert len(transport.encode_frame(tool)) <= transport.MAX_UI_FRAME_BYTES
    assert frames[2] == {"type": "delta", "content": progress}
    assert private_value not in caplog.text


async def test_read_file_basename_preview_matches_recorded_path(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    path = "/home/user/project/notes.md"
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                ("call_read", "read_file", {"path": path})
            )
        }
    )
    progress = "📖 Reading notes.md...\n"

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1] == {
        "type": "tool",
        "id": "call_read",
        "name": "read_file",
        "arguments": {"path": path},
    }
    assert frames[2] == {"type": "delta", "content": progress}


@pytest.mark.parametrize("argument_key", ["file", "filepath", "file_path"])
async def test_read_file_basename_preview_accepts_hermes_path_aliases(
    tmp_path, argument_key
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    path = "/home/user/project/notes.md"
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                (
                    "call_read",
                    "read_file",
                    {argument_key: path},
                )
            )
        }
    )

    await adapter.send(session.chat_id, "📖 Reading notes.md...\n")

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1]["id"] == "call_read"
    assert frames[1]["name"] == "read_file"
    assert frames[1]["arguments"] == {argument_key: path}


async def test_read_file_truncated_basename_preview_matches_prefix(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    path = (
        "/home/user/project/"
        "Справочная система для heavy-lift морская документация.md"
    )
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                ("call_read", "read_file", {"path": path})
            )
        }
    )
    progress = "📖 Reading Справочная система для heavy-lift мор...\n"

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1]["id"] == "call_read"
    assert frames[1]["arguments"] == {"path": path}
    assert frames[2] == {"type": "delta", "content": progress}


@pytest.mark.parametrize("line_label", ["L20", "L20-35"])
async def test_read_file_basename_preview_ignores_optional_line_label(
    tmp_path, line_label
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                (
                    "call_read",
                    "read_file",
                    {"path": "/home/user/project/notes.md"},
                )
            )
        }
    )
    progress = f"📖 Reading notes.md {line_label}...\n"

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1]["id"] == "call_read"


async def test_write_file_truncated_path_preview_matches_prefix(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    path = "/home/user/Obsidian Vault/Ideas/big idea.md"
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                ("call_write", "write_file", {"path": path})
            )
        }
    )
    progress = "✍️ Writing /home/user/Obsidian Vault/Ideas/bi...\n"

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1]["id"] == "call_write"
    assert frames[1]["arguments"] == {"path": path}
    assert frames[2] == {"type": "delta", "content": progress}


async def test_read_file_basename_matching_normalizes_path_separators(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                (
                    "call_read",
                    "read_file",
                    {"path": r"C:\Users\me\project\notes.md"},
                )
            )
        }
    )

    await adapter.send(session.chat_id, "📖 Reading notes.md...\n")

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1]["id"] == "call_read"


@pytest.mark.parametrize(
    ("tool_name", "expected_id"),
    [("read_file", "call_read"), ("write_file", "call_write")],
)
async def test_raw_file_tool_name_restricts_the_matching_operation(
    tmp_path, tool_name, expected_id
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    path = "/home/user/project/notes.md"
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                ("call_read", "read_file", {"path": path}),
                ("call_write", "write_file", {"path": path}),
            )
        }
    )
    progress = f'{tool_name}(path="{path}")...\n'

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1]["id"] == expected_id
    assert frames[1]["name"] == tool_name


async def test_reading_label_keeps_generic_matching_for_web_extract(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    url = "https://example.com/articles/heavy-lift-planning"
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                ("call_extract", "web_extract", {"url": url})
            )
        }
    )
    progress = "📖 Reading https://example.com/articles/heavy...\n"

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1]["id"] == "call_extract"
    assert frames[1]["name"] == "web_extract"
    assert frames[1]["arguments"] == {"url": url}


@pytest.mark.parametrize(
    "query",
    [
        "Reading list of heavy lift vessels",
        "write_file incident review",
        "read_file recovery plan",
    ],
)
async def test_non_file_argument_markers_keep_generic_matching(
    tmp_path, query
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_search", "web_search", {"query": query}))}
    )
    progress = f'🔍 Searching the web for "{query}"\n'

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1]["id"] == "call_search"
    assert frames[1]["arguments"] == {"query": query}


async def test_file_tool_name_inside_path_does_not_block_a_read_match(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    path = "/home/user/project/write_file-notes.md"
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_read", "read_file", {"path": path}))}
    )
    progress = "📖 Reading write_file-notes.md...\n"

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1]["id"] == "call_read"
    assert frames[1]["arguments"] == {"path": path}


@pytest.mark.parametrize(
    ("path", "progress"),
    [
        (
            "/home/user/out.md",
            'write_file(path="/home/user/out.md")...\n',
        ),
        (
            "/home/user/out.md",
            'write_file({"path": "/home/user/out.md"})...\n',
        ),
        (
            "/home/user/out.md",
            "write_file(path=/home/user/out.md)...\n",
        ),
        (
            "/home/user/notes (draft).md",
            'write_file(path="/home/user/notes (draft).md")...\n',
        ),
    ],
)
async def test_raw_file_progress_accepts_common_argument_syntaxes(
    tmp_path, path, progress
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_write", "write_file", {"path": path}))}
    )

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta"]
    assert frames[1]["id"] == "call_write"
    assert frames[1]["arguments"] == {"path": path}


async def test_partial_line_is_forwarded_without_waiting_for_newline(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    await adapter.send(session.chat_id, "partial line without newline")

    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]
    assert send.frames()[1] == {
        "type": "delta",
        "content": "partial line without newline",
    }


async def test_split_progress_line_streams_partial_without_waiting_for_newline(
    tmp_path,
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_1", "web_search", {"query": QUERY}))}
    )
    partial = '🔍 Searching the web for "heavy lift project'

    await adapter.send(session.chat_id, partial)
    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]

    await adapter.send(session.chat_id, PROGRESS)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "delta", "delta"]
    assert "".join(
        frame["content"] for frame in frames if frame["type"] == "delta"
    ) == PROGRESS


async def test_incomplete_progress_line_at_finalization_flushes_without_a_frame(
    tmp_path,
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_1", "web_search", {"query": QUERY}))}
    )
    partial = '🔍 Searching the web for "heavy lift project'

    await adapter.send(session.chat_id, partial)
    await adapter.send(
        session.chat_id, partial, metadata={"notify": True}
    )

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "delta", "done"]
    assert frames[1] == {"type": "delta", "content": partial}


async def test_cumulative_progress_edit_does_not_repeat_a_tool_frame(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    first_query = "heavy lift project cargo vessel voyage analysis"
    second_query = "project cargo hold cleaning costs"
    agent = tool_agent(
        ("call_1", "web_search", {"query": first_query}),
        ("call_2", "web_search", {"query": second_query}),
    )
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})
    first_line = '🔍 Searching the web for "heavy lift project cargo vessel voya..."'
    second_line = '🔍 Searching the web for "project cargo hold cleaning costs"'

    await adapter.send(session.chat_id, first_line)
    await adapter.edit_message(
        session.chat_id, "m1", first_line + "\n" + second_line + "\n"
    )

    frames = send.frames()
    tool_frames = [frame for frame in frames if frame["type"] == "tool"]
    assert [frame["id"] for frame in tool_frames] == ["call_1", "call_2"]
    deltas = [frame["content"] for frame in frames if frame["type"] == "delta"]
    assert "".join(deltas) == first_line + "\n" + second_line + "\n"


async def test_duplicate_send_does_not_repeat_a_tool_frame(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_1", "web_search", {"query": QUERY}))}
    )

    await adapter.send(session.chat_id, PROGRESS)
    await adapter.send(session.chat_id, PROGRESS)

    assert [
        frame["id"] for frame in send.frames() if frame["type"] == "tool"
    ] == ["call_1"]
    assert len([frame for frame in send.frames() if frame["type"] == "delta"]) == 1


def test_remember_tool_call_accepts_a_json_object_string():
    service = gateway_adapter.ChannelService()
    arguments = {"path": "/home/user/project/notes.md", "content": "private"}

    service.remember_tool_call(
        "hermes-s1",
        "call_json",
        "write_file",
        json.dumps(arguments),
    )

    pending = service.pending_tool_calls("hermes-s1")
    assert len(pending) == 1
    assert pending[0]["id"] == "call_json"
    assert pending[0]["name"] == "write_file"
    assert pending[0]["arguments"] == arguments


def test_remember_tool_call_keeps_mapping_arguments():
    service = gateway_adapter.ChannelService()
    arguments = {"query": QUERY}

    service.remember_tool_call(
        "hermes-s1", "call_mapping", "web_search", arguments
    )

    pending = service.pending_tool_calls("hermes-s1")
    assert len(pending) == 1
    assert pending[0]["arguments"] == arguments
    assert pending[0]["arguments"] is not arguments


@pytest.mark.parametrize(
    "arguments",
    [
        '{"query": NaN}',
        '{"query": Infinity}',
        '{"query": -Infinity}',
    ],
)
def test_remember_tool_call_rejects_non_finite_json(arguments):
    service = gateway_adapter.ChannelService()

    service.remember_tool_call("hermes-s1", "call_nonfinite", "web_search", arguments)

    assert service.pending_tool_calls("hermes-s1") == []


def test_remember_tool_call_rejects_non_finite_float_mapping():
    service = gateway_adapter.ChannelService()

    service.remember_tool_call(
        "hermes-s1", "call_nonfinite_mapping", "web_search", {"query": float("nan")}
    )

    assert service.pending_tool_calls("hermes-s1") == []


def test_pending_tool_calls_drop_expired_queues(monkeypatch):
    service = gateway_adapter.ChannelService()
    service.remember_tool_call("hermes-s1", "call_old", "web_search", {"query": QUERY})
    monkeypatch.setattr("hermes_channel_common.tool_stream.TOOL_PENDING_TTL", -1.0)

    assert service.pending_tool_calls("hermes-s1") == []
    assert service._pending_tools == {}


def test_history_tool_calls_reparses_only_after_a_change(monkeypatch):
    service = gateway_adapter.ChannelService()
    calls = []
    import hermes_channel_common.tool_stream as tool_stream

    original = tool_stream.recent_tool_calls

    def counting(messages, tool_prefix=""):
        calls.append(messages)
        return original(messages, tool_prefix)

    monkeypatch.setattr(tool_stream, "recent_tool_calls", counting)
    messages = [{"role": "user", "content": "go"}]

    first = service.history_tool_calls("chat", messages)
    second = service.history_tool_calls("chat", messages)
    assert first is second
    assert len(calls) == 1

    messages.append({"role": "assistant", "content": "done"})
    service.history_tool_calls("chat", messages)
    assert len(calls) == 2


def test_tool_call_key_uses_the_id_without_hashing_arguments(monkeypatch):
    def fail(record):
        raise AssertionError("content key must not be computed")

    monkeypatch.setattr(gateway_adapter, "_tool_call_content_key", fail)

    assert gateway_adapter._tool_call_key(
        {"id": "call_1", "name": "web_search", "arguments": {}}
    ) == "id:call_1"


def test_recent_tool_calls_stays_within_the_recent_window():
    messages = [{"role": "user", "content": "old turn"}]
    for index in range(30):
        messages.append(
            {
                "role": "assistant",
                "tool_calls": [
                    {
                        "id": f"call_{index}",
                        "function": {"name": "web_search", "arguments": "{}"},
                    }
                ],
            }
        )

    records = gateway_adapter._recent_tool_calls(messages)

    assert [record["id"] for record in records] == [
        f"call_{index}" for index in range(18, 30)
    ]


def test_remember_tool_call_ignores_recursion_in_json_decode(monkeypatch):
    service = gateway_adapter.ChannelService()

    def raise_recursion(*args, **kwargs):
        raise RecursionError

    monkeypatch.setattr(gateway_adapter.json, "loads", raise_recursion)

    service.remember_tool_call("hermes-s1", "call_deep_json", "web_search", "{}")

    assert service.pending_tool_calls("hermes-s1") == []


def test_remember_tool_call_ignores_recursion_in_argument_digest(monkeypatch):
    service = gateway_adapter.ChannelService()

    def raise_recursion(*args, **kwargs):
        raise RecursionError

    monkeypatch.setattr(gateway_adapter.json, "dumps", raise_recursion)

    service.remember_tool_call(
        "hermes-s1", "call_deep_mapping", "web_search", {"query": QUERY}
    )

    assert service.pending_tool_calls("hermes-s1") == []


def test_tool_call_record_ignores_recursion_in_json_decode(monkeypatch):
    def raise_recursion(*args, **kwargs):
        raise RecursionError

    monkeypatch.setattr(gateway_adapter.json, "loads", raise_recursion)
    record = {
        "id": "call_deep_history",
        "function": {"name": "web_search", "arguments": "{}"},
    }

    assert gateway_adapter._tool_call_record(record) is None


async def test_pre_tool_call_capture_covers_stale_agent_history(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    agent = SimpleNamespace(session_id="hermes-s1")
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})
    service.remember_tool_call(
        "hermes-s1", "call_1", "web_search", {"query": QUERY}
    )

    await adapter.send(session.chat_id, PROGRESS)

    tool = next(frame for frame in send.frames() if frame["type"] == "tool")
    assert tool["id"] == "call_1"
    assert tool["arguments"] == {"query": QUERY}
    assert service.pending_tool_calls("hermes-s1") == []


async def test_duplicate_read_basenames_are_ambiguous(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                ("call_one", "read_file", {"path": "/one/notes.md"}),
                ("call_two", "read_file", {"path": "/two/notes.md"}),
            )
        }
    )
    progress = "📖 Reading notes.md...\n"

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "delta"]
    assert frames[1] == {"type": "delta", "content": progress}


async def test_shared_truncated_write_path_prefix_is_ambiguous(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                (
                    "call_one",
                    "write_file",
                    {"path": "/home/user/Obsidian Vault/Ideas/big idea.md"},
                ),
                (
                    "call_two",
                    "write_file",
                    {"path": "/home/user/Obsidian Vault/Ideas/bigger plan.md"},
                ),
            )
        }
    )
    progress = "✍️ Writing /home/user/Obsidian Vault/Ideas/bi...\n"

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "delta"]
    assert frames[1] == {"type": "delta", "content": progress}


async def test_untruncated_partial_read_basename_does_not_match(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                ("call_read", "read_file", {"path": "/one/notes.md.backup"})
            )
        }
    )
    progress = "📖 Reading notes.md\n"

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "delta"]
    assert frames[1] == {"type": "delta", "content": progress}


async def test_write_file_content_cannot_supply_a_progress_selector(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                (
                    "call_write",
                    "write_file",
                    {
                        "path": "/home/user/actual.md",
                        "content": "📖 Reading notes.md...\n",
                    },
                )
            )
        }
    )
    progress = "📖 Reading notes.md...\n"

    await adapter.send(session.chat_id, progress)

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "delta"]
    assert frames[1] == {"type": "delta", "content": progress}


async def test_ambiguous_matches_are_skipped(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                ("call_1", "web_search", {"query": QUERY}),
                ("call_2", "web_search", {"query": QUERY + " extended"}),
            )
        }
    )

    await adapter.send(session.chat_id, PROGRESS)

    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]


async def test_final_answer_without_a_progress_line_sends_no_tool_frame(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_1", "web_search", {"query": QUERY}))}
    )

    await adapter.send(
        session.chat_id, "Here is the answer", metadata={"notify": True}
    )

    assert [frame["type"] for frame in send.frames()] == ["start", "delta", "done"]
    assert "tool" not in [frame["type"] for frame in send.frames()]


async def test_final_delivery_with_new_progress_emits_tool_before_delta(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_1", "web_search", {"query": QUERY}))}
    )

    await adapter.send(
        session.chat_id, PROGRESS, metadata={"notify": True}
    )

    frames = send.frames()
    assert [frame["type"] for frame in frames] == [
        "start",
        "tool",
        "delta",
        "done",
    ]
    assert frames[1]["id"] == "call_1"
    assert frames[1]["arguments"] == {"query": QUERY}
    assert frames[2] == {"type": "delta", "content": PROGRESS}


async def test_progress_repeated_in_final_edit_announces_once(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_1", "web_search", {"query": QUERY}))}
    )

    await adapter.send(session.chat_id, PROGRESS)
    await adapter.edit_message(
        session.chat_id, "m2", PROGRESS, finalize=True
    )

    frames = send.frames()
    assert [frame["type"] for frame in frames] == ["start", "tool", "delta", "done"]
    assert [frame["id"] for frame in frames if frame["type"] == "tool"] == [
        "call_1"
    ]
    deltas = [frame["content"] for frame in frames if frame["type"] == "delta"]
    assert deltas == [PROGRESS]


async def test_turn_end_forgets_a_capture_from_the_previous_turn(tmp_path):
    adapter, service = make_adapter(tmp_path)
    first, _first_send = make_session(tmp_path)
    await register_session(adapter, service, first)
    service.bind_ui_session(first, "s1")
    service.remember_tool_call("s1", "call_1", "web_search", {"query": QUERY})
    assert [record["id"] for record in service.pending_tool_calls("s1")] == [
        "call_1"
    ]

    # Turn 1 ends: the capture is keyed by the Hermes session id, which the
    # stream-end path must resolve before it drops the alias.
    adapter.gateway_runner = FakeRunner({first.chat_id: tool_agent()})
    await adapter.edit_message(first.chat_id, "m1", "done", finalize=True)

    assert service.pending_tool_calls("s1") == []

    # Turn 2 replays the same progress line on a fresh stream for the same chat:
    # the ended turn's call must not be announced again.
    second, second_send = make_session(tmp_path)
    await register_session(adapter, service, second)
    adapter.gateway_runner = FakeRunner({second.chat_id: tool_agent()})

    await adapter.send(second.chat_id, PROGRESS)

    assert [frame["type"] for frame in second_send.frames()] == [
        "start",
        "delta",
    ]


@pytest.mark.parametrize(
    "arguments",
    [
        '{"query":"sk-live-secret-value", broken',        '["sk-live-secret-value"]',
        '"sk-live-secret-value"',
        "null",
        ["sk-live-secret-value"],
        "sk-live-secret-value",
        None,
    ],
)
async def test_invalid_hook_arguments_are_ignored_without_logging_or_text_changes(
    tmp_path, caplog, arguments
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: SimpleNamespace(session_id="hermes-s1")}
    )
    caplog.set_level(logging.DEBUG, logger="gateway_adapter")

    service.remember_tool_call(
        "hermes-s1", "call_1", "web_search", arguments
    )
    await adapter.send(session.chat_id, PROGRESS)

    assert service.pending_tool_calls("hermes-s1") == []
    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]
    assert send.frames()[1] == {"type": "delta", "content": PROGRESS}
    assert "sk-live-secret-value" not in caplog.text
    assert "hermes-s1" not in caplog.text


async def test_end_to_end_file_progress_is_ordered_deduplicated_and_session_isolated(
    tmp_path,
):
    adapter, service = make_adapter(tmp_path)
    first, first_send = make_session(tmp_path, session_id="first")
    second, second_send = make_session(tmp_path, session_id="second")
    for session in (first, second):
        service.router.reset(session.chat_id)
        await session.start()
    adapter._server = MultiSessionServer([first, second])
    read_path = (
        "/home/user/Obsidian Vault/Notes/"
        "Справочная система для heavy-lift морская документация.md"
    )
    write_path = "/home/user/Obsidian Vault/Ideas/big project plan.md"
    adapter.gateway_runner = FakeRunner(
        {
            first.chat_id: tool_agent(
                ("first-read", "read_file", {"path": read_path}),
                (
                    "first-write",
                    "write_file",
                    {"path": write_path, "content": "private file body"},
                ),
                session_id="first-agent",
            ),
            second.chat_id: tool_agent(
                ("second-read", "read_file", {"path": read_path}),
                (
                    "second-write",
                    "write_file",
                    {"path": write_path, "content": "other private body"},
                ),
                session_id="second-agent",
            ),
        }
    )
    read_line = "📖 Reading Справочная система для heavy-lift мор...\n"
    write_line = "✍️ Writing /home/user/Obsidian Vault/Ideas/bi...\n"
    first_content = read_line + write_line

    await adapter.send(first.chat_id, read_line)
    await adapter.send(second.chat_id, read_line)
    await adapter.send(first.chat_id, first_content)
    await adapter.send(second.chat_id, first_content)
    await adapter.send(first.chat_id, first_content)
    await adapter.edit_message(first.chat_id, "m1", first_content)
    await adapter.edit_message(second.chat_id, "m2", first_content)
    await adapter.edit_message(first.chat_id, "m1", first_content, finalize=True)
    await adapter.edit_message(second.chat_id, "m2", first_content, finalize=True)

    for send, read_id, write_id in (
        (first_send, "first-read", "first-write"),
        (second_send, "second-read", "second-write"),
    ):
        frames = send.frames()
        assert [frame["type"] for frame in frames] == [
            "start",
            "tool",
            "delta",
            "tool",
            "delta",
            "done",
        ]
        assert frames[1]["id"] == read_id
        assert frames[1]["arguments"] == {"path": read_path}
        assert frames[2] == {"type": "delta", "content": read_line}
        assert frames[3]["id"] == write_id
        assert frames[3]["arguments"]["path"] == write_path
        assert frames[4] == {"type": "delta", "content": write_line}
        assert "".join(
            frame["content"] for frame in frames if frame["type"] == "delta"
        ) == read_line + write_line


async def test_concurrent_sessions_announce_only_their_own_tools(tmp_path):
    adapter, service = make_adapter(tmp_path)
    first, first_send = make_session(tmp_path, session_id="first")
    second, second_send = make_session(tmp_path, session_id="second")
    for session in (first, second):
        service.router.reset(session.chat_id)
        await session.start()
    adapter._server = MultiSessionServer([first, second])
    first_query = "first heavy lift voyage analysis"
    second_query = "second port congestion analysis"
    adapter.gateway_runner = FakeRunner(
        {
            first.chat_id: tool_agent(
                ("call_1", "web_search", {"query": first_query})
            ),
            second.chat_id: tool_agent(
                ("call_2", "web_search", {"query": second_query})
            ),
        }
    )

    await adapter.send(
        first.chat_id, '🔍 Searching the web for "first heavy lift voyage a..."\n'
    )
    await adapter.send(
        second.chat_id,
        '🔍 Searching the web for "second port congestion analy..."\n',
    )

    first_tool = next(f for f in first_send.frames() if f["type"] == "tool")
    second_tool = next(f for f in second_send.frames() if f["type"] == "tool")
    assert first_tool["arguments"] == {"query": first_query}
    assert second_tool["arguments"] == {"query": second_query}


async def test_malformed_send_metadata_does_not_break_delivery(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    result = await adapter.send(session.chat_id, "hello\n", metadata="not-a-dict")

    assert result.success is True
    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]
    assert send.frames()[-1] == {"type": "delta", "content": "hello\n"}


async def test_tool_frame_collection_failure_keeps_the_text_stream(
    tmp_path, monkeypatch
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    def fail(*args, **kwargs):
        raise RuntimeError("unexpected history shape")

    monkeypatch.setattr(gateway_adapter, "collect_tool_frames", fail)

    await adapter.send(session.chat_id, PROGRESS)

    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]
    assert send.frames()[-1] == {"type": "delta", "content": PROGRESS}


@pytest.mark.parametrize(
    "arguments",
    [
        {"token": "abc", "nested": {"client_secret": "xyz"}},
        {"password": "p", "query": QUERY},
        {"authorization": "Bearer abc", "command": "ls"},
    ],
)
def test_bounded_arguments_redact_secret_shaped_keys(arguments):
    bounded, _truncated = gateway_adapter._bound_tool_arguments(arguments)

    encoded = json.dumps(bounded)
    assert "[redacted]" in encoded
    for key in ("token", "password", "authorization"):
        if key in arguments:
            assert bounded[key] == "[redacted]"
    nested = bounded.get("nested")
    if isinstance(nested, dict) and "client_secret" in nested:
        assert nested["client_secret"] == "[redacted]"


def test_secret_key_redaction_marks_arguments_truncated():
    bounded, truncated = gateway_adapter._bound_tool_arguments(
        {"api_key": "private-value"}
    )

    assert bounded == {"api_key": "[redacted]"}
    assert truncated is True


def test_bounded_arguments_drop_unsupported_values():
    bounded, truncated = gateway_adapter._bound_tool_arguments(
        {"query": QUERY, "handle": object()}
    )

    assert bounded == {"query": QUERY, "handle": "[unsupported]"}
    assert truncated is True


def test_bounded_arguments_omit_payload_shaped_keys():
    bounded, truncated = gateway_adapter._bound_tool_arguments(
        {"path": "notes.txt", "content": "secret file body", "query": QUERY}
    )

    assert bounded["path"] == "notes.txt"
    assert bounded["query"] == QUERY
    assert bounded["content"] == "[omitted]"
    assert truncated is True


def test_bounded_arguments_redact_inline_secret_values():
    bounded, truncated = gateway_adapter._bound_tool_arguments(
        {"query": "look up api_key=sk-live-1234567890 and report"}
    )

    encoded = json.dumps(bounded)
    assert "sk-live-1234567890" not in encoded
    assert "[redacted]" in encoded
    assert truncated is True


def test_present_arguments_keep_nested_component_payloads():
    arguments = {
        "content": "Choose a result",
        "components": [
            {
                "type": "card",
                "children": [
                    {
                        "type": "chart",
                        "props": {
                            "content": "Scores",
                            "data": [{"label": "A", "value": 2}],
                            "patch": {"series": [1, 2]},
                        },
                    }
                ],
            }
        ],
    }

    bounded, truncated = gateway_adapter._bound_tool_arguments(
        arguments, "present"
    )

    assert bounded == arguments
    assert truncated is False


def test_present_combined_overflow_preserves_component_tree():
    components = [{"type": "text", "content": "component stays" * 500}]
    arguments = {"content": "x" * (260 * 1024), "components": components}

    bounded, truncated = gateway_adapter._bound_tool_arguments(
        arguments, "present"
    )

    assert bounded["components"] == components
    assert bounded["content"] == "x" * (200 * 1024) + "…"
    assert truncated is True
    assert gateway_adapter._json_size(bounded) <= gateway_adapter.TOOL_ARG_UI_MAX_BYTES


@pytest.mark.parametrize("wrappers,truncated", [(13, False), (14, True)])
def test_present_arguments_bound_tree_depth(wrappers, truncated):
    node = {"content": "leaf"}
    for _ in range(wrappers):
        node = {"props": node}
    arguments = {"components": [node]}

    bounded, marked = gateway_adapter._bound_tool_arguments(
        arguments, "present"
    )

    assert marked is truncated
    if truncated:
        assert "[truncated]" in json.dumps(bounded)
    else:
        assert bounded == arguments


@pytest.mark.parametrize(
    "length,truncated",
    [(200 * 1024, False), (200 * 1024 + 1, True)],
)
def test_present_arguments_bound_component_strings(length, truncated):
    text = "x" * length
    arguments = {"components": [{"content": text}]}

    bounded, marked = gateway_adapter._bound_tool_arguments(
        arguments, "present"
    )

    result = bounded["components"][0]["content"]
    assert marked is truncated
    if truncated:
        assert result == "x" * (200 * 1024) + "…"
    else:
        assert result == text


@pytest.mark.parametrize("count,truncated", [(256, False), (257, True)])
def test_present_arguments_bound_component_keys(count, truncated):
    props = {f"field_{index}": index for index in range(count)}
    arguments = {"components": [{"props": props}]}

    bounded, marked = gateway_adapter._bound_tool_arguments(
        arguments, "present"
    )

    result = bounded["components"][0]["props"]
    assert marked is truncated
    assert len(result) == min(count, 256)


@pytest.mark.parametrize("count,truncated", [(256, False), (257, True)])
def test_present_arguments_bound_component_items(count, truncated):
    arguments = {
        "components": [
            {"type": "text", "content": "item"} for _ in range(count)
        ]
    }

    bounded, marked = gateway_adapter._bound_tool_arguments(
        arguments, "present"
    )

    assert marked is truncated
    assert len(bounded["components"]) == min(count, 256)


def test_present_arguments_enforce_total_encoded_limit():
    arguments = {
        "components": [
            {"type": "text", "content": "x" * 5000} for _ in range(256)
        ]
    }

    bounded, truncated = gateway_adapter._bound_tool_arguments(
        arguments, "present"
    )

    assert bounded == {"components": "[truncated]"}
    assert truncated is True
    assert gateway_adapter._json_size(bounded) <= gateway_adapter.TOOL_ARG_UI_MAX_BYTES


def test_present_arguments_redact_secret_keys_and_values():
    secret = "sk-live-1234567890"
    arguments = {
        "content": "Choose",
        "components": [
            {
                "type": "chart",
                "data": [{"label": secret, "api_key": "private-key"}],
                "patch": {"note": f"token={secret}"},
            }
        ],
    }

    bounded, truncated = gateway_adapter._bound_tool_arguments(
        arguments, "present"
    )

    encoded = json.dumps(bounded)
    assert bounded["content"] == "Choose"
    assert bounded["components"][0]["data"][0]["label"] == "[redacted]"
    assert bounded["components"][0]["data"][0]["api_key"] == "[redacted]"
    assert bounded["components"][0]["patch"]["note"] == "[redacted]"
    assert secret not in encoded
    assert "private-key" not in encoded
    assert truncated is True


# --------------------------------------------------------------------------- #
# Content-free tool correlation diagnostics
# --------------------------------------------------------------------------- #


TOOL_FRAME_DEBUG_PREFIX = "iroh tool-frames debug:"


def tool_frame_debug_messages(caplog) -> str:
    return "\n".join(
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith(TOOL_FRAME_DEBUG_PREFIX)
    )


@pytest.mark.parametrize("flag_value", [None, "", "0", "false", "no", "off"])
def test_tool_frame_diagnostics_require_explicit_enablement(
    monkeypatch, caplog, flag_value
):
    if flag_value is None:
        monkeypatch.delenv("HERMES_IROH_DEBUG_TOOL_FRAMES", raising=False)
    else:
        monkeypatch.setenv("HERMES_IROH_DEBUG_TOOL_FRAMES", flag_value)
    service = gateway_adapter.ChannelService()

    with caplog.at_level(logging.DEBUG, logger="gateway_adapter"):
        service.remember_tool_call(
            "raw-hermes-session-private",
            "call_private",
            "web_search",
            {"query": QUERY},
        )
        router = gateway_adapter.ResponseRouter()
        assert router.consume("raw-chat-private", "partial progress") == ""

    assert tool_frame_debug_messages(caplog) == ""


def test_disabled_diagnostics_do_not_hash_identifiers(monkeypatch):
    monkeypatch.delenv("HERMES_IROH_DEBUG_TOOL_FRAMES", raising=False)

    def fail(*args, **kwargs):
        raise AssertionError("diagnostics must not hash while disabled")

    monkeypatch.setattr(gateway_adapter.hashlib, "sha256", fail)

    assert gateway_adapter._diagnostic_stream("raw-chat-private") == "-"
    assert gateway_adapter._diagnostic_identifier("call_private") == "-"


async def test_enabled_tool_frame_diagnostics_are_content_free(
    tmp_path, monkeypatch, caplog
):
    monkeypatch.setenv("HERMES_IROH_DEBUG_TOOL_FRAMES", "1")
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    raw_session_id = "raw-hermes-session-private"
    recorded_path = "/home/alice/private-vault/notes.md"
    file_body = "top-secret-file-body"
    credential = "sk-live-private-credential"
    progress = "✍️ Writing /home/alice/private-vault/not...\n"
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: SimpleNamespace(session_id=raw_session_id)}
    )

    with caplog.at_level(logging.DEBUG, logger="gateway_adapter"):
        service.remember_tool_call(
            raw_session_id,
            "call_private",
            "write_file",
            {
                "path": recorded_path,
                "content": file_body,
                "api_key": credential,
            },
        )
        await adapter.send(
            session.chat_id, progress, metadata={"notify": True}
        )

    debug = tool_frame_debug_messages(caplog)
    for expected in (
        "event=hook_capture",
        "status=accepted",
        "argument_type=mapping",
        "call_id=call_private",
        "tool_name=write_file",
        "event=router_buffer",
        "event=candidate_select",
        "pending=1",
        "history=0",
        "candidates=1",
        "matches=1",
        "reason=matched",
        "event=frame_prepare",
        "status=prepared",
        "event=final_delivery",
        "frames=1",
    ):
        assert expected in debug
    for sensitive in (
        progress,
        recorded_path,
        "private-vault",
        file_body,
        credential,
        "api_key",
        "content",
        raw_session_id,
        session.chat_id,
        session.node_id,
    ):
        assert sensitive not in debug
    assert [frame["type"] for frame in send.frames()] == [
        "start",
        "tool",
        "delta",
        "done",
    ]


async def test_enabled_diagnostics_explain_ambiguous_candidates(
    tmp_path, monkeypatch, caplog
):
    monkeypatch.setenv("HERMES_IROH_DEBUG_TOOL_FRAMES", "true")
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    first_path = "/one/private/notes.md"
    second_path = "/two/private/notes.md"
    progress = "📖 Reading notes.md...\n"
    adapter.gateway_runner = FakeRunner(
        {
            session.chat_id: tool_agent(
                ("call_one", "read_file", {"path": first_path}),
                ("call_two", "read_file", {"path": second_path}),
            )
        }
    )

    with caplog.at_level(logging.DEBUG, logger="gateway_adapter"):
        await adapter.send(session.chat_id, progress)

    debug = tool_frame_debug_messages(caplog)
    for expected in (
        "event=candidate_select",
        "pending=0",
        "history=2",
        "candidates=2",
        "matches=2",
        "reason=ambiguous",
        "call_id=call_one",
        "call_id=call_two",
        "tool_name=read_file",
    ):
        assert expected in debug
    for sensitive in (progress, first_path, second_path, session.chat_id):
        assert sensitive not in debug
    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]


async def test_enabled_diagnostics_explain_missing_records(
    tmp_path, monkeypatch, caplog
):
    monkeypatch.setenv("HERMES_IROH_DEBUG_TOOL_FRAMES", "yes")
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    raw_session_id = "raw-hermes-session-private"
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: SimpleNamespace(session_id=raw_session_id)}
    )

    with caplog.at_level(logging.DEBUG, logger="gateway_adapter"):
        await adapter.send(session.chat_id, PROGRESS)

    debug = tool_frame_debug_messages(caplog)
    for expected in (
        "event=candidate_select",
        "pending=0",
        "history=0",
        "candidates=0",
        "matches=0",
        "reason=no_records",
    ):
        assert expected in debug
    for sensitive in (PROGRESS, raw_session_id, session.chat_id, session.node_id):
        assert sensitive not in debug


def test_enabled_diagnostics_reject_hook_values_without_logging_them(
    monkeypatch, caplog
):
    monkeypatch.setenv("HERMES_IROH_DEBUG_TOOL_FRAMES", "on")
    service = gateway_adapter.ChannelService()
    raw_session_id = "raw-hermes-session-private"
    malformed = '{"api_key":"sk-live-private-credential"'

    with caplog.at_level(logging.DEBUG, logger="gateway_adapter"):
        service.remember_tool_call(
            raw_session_id, "call_private", "web_search", malformed
        )

    debug = tool_frame_debug_messages(caplog)
    assert "event=hook_capture" in debug
    assert "status=rejected" in debug
    assert "reason=invalid_arguments" in debug
    assert "argument_type=str" in debug
    assert malformed not in debug
    assert "sk-live-private-credential" not in debug
    assert "api_key" not in debug
    assert raw_session_id not in debug


def test_enabled_diagnostics_hash_session_bearing_call_ids(
    monkeypatch, caplog
):
    monkeypatch.setenv("HERMES_IROH_DEBUG_TOOL_FRAMES", "1")
    service = gateway_adapter.ChannelService()
    raw_session_id = "a" * 64

    with caplog.at_level(logging.DEBUG, logger="gateway_adapter"):
        service.remember_tool_call(
            raw_session_id, raw_session_id, "web_search", {"query": QUERY}
        )

    debug = tool_frame_debug_messages(caplog)
    assert "call_id=" in debug
    assert raw_session_id not in debug


def test_enabled_diagnostics_redact_sensitive_tool_names(monkeypatch, caplog):
    monkeypatch.setenv("HERMES_IROH_DEBUG_TOOL_FRAMES", "1")
    service = gateway_adapter.ChannelService()
    raw_session_id = "raw-hermes-session-private"
    sensitive_name = "/home/alice/private/sk-live-private-credential"

    with caplog.at_level(logging.DEBUG, logger="gateway_adapter"):
        service.remember_tool_call(
            raw_session_id, "call_private", sensitive_name, {"query": QUERY}
        )

    debug = tool_frame_debug_messages(caplog)
    assert "tool_name=" in debug
    assert sensitive_name not in debug
    assert "/home/alice/private" not in debug
    assert "sk-live-private-credential" not in debug


async def test_enabled_diagnostics_distinguish_announced_matches_from_no_match(
    tmp_path, monkeypatch, caplog
):
    monkeypatch.setenv("HERMES_IROH_DEBUG_TOOL_FRAMES", "1")
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path, session_id="first")
    service.router.reset(session.chat_id)
    await session.start()
    adapter._server = MultiSessionServer([session])
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: SimpleNamespace(session_id="hermes-s1")}
    )
    service.remember_tool_call(
        "hermes-s1", "call_announced", "web_search", {"query": QUERY}
    )
    pending = service.pending_tool_calls("hermes-s1")
    key = gateway_adapter._tool_call_key(pending[0])
    assert service.mark_tool_announced(session.chat_id, key) is True

    with caplog.at_level(logging.DEBUG, logger="gateway_adapter"):
        await adapter.send(session.chat_id, PROGRESS)
        await adapter.send(
            session.chat_id,
            '🔍 Searching the web for "unrelated announcement..."\n',
        )

    debug = tool_frame_debug_messages(caplog)
    assert debug.count("reason=already_announced") == 1
    assert debug.count("reason=no_match") == 1


async def test_enabled_diagnostics_explain_frame_preparation_failure(
    tmp_path, monkeypatch, caplog
):
    monkeypatch.setenv("HERMES_IROH_DEBUG_TOOL_FRAMES", "1")
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    adapter.gateway_runner = FakeRunner(
        {session.chat_id: tool_agent(("call_1", "web_search", {"query": QUERY}))}
    )
    monkeypatch.setattr(
        gateway_adapter,
        "_bound_tool_arguments",
        lambda arguments, tool_name="": None,
    )

    with caplog.at_level(logging.DEBUG, logger="gateway_adapter"):
        await adapter.send(session.chat_id, PROGRESS)

    debug = tool_frame_debug_messages(caplog)
    assert "event=frame_prepare" in debug
    assert "status=skipped" in debug
    assert "reason=invalid_arguments" in debug
    assert "call_id=call_1" in debug
    assert QUERY not in debug
    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]


# --------------------------------------------------------------------------- #
# Adapter connect / disconnect
# --------------------------------------------------------------------------- #


async def test_connect_starts_the_service_and_marks_connected(
    tmp_path, monkeypatch
):
    adapter, service = make_adapter(tmp_path)

    class StubServer:
        running = True
        ticket = "ticket-value"
        relay = None

        def set_prompt_handler(self, handler):
            self.handler = handler

        async def stop(self):
            self.running = False

    stub = StubServer()

    async def fake_start():
        service.server = stub
        return stub

    monkeypatch.setattr(service, "start", fake_start)

    assert await adapter.connect() is True
    assert adapter.connected is True
    assert hasattr(stub, "handler")


async def test_connect_returns_false_when_start_fails(tmp_path, monkeypatch):
    adapter, service = make_adapter(tmp_path)

    async def failing_start():
        raise transport.TransportError("bind failed")

    monkeypatch.setattr(service, "start", failing_start)

    assert await adapter.connect() is False
    assert adapter.connected is False


async def test_connect_failure_logs_class_and_next_action(
    tmp_path, monkeypatch, caplog
):
    adapter, service = make_adapter(tmp_path)

    class BindFailure(Exception):
        pass

    async def failing_start():
        raise BindFailure("bind failed")

    monkeypatch.setattr(service, "start", failing_start)

    with caplog.at_level(logging.ERROR):
        assert await adapter.connect() is False

    message = caplog.text
    assert "BindFailure" in message
    assert "bind failed" in message
    assert "/iroh_info" in message
    assert "gateway.platforms.iroh.enabled=true" in message
    assert "outside" in message
    assert NODE_A not in message
    assert "allowlist" not in message.lower()


async def test_connect_failure_log_names_invalid_relay_entry_without_the_value(
    tmp_path, monkeypatch, caplog
):
    adapter, service = make_adapter(tmp_path)
    bad_value = "ftp://relay.example.com"

    async def failing_start():
        try:
            transport.parse_relay_setting(bad_value)
        except transport.RelayConfigError as exc:
            raise exc from None

    monkeypatch.setattr(service, "start", failing_start)

    with caplog.at_level(logging.ERROR):
        assert await adapter.connect() is False

    assert "RelayConfigError" in caplog.text
    assert "entry 1 must use the http or https scheme" in caplog.text
    assert bad_value not in caplog.text


async def test_disconnect_is_idempotent(tmp_path, monkeypatch):
    adapter, service = make_adapter(tmp_path)
    stops = {"count": 0}

    class StubServer:
        running = True
        ticket = None
        relay = None

        def set_prompt_handler(self, handler):
            pass

    async def fake_start():
        service.server = StubServer()
        return service.server

    async def fake_stop():
        stops["count"] += 1
        service.server = None

    monkeypatch.setattr(service, "start", fake_start)
    monkeypatch.setattr(service, "stop", fake_stop)

    await adapter.connect()
    await adapter.disconnect()
    await adapter.disconnect()

    assert stops["count"] == 2
    assert adapter.connected is False
    assert adapter._server is None


# --------------------------------------------------------------------------- #
# Prompt submission
# --------------------------------------------------------------------------- #


async def test_attachment_staging_is_sequential_and_preserves_metadata(monkeypatch):
    calls = []
    events = []

    async def stage(kind, data, filename, mime_type=None, default_kind=None):
        events.append(("start", filename))
        assert len([event for event in events if event[0] == "start"]) == len(
            [event for event in events if event[0] == "end"]
        ) + 1
        await asyncio.sleep(0)
        if kind == "image":
            calls.append((kind, data, filename, mime_type, default_kind))
        else:
            calls.append((kind, data, filename))
        events.append(("end", filename))

    async def cache_media(data, *, filename, mime_type, default_kind):
        await stage("image", data, filename, mime_type, default_kind)
        return SimpleNamespace(path=f"/cache/{filename}")

    async def cache_document(data, *, filename):
        await stage("document", data, filename)
        return f"/cache/{filename}"

    base = type(sys)("gateway.platforms.base")
    base.cache_media_bytes_async = cache_media
    base.cache_document_from_bytes_async = cache_document
    monkeypatch.setitem(sys.modules, "gateway.platforms.base", base)
    files = [
        ("image.png", "image/png", b"png"),
        ("photo.jpeg", "image/jpeg", b"jpeg"),
        ("loop.gif", "image/gif", b"gif"),
        ("still.webp", "image/webp", b"webp"),
        ("report.pdf", "application/pdf", b"pdf"),
        ("voice.mp3", "audio/mpeg", b"mp3"),
        ("clip.mp4", "video/mp4", b"mp4"),
        ("vector.svg", "image/svg+xml", b"svg"),
    ]
    names = [name for name, _, _ in files]
    attachments = tuple(
        transport.AttachmentData(
            metadata=transport.Attachment(
                id=f"a{index}",
                name=name,
                mime=mime,
                size=len(data),
            ),
            data=data,
        )
        for index, (name, mime, data) in enumerate(files)
    )

    staged = await gateway_adapter._stage_attachments(attachments)

    assert calls == [
        ("image", b"png", "image.png", "image/png", "image"),
        ("image", b"jpeg", "photo.jpeg", "image/jpeg", "image"),
        ("image", b"gif", "loop.gif", "image/gif", "image"),
        ("image", b"webp", "still.webp", "image/webp", "image"),
        ("document", b"pdf", "report.pdf"),
        ("document", b"mp3", "voice.mp3"),
        ("document", b"mp4", "clip.mp4"),
        ("document", b"svg", "vector.svg"),
    ]
    assert events == [
        (action, name) for name in names for action in ("start", "end")
    ]
    assert staged == tuple(f"/cache/{name}" for name in names)


async def test_attachment_prompt_builds_one_event_with_ordered_media(
    tmp_path, monkeypatch
):
    async def cache_media(data, *, filename, mime_type, default_kind):
        return SimpleNamespace(path=f"/cache/{filename}", media_type=mime_type)

    async def cache_document(data, *, filename):
        return f"/cache/{filename}"

    base = type(sys)("gateway.platforms.base")
    base.cache_media_bytes_async = cache_media
    base.cache_document_from_bytes_async = cache_document
    base.MessageType = FakeMessageType
    monkeypatch.setitem(sys.modules, "gateway.platforms.base", base)
    attachments = tuple(
        transport.AttachmentData(
            metadata=transport.Attachment(
                id=attachment_id,
                name=name,
                mime=mime,
                size=len(data),
            ),
            data=data,
        )
        for attachment_id, name, mime, data in [
            ("image", "diagram.png", "image/png", b"png"),
            ("document", "notes.pdf", "application/pdf", b"pdf"),
        ]
    )
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path, session_id="media")
    await register_session(adapter, service, session)
    handler = gateway_adapter.build_prompt_handler(service, adapter, FakeEvent)

    await handler(session, "review these", attachments)

    assert len(adapter.submitted) == 1
    event = adapter.submitted[0]
    assert event.text == "review these"
    assert event.source.chat_id == f"{NODE_A}:media"
    assert event.media_urls == ["/cache/diagram.png", "/cache/notes.pdf"]
    assert event.media_types == ["image/png", "application/pdf"]
    assert event.media_filenames == ["diagram.png", "notes.pdf"]
    assert event.message_type is FakeMessageType.TEXT
    assert event.media_text_inlined == []
    assert isinstance(event.media_text_inlined, list)
    assert [frame["type"] for frame in send.frames()] == ["start"]


async def test_attachment_only_prompt_builds_one_empty_text_media_event(
    tmp_path, monkeypatch
):
    async def cache_media(data, *, filename, mime_type, default_kind):
        return SimpleNamespace(path="/cache/photo.webp", media_type=mime_type)

    base = type(sys)("gateway.platforms.base")
    base.cache_media_bytes_async = cache_media
    base.MessageType = FakeMessageType
    monkeypatch.setitem(sys.modules, "gateway.platforms.base", base)
    attachment = transport.AttachmentData(
        metadata=transport.Attachment(
            id="photo", name="photo.webp", mime="image/webp", size=5
        ),
        data=b"webp",
    )
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    handler = gateway_adapter.build_prompt_handler(service, adapter, FakeEvent)

    await handler(session, "", (attachment,))

    assert len(adapter.submitted) == 1
    event = adapter.submitted[0]
    assert event.text == ""
    assert event.media_urls == ["/cache/photo.webp"]
    assert event.media_types == ["image/webp"]
    assert event.media_filenames == ["photo.webp"]
    assert event.message_type is FakeMessageType.TEXT
    assert event.media_text_inlined == []
    assert isinstance(event.media_text_inlined, list)
    assert [frame["type"] for frame in send.frames()] == ["start"]


@pytest.mark.parametrize("fail_at", [0, 1], ids=["first-file", "later-file"])
@pytest.mark.parametrize(
    "failure",
    [
        None,
        ValueError("inbound media limit"),
        OSError("cache I/O failure"),
        RuntimeError("secret-file-contents"),
    ],
    ids=["invalid-media", "media-limit", "cache-io", "unexpected"],
)
async def test_attachment_staging_failure_is_all_or_nothing(
    tmp_path, monkeypatch, caplog, fail_at, failure
):
    caplog.set_level(logging.DEBUG, logger="gateway_adapter")
    cached = []

    async def cache_media(data, *, filename, mime_type, default_kind):
        if len(cached) == fail_at:
            if failure is not None:
                raise failure
            return None
        cached.append(filename)
        return SimpleNamespace(path=f"/cache/{filename}", media_type=mime_type)

    base = type(sys)("gateway.platforms.base")
    base.cache_media_bytes_async = cache_media
    monkeypatch.setitem(sys.modules, "gateway.platforms.base", base)
    attachments = tuple(
        transport.AttachmentData(
            metadata=transport.Attachment(
                id=f"a{index}",
                name=f"file-{index}.png",
                mime="image/png",
                size=1,
            ),
            data=b"x",
        )
        for index in range(2)
    )
    prompt = json.dumps(
        {
            "type": "prompt",
            "session_id": "default",
            "text": "review these",
            "attachments": [
                {
                    "id": item.metadata.id,
                    "name": item.metadata.name,
                    "mime": item.metadata.mime,
                    "size": item.metadata.size,
                }
                for item in attachments
            ],
        }
    ).encode() + b"\n"
    payload = prompt + b"".join(
        json.dumps(
            {"type": "attachment", "id": item.metadata.id, "data": "eA=="}
        ).encode() + b"\n"
        for item in attachments
    )

    class FakeRecv:
        def __init__(self):
            self.payload = payload

        async def read(self, size_limit):
            if self.payload is None:
                return b""
            data, self.payload = self.payload, None
            assert len(data) <= size_limit
            return data

    class FakeBi:
        def recv(self):
            return FakeRecv()

        def send(self):
            return send

    adapter, service = make_adapter(tmp_path)
    server = transport.ChannelServer(
        key_store=service.key_store,
        allowlist=allow_node_allowlist(tmp_path),
        prompt_handler=gateway_adapter.build_prompt_handler(
            service, adapter, FakeEvent
        ),
    )
    send = FakeSend()

    await server._serve_stream(FakeBi(), NODE_A)

    assert cached == ["file-0.png"] * fail_at
    assert adapter.submitted == []
    assert send.frames() == [
        {"type": "start", "session_id": "default"},
        {"type": "error", "message": transport.ERR_ATTACHMENT_REJECTED},
    ]
    assert send.closed is True
    assert server._sessions == {}
    assert server._upload_reservations == set()
    assert "secret-file-contents" not in caplog.text


async def test_prompt_submission_builds_one_event_with_session_keying(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path, session_id="conv-1")
    await register_session(adapter, service, session)

    handler = gateway_adapter.build_prompt_handler(
        service, adapter, FakeEvent
    )
    await handler(session, "hello there")

    assert len(adapter.submitted) == 1
    event = adapter.submitted[0]
    assert event.text == "hello there"
    assert event.source.chat_id == f"{NODE_A}:conv-1"
    assert event.source.user_id == NODE_A
    assert event.source.chat_type == "dm"
    assert event.source.user_name == NODE_A[:12]
    assert "media_urls" not in event.__dict__
    assert "media_types" not in event.__dict__
    assert "media_filenames" not in event.__dict__
    assert "media_text_inlined" not in event.__dict__


async def test_answer_prompt_is_forwarded_unchanged(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    prompt = '⟨answer⟩{"component_id":"choice","value":"yes"}'

    handler = gateway_adapter.build_prompt_handler(
        service, adapter, FakeEvent
    )
    await handler(session, prompt)

    assert len(adapter.submitted) == 1
    assert adapter.submitted[0].text == prompt


async def test_prompt_submission_failure_emits_internal_error(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    async def boom(event):
        raise RuntimeError("gateway down")

    adapter.handle_message = boom
    handler = gateway_adapter.build_prompt_handler(service, adapter, FakeEvent)
    await handler(session, "hello")

    assert send.frames()[-1] == {
        "type": "error",
        "message": transport.ERR_INTERNAL,
    }
    assert "metadata" not in send.frames()[-1]
    assert send.closed is True


async def test_prompt_submission_failure_flushes_buffered_partial_text(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    async def partial_then_fail(event):
        await adapter.send(
            event.source.chat_id,
            "partial",
            metadata={"expect_edits": True},
        )
        raise RuntimeError("turn failed")

    adapter.handle_message = partial_then_fail
    handler = gateway_adapter.build_prompt_handler(service, adapter, FakeEvent)
    await handler(session, "hello")

    assert [frame["type"] for frame in send.frames()] == [
        "start",
        "delta",
        "error",
    ]
    assert send.frames()[1] == {"type": "delta", "content": "partial"}
    assert send.frames()[-1] == {
        "type": "error",
        "message": transport.ERR_INTERNAL,
    }
    assert send.closed is True


async def test_turn_timeout_produces_error_frame(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    invoked = asyncio.Event()

    async def hang(event):
        invoked.set()
        await asyncio.Event().wait()

    adapter.handle_message = hang
    session.chat_id = transport.make_chat_id(NODE_A, "default")
    server = transport.ChannelServer(
        key_store=service.key_store,
        allowlist=allow_node_allowlist(tmp_path),
        turn_timeout=0.05,
        prompt_handler=gateway_adapter.build_prompt_handler(
            service, adapter, FakeEvent
        ),
    )

    class FakeRecv:
        async def read(self, size_limit):
            return b'{"type":"prompt","session_id":"default","text":"hi"}\n'

    class FakeBi:
        def __init__(self, send_stream):
            self._send = send_stream

        def recv(self):
            return FakeRecv()

        def send(self):
            return self._send

    await server._serve_stream(FakeBi(send), NODE_A)

    assert invoked.is_set()
    assert send.frames()[-1] == {
        "type": "error",
        "message": transport.ERR_TIMEOUT,
    }
    assert send.closed is True
    assert server._sessions == {}


async def test_session_end_callback_runs_once_after_timeout(tmp_path):
    adapter, service = make_adapter(tmp_path)
    ended: list[transport.StreamSession] = []

    async def hang(event):
        await asyncio.Event().wait()

    adapter.handle_message = hang
    server = transport.ChannelServer(
        key_store=service.key_store,
        allowlist=allow_node_allowlist(tmp_path),
        turn_timeout=0.05,
        prompt_handler=gateway_adapter.build_prompt_handler(
            service, adapter, FakeEvent
        ),
        on_session_end=ended.append,
    )

    class FakeRecv:
        async def read(self, size_limit):
            return b'{"type":"prompt","session_id":"default","text":"hi"}\n'

    class FakeBi:
        def __init__(self, send_stream):
            self._send = send_stream

        def recv(self):
            return FakeRecv()

        def send(self):
            return self._send

    send = FakeSend()
    await server._serve_stream(FakeBi(send), NODE_A)

    assert send.frames()[-1] == {
        "type": "error",
        "message": transport.ERR_TIMEOUT,
    }
    assert len(ended) == 1
    assert ended[0].chat_id == transport.make_chat_id(NODE_A, "default")
    assert ended[0].node_id == NODE_A
    assert server._sessions == {}


async def test_turn_timeout_flushes_and_releases_router_state(tmp_path, monkeypatch):
    service = make_service(tmp_path)
    service.allowlist = allow_node_allowlist(tmp_path)
    adapter_class = gateway_adapter.build_adapter_class(
        service, FakeAdapterBase, "iroh", FakeSendResult, FakeEvent
    )
    adapter = adapter_class(None)
    invoked = asyncio.Event()

    async def partial_then_hang(event):
        await adapter.send(
            event.source.chat_id,
            "partial answer",
            metadata={"expect_edits": True},
        )
        invoked.set()
        await asyncio.Event().wait()

    adapter.handle_message = partial_then_hang

    async def fake_start(server_self):
        server_self._endpoint = object()

    monkeypatch.setattr(transport.ChannelServer, "start", fake_start)
    server = await service.start()
    adapter._server = server
    server.set_prompt_handler(
        gateway_adapter.build_prompt_handler(service, adapter, FakeEvent)
    )
    server.turn_timeout = 0.05

    class FakeRecv:
        async def read(self, size_limit):
            return b'{"type":"prompt","session_id":"default","text":"hi"}\n'

    class FakeBi:
        def __init__(self, send_stream):
            self._send = send_stream

        def recv(self):
            return FakeRecv()

        def send(self):
            return self._send

    send = FakeSend()
    await server._serve_stream(FakeBi(send), NODE_A)

    assert invoked.is_set()
    assert [frame["type"] for frame in send.frames()] == [
        "start",
        "delta",
        "error",
    ]
    assert send.frames()[1] == {"type": "delta", "content": "partial answer"}
    assert send.frames()[-1] == {
        "type": "error",
        "message": transport.ERR_TIMEOUT,
    }
    assert service.router._last == {}
    assert server._sessions == {}


async def test_timeout_waits_for_in_progress_error_write(tmp_path):
    class BlockingErrorSend(FakeSend):
        def __init__(self) -> None:
            super().__init__()
            self.error_started = asyncio.Event()
            self.release_error = asyncio.Event()

        async def write_all(self, data: bytes) -> None:
            if json.loads(data.decode("utf-8"))["type"] == "error":
                self.error_started.set()
                await self.release_error.wait()
            await super().write_all(data)

    send = BlockingErrorSend()
    sessions: list[transport.StreamSession] = []

    async def fail_internally(session, _text):
        sessions.append(session)
        await session.fail(transport.ERR_INTERNAL)

    server = transport.ChannelServer(
        key_store=make_service(tmp_path).key_store,
        allowlist=allow_node_allowlist(tmp_path),
        turn_timeout=0.01,
        prompt_handler=fail_internally,
    )

    class FakeRecv:
        async def read(self, size_limit):
            return b'{"type":"prompt","session_id":"default","text":"hi"}\n'

    class FakeBi:
        def recv(self):
            return FakeRecv()

        def send(self):
            return send

    serving = asyncio.create_task(server._serve_stream(FakeBi(), NODE_A))
    await asyncio.wait_for(send.error_started.wait(), timeout=1)
    await asyncio.sleep(0.05)
    assert not serving.done()

    send.release_error.set()
    await asyncio.wait_for(serving, timeout=1)

    assert send.frames() == [
        {"type": "start", "session_id": "default"},
        {"type": "error", "message": transport.ERR_INTERNAL},
    ]
    assert send.closed is True
    assert sessions[0].terminal is True
    assert sessions[0].cancelled is False
    assert server._sessions == {}


async def test_newer_session_keeps_router_state(tmp_path):
    service = make_service(tmp_path)
    ending_session, _ending_send = make_session(tmp_path)
    newer_session, _newer_send = make_session(tmp_path)
    assert ending_session.chat_id == newer_session.chat_id

    class StubServer:
        def session_for(self, chat_id):
            if chat_id == newer_session.chat_id:
                return newer_session
            return None

    service.server = StubServer()
    service.router.consume(ending_session.chat_id, "newer turn text")

    service._release_session_state(ending_session)

    assert service.router._last == {
        ending_session.chat_id: "newer turn text"
    }


async def test_response_is_delivered_after_handler_returns(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session_id = "conv-async"
    chat_id = transport.make_chat_id(NODE_A, session_id)
    send = FakeSend()

    server = transport.ChannelServer(
        key_store=service.key_store,
        allowlist=allow_node_allowlist(tmp_path),
        turn_timeout=5.0,
        prompt_handler=gateway_adapter.build_prompt_handler(
            service, adapter, FakeEvent
        ),
    )
    adapter._server = server

    class FakeRecv:
        async def read(self, size_limit):
            return json.dumps(
                {"type": "prompt", "session_id": session_id, "text": "hi"}
            ).encode() + b"\n"

    class FakeBi:
        def recv(self):
            return FakeRecv()

        def send(self):
            return send

    serving = asyncio.create_task(server._serve_stream(FakeBi(), NODE_A))
    for _ in range(100):
        if adapter.submitted:
            break
        await asyncio.sleep(0.01)

    assert adapter.submitted
    assert server.session_for(chat_id) is not None

    result = await adapter.send(chat_id, "reply", metadata={"notify": True})
    assert result.success is True
    await asyncio.wait_for(serving, timeout=2)

    assert [frame["type"] for frame in send.frames()] == ["start", "delta", "done"]
    assert server._sessions == {}


async def test_notice_send_does_not_finalize_the_stream(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session_id = "conv-notice"
    chat_id = transport.make_chat_id(NODE_A, session_id)
    send = FakeSend()

    server = transport.ChannelServer(
        key_store=service.key_store,
        allowlist=allow_node_allowlist(tmp_path),
        turn_timeout=5.0,
        prompt_handler=gateway_adapter.build_prompt_handler(
            service, adapter, FakeEvent
        ),
    )
    adapter._server = server

    class FakeRecv:
        async def read(self, size_limit):
            return json.dumps(
                {"type": "prompt", "session_id": session_id, "text": "hi"}
            ).encode() + b"\n"

    class FakeBi:
        def recv(self):
            return FakeRecv()

        def send(self):
            return send

    serving = asyncio.create_task(server._serve_stream(FakeBi(), NODE_A))
    for _ in range(100):
        if adapter.submitted:
            break
        await asyncio.sleep(0.01)

    await adapter.send(chat_id, "setup notice\n", metadata={"_interim_send": True})
    assert server.session_for(chat_id) is not None

    await adapter.send(chat_id, "answer", metadata={"notify": True})
    await asyncio.wait_for(serving, timeout=2)

    assert [frame["type"] for frame in send.frames()] == [
        "start",
        "delta",
        "delta",
        "done",
    ]
    assert send.frames()[1]["content"] == "setup notice\n"
    assert send.frames()[2]["content"] == "\n\nanswer"
    assert server._sessions == {}


async def test_slash_command_reply_finalizes_without_notify(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session_id = "conv-command"
    chat_id = transport.make_chat_id(NODE_A, session_id)
    send = FakeSend()

    server = transport.ChannelServer(
        key_store=service.key_store,
        allowlist=allow_node_allowlist(tmp_path),
        turn_timeout=5.0,
        prompt_handler=gateway_adapter.build_prompt_handler(
            service, adapter, FakeEvent
        ),
    )
    adapter._server = server

    class FakeRecv:
        async def read(self, size_limit):
            return json.dumps(
                {"type": "prompt", "session_id": session_id, "text": "/help"}
            ).encode() + b"\n"

    class FakeBi:
        def recv(self):
            return FakeRecv()

        def send(self):
            return send

    serving = asyncio.create_task(server._serve_stream(FakeBi(), NODE_A))
    for _ in range(100):
        if adapter.submitted:
            break
        await asyncio.sleep(0.01)

    await adapter.send(chat_id, "command reply")
    await asyncio.wait_for(serving, timeout=2)

    assert [frame["type"] for frame in send.frames()] == ["start", "delta", "done"]
    assert server._sessions == {}


# --------------------------------------------------------------------------- #
# Client stop: active Hermes turn cancellation
# --------------------------------------------------------------------------- #


async def test_cancel_active_turn_interrupts_live_agent_and_activity(tmp_path):
    adapter, service = make_adapter(
        tmp_path, CancellationFakeAdapterBase
    )
    session, _send = make_session(tmp_path, session_id="conv-cancel")
    agent = InterruptAgent()
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})
    handler = gateway_adapter.build_prompt_handler(
        service, adapter, FakeEvent
    )
    await handler(session, "work")
    event = adapter.submitted[-1]
    await adapter.on_processing_start(event)
    assert adapter.processing_starts == [event]
    turn = service._active_turns[session.chat_id]
    assert turn.processing_started is True
    assert turn.session_key == "agent:main:iroh:dm:" + session.chat_id

    cancel_task = asyncio.create_task(
        service.cancel_active_turn(session.chat_id)
    )
    await wait_until(lambda: bool(agent.calls))
    assert agent.calls == [
        {
            "message": "",
            "hard_cancel": True,
            "tool_reason": None,
            "require_generation": None,
        }
    ]
    assert adapter.activity_calls == [
        ("agent:main:iroh:dm:" + session.chat_id, session.chat_id, None)
    ]
    assert adapter.cancel_processing_calls == []
    assert not cancel_task.done()

    await adapter.on_processing_complete(event, outcome="cancelled")
    result = await asyncio.wait_for(cancel_task, timeout=2)

    assert result == "cancelled"
    assert adapter.processing_completes == [(event, "cancelled")]
    assert len(agent.calls) == 1


async def test_cancel_active_turn_legacy_agent_signature(tmp_path):
    adapter, service = make_adapter(
        tmp_path, CancellationFakeAdapterBase
    )
    session, _send = make_session(tmp_path, session_id="legacy-agent")
    agent = LegacyInterruptAgent()
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})
    handler = gateway_adapter.build_prompt_handler(
        service, adapter, FakeEvent
    )
    await handler(session, "work")
    event = adapter.submitted[-1]

    cancel_task = asyncio.create_task(
        service.cancel_active_turn(session.chat_id)
    )
    await wait_until(lambda: bool(agent.calls))
    await adapter.on_processing_complete(event)
    result = await asyncio.wait_for(cancel_task, timeout=2)

    assert result == "cancelled"
    assert agent.calls == [()]
    assert len(adapter.activity_calls) == 1


async def test_cancel_active_turn_before_agent_cancels_processing(tmp_path):
    adapter, service = make_adapter(
        tmp_path, CancellationFakeAdapterBase
    )
    session, _send = make_session(tmp_path, session_id="pre-agent")
    handler = gateway_adapter.build_prompt_handler(
        service, adapter, FakeEvent
    )
    await handler(session, "work")
    event = adapter.submitted[-1]
    key = "agent:main:iroh:dm:" + session.chat_id

    cancel_task = asyncio.create_task(
        service.cancel_active_turn(session.chat_id)
    )
    await wait_until(lambda: bool(adapter.cancel_processing_calls))
    assert adapter.activity_calls == [(key, session.chat_id, None)]
    assert adapter.cancel_processing_calls == [(key, True, False)]
    await adapter.on_processing_complete(event)
    result = await asyncio.wait_for(cancel_task, timeout=2)

    assert result == "cancelled"


async def test_cancel_active_turn_is_bounded_without_cancellation_seam(
    tmp_path,
):
    adapter, service = make_adapter(tmp_path)
    service.cancel_timeout = 0.05
    session, _send = make_session(tmp_path, session_id="no-seam")
    handler = gateway_adapter.build_prompt_handler(
        service, adapter, FakeEvent
    )
    await handler(session, "work")
    event = adapter.submitted[-1]

    loop = asyncio.get_running_loop()
    started = loop.time()
    result = await service.cancel_active_turn(session.chat_id)
    elapsed = loop.time() - started

    assert result == "timeout"
    assert elapsed < 1.0
    assert await service.cancel_active_turn(session.chat_id) == "timeout"
    await adapter.on_processing_complete(event)
    assert adapter.submitted == [event]


async def test_cancel_active_turn_isolates_seam_errors(tmp_path, caplog):
    adapter, service = make_adapter(
        tmp_path, CancellationFakeAdapterBase
    )
    session, _send = make_session(tmp_path, session_id="seam-errors")
    agent = SimpleNamespace()
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})

    async def failing_interrupt(message=None, *, hard_cancel=False):
        raise RuntimeError("secret-prompt-content")

    async def failing_activity(session_key, chat_id, metadata=None):
        raise ValueError("secret-prompt-content")

    agent.interrupt = failing_interrupt
    adapter.interrupt_session_activity = failing_activity
    handler = gateway_adapter.build_prompt_handler(
        service, adapter, FakeEvent
    )
    await handler(session, "work")
    event = adapter.submitted[-1]

    with caplog.at_level("INFO", logger="gateway_adapter"):
        cancel_task = asyncio.create_task(
            service.cancel_active_turn(session.chat_id)
        )
        await wait_until(
            lambda: "client stop activity reason=ValueError" in caplog.text
        )
        await adapter.on_processing_complete(event)
        result = await asyncio.wait_for(cancel_task, timeout=2)

    assert result == "cancelled"
    assert "client stop interrupt reason=RuntimeError" in caplog.text
    assert "secret-prompt-content" not in caplog.text


async def test_cancel_active_turn_isolates_pre_agent_seam_errors(
    tmp_path, caplog
):
    adapter, service = make_adapter(
        tmp_path, CancellationFakeAdapterBase
    )
    session, _send = make_session(tmp_path, session_id="pre-agent-errors")
    calls: list[str] = []

    async def failing_activity(session_key, chat_id, metadata=None):
        calls.append("activity")
        raise RuntimeError("secret-prompt-content")

    async def failing_processing(
        session_key, release_guard=True, discard_pending=True
    ):
        calls.append("processing")
        raise RuntimeError("secret-prompt-content")

    adapter.interrupt_session_activity = failing_activity
    adapter.cancel_session_processing = failing_processing
    handler = gateway_adapter.build_prompt_handler(
        service, adapter, FakeEvent
    )
    await handler(session, "work")
    event = adapter.submitted[-1]

    with caplog.at_level("INFO", logger="gateway_adapter"):
        cancel_task = asyncio.create_task(
            service.cancel_active_turn(session.chat_id)
        )
        await wait_until(lambda: calls == ["activity", "processing"])
        await adapter.on_processing_complete(event)
        result = await asyncio.wait_for(cancel_task, timeout=2)

    assert result == "cancelled"
    assert "client stop activity reason=RuntimeError" in caplog.text
    assert "client stop processing reason=RuntimeError" in caplog.text
    assert "secret-prompt-content" not in caplog.text


async def test_cancel_active_turn_is_idempotent_for_race_and_duplicates(
    tmp_path,
):
    adapter, service = make_adapter(
        tmp_path, CancellationFakeAdapterBase
    )
    session, _send = make_session(tmp_path, session_id="idempotent")
    agent = InterruptAgent()
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})
    handler = gateway_adapter.build_prompt_handler(
        service, adapter, FakeEvent
    )
    await handler(session, "work")
    event = adapter.submitted[-1]

    first = asyncio.create_task(service.cancel_active_turn(session.chat_id))
    await wait_until(lambda: bool(agent.calls))
    second = asyncio.create_task(service.cancel_active_turn(session.chat_id))
    await asyncio.sleep(0)
    assert len(agent.calls) == 1
    await adapter.on_processing_complete(event)
    results = await asyncio.wait_for(
        asyncio.gather(first, second), timeout=2
    )

    assert results == ["cancelled", "cancelled"]
    assert len(agent.calls) == 1
    assert len(adapter.activity_calls) == 1
    assert await service.cancel_active_turn(session.chat_id) == "cancelled"
    assert len(agent.calls) == 1


async def test_cancel_active_turn_after_completion_does_not_interrupt(
    tmp_path,
):
    adapter, service = make_adapter(
        tmp_path, CancellationFakeAdapterBase
    )
    session, _send = make_session(tmp_path, session_id="completed")
    agent = InterruptAgent()
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})
    handler = gateway_adapter.build_prompt_handler(
        service, adapter, FakeEvent
    )
    await handler(session, "work")
    event = adapter.submitted[-1]
    await adapter.on_processing_complete(event)

    result = await service.cancel_active_turn(session.chat_id)

    assert result == "completed"
    assert await service.cancel_active_turn(session.chat_id) == "completed"
    assert agent.calls == []
    assert adapter.activity_calls == []
    assert adapter.cancel_processing_calls == []


async def test_cancel_active_turn_is_scoped_to_one_session(tmp_path):
    adapter, service = make_adapter(
        tmp_path, CancellationFakeAdapterBase
    )
    first_session, _first_send = make_session(
        tmp_path, session_id="scoped-one"
    )
    second_session, _second_send = make_session(
        tmp_path, session_id="scoped-two"
    )
    first_agent = InterruptAgent()
    second_agent = InterruptAgent()
    adapter.gateway_runner = FakeRunner(
        {
            first_session.chat_id: first_agent,
            second_session.chat_id: second_agent,
        }
    )
    handler = gateway_adapter.build_prompt_handler(
        service, adapter, FakeEvent
    )
    await handler(first_session, "first")
    await handler(second_session, "second")
    first_event = adapter.submitted[0]
    second_event = adapter.submitted[1]

    cancel_task = asyncio.create_task(
        service.cancel_active_turn(first_session.chat_id)
    )
    await wait_until(lambda: bool(first_agent.calls))

    assert second_agent.calls == []
    assert adapter.activity_calls == [
        (
            "agent:main:iroh:dm:" + first_session.chat_id,
            first_session.chat_id,
            None,
        )
    ]
    assert adapter.cancel_processing_calls == []
    assert second_session.chat_id in service._active_turns
    assert second_event is adapter.submitted[1]

    await adapter.on_processing_complete(first_event)
    assert await asyncio.wait_for(cancel_task, timeout=2) == "cancelled"
    assert second_agent.calls == []


def test_derive_session_key_falls_back_to_the_event():
    adapter = FakeAdapterBase(None, "iroh")
    source = FakeSource(chat_id="n:conv")
    event = FakeEvent(source=source, session_key="event-session-key")

    assert gateway_adapter._derive_session_key(adapter, source, event) == (
        "event-session-key"
    )
    assert gateway_adapter._derive_session_key(
        adapter, source, FakeEvent(source=source)
    ) is None


async def test_client_stop_cancels_turn_and_isolates_late_output(tmp_path):
    adapter, service = make_adapter(
        tmp_path, CancellationFakeAdapterBase
    )
    server = transport.ChannelServer(
        key_store=service.key_store,
        allowlist=allow_node_allowlist(tmp_path),
        turn_timeout=5.0,
        prompt_handler=gateway_adapter.build_prompt_handler(
            service, adapter, FakeEvent
        ),
        on_client_stop=service._on_client_stop,
        on_session_end=service._release_session_state,
    )
    service.server = server
    adapter._server = server
    session_id = "conv-stop"
    chat_id = transport.make_chat_id(NODE_A, session_id)
    send = StoppableFakeSend()
    prompt = json.dumps(
        {"type": "prompt", "session_id": session_id, "text": "first"}
    ).encode() + b"\n"
    bi = OneShotBi(send, OneShotRecv(prompt))
    serving = asyncio.create_task(server._serve_stream(bi, NODE_A))
    try:
        await wait_until(lambda: bool(adapter.submitted))
        event = adapter.submitted[0]
        await adapter.on_processing_start(event)
        await wait_until(
            lambda: server.session_for(chat_id) is not None
        )
        session = server.session_for(chat_id)
        assert session is not None
        pending = service.begin_ui_call(session, "", "call_1", "prompt_user")
        assert pending is not None
        await adapter.send(chat_id, "partial\n")
        await wait_until(
            lambda: [f["type"] for f in send.frames()]
            == ["start", "delta"]
        )

        send.stop()
        await wait_until(lambda: bool(adapter.activity_calls))
        assert pending.future.done() is True
        assert pending.future.result()["ok"] is False
        assert server.session_for(chat_id) is session
        assert session.cancelled is True
        assert not serving.done()

        frames_before = send.frames()
        late = await adapter.send(
            chat_id, "late output", metadata={"notify": True}
        )
        assert late.success is True
        assert send.frames() == frames_before
        assert service.router._last == {}

        await adapter.on_processing_complete(event, outcome="cancelled")
        await asyncio.wait_for(serving, timeout=2)
    finally:
        if not serving.done():
            serving.cancel()
            await asyncio.gather(serving, return_exceptions=True)

    assert server._sessions == {}
    assert service._active_turns == {}
    assert service.core.ui.sessions == {}
    assert service.core.ui.pending == {}
    assert service.router._last == {}
    assert send.frames() == frames_before
    assert send.closed is True

    no_stream = await adapter.send(chat_id, "older late output", metadata={"notify": True})
    assert no_stream.success is False
    assert send.frames() == frames_before

    new_send = FakeSend()
    new_session, _ = make_session(
        tmp_path, session_id=session_id
    )
    new_session._send = new_send
    await register_session(adapter, service, new_session)
    result = await adapter.send(
        chat_id, "fresh answer", metadata={"notify": True}
    )
    assert result.success is True
    assert [frame["type"] for frame in new_send.frames()] == [
        "start",
        "delta",
        "done",
    ]
    assert new_send.frames()[1] == {"type": "delta", "content": "fresh answer"}


async def test_service_start_wires_client_stop_hook(tmp_path, monkeypatch):
    service = make_service(tmp_path)

    async def fake_start(server_self):
        server_self._endpoint = object()

    monkeypatch.setattr(transport.ChannelServer, "start", fake_start)
    server = await service.start()
    try:
        assert callable(server.on_client_stop)
        assert server.on_client_stop == service._on_client_stop
    finally:
        await server.stop()


# --------------------------------------------------------------------------- #
# send / edit_message mapping
# --------------------------------------------------------------------------- #


async def test_unmarked_progress_send_keeps_the_stream_open(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    progress = await adapter.send(session.chat_id, "searching the web\n")
    assert progress.success is True
    assert [frame["type"] for frame in send.frames()] == ["start", "delta"]
    assert session.terminal is False

    final = await adapter.send(
        session.chat_id, "the answer", metadata={"notify": True}
    )
    assert final.success is True
    assert [frame["type"] for frame in send.frames()] == [
        "start",
        "delta",
        "delta",
        "done",
    ]
    assert "".join(
        frame["content"] for frame in send.frames() if frame["type"] == "delta"
    ) == "searching the web\n\n\nthe answer"
    assert session.terminal is True


async def test_streamed_preview_and_final_edit(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    await adapter.send(
        session.chat_id, "Hel", metadata={"expect_edits": True}
    )
    await adapter.edit_message(session.chat_id, "m1", "Hello")
    assert [frame["type"] for frame in send.frames()] == [
        "start",
        "delta",
        "delta",
    ]

    result = await adapter.edit_message(
        session.chat_id, "m1", "Hello world", finalize=True
    )

    assert result.success is True
    assert [frame["type"] for frame in send.frames()] == [
        "start",
        "delta",
        "delta",
        "delta",
        "done",
    ]
    assert "".join(
        frame["content"] for frame in send.frames() if frame["type"] == "delta"
    ) == "Hello world"
    assert_done_frame(send.frames()[-1])
    assert send.closed is True


async def test_non_streamed_single_send_is_terminal(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    result = await adapter.send(
        session.chat_id, "single reply", metadata={"notify": True}
    )

    assert result.success is True
    frames = send.frames()
    assert [frame["type"] for frame in frames] == [
        "start",
        "delta",
        "done",
    ]
    assert frames[1] == {"type": "delta", "content": "single reply"}
    assert_done_frame(frames[-1])


async def test_fresh_final_send_finishes_with_separator(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    await adapter.send(session.chat_id, "draft", metadata={"expect_edits": True})
    await adapter.send(session.chat_id, "final answer", metadata={"notify": True})

    deltas = [f for f in send.frames() if f["type"] == "delta"]
    assert "".join(f["content"] for f in deltas) == "draft\n\nfinal answer"
    assert_done_frame(send.frames()[-1])
    assert sum(1 for f in send.frames() if f["type"] == "done") == 1


async def test_duplicate_finalization_writes_nothing_more(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    await adapter.send(session.chat_id, "answer", metadata={"notify": True})
    await adapter.edit_message(
        session.chat_id, "m", "answer", finalize=True
    )
    await adapter.send(session.chat_id, "answer", metadata={"notify": True})

    frames = send.frames()
    assert [frame["type"] for frame in frames] == [
        "start",
        "delta",
        "done",
    ]
    assert frames[1] == {"type": "delta", "content": "answer"}
    assert_done_frame(frames[-1])


async def test_final_delivery_carries_response_metadata(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    seen_sources = []

    def model_settings(source):
        seen_sources.append(source)
        return {"model": "gpt-5.1", "provider": "openai"}

    adapter.get_session_model_settings = model_settings

    result = await adapter.send(
        session.chat_id, "answer", metadata={"notify": True}
    )

    assert result.success is True
    done = send.frames()[-1]
    assert done["type"] == "done"
    assert done["metadata"]["schema"] == 1
    assert done["metadata"]["model"] == "gpt-5.1"
    assert done["metadata"]["provider"] == "openai"
    assert done["metadata"]["latency_ms"] >= 0
    assert done["metadata"]["generated_at"].endswith("Z")
    assert len(seen_sources) == 1
    source = seen_sources[0]
    assert source.chat_id == session.chat_id
    assert source.user_id == NODE_A
    assert source.chat_type == "dm"


async def test_empty_reply_still_carries_metadata(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    await adapter.send(session.chat_id, "", metadata={"notify": True})

    assert [frame["type"] for frame in send.frames()] == ["start", "done"]
    assert send.frames()[-1]["metadata"]["schema"] == 1


async def test_interim_and_edit_deliveries_stay_metadata_free(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    await adapter.send(session.chat_id, "progress")
    await adapter.send(
        session.chat_id, "preview", metadata={"expect_edits": True}
    )
    await adapter.edit_message(session.chat_id, "m", "preview more")

    assert send.frames()
    assert all("metadata" not in frame for frame in send.frames())

    await adapter.send(session.chat_id, "final", metadata={"notify": True})

    frames = send.frames()
    assert all("metadata" not in frame for frame in frames[:-1])
    assert frames[-1]["type"] == "done"
    assert frames[-1]["metadata"]["schema"] == 1


async def test_collector_failure_still_produces_a_normal_done(
    tmp_path, monkeypatch
):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    async def boom(adapter_arg, session_arg):
        raise RuntimeError("collector exploded")

    monkeypatch.setattr(gateway_adapter, "collect_response_metadata", boom)

    result = await adapter.send(
        session.chat_id, "answer", metadata={"notify": True}
    )

    assert result.success is True
    assert send.frames()[-1] == {"type": "done"}
    assert send.closed is True
    assert not any(frame["type"] == "error" for frame in send.frames())


async def test_duplicate_finalization_collects_metadata_once(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    calls = []

    def model_settings(source):
        calls.append(source)
        return {"model": "gpt-5.1"}

    adapter.get_session_model_settings = model_settings

    await adapter.send(session.chat_id, "answer", metadata={"notify": True})
    await adapter.edit_message(
        session.chat_id, "m", "answer", finalize=True
    )
    await adapter.send(session.chat_id, "answer", metadata={"notify": True})

    assert len(calls) == 1
    assert sum(1 for frame in send.frames() if frame["type"] == "done") == 1


def test_turn_agent_prefers_the_turn_agent_over_the_cached_agent():
    turn_agent = SimpleNamespace(session_input_tokens=1)
    cached_agent = SimpleNamespace(session_input_tokens=2)
    state = SimpleNamespace(turn=SimpleNamespace(agent=turn_agent))

    assert gateway_adapter._turn_agent(state) is turn_agent
    assert gateway_adapter._turn_agent(
        {"turn_agent": turn_agent, "cached_agent": cached_agent}
    ) is turn_agent
    assert gateway_adapter._turn_agent(
        {"cached_agent": cached_agent}
    ) is cached_agent
    assert gateway_adapter._turn_agent(object()) is None


async def test_metadata_reads_context_from_the_resident_agent(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    agent = SimpleNamespace(
        context_compressor=SimpleNamespace(
            last_prompt_tokens=8400,
            context_length=128000,
        )
    )

    class Runner:
        def _session_key_for_source(self, source):
            return source.chat_id

        def _resident_agent_for(self, key):
            return agent

    adapter.gateway_runner = Runner()

    await adapter.send(session.chat_id, "answer", metadata={"notify": True})

    session_usage = send.frames()[-1]["metadata"]["session_usage"]
    assert session_usage["context_tokens"] == 8400
    assert session_usage["context_length"] == 128000
    assert session_usage["context_percent"] == 7


async def test_metadata_reads_context_from_a_peeked_session_state(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    agent = SimpleNamespace(
        context_compressor=SimpleNamespace(
            last_prompt_tokens=3200,
            context_length=12800,
        )
    )

    class Runner:
        def _session_key_for_source(self, source):
            return source.chat_id

        def _peek_session_state(self, key):
            return SimpleNamespace(turn=SimpleNamespace(agent=agent))

    adapter.gateway_runner = Runner()

    await adapter.send(session.chat_id, "answer", metadata={"notify": True})

    session_usage = send.frames()[-1]["metadata"]["session_usage"]
    assert session_usage["context_tokens"] == 3200
    assert session_usage["context_length"] == 12800
    assert session_usage["context_percent"] == 25


async def test_metadata_falls_back_to_the_cached_agent(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    agent = SimpleNamespace(
        context_compressor=SimpleNamespace(
            last_prompt_tokens=1000,
            context_length=4000,
        )
    )

    class Runner:
        def _session_key_for_source(self, source):
            return source.chat_id

        def _peek_session_state(self, key):
            return None

        def _cached_agent_for(self, key):
            return agent

    adapter.gateway_runner = Runner()

    await adapter.send(session.chat_id, "answer", metadata={"notify": True})

    session_usage = send.frames()[-1]["metadata"]["session_usage"]
    assert session_usage["context_percent"] == 25


async def test_concurrent_sessions_get_isolated_metadata(tmp_path):
    adapter, service = make_adapter(tmp_path)
    first, first_send = make_session(tmp_path, session_id="first")
    second, second_send = make_session(tmp_path, session_id="second")
    for session in (first, second):
        service.router.reset(session.chat_id)
        await session.start()
    adapter._server = MultiSessionServer([first, second])

    adapter.gateway_runner = FakeRunner(
        {
            first.chat_id: SimpleNamespace(
                session_input_tokens=10,
                session_output_tokens=5,
                session_total_tokens=15,
                session_api_calls=1,
            ),
            second.chat_id: SimpleNamespace(
                session_input_tokens=100,
                session_output_tokens=50,
                session_total_tokens=150,
                session_api_calls=2,
            ),
        }
    )
    models = {
        first.chat_id: {"model": "model-first"},
        second.chat_id: {"model": "model-second"},
    }
    adapter.get_session_model_settings = lambda source: models[source.chat_id]

    await asyncio.gather(
        adapter.send(first.chat_id, "a", metadata={"notify": True}),
        adapter.send(second.chat_id, "b", metadata={"notify": True}),
    )

    first_metadata = first_send.frames()[-1]["metadata"]
    second_metadata = second_send.frames()[-1]["metadata"]
    assert first_metadata["model"] == "model-first"
    assert first_metadata["session_usage"] == {
        "input_tokens": 10,
        "output_tokens": 5,
        "total_tokens": 15,
        "api_calls": 1,
    }
    assert second_metadata["model"] == "model-second"
    assert second_metadata["session_usage"] == {
        "input_tokens": 100,
        "output_tokens": 50,
        "total_tokens": 150,
        "api_calls": 2,
    }


async def test_consecutive_turns_reflect_the_current_counters(tmp_path):
    adapter, service = make_adapter(tmp_path)
    chat_id = transport.make_chat_id(NODE_A, "default")
    runner = FakeRunner(
        {
            chat_id: SimpleNamespace(
                session_input_tokens=10,
                session_output_tokens=5,
                session_total_tokens=15,
                session_api_calls=1,
            )
        }
    )
    adapter.gateway_runner = runner

    first, first_send = make_session(tmp_path)
    await register_session(adapter, service, first)
    await adapter.send(chat_id, "one", metadata={"notify": True})

    runner.agents[chat_id] = SimpleNamespace(
        session_input_tokens=25,
        session_output_tokens=10,
        session_total_tokens=35,
        session_api_calls=2,
    )
    second, second_send = make_session(tmp_path)
    await register_session(adapter, service, second)
    await adapter.send(chat_id, "two", metadata={"notify": True})

    assert first_send.frames()[-1]["metadata"]["session_usage"] == {
        "input_tokens": 10,
        "output_tokens": 5,
        "total_tokens": 15,
        "api_calls": 1,
    }
    assert second_send.frames()[-1]["metadata"]["session_usage"] == {
        "input_tokens": 25,
        "output_tokens": 10,
        "total_tokens": 35,
        "api_calls": 2,
    }


async def test_metadata_reads_turn_usage_from_the_gateway_execution_result(
    tmp_path, monkeypatch
):
    import contextvars
    import types

    gateway_module = types.ModuleType("gateway")
    session_results = types.ModuleType("gateway.session_results")
    execution_result = contextvars.ContextVar("execution_result")
    execution_result.set(
        {"usage": {"input_tokens": 11, "output_tokens": 4}}
    )
    session_results.execution_result = execution_result
    gateway_module.session_results = session_results
    monkeypatch.setitem(sys.modules, "gateway", gateway_module)
    monkeypatch.setitem(
        sys.modules, "gateway.session_results", session_results
    )

    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    await adapter.send(session.chat_id, "answer", metadata={"notify": True})

    assert send.frames()[-1]["metadata"]["usage"] == {
        "input_tokens": 11,
        "output_tokens": 4,
        "total_tokens": 15,
    }


async def test_metadata_uses_captured_session_stats_when_available(
    tmp_path, monkeypatch
):
    import contextvars
    import types

    gateway_module = types.ModuleType("gateway")
    session_results = types.ModuleType("gateway.session_results")
    execution_result = contextvars.ContextVar("execution_result")
    execution_result.set(
        {
            "usage": {"input_tokens": 20, "output_tokens": 8},
            "session_usage": {
                "input_tokens": 2000,
                "output_tokens": 500,
                "total_tokens": 2500,
                "api_calls": 3,
                "last_prompt_tokens": 2000,
                "context_tokens": 2000,
                "context_length": 8000,
            },
        }
    )
    session_results.execution_result = execution_result
    gateway_module.session_results = session_results
    monkeypatch.setitem(sys.modules, "gateway", gateway_module)
    monkeypatch.setitem(
        sys.modules, "gateway.session_results", session_results
    )

    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    await adapter.send(session.chat_id, "answer", metadata={"notify": True})

    metadata = send.frames()[-1]["metadata"]
    assert metadata["usage"] == {
        "input_tokens": 20,
        "output_tokens": 8,
        "total_tokens": 28,
    }
    assert metadata["session_usage"] == {
        "input_tokens": 2000,
        "output_tokens": 500,
        "total_tokens": 2500,
        "api_calls": 3,
        "context_tokens": 2000,
        "context_length": 8000,
        "context_percent": 25,
    }


async def test_metadata_reads_an_async_model_settings_accessor(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)

    async def model_settings(source):
        return {"model": "async-model", "provider": "async-provider"}

    adapter.get_session_model_settings = model_settings

    await adapter.send(session.chat_id, "answer", metadata={"notify": True})

    metadata = send.frames()[-1]["metadata"]
    assert metadata["model"] == "async-model"
    assert metadata["provider"] == "async-provider"


async def test_collection_reads_no_credentials_and_makes_no_requests(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, send = make_session(tmp_path)
    await register_session(adapter, service, session)
    agent = ProbeAgent()
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})
    adapter.get_session_model_settings = lambda source: {"model": "model"}

    await adapter.send(session.chat_id, "answer", metadata={"notify": True})

    metadata = send.frames()[-1]["metadata"]
    assert metadata["session_usage"]["input_tokens"] == 12
    assert metadata["balance"]["remaining_micros"] == 1_000_000
    assert agent.requests == []
    assert agent.accessed.isdisjoint(ProbeAgent.FORBIDDEN)


async def test_send_without_active_stream_fails(tmp_path):
    adapter, _service = make_adapter(tmp_path)

    result = await adapter.send("unknown-chat", "text")

    assert result.success is False
    assert result.error == "no active iroh stream"


async def test_edit_message_without_active_stream_fails(tmp_path):
    adapter, _service = make_adapter(tmp_path)

    result = await adapter.edit_message("unknown-chat", "m", "text")

    assert result.success is False
    assert result.error == "no active iroh stream"


async def test_typing_is_a_noop_and_delete_is_unsupported(tmp_path):
    adapter, _service = make_adapter(tmp_path)

    assert await adapter.send_typing(NODE_A) is None
    assert await adapter.delete_message(NODE_A, "m") is False


async def test_get_chat_info_reports_dm(tmp_path):
    adapter, service = make_adapter(tmp_path)
    session, _send = make_session(tmp_path)
    await register_session(adapter, service, session)

    info = await adapter.get_chat_info(session.chat_id)

    assert info["type"] == "dm"
    assert info["name"] == NODE_A


async def test_adapter_declares_no_chunking_and_no_async_delivery(tmp_path):
    adapter, _service = make_adapter(tmp_path)

    assert adapter.max_message_length == 0
    assert adapter.supports_async_delivery is False


# --------------------------------------------------------------------------- #
# Commands
# --------------------------------------------------------------------------- #


def make_command_service(tmp_path) -> gateway_adapter.ChannelService:
    service = make_service(tmp_path)
    return service


async def test_info_reports_node_id_and_unavailable_ticket(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_IROH_STATE_DIR", str(tmp_path))
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_info(service)

    assert service.node_id() in text
    assert "ticket: unavailable" in text
    assert transport.ALPN.decode() in text
    assert "allowlist entries: 0" in text
    assert str(tmp_path) in text


async def test_info_reports_ticket_when_running(tmp_path):
    service = make_command_service(tmp_path)

    class StubServer:
        running = True
        ticket = "endpointabc123"
        relay = transport.parse_relay_setting("disabled")

    service.server = StubServer()

    text = await gateway_adapter.handle_info(service)

    assert "ticket: endpointabc123" in text
    assert "relay: disabled" in text


async def test_info_reports_endpoint_stopped_with_next_step_hint(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(transport, "iroh_available", lambda: True)
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_info(service)

    assert "endpoint: not running" in text
    assert "ticket: unavailable" in text
    assert "hint:" in text
    assert "gateway.platforms.iroh.enabled=true" in text
    assert "outside" in text
    assert text.splitlines()[-1].startswith("hint: ")


async def test_info_reports_endpoint_running_without_hint(tmp_path):
    service = make_command_service(tmp_path)

    class StubServer:
        running = True
        ticket = "endpointabc123"
        relay = transport.parse_relay_setting("disabled")

    service.server = StubServer()

    text = await gateway_adapter.handle_info(service)

    assert "endpoint: running" in text
    assert "hint:" not in text


async def test_info_sdk_missing_hint_prefers_reinstall(tmp_path, monkeypatch):
    monkeypatch.setattr(transport, "iroh_available", lambda: False)
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_info(service)

    assert "endpoint: not running" in text
    assert "not importable" in text
    assert "hermes plugins enable iroh-channel" in text
    assert "restart the gateway" not in text


async def test_info_survives_unreadable_key_and_still_reports_facts(
    tmp_path, caplog, monkeypatch
):
    monkeypatch.setattr(transport, "iroh_available", lambda: True)
    state_dir = tmp_path / "state"
    monkeypatch.setenv("HERMES_IROH_STATE_DIR", str(state_dir))
    key_path = tmp_path / "node.key"
    key_path.write_bytes(b"short")
    service = gateway_adapter.ChannelService(
        key_store=transport.NodeKeyStore(path=key_path, backend=FakeBackend()),
        allowlist=FakeAllowlist(path=tmp_path / "allowlist.json"),
    )

    with caplog.at_level(logging.WARNING):
        text = gateway_adapter.format_info(service)

    assert "node id: unavailable" in text
    assert "endpoint: not running" in text
    assert "ticket: unavailable" in text
    assert "alpn: iroh-channel/3" in text
    assert "allowlist entries: 0" in text
    assert f"state dir: {state_dir}" in text.splitlines()
    assert "hint:" in text
    assert "could not be derived" in text
    assert f"state directory {state_dir}" in text
    assert "KeyStoreError" in caplog.text
    assert key_path.read_bytes().hex() not in caplog.text
    assert NODE_A not in caplog.text


async def test_info_reports_relay_from_environment(tmp_path, monkeypatch):
    service = make_command_service(tmp_path)
    monkeypatch.setenv("HERMES_IROH_RELAY", "https://relay.example.com")

    text = await gateway_adapter.handle_info(service)

    assert "relay: https://relay.example.com" in text


async def test_info_redacts_relay_userinfo_and_query(tmp_path, monkeypatch):
    service = make_command_service(tmp_path)
    monkeypatch.setenv(
        "HERMES_IROH_RELAY",
        "https://relay.example.com/path?token=abc",
    )

    text = await gateway_adapter.handle_info(service)

    assert "relay: https://relay.example.com/path" in text
    assert "token" not in text
    assert "?" not in text.split("relay: ", 1)[1].splitlines()[0]


async def test_allow_persists_valid_node_id(tmp_path):
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_allow(service, NODE_A)

    assert text == f"allowlisted: {NODE_A}"
    assert service.allowlist.check(NODE_A) is True
    payload = json.loads((tmp_path / "allowlist.json").read_text(encoding="utf-8"))
    assert payload == {"allowed_node_ids": [NODE_A]}


async def test_allow_normalizes_case_and_whitespace(tmp_path):
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_allow(service, f"  {NODE_A.upper()}  ")

    assert text == f"allowlisted: {NODE_A}"


async def test_allow_without_argument_returns_usage(tmp_path):
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_allow(service, "")

    assert "usage" in text.lower()
    assert NODE_A not in text
    assert not (tmp_path / "allowlist.json").exists()


async def test_allow_with_extra_arguments_returns_usage(tmp_path):
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_allow(service, f"{NODE_A} {NODE_B}")

    assert "usage" in text.lower()
    assert not (tmp_path / "allowlist.json").exists()


@pytest.mark.parametrize("value", ["not-a-node-id", "a" * 63, "g" * 64, ""])
async def test_allow_rejects_invalid_node_ids(tmp_path, value):
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_allow(service, value)

    assert text.startswith("invalid node id") or "usage" in text.lower()
    assert not (tmp_path / "allowlist.json").exists()


async def test_allow_reports_write_failure_without_raising(tmp_path, monkeypatch):
    service = make_command_service(tmp_path)

    def fail_write(*args, **kwargs):
        raise PermissionError("permission denied")

    monkeypatch.setattr(transport, "_write_file_atomic", fail_write)

    text = await gateway_adapter.handle_allow(service, NODE_A)

    assert text == "could not update allowlist: PermissionError"
    assert not (tmp_path / "allowlist.json").exists()


async def test_revoke_removes_node_id_and_confirms(tmp_path):
    service = make_command_service(tmp_path)
    await gateway_adapter.handle_allow(service, NODE_A)

    text = await gateway_adapter.handle_revoke(service, NODE_A)

    assert text == f"revoked: {NODE_A}"
    assert service.allowlist.check(NODE_A) is False
    payload = json.loads((tmp_path / "allowlist.json").read_text(encoding="utf-8"))
    assert payload == {"allowed_node_ids": []}


async def test_revoke_normalizes_case_and_whitespace(tmp_path):
    service = make_command_service(tmp_path)
    await gateway_adapter.handle_allow(service, NODE_A)

    text = await gateway_adapter.handle_revoke(service, f"  {NODE_A.upper()}  ")

    assert text == f"revoked: {NODE_A}"
    assert service.allowlist.check(NODE_A) is False


async def test_revoke_without_argument_returns_usage(tmp_path):
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_revoke(service, "")

    assert text == "usage: /iroh_revoke <client_node_id>"
    assert not (tmp_path / "allowlist.json").exists()


async def test_revoke_with_extra_arguments_returns_usage(tmp_path):
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_revoke(service, f"{NODE_A} {NODE_B}")

    assert text == "usage: /iroh_revoke <client_node_id>"
    assert not (tmp_path / "allowlist.json").exists()


@pytest.mark.parametrize("value", ["not-a-node-id", "a" * 63, "g" * 64])
async def test_revoke_rejects_invalid_node_ids(tmp_path, value):
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_revoke(service, value)

    assert text.startswith("invalid node id")
    assert not (tmp_path / "allowlist.json").exists()


async def test_revoke_reports_write_failure_without_raising(
    tmp_path, monkeypatch
):
    service = make_command_service(tmp_path)
    await gateway_adapter.handle_allow(service, NODE_A)

    def fail_write(*args, **kwargs):
        raise PermissionError("permission denied")

    monkeypatch.setattr(transport, "_write_file_atomic", fail_write)

    text = await gateway_adapter.handle_revoke(service, NODE_A)

    assert text == "could not update allowlist: PermissionError"
    payload = json.loads((tmp_path / "allowlist.json").read_text(encoding="utf-8"))
    assert payload == {"allowed_node_ids": [NODE_A]}


async def test_revoke_of_absent_entry_without_a_file_creates_nothing(tmp_path):
    service = make_command_service(tmp_path)

    text = await gateway_adapter.handle_revoke(service, NODE_A)

    assert text == f"revoked: {NODE_A}"
    assert not (tmp_path / "allowlist.json").exists()


async def test_revoke_reports_environment_authorization(tmp_path):
    service = gateway_adapter.ChannelService(
        key_store=transport.NodeKeyStore(
            path=tmp_path / "node.key", backend=FakeBackend()
        ),
        allowlist=transport.Allowlist(
            path=tmp_path / "allowlist.json", env_reader=lambda: NODE_A
        ),
    )
    await gateway_adapter.handle_allow(service, NODE_A)

    text = await gateway_adapter.handle_revoke(service, NODE_A)

    assert text == (
        f"still authorized: {NODE_A} (HERMES_IROH_ALLOWLIST)"
    )
    assert service.allowlist.check(NODE_A) is True
    payload = json.loads((tmp_path / "allowlist.json").read_text(encoding="utf-8"))
    assert payload == {"allowed_node_ids": []}


# --------------------------------------------------------------------------- #
# register()
# --------------------------------------------------------------------------- #


# Hermes resolves a user-installed platform name through its platform registry,
# so `Platform("iroh")` raises until the plugin context has registered the name.
# The fakes model that ordering; a permissive Platform would hide the bug.
_FAKE_PLATFORM_NAMES: set[str] = set()


class FakePlatform:
    def __init__(self, name: str) -> None:
        if name not in _FAKE_PLATFORM_NAMES:
            raise ValueError(f"'{name}' is not a valid Platform")
        self.name = name


def test_platform_hint_without_present_describes_inbound_attachments():
    hint = gateway_adapter._platform_hint(False)

    assert hint == gateway_adapter.PLATFORM_HINT
    assert "images and files" in hint
    assert "current turn" in hint
    assert "streamed incrementally as plain text" in hint
    assert "assistant-to-user file delivery is not supported" in hint.lower()
    assert "never claim to send files or images" in hint
    assert "present" not in hint
    assert "⟨answer⟩" not in hint


def test_platform_hint_with_ui_names_all_three_tools_and_same_turn():
    hint = gateway_adapter._platform_hint(True)

    assert hint.startswith(gateway_adapter.PLATFORM_HINT)
    assert "`iroh_present`" in hint
    assert "`iroh_prompt_user`" in hint
    assert "`iroh_render_spec`" in hint
    assert "same turn" in hint.lower()
    assert "⟨answer⟩" in hint
    assert "legacy" in hint.lower()
    assert "end the turn" not in hint.lower()


def test_present_schema_describes_compact_component_payload():
    import tools as iroh_tools

    schema = iroh_tools.PRESENT_TOOL_SCHEMA
    parameters = schema["parameters"]
    description = schema["description"].lower()

    assert schema["name"] == "present"
    assert parameters["type"] == "object"
    assert parameters["additionalProperties"] is False
    assert parameters["required"] == ["components"]
    assert parameters["properties"]["content"]["type"] == "string"
    components = parameters["properties"]["components"]
    assert components["type"] == "array"
    assert components["minItems"] == 1
    assert components["items"] != {"type": "object"}
    for term in ("display-only", "generative-ui", "ui frame limit"):
        assert term in description


class FakeContext:
    def __init__(self) -> None:
        self.platforms: list[dict] = []
        self.commands: list[dict] = []
        self.hooks: list[tuple[str, object]] = []

    def register_platform(self, **kwargs) -> None:
        _FAKE_PLATFORM_NAMES.add(kwargs["name"])
        self.platforms.append(kwargs)

    def register_command(self, **kwargs) -> None:
        self.commands.append(kwargs)

    def register_hook(self, name, callback) -> None:
        self.hooks.append((name, callback))


class FakeToolContext(FakeContext):
    def __init__(self, registry=None, manifest=None) -> None:
        super().__init__()
        self.registry = {} if registry is None else registry
        self.manifest = object() if manifest is None else manifest
        self.tool_registrations: list[dict] = []

    def register_tool(self, **kwargs):
        self.tool_registrations.append(kwargs)
        existing = self.registry.get(kwargs["name"])
        if existing is not None and existing["handler"] is not kwargs["handler"]:
            return None
        self.registry[kwargs["name"]] = kwargs
        return object()


def test_present_tool_registration_uses_iroh_toolset():
    import tools as iroh_tools

    ctx = FakeToolContext()

    assert iroh_tools.register_tools(ctx) is True
    assert [item["name"] for item in ctx.tool_registrations] == [
        "iroh_present",
        "iroh_prompt_user",
        "iroh_render_spec",
    ]
    registrations = {item["name"]: item for item in ctx.tool_registrations}
    assert registrations["iroh_present"]["schema"]["name"] == "iroh_present"
    assert (
        registrations["iroh_present"]["schema"]["parameters"]
        == iroh_tools.PRESENT_TOOL_SCHEMA["parameters"]
    )
    assert registrations["iroh_present"]["toolset"] == "iroh"
    assert registrations["iroh_present"]["default_platforms"] == ("iroh",)
    assert registrations["iroh_present"]["handler"] is iroh_tools._present
    assert registrations["iroh_present"]["is_async"] is False
    assert registrations["iroh_prompt_user"]["is_async"] is True
    assert registrations["iroh_render_spec"]["is_async"] is True


@pytest.mark.parametrize("args", [None, {}, {"components": []}])
def test_present_handler_returns_immediate_json_acknowledgement(args):
    import tools as iroh_tools

    result = iroh_tools._present(args, unexpected=True)

    assert isinstance(result, str)
    assert json.loads(result)["ok"] is True


def test_present_tool_registration_reuses_same_manifest():
    import tools as iroh_tools

    registry = {}
    manifest = object()
    deferred = FakeToolContext(registry, manifest)
    adapter = FakeToolContext(registry, manifest)

    assert iroh_tools.register_tools(deferred) is True
    handler = registry["iroh_present"]["handler"]
    assert iroh_tools.register_tools(adapter) is True

    assert adapter.tool_registrations == []
    assert registry["iroh_present"]["handler"] is handler


def test_present_tool_registration_without_interface_is_unavailable(caplog):
    import tools as iroh_tools

    with caplog.at_level(logging.INFO):
        available = iroh_tools.register_tools(FakeContext())

    assert available is False
    assert "plain-text platform hint" in caplog.text


def test_present_tool_registration_failure_is_unavailable(caplog):
    import tools as iroh_tools

    class BrokenToolContext(FakeToolContext):
        def register_tool(self, **kwargs):
            raise RuntimeError("sensitive registration detail")

    with caplog.at_level(logging.DEBUG):
        available = iroh_tools.register_tools(BrokenToolContext())

    assert available is False
    assert "sensitive registration detail" not in caplog.text


@pytest.fixture
def fake_hermes(monkeypatch):
    """Install minimal fake Hermes modules so register() can be exercised."""
    import dataclasses

    @dataclasses.dataclass
    class PlatformEntry:
        name: str = ""
        label: str = ""
        trusted_inbound: bool = False

    modules = {
        "gateway": type(sys)("gateway"),
        "gateway.config": type(sys)("gateway.config"),
        "gateway.platforms": type(sys)("gateway.platforms"),
        "gateway.platforms.base": type(sys)("gateway.platforms.base"),
        "gateway.platforms.event": type(sys)("gateway.platforms.event"),
        "gateway.platform_registry": type(sys)("gateway.platform_registry"),
    }
    modules["gateway.config"].Platform = FakePlatform
    modules["gateway.platforms.base"].BasePlatformAdapter = FakeAdapterBase
    modules["gateway.platforms.base"].SendResult = FakeSendResult
    modules["gateway.platforms.event"].MessageEvent = FakeEvent
    modules["gateway.platform_registry"].PlatformEntry = PlatformEntry
    for name, module in modules.items():
        monkeypatch.setitem(sys.modules, name, module)
    gateway_adapter.ChannelService.reset()
    _FAKE_PLATFORM_NAMES.clear()
    try:
        yield modules
    finally:
        _FAKE_PLATFORM_NAMES.clear()


def test_register_migrates_legacy_state_when_platform_is_disabled(
    fake_hermes, monkeypatch, tmp_path
):
    for name in (
        "HERMES_IROH_STATE_DIR",
        "HERMES_IROH_KEY_PATH",
        "HERMES_IROH_BLOBSD_SOCKET",
        "HERMES_IROH_FILES_DIR",
    ):
        monkeypatch.delenv(name, raising=False)
    home = tmp_path / "hermes-home"
    plugin = home / "profiles" / "work" / "plugins" / "iroh-channel"
    plugin.mkdir(parents=True)
    (plugin / "node.key").write_bytes(b"\x07" * transport.SECRET_KEY_BYTES)
    (plugin / "node.key").chmod(0o600)
    (plugin / "allowlist.json").write_text(
        '{"allowed_node_ids": []}', encoding="utf-8"
    )
    monkeypatch.setattr(transport, "PLUGIN_DIR", plugin)
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    state_dir = home / "profiles" / "work" / "plugin-state" / "iroh-channel"
    assert (state_dir / "node.key").read_bytes() == (
        b"\x07" * transport.SECRET_KEY_BYTES
    )
    assert (state_dir / "allowlist.json").is_file()
    assert not (plugin / "node.key").exists()
    service = gateway_adapter.ChannelService.get()
    assert service.blobsd_manager is None
    assert service.server is None
    gateway_adapter.ChannelService.reset()


def test_register_warns_once_when_iroh_sdk_is_missing(
    fake_hermes, monkeypatch, caplog
):
    monkeypatch.setattr(transport, "iroh_available", lambda: False)
    ctx = FakeContext()

    with caplog.at_level(logging.WARNING):
        gateway_adapter.register(ctx)

    warnings = [
        record.getMessage()
        for record in caplog.records
        if record.name == gateway_adapter.__name__
        and "iroh SDK is not importable" in record.getMessage()
    ]
    assert len(warnings) == 1
    assert "hermes plugins enable iroh-channel" in warnings[0]
    assert "iroh>=2.0,<3" in warnings[0]
    gateway_adapter.ChannelService.reset()


def test_register_is_quiet_when_iroh_sdk_is_available(
    fake_hermes, monkeypatch, caplog
):
    monkeypatch.setattr(transport, "iroh_available", lambda: True)
    ctx = FakeContext()

    with caplog.at_level(logging.WARNING):
        gateway_adapter.register(ctx)

    assert not any(
        "iroh SDK is not importable" in record.getMessage()
        for record in caplog.records
    )
    gateway_adapter.ChannelService.reset()


def test_register_wires_the_same_steps_in_the_same_order(fake_hermes, monkeypatch):
    import blobsd

    monkeypatch.delenv(blobsd.FILES_DIR_ENV, raising=False)
    events: list[tuple[str, str]] = []

    class OrderedContext(FakeToolContext):
        def register_tool(self, **kwargs):
            events.append(("tool", kwargs["name"]))
            return super().register_tool(**kwargs)

        def register_hook(self, name, callback):
            events.append(("hook", name))
            super().register_hook(name, callback)

        def register_platform(self, **kwargs):
            events.append(("platform", kwargs["name"]))
            super().register_platform(**kwargs)

        def register_command(self, **kwargs):
            events.append(("command", kwargs["name"]))
            super().register_command(**kwargs)

    ctx = OrderedContext()

    gateway_adapter.register(ctx)

    assert events == [
        ("tool", "iroh_present"),
        ("tool", "iroh_prompt_user"),
        ("tool", "iroh_render_spec"),
        ("hook", "pre_tool_call"),
        ("platform", "iroh"),
        ("command", "iroh_info"),
        ("command", "iroh-info"),
        ("command", "iroh_allow"),
        ("command", "iroh-allow"),
        ("command", "iroh_revoke"),
        ("command", "iroh-revoke"),
    ]
    gateway_adapter.ChannelService.reset()


def test_register_records_one_platform(fake_hermes):
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    assert len(ctx.platforms) == 1
    registration = ctx.platforms[0]
    assert registration["name"] == "iroh"
    assert registration["label"] == gateway_adapter.PLATFORM_LABEL
    assert callable(registration["adapter_factory"])
    assert callable(registration["check_fn"])
    assert callable(registration["validate_config"])
    assert registration["max_message_length"] == 0
    assert "platform_hint" in registration
    gateway_adapter.ChannelService.reset()


def test_register_without_tool_interface_uses_base_hint(fake_hermes):
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    assert ctx.platforms[0]["platform_hint"] == gateway_adapter.PLATFORM_HINT
    assert "⟨answer⟩" not in ctx.platforms[0]["platform_hint"]
    gateway_adapter.ChannelService.reset()


def test_register_when_tool_registration_is_rejected_uses_base_hint(fake_hermes):
    class RejectedToolContext(FakeToolContext):
        def register_tool(self, **kwargs):
            self.tool_registrations.append(kwargs)
            return None

    ctx = RejectedToolContext()

    gateway_adapter.register(ctx)

    assert ctx.registry == {}
    assert ctx.platforms[0]["platform_hint"] == gateway_adapter.PLATFORM_HINT
    assert "⟨answer⟩" not in ctx.platforms[0]["platform_hint"]
    assert {command["name"] for command in ctx.commands} == {
        "iroh_info",
        "iroh_allow",
        "iroh_revoke",
        "iroh-info",
        "iroh-allow",
        "iroh-revoke",
    }
    gateway_adapter.ChannelService.reset()


def test_register_with_tool_interface_adds_interactive_hint(fake_hermes):
    ctx = FakeToolContext()

    gateway_adapter.register(ctx)

    assert ctx.registry["iroh_present"]["toolset"] == "iroh"
    assert "iroh_present" in ctx.platforms[0]["platform_hint"]
    assert "⟨answer⟩" in ctx.platforms[0]["platform_hint"]
    gateway_adapter.ChannelService.reset()


def test_register_reuses_deferred_present_tool(fake_hermes):
    import tools as iroh_tools

    registry = {}
    manifest = object()
    deferred = FakeToolContext(registry, manifest)
    adapter = FakeToolContext(registry, manifest)
    assert iroh_tools.register_tools(deferred) is True
    handler = registry["iroh_present"]["handler"]

    gateway_adapter.register(adapter)

    assert adapter.tool_registrations == []
    assert registry["iroh_present"]["handler"] is handler
    assert "⟨answer⟩" in adapter.platforms[0]["platform_hint"]
    gateway_adapter.ChannelService.reset()


def test_register_captures_full_tool_args_for_later_progress(fake_hermes):
    ctx = FakeContext()
    gateway_adapter.register(ctx)
    hooks = [item for item in ctx.hooks if item[0] == "pre_tool_call"]
    assert len(hooks) == 1

    hooks[0][1](
        tool_name="web_search",
        args={"query": QUERY, "api_key": "sk-secret"},
        session_id="hermes-s1",
        tool_call_id="call_1",
    )

    pending = gateway_adapter.ChannelService.get().pending_tool_calls("hermes-s1")
    assert pending[0]["id"] == "call_1"
    assert pending[0]["name"] == "web_search"
    assert pending[0]["arguments"]["query"] == QUERY
    gateway_adapter.ChannelService.reset()


def test_register_then_adapter_factory_constructs_platform(fake_hermes):
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    factory = ctx.platforms[0]["adapter_factory"]
    adapter = factory(None)

    assert isinstance(adapter, FakeAdapterBase)
    assert adapter.platform.name == "iroh"
    gateway_adapter.ChannelService.reset()


def test_register_feature_detects_trusted_inbound(fake_hermes):
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    assert ctx.platforms[0]["trusted_inbound"] is True
    gateway_adapter.ChannelService.reset()


def test_register_omits_trusted_inbound_when_unsupported(fake_hermes):
    fake_hermes["gateway.platform_registry"].PlatformEntry = type(
        "PlatformEntry",
        (),
        {"__dataclass_fields__": {"name": None, "label": None}},
    )
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    assert "trusted_inbound" not in ctx.platforms[0]
    gateway_adapter.ChannelService.reset()


def test_register_registers_all_commands(fake_hermes):
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    names = {command["name"] for command in ctx.commands}
    assert names == {
        "iroh_info",
        "iroh_allow",
        "iroh_revoke",
        "iroh-info",
        "iroh-allow",
        "iroh-revoke",
    }
    for command in ctx.commands:
        assert callable(command["handler"])
        assert command["description"]
    gateway_adapter.ChannelService.reset()


def test_register_registers_messaging_command_aliases(fake_hermes):
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    handlers = {command["name"]: command["handler"] for command in ctx.commands}
    for documented_name in ("iroh_info", "iroh_allow", "iroh_revoke"):
        messaging_name = documented_name.replace("_", "-")
        assert handlers[messaging_name] is handlers[documented_name]
    gateway_adapter.ChannelService.reset()


def test_register_omits_install_hint_when_unsupported(fake_hermes):
    fake_hermes["gateway.platform_registry"].PlatformEntry = type(
        "PlatformEntry",
        (),
        {"__dataclass_fields__": {"name": None, "label": None}},
    )
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    assert "install_hint" not in ctx.platforms[0]
    gateway_adapter.ChannelService.reset()


async def test_registered_command_handlers_are_awaitable(fake_hermes, tmp_path):
    ctx = FakeContext()
    gateway_adapter.register(ctx)
    service = gateway_adapter.ChannelService.get()
    service.key_store = transport.NodeKeyStore(
        path=tmp_path / "node.key", backend=FakeBackend()
    )
    service.allowlist = FakeAllowlist(path=tmp_path / "allowlist.json")
    handlers = {command["name"]: command["handler"] for command in ctx.commands}

    info = await handlers["iroh_info"]("")
    allowed = await handlers["iroh_allow"](NODE_A)
    allow_usage = await handlers["iroh_allow"]("")
    revoked = await handlers["iroh_revoke"](NODE_A)
    revoke_usage = await handlers["iroh_revoke"]("")

    assert service.node_id() in info
    assert allowed == f"allowlisted: {NODE_A}"
    assert "usage" in allow_usage.lower()
    assert revoked == f"revoked: {NODE_A}"
    assert "usage" in revoke_usage.lower()
    gateway_adapter.ChannelService.reset()


def test_check_requirements_reflects_iroh_availability(monkeypatch):
    monkeypatch.setattr(transport, "iroh_available", lambda: False)
    assert gateway_adapter._check_requirements() is False
    monkeypatch.setattr(transport, "iroh_available", lambda: True)
    assert gateway_adapter._check_requirements() is True


def test_module_imports_without_hermes():
    source = Path(gateway_adapter.__file__).read_text(encoding="utf-8")
    top_level = [
        line
        for line in source.splitlines()
        if line.startswith(("import ", "from ")) and "transport" not in line
    ]
    assert all("gateway" not in line for line in top_level)


# --------------------------------------------------------------------------- #
# Inbound blob sidecar probing and wiring (`blobs-in`)
# --------------------------------------------------------------------------- #

SIDECAR_NODE = "c" * 64
INBOX_PATH = "/private/state/blobsd-inbox"


class _BlobsSidecarManager:
    def __init__(
        self,
        *,
        ready: bool = True,
        info: dict | None = None,
        ready_error: Exception | None = None,
        info_error: Exception | None = None,
    ) -> None:
        self.ready = ready
        self.info = info if info is not None else {
            "version": "0.1.0",
            "alpn": "/iroh-bytes/4",
            "node_id": SIDECAR_NODE,
            "root": "/srv/files",
            "inbox": INBOX_PATH,
        }
        self.ready_error = ready_error
        self.info_error = info_error
        self.started = False
        self.stopped = False

    def is_ready(self) -> bool:
        if self.ready_error is not None:
            raise self.ready_error
        return self.ready

    def sidecar_info(self) -> dict:
        if self.info_error is not None:
            raise self.info_error
        return dict(self.info)

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True


def _blobs_in_service(tmp_path, manager):
    import blobsd

    service = make_service(tmp_path)
    service.allowlist = allow_node_allowlist(tmp_path)
    service.blobsd_config = blobsd.BlobsdConfig(
        files_dir=tmp_path / "files",
        socket_path=tmp_path / "blobsd.sock",
    )
    service.blobsd_manager = manager
    return service


async def test_blobs_in_probe_requires_ready_sidecar_expected_alpn_and_identity(
    tmp_path,
):
    service = _blobs_in_service(tmp_path, _BlobsSidecarManager())
    assert service.blobs_in_available() is True
    assert service.blobs_in_probe() == (SIDECAR_NODE, INBOX_PATH)

    for manager in (
        None,
        _BlobsSidecarManager(ready=False),
        _BlobsSidecarManager(ready_error=RuntimeError("boom")),
        _BlobsSidecarManager(info_error=RuntimeError("boom")),
        _BlobsSidecarManager(info={"alpn": "/wrong", "node_id": SIDECAR_NODE, "inbox": INBOX_PATH}),
        _BlobsSidecarManager(info={"alpn": "/iroh-bytes/4", "node_id": "bad", "inbox": INBOX_PATH}),
        _BlobsSidecarManager(info={"alpn": "/iroh-bytes/4", "node_id": SIDECAR_NODE}),
        _BlobsSidecarManager(info={"alpn": "/iroh-bytes/4", "node_id": SIDECAR_NODE, "inbox": ""}),
    ):
        service.blobsd_manager = manager
        assert service.blobs_in_probe() is None
        assert service.blobs_in_available() is False


async def test_blobs_in_probe_falls_back_to_manager_info_attr(tmp_path):
    class OldManager:
        def __init__(self):
            self._info = {
                "alpn": "/iroh-bytes/4",
                "node_id": SIDECAR_NODE,
                "inbox": INBOX_PATH,
            }

        def is_ready(self):
            return True

    service = _blobs_in_service(tmp_path, OldManager())
    assert service.blobs_in_probe() == (SIDECAR_NODE, INBOX_PATH)


async def test_service_start_wires_blobs_in_and_hello_hides_inbox(
    tmp_path, monkeypatch
):
    service = _blobs_in_service(tmp_path, _BlobsSidecarManager())

    async def fake_start(server_self):
        server_self._endpoint = object()

    monkeypatch.setattr(transport.ChannelServer, "start", fake_start)
    server = await service.start()
    try:
        assert server.blobs_in_probe == service.blobs_in_probe
        assert server.blobs_receive == service.receive_inbound_blob
        send = FakeSend()
        hello = OneShotBi(
            send, OneShotRecv(b'{"type":"hello","protocol":4}\n')
        )
        await server._serve_stream(hello, NODE_A)
        frame = send.frames()[0]
        assert "blobs-in" in frame["features"]
        assert frame["blobs_node_id"] == SIDECAR_NODE
        assert INBOX_PATH not in json.dumps(frame)
    finally:
        await service.stop()


async def test_service_start_omits_blobs_in_when_sidecar_unavailable(
    tmp_path, monkeypatch
):
    for manager in (
        None,
        _BlobsSidecarManager(ready=False),
        _BlobsSidecarManager(
            info={"alpn": "/wrong", "node_id": SIDECAR_NODE, "inbox": INBOX_PATH}
        ),
    ):
        service = _blobs_in_service(tmp_path, manager)

        async def fake_start(server_self):
            server_self._endpoint = object()

        monkeypatch.setattr(transport.ChannelServer, "start", fake_start)
        server = await service.start()
        try:
            send = FakeSend()
            hello = OneShotBi(
                send, OneShotRecv(b'{"type":"hello","protocol":4}\n')
            )
            await server._serve_stream(hello, NODE_A)
            frame = send.frames()[0]
            assert "blobs-in" not in frame["features"]
            assert "blobs_node_id" not in frame
            assert INBOX_PATH not in json.dumps(frame)
        finally:
            await service.stop()


async def test_receive_inbound_blob_uses_configured_socket_and_inbox(
    tmp_path, monkeypatch
):
    import blobsd

    service = _blobs_in_service(tmp_path, _BlobsSidecarManager())
    calls = []

    async def fake_receive(socket_path, **kwargs):
        calls.append((socket_path, kwargs))
        return b"abc"

    monkeypatch.setattr(blobsd, "receive", fake_receive)
    data = await service.receive_inbound_blob(
        ticket="SECRET-TICKET",
        expected_node_id=NODE_A,
        expected_size=3,
        max_bytes=3,
        timeout=4.5,
        inbox=INBOX_PATH,
    )
    assert data == b"abc"
    assert calls == [
        (
            service.blobsd_config.socket_path,
            {
                "ticket": "SECRET-TICKET",
                "expected_node_id": NODE_A,
                "expected_size": 3,
                "max_bytes": 3,
                "inbox": INBOX_PATH,
                "timeout": 4.5,
            },
        )
    ]

    async def failing_receive(socket_path, **kwargs):
        raise blobsd.BlobsdReceiveError("node_mismatch")

    monkeypatch.setattr(blobsd, "receive", failing_receive)
    with pytest.raises(blobsd.BlobsdReceiveError) as excinfo:
        await service.receive_inbound_blob(
            ticket="SECRET-TICKET",
            expected_node_id=NODE_A,
            expected_size=3,
            max_bytes=3,
            timeout=1.0,
        )
    assert excinfo.value.code == "node_mismatch"
    assert "SECRET-TICKET" not in str(excinfo.value)
