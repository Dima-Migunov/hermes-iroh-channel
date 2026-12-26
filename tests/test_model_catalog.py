"""Model catalog: request parsing, bounds, stream dispatch, adapter mapping."""

from __future__ import annotations

import json
import logging
import sys
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import gateway_adapter
import transport

NODE_A = "a" * 64
NODE_B = "b" * 64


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


class EofRecv:
    def __init__(self, payload: bytes) -> None:
        self.payload = payload

    async def read(self, size_limit: int) -> bytes:
        if not self.payload:
            return b""
        data, self.payload = self.payload[:size_limit], self.payload[size_limit:]
        return data


class FakeBi:
    def __init__(self, payload: bytes) -> None:
        self._recv = EofRecv(payload)
        self._send = FakeSend()

    def recv(self) -> EofRecv:
        return self._recv

    def send(self) -> FakeSend:
        return self._send

    def frames(self) -> list[dict]:
        return self._send.frames()


def make_server(tmp_path, **kwargs) -> transport.ChannelServer:
    path = tmp_path / "allowlist.json"
    path.write_text(
        json.dumps({"allowed_node_ids": [NODE_A]}), encoding="utf-8"
    )
    path.chmod(0o600)
    return transport.ChannelServer(
        key_store=transport.NodeKeyStore(path=tmp_path / "node.key"),
        allowlist=transport.Allowlist(path=path, env_reader=lambda: ""),
        **kwargs,
    )


def models_line(session_id: str | None = "default") -> bytes:
    payload: dict = {"type": "models"}
    if session_id is not None:
        payload["session_id"] = session_id
    return json.dumps(payload).encode() + b"\n"


def prompt_line(text: str = "hi", session_id: str = "default") -> bytes:
    payload = {"type": "prompt", "session_id": session_id, "text": text}
    return json.dumps(payload).encode() + b"\n"


def provider_row(
    slug: str = "openai",
    name: str = "OpenAI",
    models: list | tuple = ("gpt-5.1",),
    **extra,
) -> dict:
    row = {
        "slug": slug,
        "name": name,
        "models": list(models),
        "total_models": len(models),
        "is_current": False,
    }
    row.update(extra)
    return row


def catalog_provider(catalog):
    calls: list[tuple[str, str]] = []

    async def provider(node_id: str, session_id: str):
        calls.append((node_id, session_id))
        if isinstance(catalog, Exception):
            raise catalog
        return catalog

    provider.calls = calls
    return provider


# --------------------------------------------------------------------------- #
# Request parsing
# --------------------------------------------------------------------------- #


def test_models_request_uses_the_given_session_id():
    assert transport.parse_models_request(models_line("conv-1")) == "conv-1"


@pytest.mark.parametrize(
    "raw",
    [
        b'{"type":"models"}\n',
        b'{"type":"models","session_id":null}\n',
        b'{"type":"models","session_id":"   "}\n',
    ],
)
def test_models_request_defaults_the_session_id(raw):
    assert transport.parse_models_request(raw) == "default"


@pytest.mark.parametrize(
    "session_id",
    ["../bad", "a/b", "dot..dot", "has space", "x" * 129, "line\nbreak"],
)
def test_models_request_rejects_invalid_session_ids(session_id):
    raw = json.dumps({"type": "models", "session_id": session_id}).encode() + b"\n"

    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_models_request(raw)

    assert excinfo.value.code == transport.ERR_INVALID_PROMPT


@pytest.mark.parametrize(
    "raw",
    [
        b'{"type":"prompt","text":"hi"}\n',
        b'{"type":"hello","protocol":4}\n',
        b"not json\n",
        b'["models"]\n',
    ],
)
def test_non_models_frames_are_not_claimed_by_the_parser(raw):
    if raw.startswith(b"{"):
        assert transport.parse_models_request(raw) is None
    else:
        with pytest.raises(transport.PromptError):
            transport.parse_models_request(raw)


# --------------------------------------------------------------------------- #
# Catalog cleaner
# --------------------------------------------------------------------------- #


def test_clean_catalog_keeps_order_and_only_documented_fields():
    frame = transport.clean_model_catalog(
        {
            "providers": [
                provider_row(
                    "openai",
                    models=["gpt-5.1"],
                    base_url="https://secret.example",
                    api_key="sk-secret",
                ),
                provider_row(
                    "anthropic",
                    "Anthropic",
                    models=["claude"],
                    is_current=True,
                ),
            ],
            "current_model": "claude",
            "current_provider": "anthropic",
        }
    )

    assert frame == {
        "type": "models",
        "providers": [
            {
                "slug": "openai",
                "name": "OpenAI",
                "models": ["gpt-5.1"],
                "total_models": 1,
                "is_current": False,
            },
            {
                "slug": "anthropic",
                "name": "Anthropic",
                "models": ["claude"],
                "total_models": 1,
                "is_current": True,
            },
        ],
        "current_model": "claude",
        "current_provider": "anthropic",
    }
    assert "secret" not in transport.encode_frame(frame).decode()


@pytest.mark.parametrize(
    "entry",
    [
        "not a dict",
        provider_row(slug=""),
        provider_row(slug="s" * (transport.MAX_MODEL_PROVIDER_SLUG + 1)),
        provider_row(name="n" * (transport.MAX_MODEL_PROVIDER_NAME + 1)),
        {**provider_row(), "models": "not a list"},
        provider_row(total_models="1"),
        provider_row(total_models=-1),
        provider_row(total_models=transport.MAX_MODEL_TOTAL + 1),
        provider_row(is_current="yes"),
    ],
)
def test_clean_catalog_drops_malformed_providers(entry):
    frame = transport.clean_model_catalog(
        {"providers": [entry, provider_row("valid")]}
    )

    assert frame is not None
    assert [provider["slug"] for provider in frame["providers"]] == ["valid"]


def test_clean_catalog_filters_invalid_model_ids():
    frame = transport.clean_model_catalog(
        {
            "providers": [
                provider_row(
                    models=["keep", "", 3, "m" * (transport.MAX_MODEL_ID + 1)]
                )
            ]
        }
    )

    assert frame["providers"][0]["models"] == ["keep"]


def test_clean_catalog_caps_providers_models_and_total():
    providers = [
        provider_row(f"p{index}", models=["m"] * 10) for index in range(120)
    ]
    frame = transport.clean_model_catalog({"providers": providers})
    assert len(frame["providers"]) == transport.MAX_MODEL_PROVIDERS
    assert [row["slug"] for row in frame["providers"]] == [
        f"p{index}" for index in range(transport.MAX_MODEL_PROVIDERS)
    ]

    frame = transport.clean_model_catalog(
        {"providers": [provider_row(models=["m"] * 600)]}
    )
    assert len(frame["providers"][0]["models"]) == transport.MAX_MODELS_PER_PROVIDER

    frame = transport.clean_model_catalog(
        {"providers": [provider_row(f"p{index}", models=["m"] * 500) for index in range(12)]}
    )
    assert sum(len(row["models"]) for row in frame["providers"]) == (
        transport.MAX_MODEL_IDS
    )


def test_clean_catalog_trims_the_tail_to_one_mib():
    model_id = "m" * transport.MAX_MODEL_ID
    providers = [
        provider_row(f"p{index}", models=[model_id] * 60) for index in range(100)
    ]

    frame = transport.clean_model_catalog({"providers": providers})

    encoded = transport.encode_frame(frame)
    assert len(encoded) <= transport.MAX_MODEL_CATALOG_BYTES
    assert frame["providers"]
    assert [row["slug"] for row in frame["providers"]] == [
        f"p{index}" for index in range(len(frame["providers"]))
    ]


def test_clean_catalog_reports_unavailable_for_none_or_wrong_shape():
    assert transport.clean_model_catalog(None) is None
    assert transport.clean_model_catalog({"providers": "nope"}) is None


def test_clean_catalog_bounds_current_values():
    frame = transport.clean_model_catalog(
        {
            "providers": [],
            "current_model": "m" * (transport.MAX_MODEL_CURRENT + 1),
            "current_provider": 7,
        }
    )

    assert len(frame["current_model"]) == transport.MAX_MODEL_CURRENT
    assert frame["current_provider"] == ""


def test_clean_catalog_carries_mode_fields():
    frame = transport.clean_model_catalog(
        {
            "providers": [
                provider_row(
                    "openai",
                    is_current=True,
                    modes={"gpt-5.1": ["instant", "thinking"]},
                )
            ],
            "current_model": "gpt-5.1",
            "current_provider": "openai",
            "current_mode": "thinking",
        }
    )

    assert frame["providers"][0]["modes"] == {"gpt-5.1": ["instant", "thinking"]}
    assert frame["current_mode"] == "thinking"


def test_clean_catalog_omits_mode_fields_when_absent():
    frame = transport.clean_model_catalog(
        {"providers": [provider_row("openai")], "current_mode": ""}
    )

    assert "modes" not in frame["providers"][0]
    assert "current_mode" not in frame

    frame = transport.clean_model_catalog(
        {"providers": [provider_row("openai")], "current_mode": 7}
    )
    assert "current_mode" not in frame


def test_clean_catalog_bounds_mode_entries():
    row = provider_row(
        "openai",
        models=["gpt-5.1", "gpt-4"],
        modes={
            "gpt-5.1": ["ok", "", 3, "m" * (transport.MAX_MODEL_MODE_NAME + 1)]
            + ["x"] * 12,
            "gpt-4": "not-a-list",
            "ghost-model": ["sneaky"],
            7: ["int-key"],
        },
    )
    frame = transport.clean_model_catalog({"providers": [row]})

    assert frame["providers"][0]["modes"] == {"gpt-5.1": ["ok"] + ["x"] * 7}


def test_clean_catalog_bounds_current_mode():
    frame = transport.clean_model_catalog(
        {
            "providers": [],
            "current_mode": "m" * (transport.MAX_MODEL_MODE_NAME + 5),
        }
    )

    assert len(frame["current_mode"]) == transport.MAX_MODEL_MODE_NAME


# --------------------------------------------------------------------------- #
# Hello feature
# --------------------------------------------------------------------------- #


def test_hello_advertises_models_only_when_available():
    plain = transport.parse_hello(b'{"type":"hello","protocol":4}\n')
    with_models = transport.parse_hello(
        b'{"type":"hello","protocol":4}\n', models=True
    )

    assert "models" not in plain["features"]
    assert "model_modes" not in plain["features"]
    assert with_models["features"] == [
        "attachments",
        "generative-ui",
        "ui-control",
        "models",
        "model_modes",
    ]


async def test_server_hello_advertises_models_only_with_a_provider(tmp_path):
    server = make_server(tmp_path)

    plain = FakeBi(b'{"type":"hello","protocol":4}\n')
    await server._serve_stream(plain, NODE_A)
    assert "models" not in plain.frames()[0]["features"]
    assert "model_modes" not in plain.frames()[0]["features"]

    server.model_catalog_provider = catalog_provider({"providers": []})
    with_models = FakeBi(b'{"type":"hello","protocol":4}\n')
    await server._serve_stream(with_models, NODE_A)
    assert with_models.frames()[0]["features"] == [
        "attachments",
        "generative-ui",
        "ui-control",
        "models",
        "model_modes",
    ]


# --------------------------------------------------------------------------- #
# Stream dispatch
# --------------------------------------------------------------------------- #


async def test_server_returns_one_bounded_catalog_line(tmp_path):
    server = make_server(tmp_path)
    catalog = {
        "providers": [provider_row("openai", is_current=True)],
        "current_model": "gpt-5.1",
        "current_provider": "openai",
    }
    provider = catalog_provider(catalog)
    server.model_catalog_provider = provider

    bi = FakeBi(models_line("conv-1"))
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {
            "type": "models",
            "providers": catalog["providers"],
            "current_model": "gpt-5.1",
            "current_provider": "openai",
        }
    ]
    assert bi._send.closed is True
    assert provider.calls == [(NODE_A, "conv-1")]
    assert server._sessions == {}


@pytest.mark.parametrize(
    "raw", [models_line(None), models_line("   ")]
)
async def test_server_defaults_the_catalog_session_id(tmp_path, raw):
    server = make_server(tmp_path)
    provider = catalog_provider({"providers": []})
    server.model_catalog_provider = provider

    await server._serve_stream(FakeBi(raw), NODE_A)

    assert provider.calls == [(NODE_A, "default")]


async def test_server_rejects_an_invalid_catalog_request(tmp_path):
    server = make_server(tmp_path)
    provider = catalog_provider({"providers": []})
    server.model_catalog_provider = provider

    bi = FakeBi(b'{"type":"models","session_id":"../bad"}\n')
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_INVALID_PROMPT}
    ]
    assert provider.calls == []
    assert server._sessions == {}


async def test_server_reports_unavailable_without_a_provider(tmp_path):
    server = make_server(tmp_path)

    bi = FakeBi(models_line())
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_MODEL_CATALOG_UNAVAILABLE}
    ]
    assert bi._send.closed is True


async def test_server_reports_unavailable_when_the_provider_returns_none(tmp_path):
    server = make_server(tmp_path)
    server.model_catalog_provider = catalog_provider(None)

    bi = FakeBi(models_line())
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_MODEL_CATALOG_UNAVAILABLE}
    ]


async def test_server_reports_unavailable_when_the_provider_raises(tmp_path):
    server = make_server(tmp_path)
    server.model_catalog_provider = catalog_provider(RuntimeError("secret"))

    bi = FakeBi(models_line())
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_MODEL_CATALOG_UNAVAILABLE}
    ]


async def test_catalog_request_is_read_only_and_keeps_the_rate_limit(tmp_path):
    server = make_server(tmp_path, max_prompts_per_minute=1)
    server.model_catalog_provider = catalog_provider({"providers": []})
    invoked: list[str] = []

    async def handler(session, text):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)

    for _ in range(3):
        catalog_stream = FakeBi(models_line())
        await server._serve_stream(catalog_stream, NODE_A)
        assert catalog_stream.frames()[0]["type"] == "models"
        assert server._sessions == {}

    prompt_stream = FakeBi(prompt_line("hello"))
    await server._serve_stream(prompt_stream, NODE_A)

    assert invoked == ["hello"]
    assert prompt_stream.frames()[0] == {
        "type": "start",
        "session_id": "default",
    }
    assert server._sessions == {}


async def test_unauthorized_catalog_request_is_refused(tmp_path):
    server = make_server(tmp_path)
    provider = catalog_provider({"providers": []})
    server.model_catalog_provider = provider

    bi = FakeBi(models_line())
    await server._serve_stream(bi, NODE_B)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_UNAUTHORIZED}
    ]
    assert provider.calls == []


async def test_oversized_catalog_request_is_rejected(tmp_path):
    server = make_server(tmp_path)
    provider = catalog_provider({"providers": []})
    server.model_catalog_provider = provider
    payload = (
        b'{"type":"models","session_id":"'
        + b"a" * (transport.MAX_PROMPT_BYTES + 1)
        + b'"}\n'
    )

    bi = FakeBi(payload)
    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_PROMPT_TOO_LARGE}
    ]
    assert provider.calls == []


async def test_catalog_failure_leaves_the_next_prompt_unaffected(tmp_path):
    server = make_server(tmp_path)
    server.model_catalog_provider = catalog_provider(RuntimeError("boom"))
    invoked: list[str] = []

    async def handler(session, text):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)

    failed = FakeBi(models_line())
    await server._serve_stream(failed, NODE_A)
    assert failed.frames()[0]["message"] == (
        transport.ERR_MODEL_CATALOG_UNAVAILABLE
    )

    prompt_stream = FakeBi(prompt_line("still works"))
    await server._serve_stream(prompt_stream, NODE_A)

    assert invoked == ["still works"]
    assert prompt_stream.frames()[-1] == {"type": "done"}


# --------------------------------------------------------------------------- #
# Gateway adapter provider
# --------------------------------------------------------------------------- #


class FakeCatalogAdapter:
    def __init__(self, settings, providers) -> None:
        self.settings = settings
        self.providers = providers
        self.sources: list[SimpleNamespace] = []
        self.thread_ids: list[int] = []
        self.picker_calls: list[tuple[int, bool]] = []

    def build_source(self, **kwargs):
        source = SimpleNamespace(**kwargs)
        self.sources.append(source)
        return source

    def get_session_model_settings(self, source):
        del source
        self.thread_ids.append(threading.get_ident())
        if isinstance(self.settings, Exception):
            raise self.settings
        return self.settings

    def list_session_model_picker_providers(
        self, source, *, max_models, include_moa
    ):
        del source
        self.thread_ids.append(threading.get_ident())
        self.picker_calls.append((max_models, include_moa))
        if isinstance(self.providers, Exception):
            raise self.providers
        return self.providers


def test_catalog_provider_requires_both_public_accessors():
    adapter = FakeCatalogAdapter({}, [])
    adapter.list_session_model_picker_providers = None

    assert gateway_adapter.build_model_catalog_provider(adapter) is None

    adapter = FakeCatalogAdapter({}, [])
    adapter.get_session_model_settings = None

    assert gateway_adapter.build_model_catalog_provider(adapter) is None


async def test_catalog_provider_maps_rows_and_defaults():
    adapter = FakeCatalogAdapter(
        {
            "model": "gpt-5.1",
            "provider": "openai",
            "base_url": "https://secret.example",
        },
        [
            {
                "slug": "openai",
                "name": "OpenAI",
                "models": ["gpt-5.1"],
                "base_url": "https://secret.example",
                "api_key": "sk-secret",
            },
            {
                "slug": "anthropic",
                "name": "Anthropic",
                "models": ["claude"],
                "total_models": 1,
                "is_current": False,
            },
        ],
    )
    provider = gateway_adapter.build_model_catalog_provider(adapter)

    catalog = await provider(NODE_A, "conv-1")

    assert catalog == {
        "providers": [
            {
                "slug": "openai",
                "name": "OpenAI",
                "models": ["gpt-5.1"],
                "total_models": 1,
                "is_current": True,
            },
            {
                "slug": "anthropic",
                "name": "Anthropic",
                "models": ["claude"],
                "total_models": 1,
                "is_current": False,
            },
        ],
        "current_model": "gpt-5.1",
        "current_provider": "openai",
    }
    assert adapter.sources[0].chat_id == transport.make_chat_id(
        NODE_A, "conv-1"
    )
    assert adapter.sources[0].chat_name == NODE_A
    assert adapter.picker_calls == [(transport.MAX_MODELS_PER_PROVIDER, True)]
    assert "secret" not in json.dumps(catalog)


async def test_catalog_provider_reports_none_for_missing_accessor_results():
    adapter = FakeCatalogAdapter(None, [])
    provider = gateway_adapter.build_model_catalog_provider(adapter)
    assert await provider(NODE_A, "s") is None

    adapter = FakeCatalogAdapter({}, None)
    provider = gateway_adapter.build_model_catalog_provider(adapter)
    assert await provider(NODE_A, "s") is None


async def test_catalog_provider_logs_only_the_exception_class(caplog):
    adapter = FakeCatalogAdapter(RuntimeError("secret-token"), [])
    provider = gateway_adapter.build_model_catalog_provider(adapter)

    with caplog.at_level(logging.DEBUG):
        assert await provider(NODE_A, "s") is None

    assert "RuntimeError" in caplog.text
    assert "secret-token" not in caplog.text


async def test_catalog_provider_runs_accessors_off_the_event_loop():
    adapter = FakeCatalogAdapter(
        {"model": "gpt-5.1", "provider": "openai"},
        [provider_row("openai", is_current=True)],
    )
    provider = gateway_adapter.build_model_catalog_provider(adapter)
    main_thread = threading.get_ident()

    await provider(NODE_A, "s")

    assert len(adapter.thread_ids) == 2
    assert all(thread_id != main_thread for thread_id in adapter.thread_ids)


class FakeSecret:
    def __init__(self, raw: bytes) -> None:
        self.raw = raw

    def to_bytes(self) -> bytes:
        return self.raw

    def public(self) -> str:
        return NODE_A


class FakeBackend:
    def generate(self):
        return FakeSecret(b"\x2a" * transport.SECRET_KEY_BYTES)

    def load(self, raw):
        return FakeSecret(raw)

    def to_bytes(self, secret):
        return secret.raw

    def node_id(self, secret):
        return secret.public()


async def test_connect_wires_the_catalog_provider_and_hello_feature(
    tmp_path, monkeypatch
):
    async def fake_start(self):
        self._endpoint = object()

    monkeypatch.setattr(transport.ChannelServer, "start", fake_start)
    monkeypatch.setattr(
        gateway_adapter, "build_managed_files_handler", lambda service: None
    )
    service = gateway_adapter.ChannelService(
        key_store=transport.NodeKeyStore(
            path=tmp_path / "node.key", backend=FakeBackend()
        ),
        allowlist=transport.Allowlist(
            path=tmp_path / "allowlist.json", env_reader=lambda: NODE_A
        ),
    )

    class Base:
        def __init__(self, config, platform) -> None:
            self.config = config
            self.platform = platform

        def build_source(self, **kwargs):
            return SimpleNamespace(**kwargs)

        def _mark_connected(self) -> None:
            pass

    adapter_class = gateway_adapter.build_adapter_class(
        service,
        Base,
        "iroh",
        lambda **kwargs: SimpleNamespace(**kwargs),
        lambda **kwargs: SimpleNamespace(**kwargs),
    )

    without = adapter_class(None)
    assert await without.connect() is True
    server = service.server
    assert server.model_catalog_provider is None
    plain = FakeBi(b'{"type":"hello","protocol":4}\n')
    await server._serve_stream(plain, NODE_A)
    assert "models" not in plain.frames()[0]["features"]

    with_accessors = adapter_class(None)
    with_accessors.get_session_model_settings = lambda source: {
        "model": "gpt-5.1",
        "provider": "openai",
    }
    with_accessors.list_session_model_picker_providers = (
        lambda source, *, max_models, include_moa: []
    )
    assert await with_accessors.connect() is True
    assert server.model_catalog_provider is not None
    featured = FakeBi(b'{"type":"hello","protocol":4}\n')
    await server._serve_stream(featured, NODE_A)
    assert featured.frames()[0]["features"] == [
        "attachments",
        "generative-ui",
        "ui-control",
        "models",
        "model_modes",
    ]
