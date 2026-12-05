"""Command catalog: provider mapping, wire bounds, and the opt-in hello."""

from __future__ import annotations

import json
import sys
import types
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import gateway_adapter
import transport

NODE_A = "a" * 64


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


def make_server(tmp_path) -> transport.ChannelServer:
    path = tmp_path / "allowlist.json"
    path.write_text(
        json.dumps({"allowed_node_ids": [NODE_A]}), encoding="utf-8"
    )
    path.chmod(0o600)
    return transport.ChannelServer(
        key_store=transport.NodeKeyStore(path=tmp_path / "node.key"),
        allowlist=transport.Allowlist(path=path, env_reader=lambda: ""),
    )


def hello_line(commands: bool = False) -> bytes:
    payload = {"type": "hello", "protocol": 3}
    if commands:
        payload["commands"] = True
    return json.dumps(payload).encode() + b"\n"


# --------------------------------------------------------------------------- #
# Provider
# --------------------------------------------------------------------------- #


def _commands_module(registry) -> types.ModuleType:
    module = types.ModuleType("hermes_cli.commands")
    module.COMMAND_REGISTRY = registry
    module.normalize_command_name = (
        lambda name: name.strip().lstrip("/").lower().replace("_", "-")
    )
    module._is_gateway_available = (
        lambda command, overrides=None: not command.cli_only
    )
    module.infer_argument_mode = lambda command: command.argument_mode
    return module


def _plugins_module(commands: dict) -> types.ModuleType:
    module = types.ModuleType("hermes_cli.plugins")
    module.get_plugin_commands = lambda: commands
    return module


def _install_modules(monkeypatch, commands, plugins) -> None:
    package = types.ModuleType("hermes_cli")
    if commands is not None:
        package.commands = commands
        monkeypatch.setitem(sys.modules, "hermes_cli.commands", commands)
    if plugins is not None:
        package.plugins = plugins
        monkeypatch.setitem(sys.modules, "hermes_cli.plugins", plugins)
    monkeypatch.setitem(sys.modules, "hermes_cli", package)


def _builtin(name, **overrides):
    values = {
        "name": name,
        "description": f"{name} description",
        "category": "Session",
        "aliases": (),
        "args_hint": "",
        "subcommands": (),
        "cli_only": False,
        "argument_mode": None,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def test_catalog_lists_builtins_and_plugin_commands_once(monkeypatch):
    registry = [
        _builtin(
            "model",
            description="Choose the model",
            category="Configuration",
            aliases=("m",),
            args_hint="[name]",
            argument_mode="options",
        ),
        _builtin("tui", cli_only=True),
    ]
    plugins = {
        "iroh_info": {"description": "Show Iroh info", "args_hint": ""},
        "iroh-info": {"description": "Show Iroh info", "args_hint": ""},
    }
    _install_modules(
        monkeypatch, _commands_module(registry), _plugins_module(plugins)
    )

    catalog = gateway_adapter.build_command_catalog()

    assert [entry["name"] for entry in catalog] == ["model", "iroh_info"]
    assert catalog[0] == {
        "name": "model",
        "description": "Choose the model",
        "category": "Configuration",
        "args_hint": "[name]",
        "argument_mode": "options",
        "aliases": ["m"],
        "subcommands": [],
    }
    assert catalog[1]["aliases"] == ["iroh-info"]
    assert catalog[1]["category"] == "Plugins"


def test_catalog_excludes_cli_only_without_availability_helper(monkeypatch):
    registry = [_builtin("model"), _builtin("tui", cli_only=True)]
    commands = _commands_module(registry)
    del commands._is_gateway_available
    _install_modules(monkeypatch, commands, _plugins_module({}))

    catalog = gateway_adapter.build_command_catalog()

    assert [entry["name"] for entry in catalog] == ["model"]


def test_catalog_import_failure_falls_back_to_own_commands(monkeypatch):
    monkeypatch.setitem(sys.modules, "hermes_cli", None)
    monkeypatch.delitem(sys.modules, "hermes_cli.commands", raising=False)
    monkeypatch.delitem(sys.modules, "hermes_cli.plugins", raising=False)

    catalog = gateway_adapter.build_command_catalog()

    assert [entry["name"] for entry in catalog] == [
        "iroh_info",
        "iroh_allow",
        "iroh_revoke",
    ]
    assert catalog[0]["aliases"] == ["iroh-info"]
    assert catalog[1]["argument_mode"] == "text"


def test_plugin_import_failure_keeps_builtins_and_own_commands(monkeypatch):
    _install_modules(
        monkeypatch, _commands_module([_builtin("model")]), None
    )
    monkeypatch.setitem(sys.modules, "hermes_cli.plugins", None)

    catalog = gateway_adapter.build_command_catalog()

    assert [entry["name"] for entry in catalog] == [
        "model",
        "iroh_info",
        "iroh_allow",
        "iroh_revoke",
    ]


# --------------------------------------------------------------------------- #
# Wire bounds
# --------------------------------------------------------------------------- #


def test_catalog_drops_malformed_entries():
    catalog = transport.clean_command_catalog(
        [
            {
                "name": "model",
                "description": "Choose the model",
                "category": "Configuration",
                "args_hint": "[name]",
                "argument_mode": "options",
            },
            {"name": "", "description": "empty", "category": "C"},
            {
                "name": "x" * (transport.MAX_COMMAND_NAME + 1),
                "description": "long name",
                "category": "C",
            },
            {
                "name": "long",
                "description": "d" * (transport.MAX_COMMAND_DESCRIPTION + 1),
                "category": "C",
            },
            {"name": "mode", "description": "d", "category": "C",
             "argument_mode": "bogus"},
            "not a dict",
        ]
    )

    assert [entry["name"] for entry in catalog] == ["model"]


def test_catalog_caps_entries_and_array_fields():
    entries = [
        {"name": f"cmd{index}", "description": "d", "category": "C"}
        for index in range(transport.MAX_COMMANDS + 50)
    ]
    entries[0]["aliases"] = [
        f"alias{index}" for index in range(transport.MAX_COMMAND_ALIASES + 5)
    ]
    entries[0]["subcommands"] = [
        f"sub{index}" for index in range(transport.MAX_COMMAND_SUBCOMMANDS + 5)
    ]

    catalog = transport.clean_command_catalog(entries)

    assert len(catalog) == transport.MAX_COMMANDS
    assert len(catalog[0]["aliases"]) == transport.MAX_COMMAND_ALIASES
    assert len(catalog[0]["subcommands"]) == transport.MAX_COMMAND_SUBCOMMANDS


async def test_oversized_catalog_is_trimmed_to_a_valid_hello(tmp_path):
    server = make_server(tmp_path)
    entries = [
        {
            "name": f"cmd{index}",
            "description": "d" * transport.MAX_COMMAND_DESCRIPTION,
            "category": "C" * transport.MAX_COMMAND_CATEGORY,
            "args_hint": "h" * transport.MAX_COMMAND_ARGS_HINT,
            "argument_mode": "options",
        }
        for index in range(transport.MAX_COMMANDS)
    ]
    server.command_catalog_provider = lambda: entries
    bi = FakeBi(hello_line(commands=True))

    await server._serve_stream(bi, NODE_A)

    frames = bi.frames()
    assert len(frames) == 1
    catalog = frames[0]["commands"]
    assert 0 < len(catalog) < len(entries)
    assert [entry["name"] for entry in catalog] == [
        f"cmd{index}" for index in range(len(catalog))
    ]
    assert len(bi._send.chunks[0]) <= transport.MAX_PROMPT_BYTES


# --------------------------------------------------------------------------- #
# Hello opt-in
# --------------------------------------------------------------------------- #


async def test_catalog_is_present_only_when_requested(tmp_path):
    server = make_server(tmp_path)
    calls = []

    def provider():
        calls.append(True)
        return [
            {
                "name": "model",
                "description": "Choose",
                "category": "Configuration",
            }
        ]

    server.command_catalog_provider = provider
    invoked = []

    async def handler(session, text):
        invoked.append(text)
        await session.finish()

    server.set_prompt_handler(handler)

    plain = FakeBi(hello_line())
    await server._serve_stream(plain, NODE_A)

    assert plain.frames() == [
        {
            "type": "hello",
            "protocol": 3,
            "features": ["attachments", "generative-ui", "ui-control"],
        }
    ]
    assert calls == []

    asked = FakeBi(hello_line(commands=True))
    await server._serve_stream(asked, NODE_A)

    assert asked.frames() == [
        {
            "type": "hello",
            "protocol": 3,
            "features": ["attachments", "generative-ui", "ui-control"],
            "commands": [
                {
                    "name": "model",
                    "description": "Choose",
                    "category": "Configuration",
                    "argument_mode": None,
                }
            ],
        }
    ]
    assert calls == [True]
    assert invoked == []
    assert server._sessions == {}


async def test_catalog_provider_failure_keeps_the_hello(tmp_path):
    server = make_server(tmp_path)

    def provider():
        raise RuntimeError("registry exploded")

    server.command_catalog_provider = provider
    bi = FakeBi(hello_line(commands=True))

    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {
            "type": "hello",
            "protocol": 3,
            "features": ["attachments", "generative-ui", "ui-control"],
            "commands": [],
        }
    ]
    assert bi._send.closed is True


def test_hello_commands_flag_must_be_true():
    assert transport.hello_requests_commands(hello_line(commands=True))
    assert not transport.hello_requests_commands(hello_line())
    assert not transport.hello_requests_commands(
        b'{"type":"hello","protocol":3,"commands":"yes"}\n'
    )
    assert not transport.hello_requests_commands(b"not json")
