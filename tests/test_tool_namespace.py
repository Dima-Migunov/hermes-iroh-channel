"""Channel tool namespace: prefixed registration, platform scope, wire names."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import gateway_adapter
import tools


class Context:
    def __init__(self) -> None:
        self.registrations: list[dict] = []
        self.manifest = SimpleNamespace(name="iroh-channel", version="3.5.1")

    def register_tool(self, **kwargs):
        self.registrations.append(kwargs)
        return kwargs


def test_ui_tools_register_with_prefix_and_platform_scope():
    ctx = Context()
    assert tools.register_tools(ctx) is True
    registered = {entry["name"]: entry for entry in ctx.registrations}
    assert set(registered) == {
        "iroh_present",
        "iroh_prompt_user",
        "iroh_render_spec",
    }
    for entry in registered.values():
        assert entry["toolset"] == "iroh"
        assert entry["default_platforms"] == ("iroh",)
        assert entry["schema"]["name"] == entry["name"]


def test_prefixed_names_normalize_to_wire_names():
    assert gateway_adapter._base_tool_name("iroh_present") == "present"
    assert gateway_adapter._base_tool_name("iroh_prompt_user") == "prompt_user"
    assert gateway_adapter._base_tool_name("iroh_render_spec") == "render_spec"
    assert gateway_adapter._base_tool_name("iroh_serve_files") == "serve_files"
    assert gateway_adapter._base_tool_name("read_file") == "read_file"


def test_history_records_emit_the_wire_name():
    call = SimpleNamespace(
        id="call-1",
        function=SimpleNamespace(name="iroh_present", arguments='{"content": "hi"}'),
    )
    record = gateway_adapter._tool_call_record(call)
    assert record is not None
    assert record["name"] == "present"


def test_guidance_names_prefixed_tools():
    guidance = tools.ui_guidance()
    assert "`iroh_present`" in guidance
    assert "`iroh_prompt_user`" in guidance
    assert "`iroh_render_spec`" in guidance
    for plain in ("`present`", "`prompt_user`", "`render_spec`"):
        assert plain not in guidance


def test_manifest_declares_every_registered_tool():
    manifest = Path("plugin.yaml").read_text()
    for name in (
        "iroh_present",
        "iroh_prompt_user",
        "iroh_render_spec",
        "iroh_serve_files",
    ):
        assert name in manifest
    assert "pre_tool_call" in manifest
