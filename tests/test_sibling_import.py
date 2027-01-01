"""Sibling-import diagnostics and foreign-module refusal tests."""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


def _subprocess_env() -> dict[str, str]:
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    return env


def _run_python(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", script],
        cwd=ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize("module_name", ["gateway_adapter", "blobsd_manager", "tools"])
def test_missing_shared_dependency_reports_the_real_name_standalone(
    module_name: str,
) -> None:
    script = (
        "import importlib.util\n"
        f"spec = importlib.util.spec_from_file_location('standalone_{module_name}', "
        f"{str(ROOT / (module_name + '.py'))!r})\n"
        "module = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(module)\n"
    )

    result = _run_python(script)

    assert result.returncode != 0
    assert "hermes_channel_common" in result.stderr
    for name in ("gateway_adapter", "blobsd_manager", "tools", "transport"):
        assert f"No module named '{name}'" not in result.stderr


def test_missing_shared_dependency_reports_the_real_name_in_package_mode() -> None:
    script = (
        "import importlib.util, sys\n"
        "package_name = '_iroh_missing_dependency_pkg'\n"
        f"spec = importlib.util.spec_from_file_location(package_name, "
        f"{str(ROOT / '__init__.py')!r}, submodule_search_locations=[{str(ROOT)!r}])\n"
        "package = importlib.util.module_from_spec(spec)\n"
        "sys.modules[package_name] = package\n"
        "spec.loader.exec_module(package)\n"
        "package.register(None)\n"
    )

    result = _run_python(script)

    assert result.returncode != 0
    assert "hermes_channel_common" in result.stderr
    assert "No module named 'gateway_adapter'" not in result.stderr
    assert "No module named 'transport'" not in result.stderr


def test_foreign_sibling_module_is_refused(monkeypatch, tmp_path):
    foreign_file = tmp_path / "blobsd.py"
    foreign_file.write_text("FOREIGN = True\n", encoding="utf-8")
    spec = importlib.util.spec_from_file_location("blobsd", foreign_file)
    assert spec is not None and spec.loader is not None
    foreign = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(foreign)
    monkeypatch.setitem(sys.modules, "blobsd", foreign)
    manager_spec = importlib.util.spec_from_file_location(
        "_iroh_blobsd_manager_foreign_test", ROOT / "blobsd_manager.py"
    )
    assert manager_spec is not None and manager_spec.loader is not None
    manager = importlib.util.module_from_spec(manager_spec)

    with pytest.raises(ImportError, match="refusing to load blobsd"):
        manager_spec.loader.exec_module(manager)


def test_foreign_sibling_helper_is_refused(monkeypatch, tmp_path):
    foreign_file = tmp_path / "_sibling.py"
    foreign_file.write_text("def import_sibling(*args, **kwargs):\n    return None\n", encoding="utf-8")
    spec = importlib.util.spec_from_file_location("_sibling", foreign_file)
    assert spec is not None and spec.loader is not None
    foreign = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(foreign)
    monkeypatch.setitem(sys.modules, "_sibling", foreign)
    tools_spec = importlib.util.spec_from_file_location(
        "_iroh_tools_foreign_helper_test", ROOT / "tools.py"
    )
    assert tools_spec is not None and tools_spec.loader is not None
    tools = importlib.util.module_from_spec(tools_spec)

    with pytest.raises(ImportError, match="refusing to load _sibling"):
        tools_spec.loader.exec_module(tools)


def test_import_sibling_reports_missing_sibling_name():
    spec = importlib.util.spec_from_file_location(
        "_iroh_sibling_helper_test", ROOT / "_sibling.py"
    )
    assert spec is not None and spec.loader is not None
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)

    with pytest.raises(ModuleNotFoundError) as exc:
        helper.import_sibling("missing_sibling_xyz", "", str(ROOT / "tools.py"))

    assert exc.value.name == "missing_sibling_xyz"
