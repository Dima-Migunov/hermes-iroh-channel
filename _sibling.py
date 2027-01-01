"""Load plugin sibling modules without masking the original import error."""

from __future__ import annotations

import importlib
import importlib.util
import sys
from pathlib import Path
from types import ModuleType


def _caller_directory(caller_file: str) -> Path:
    return Path(caller_file).resolve().parent


def _same_directory(directory: Path, module_file: object) -> bool:
    if not isinstance(module_file, str) or not module_file:
        return False
    try:
        return Path(module_file).resolve().parent == directory
    except (OSError, RuntimeError, ValueError):
        return False


def import_sibling(
    name: str, package: str | None, caller_file: str
) -> ModuleType:
    """Import a sibling module from the plugin directory.

    Package-relative loading uses ``__package__`` and propagates any
    ``ImportError`` unchanged. Standalone loading resolves the sibling file
    from the caller's directory, reuses an already loaded same-directory
    module, and refuses a foreign same-named module or foreign file.
    """
    if package and package in sys.modules and hasattr(
        sys.modules[package], "__path__"
    ):
        return importlib.import_module(f".{name}", package)
    directory = _caller_directory(caller_file)
    existing = sys.modules.get(name)
    if existing is not None:
        if not _same_directory(directory, getattr(existing, "__file__", None)):
            raise ImportError(
                f"refusing to load {name} from outside the plugin directory"
            )
        return existing
    path = directory / f"{name}.py"
    if not path.is_file():
        raise ModuleNotFoundError(f"No module named {name!r}", name=name)
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load sibling {name} from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        sys.modules.pop(name, None)
        raise
    if not _same_directory(directory, getattr(module, "__file__", None)):
        sys.modules.pop(name, None)
        raise ImportError(
            f"refusing to load {name} from outside the plugin directory"
        )
    return module
