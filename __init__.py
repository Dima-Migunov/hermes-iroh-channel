"""Hermes Agent Iroh channel plugin.

The package stays import-light: the Hermes gateway stack is imported only from
``gateway_adapter.register`` so plugin discovery stays cheap.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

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


def register(ctx: Any) -> None:
    gateway_adapter = _sibling.import_sibling(
        "gateway_adapter", __package__, __file__
    )
    gateway_adapter.register(ctx)
