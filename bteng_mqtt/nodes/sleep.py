"""Sleep — now bteng's built-in node, re-exported for compatibility.

Until 0.4.0 this package shipped its own ``Sleep`` with ``duration`` in
**seconds**.  bteng 0.4 has a built-in ``Sleep`` (registered by default) whose
``duration`` / ``msec`` are **milliseconds**, like ``Timeout`` — so
``<Sleep duration="0.3"/>`` is now written ``<Sleep duration="300"/>``.
``from bteng_mqtt import Sleep`` keeps working and gives you bteng's class.
"""
from __future__ import annotations

from bteng.nodes.leaf.sleep import Sleep

__all__ = ["Sleep"]
