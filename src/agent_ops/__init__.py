"""Agent Ops: one-command executive brief over the latest daily sync.

Exports are lazy so ``python -m src.agent_ops.daily_brief`` runs cleanly
without a "found in sys.modules" RuntimeWarning.
"""

from typing import Any

__all__ = ["build_brief", "render_markdown"]


def __getattr__(name: str) -> Any:
    if name in __all__:
        from src.agent_ops import daily_brief

        return getattr(daily_brief, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
