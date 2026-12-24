"""CLI entry point for ``python -m app.custom.limit_reason``."""
from __future__ import annotations

from app.custom.limit_reason import _cli

if __name__ == "__main__":
    raise SystemExit(_cli())
