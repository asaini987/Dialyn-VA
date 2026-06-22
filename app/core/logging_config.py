"""
Logging configuration.

Provides a single setup point so the whole app emits consistent, timestamped,
greppable log lines. Per-turn latency metrics are logged as structured
`key=value` lines (prefixed `turn_metrics`) so they can be parsed/aggregated
later without a metrics backend.
"""

import logging
import os


def setup_logging(level: str | int | None = None) -> None:
    """Configure root logging once at startup."""
    if level is None:
        level = os.getenv("LOG_LEVEL", "INFO")
    if isinstance(level, str):
        level = getattr(logging, level.upper(), logging.INFO)

    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s [%(name)s] %(message)s",
        datefmt="%H:%M:%S",
    )

    # ChromaDB / websockets can be noisy at DEBUG; keep them at WARNING.
    logging.getLogger("websockets").setLevel(logging.WARNING)
    logging.getLogger("chromadb").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)
