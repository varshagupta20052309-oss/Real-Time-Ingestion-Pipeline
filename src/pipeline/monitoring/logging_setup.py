"""Structured JSON and standard logging configuration."""

from __future__ import annotations

import logging
import sys

from pythonjsonlogger import json as jsonlogger


def configure_logging(level: str = "INFO", json_logs: bool = True) -> logging.Logger:
    """Configure root/pipeline logging with JSON or human-readable format."""
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))

    for handler in list(root.handlers):
        root.removeHandler(handler)

    handler = logging.StreamHandler(sys.stdout)
    if json_logs:
        formatter = jsonlogger.JsonFormatter(
            "%(asctime)s %(levelname)s %(name)s %(message)s",
            rename_fields={"asctime": "timestamp", "levelname": "level"},
        )
    else:
        formatter = logging.Formatter(
            "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
        )
    handler.setFormatter(formatter)
    root.addHandler(handler)
    return logging.getLogger("pipeline")
