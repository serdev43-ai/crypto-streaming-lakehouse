"""structlog setup: JSON lines in containers, readable console output on a laptop.

Correlation fields (symbol, stream, batch_id, query_id) are passed as keyword arguments at the
call site or bound with `structlog.contextvars.bind_contextvars`, so every line can be filtered
by them in `docker compose logs | jq`.
"""

from __future__ import annotations

import logging

import structlog


def configure_logging(level: str = "INFO", *, json: bool = True) -> None:
    """Configure structlog once per process. Safe to call again (tests, CLIs)."""
    renderer: structlog.typing.Processor = (
        structlog.processors.JSONRenderer() if json else structlog.dev.ConsoleRenderer()
    )
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            logging.getLevelNamesMapping().get(level.upper(), logging.INFO)
        ),
        # No fixed file: each call resolves sys.stdout, which keeps pytest capture working.
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=False,
    )


def get_logger(name: str) -> structlog.typing.FilteringBoundLogger:
    """Named logger; the name shows up as `logger_name` in every line.

    Initial values are passed to get_logger (not `.bind()`): that keeps structlog's lazy proxy,
    so module-level loggers created at import time pick up `configure_logging()` called later
    in main(). `.bind()` would freeze the default (console) configuration at import.
    """
    logger: structlog.typing.FilteringBoundLogger = structlog.get_logger(logger_name=name)
    return logger
