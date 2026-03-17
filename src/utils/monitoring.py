"""
Structured logging and observability utilities.

All pipeline modules use get_logger() for consistent log formatting.
The log_duration decorator wraps task functions to emit timing metrics.
"""

import functools
import logging
import time
from typing import Any, Callable


def get_logger(name: str) -> logging.Logger:
    """
    Returns a logger with a consistent structured format.
    Safe to call multiple times — idempotent handler setup.
    """
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter(
                fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
                datefmt="%Y-%m-%dT%H:%M:%S",
            )
        )
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    return logger


def log_duration(func: Callable) -> Callable:
    """
    Decorator that emits INFO log lines at function start and completion,
    including wall-clock duration in seconds.
    """

    @functools.wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        logger = get_logger(func.__module__)
        logger.info("Starting %s", func.__qualname__)
        start = time.monotonic()
        result = func(*args, **kwargs)
        elapsed = time.monotonic() - start
        logger.info("Completed %s in %.2fs", func.__qualname__, elapsed)
        return result

    return wrapper
