
"""
Common logger for Geography and Media pipelines.
"""

import logging
import sys


def get_logger(pipeline, layer, task):
    """Create a logger with consistent formatting."""

    logger = logging.getLogger(
        f"{pipeline}.{layer}.{task}"
    )

    logger.setLevel(logging.INFO)
    # Keep task logs on this handler instead of the parent logger.
    logger.propagate = False

    # Avoid duplicate log handlers.
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)

        handler.setFormatter(logging.Formatter(
            "%(asctime)s | %(levelname)s | "
            "%(name)s | %(message)s"
        ))

        logger.addHandler(handler)

    return logger
