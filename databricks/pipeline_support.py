"""Shared operational helpers for Databricks reference notebooks."""
import json
import logging
from datetime import datetime, timezone


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter(
            "%(asctime)s %(levelname)s %(name)s %(message)s"
        ))
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger


def emit_event(logger: logging.Logger, event_name: str, **attributes) -> None:
    """Emit one structured JSON event to the Databricks driver log."""
    payload = {
        "event": event_name,
        "event_time_utc": datetime.now(timezone.utc).isoformat(),
        **attributes,
    }
    logger.info(json.dumps(payload, default=str, sort_keys=True))


def get_widget_value(dbutils, name: str, default: str) -> str:
    """Read an existing job widget; create it with a safe default if absent."""
    try:
        return dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, default)
        return dbutils.widgets.get(name)
