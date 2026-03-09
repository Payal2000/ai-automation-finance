"""
Structured JSON logger.
Output: JSON lines to stdout → Docker captures → Logstash TCP input ingests → Elasticsearch.
Uses python-json-logger for ECS-compatible JSON format.
"""
import logging
import sys
from functools import lru_cache

from pythonjsonlogger import jsonlogger

from src.config.settings import settings


class FraudAMLJsonFormatter(jsonlogger.JsonFormatter):
    """Adds service-level fields to every log record."""

    def add_fields(self, log_record, record, message_dict):
        super().add_fields(log_record, record, message_dict)
        # ECS-compatible fields
        log_record["service.name"] = "fraud-aml-detection"
        log_record["service.environment"] = settings.ENVIRONMENT
        log_record["log.level"] = record.levelname.lower()
        log_record["log.logger"] = record.name


@lru_cache(maxsize=None)
def get_logger(name: str) -> logging.Logger:
    """
    Returns a structured JSON logger for the given module name.
    Cached so each module name gets exactly one logger instance.
    """
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            FraudAMLJsonFormatter(
                fmt="%(asctime)s %(name)s %(levelname)s %(message)s"
            )
        )
        logger.addHandler(handler)
        level = getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO)
        logger.setLevel(level)
        logger.propagate = False
    return logger
