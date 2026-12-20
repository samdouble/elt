from __future__ import annotations

import json
import logging
import sys
from typing import Any
from unittest.mock import MagicMock

from structured_logging import (
    JsonFormatter,
    bind_request_id,
    clear_request_id,
)


def test_json_formatter_includes_event_fields_and_request_id() -> None:
    bind_request_id(MagicMock(aws_request_id="req-123"))
    try:
        record = logging.LogRecord(
            name="lambda_handler",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="Pipeline completed",
            args=(),
            exc_info=None,
        )
        record.event = "pipeline_completed"
        record.documents = 7
        record.ok = True
        payload = json.loads(JsonFormatter().format(record))
    finally:
        clear_request_id()

    assert payload["level"] == "INFO"
    assert payload["logger"] == "lambda_handler"
    assert payload["message"] == "Pipeline completed"
    assert payload["event"] == "pipeline_completed"
    assert payload["documents"] == 7
    assert payload["ok"] is True
    assert payload["request_id"] == "req-123"
    assert payload["timestamp"].endswith("Z")


def test_json_formatter_includes_exception_text() -> None:
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        record = logging.LogRecord(
            name="lambda_handler",
            level=logging.ERROR,
            pathname=__file__,
            lineno=1,
            msg="Pipeline failed",
            args=(),
            exc_info=sys.exc_info(),
        )

    payload: dict[str, Any] = json.loads(JsonFormatter().format(record))
    assert payload["message"] == "Pipeline failed"
    assert "RuntimeError: boom" in payload["error"]
