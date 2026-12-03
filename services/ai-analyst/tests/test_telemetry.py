import json
import logging

from ai_analyst.telemetry import JsonFormatter, tenant_hash


def test_tenant_hash_is_stable_and_does_not_expose_raw_tenant() -> None:
    value = tenant_hash("tenant-alpha")
    assert value == tenant_hash("tenant-alpha")
    assert value != "tenant-alpha"
    assert len(value) == 12


def test_json_formatter_redacts_sensitive_fields_and_nested_values() -> None:
    record = logging.LogRecord(
        name="ai_analyst.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="test event",
        args=(),
        exc_info=None,
    )
    record.request_id = "req-1"
    record.token = "should-not-appear"
    record.content = "full prompt should not appear"
    record.nested = {"api_key": "should-not-appear", "safe": "visible"}
    formatted = JsonFormatter().format(record)
    payload = json.loads(formatted)
    assert payload["request_id"] == "req-1"
    assert payload["token"] == "[REDACTED]"
    assert payload["content"] == "[REDACTED]"
    assert payload["nested"]["api_key"] == "[REDACTED]"
    assert payload["nested"]["safe"] == "visible"
    assert "should-not-appear" not in formatted
    assert "full prompt should not appear" not in formatted
