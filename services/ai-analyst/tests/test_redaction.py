from __future__ import annotations

from ai_analyst.platform_mcp.redaction import REDACTED, redact_data, redact_text


def test_redact_text_masks_common_fake_secret_and_pii_shapes() -> None:
    raw = (
        "Authorization: Bearer test-bearer-0123456789 "
        "key=sk-test-not-a-real-key-0001 "
        "AKIAABCDEFGHIJKLMNOP "
        "api_key=not-a-real-api-key "
        "contact=ops@example.com"
    )
    redacted = redact_text(raw)
    assert "test-bearer-0123456789" not in redacted
    assert "sk-test-not-a-real-key-0001" not in redacted
    assert "AKIAABCDEFGHIJKLMNOP" not in redacted
    assert "not-a-real-api-key" not in redacted
    assert "ops@example.com" not in redacted
    assert "Bearer [REDACTED]" in redacted
    assert "[REDACTED_EMAIL]" in redacted


def test_redact_data_removes_sensitive_keys_and_nested_values() -> None:
    raw = {
        "event_id": "evt-1",
        "payload": {"token": "sk-test-not-a-real-key-0001", "note": "ops@example.com"},
        "content": "Authorization: Bearer test-bearer-0123456789",
        "nested": [
            {"password": "fake-password", "api-key": "not-a-real-key"},
            {"safe": "payment.failed"},
        ],
    }
    redacted = redact_data(raw)
    assert redacted["payload"] == REDACTED
    assert redacted["content"] == REDACTED
    assert redacted["nested"][0]["password"] == REDACTED
    assert redacted["nested"][0]["api-key"] == REDACTED
    assert redacted["nested"][1]["safe"] == "payment.failed"
    serialized = str(redacted)
    assert "sk-test-not-a-real-key-0001" not in serialized
    assert "ops@example.com" not in serialized
    assert "test-bearer-0123456789" not in serialized


def test_redaction_is_pattern_based_not_general_pii_detection() -> None:
    # Documented limitation: an unlisted identifier or unusual secret shape
    # passes through. Redaction is defense-in-depth around narrow tool fields,
    # not a general DLP guarantee.
    assert (
        redact_text("customer 12345 called from 555-0100") == "customer 12345 called from 555-0100"
    )
