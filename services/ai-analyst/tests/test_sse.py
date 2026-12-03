import pytest

from ai_analyst.sse import format_sse


def test_sse_framing_is_stable() -> None:
    assert format_sse("token", {"text": "hello"}) == 'event: token\ndata: {"text":"hello"}\n\n'


def test_sse_rejects_invalid_event_names() -> None:
    with pytest.raises(ValueError):
        format_sse("Bad Event", {"text": "x"})
