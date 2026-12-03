from pathlib import Path

from ai_analyst.chunking import (
    CHUNKING_VERSION,
    RunbookInput,
    build_chunks,
    load_corpus,
)


def make_runbook(content: str, *, version: int = 1) -> RunbookInput:
    return RunbookInput(
        tenant_id="tenant-alpha",
        runbook_id="rb-test-001",
        version=version,
        title="Test runbook",
        source_uri="file:///runbooks/test.md",
        content=content,
    )


def test_heading_chunking_has_bounded_stable_metadata() -> None:
    content = (
        """# Test runbook

## Symptoms
"""
        + ("authorization failure and provider timeout " * 80)
        + """

## Mitigation
Use the documented idempotency-safe retry queue.
"""
    )
    runbook = make_runbook(content)
    chunks = build_chunks(runbook, max_chars=400, overlap_chars=50)
    assert len(chunks) > 2
    assert all(len(chunk.content) <= 400 for chunk in chunks)
    assert all(chunk.content_hash for chunk in chunks)
    assert all(chunk.runbook_content_hash == chunks[0].runbook_content_hash for chunk in chunks)
    assert all(chunk.chunking_version == CHUNKING_VERSION for chunk in chunks)
    assert len({chunk.chunk_id for chunk in chunks}) == len(chunks)
    assert {chunk.section for chunk in chunks} == {"Symptoms", "Mitigation"}
    assert chunks[0].chunk_id != build_chunks(runbook, max_chars=400, overlap_chars=50)[1].chunk_id


def test_chunk_ids_are_stable_for_identical_content_and_change_with_version() -> None:
    content = "## Symptoms\nPayment authorization failures."
    first = build_chunks(make_runbook(content))
    second = build_chunks(make_runbook(content))
    newer = build_chunks(make_runbook(content, version=2))
    changed = build_chunks(make_runbook(content.replace("failures", "declines")))
    assert [chunk.chunk_id for chunk in first] == [chunk.chunk_id for chunk in second]
    assert first[0].chunk_id != newer[0].chunk_id
    assert first[0].chunk_id != changed[0].chunk_id


def test_long_section_uses_overlap() -> None:
    words = [f"token{i:04d}" for i in range(300)]
    runbook = make_runbook("## Long section\n" + " ".join(words))
    chunks = build_chunks(runbook, max_chars=300, overlap_chars=60)
    assert len(chunks) >= 3
    first_body = chunks[0].content.split("\n\n", 1)[-1]
    second_body = chunks[1].content.split("\n\n", 1)[-1]
    assert first_body[-30:] in second_body


def test_pathological_heading_cannot_exceed_chunk_bound() -> None:
    content = "## " + ("heading " * 200) + "\n" + ("body " * 200)
    chunks = build_chunks(make_runbook(content), max_chars=300, overlap_chars=40)
    assert chunks
    assert all(len(chunk.content) <= 300 for chunk in chunks)


def test_corpus_loads_small_tenant_scoped_fixture() -> None:
    path = Path(__file__).resolve().parent.parent / "data" / "runbooks" / "corpus.json"
    runbooks = load_corpus(path)
    assert len(runbooks) == 5
    assert {runbook.tenant_id for runbook in runbooks} == {"tenant-alpha", "tenant-beta"}
    assert any(runbook.runbook_id == "rb-payment-auth-001" for runbook in runbooks)
