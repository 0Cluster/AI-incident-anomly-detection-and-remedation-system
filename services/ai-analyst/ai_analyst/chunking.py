"""Heading-aware, bounded runbook chunking with stable identifiers."""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator

CHUNKING_VERSION = "headings-v1"
DEFAULT_MAX_CHARS = 900
DEFAULT_OVERLAP_CHARS = 120
MAX_CHUNKS_PER_RUNBOOK = 200

_HEADING_RE = re.compile(r"^(#{1,6})[ \t]+(.+?)\s*$", re.MULTILINE)


class RunbookInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    tenant_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$")
    runbook_id: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$")
    version: int = Field(ge=1, le=1_000_000)
    title: str = Field(min_length=1, max_length=200)
    source_uri: str = Field(min_length=1, max_length=500)
    content: str = Field(min_length=1, max_length=50_000)

    @field_validator("source_uri")
    @classmethod
    def _validate_source_uri(cls, value: str) -> str:
        parsed = urlsplit(value)
        if parsed.scheme not in {"http", "https", "file"}:
            raise ValueError("source_uri must use http, https, or file")
        return value


class RunbookCorpus(BaseModel):
    model_config = ConfigDict(extra="forbid")

    runbooks: list[RunbookInput] = Field(min_length=1, max_length=100)


@dataclass(frozen=True, slots=True)
class Chunk:
    tenant_id: str
    runbook_id: str
    version: int
    title: str
    section: str
    source_uri: str
    chunk_index: int
    content: str
    chunk_id: str
    content_hash: str
    runbook_content_hash: str
    chunking_version: str = CHUNKING_VERSION

    def payload(self, embedding_model: str, embedding_dimension: int) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "runbook_id": self.runbook_id,
            "chunk_id": self.chunk_id,
            "version": self.version,
            "title": self.title,
            "section": self.section,
            "source_uri": self.source_uri,
            "chunk_index": self.chunk_index,
            "content": self.content,
            "content_hash": self.content_hash,
            "runbook_content_hash": self.runbook_content_hash,
            "chunking_version": self.chunking_version,
            "embedding_model": embedding_model,
            "embedding_dimension": embedding_dimension,
            "is_current": False,
        }


@dataclass(frozen=True, slots=True)
class _Section:
    path: str
    level: int
    body: str


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _stable_chunk_id(
    *,
    tenant_id: str,
    runbook_id: str,
    version: int,
    chunking_version: str,
    chunk_index: int,
    content_hash: str,
) -> str:
    key = (
        f"ai-analyst:{tenant_id}:{runbook_id}:{version}:{chunking_version}:"
        f"{chunk_index}:{content_hash}"
    )
    return str(uuid.uuid5(uuid.NAMESPACE_URL, key))


def _sections(content: str) -> list[_Section]:
    normalized = content.replace("\r\n", "\n").replace("\r", "\n").strip()
    if not normalized:
        return []
    matches = list(_HEADING_RE.finditer(normalized))
    if not matches:
        return [_Section(path="Overview", level=0, body=normalized)]

    sections: list[_Section] = []
    preamble = normalized[: matches[0].start()].strip()
    if preamble:
        sections.append(_Section(path="Overview", level=0, body=preamble))

    stack: list[tuple[int, str]] = []
    for index, match in enumerate(matches):
        level = len(match.group(1))
        title = match.group(2).strip()
        body_start = match.end()
        body_end = matches[index + 1].start() if index + 1 < len(matches) else len(normalized)
        body = normalized[body_start:body_end].strip()
        if not body:
            continue
        while stack and stack[-1][0] >= level:
            stack.pop()
        stack.append((level, title))
        path = " > ".join(item[1] for item in stack)
        sections.append(_Section(path=path, level=level, body=body))
    return sections


def _bounded_parts(text: str, max_chars: int, overlap_chars: int) -> list[str]:
    if len(text) <= max_chars:
        return [text]
    parts: list[str] = []
    start = 0
    length = len(text)
    while start < length:
        end = min(start + max_chars, length)
        if end < length:
            minimum_break = start + max(1, int(max_chars * 0.6))
            break_at = max(
                text.rfind("\n", minimum_break, end),
                text.rfind(" ", minimum_break, end),
            )
            if break_at > start:
                end = break_at
        part = text[start:end].strip()
        if part:
            parts.append(part)
        if end >= length:
            break
        next_start = max(end - overlap_chars, start + 1)
        if next_start <= start:
            next_start = end
        start = next_start
    return parts


def build_chunks(
    runbook: RunbookInput,
    *,
    max_chars: int = DEFAULT_MAX_CHARS,
    overlap_chars: int = DEFAULT_OVERLAP_CHARS,
    chunking_version: str = CHUNKING_VERSION,
) -> list[Chunk]:
    if max_chars < 200:
        raise ValueError("max_chars must be at least 200")
    if overlap_chars < 0 or overlap_chars >= max_chars:
        raise ValueError("overlap_chars must be >= 0 and smaller than max_chars")

    runbook_content_hash = _sha256(runbook.content.strip())
    chunks: list[Chunk] = []
    for section in _sections(runbook.content):
        raw_prefix = (
            f"{'#' * section.level} {section.path.split(' > ')[-1]}\n\n" if section.level else ""
        )
        # A pathological heading must not make the final chunk exceed the
        # configured bound. Keep enough room for a useful body excerpt.
        max_prefix_chars = max_chars // 2
        if len(raw_prefix) > max_prefix_chars:
            raw_prefix = raw_prefix[:max_prefix_chars].rstrip() + "...\n\n"
        prefix = raw_prefix
        body_budget = max(1, max_chars - len(prefix))
        parts = _bounded_parts(section.body, body_budget, min(overlap_chars, body_budget - 1))
        for part in parts:
            content = f"{prefix}{part}".strip()
            content_hash = _sha256(content)
            chunk_index = len(chunks)
            chunk_id = _stable_chunk_id(
                tenant_id=runbook.tenant_id,
                runbook_id=runbook.runbook_id,
                version=runbook.version,
                chunking_version=chunking_version,
                chunk_index=chunk_index,
                content_hash=content_hash,
            )
            chunks.append(
                Chunk(
                    tenant_id=runbook.tenant_id,
                    runbook_id=runbook.runbook_id,
                    version=runbook.version,
                    title=runbook.title,
                    section=section.path,
                    source_uri=runbook.source_uri,
                    chunk_index=chunk_index,
                    content=content,
                    chunk_id=chunk_id,
                    content_hash=content_hash,
                    runbook_content_hash=runbook_content_hash,
                    chunking_version=chunking_version,
                )
            )
            if len(chunks) > MAX_CHUNKS_PER_RUNBOOK:
                raise ValueError(
                    f"runbook {runbook.runbook_id!r} produced more than "
                    f"{MAX_CHUNKS_PER_RUNBOOK} chunks"
                )
    if not chunks:
        raise ValueError(f"runbook {runbook.runbook_id!r} produced no chunks")
    return chunks


def load_corpus(path: str | Path) -> list[RunbookInput]:
    corpus_path = Path(path)
    with corpus_path.open("r", encoding="utf-8") as handle:
        payload = json.load(handle)
    corpus = RunbookCorpus.model_validate(payload)
    seen: set[tuple[str, str]] = set()
    for runbook in corpus.runbooks:
        key = (runbook.tenant_id, runbook.runbook_id)
        if key in seen:
            raise ValueError(f"duplicate runbook in corpus: {key[0]}/{key[1]}")
        seen.add(key)
    return corpus.runbooks
