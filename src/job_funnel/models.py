from __future__ import annotations

import json
import re
from dataclasses import dataclass
from enum import StrEnum
from typing import Any
from urllib.parse import urlsplit

_SOURCE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
MAX_EXTERNAL_ID = 256
MAX_TITLE = 500
MAX_COMPANY = 500
MAX_URL = 2048
MAX_LOCATION = 500
MAX_DESCRIPTION = 50_000
MAX_METADATA_BYTES = 16_384


class SourceStatus(StrEnum):
    SUCCESS = "success"
    PARTIAL = "partial"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass(frozen=True, slots=True)
class SourceRunResult:
    source: str
    status: SourceStatus
    fetched: int = 0
    accepted: int = 0
    error: str | None = None
    created: int = 0
    updated: int = 0
    duplicates: int = 0

    def __post_init__(self) -> None:
        counts = (self.fetched, self.accepted, self.created, self.updated, self.duplicates)
        if any(value < 0 for value in counts):
            raise ValueError("counts must be non-negative")
        if self.accepted > self.fetched:
            raise ValueError("accepted cannot exceed fetched")
        if self.created + self.updated + self.duplicates > self.accepted:
            raise ValueError("outcome counts cannot exceed accepted")


def _required(value: object, field: str, maximum: int) -> None:
    if not isinstance(value, str):
        raise TypeError(f"{field} must be a string")
    if not value.strip():
        raise ValueError(f"{field} must be non-empty text")
    if len(value) > maximum:
        raise ValueError(f"{field} exceeds {maximum} characters")


def _optional(value: object, field: str, maximum: int) -> None:
    if value is None:
        return
    if not isinstance(value, str):
        raise TypeError(f"{field} must be a string or None")
    if len(value) > maximum:
        raise ValueError(f"{field} exceeds {maximum} characters")


@dataclass(frozen=True, slots=True)
class Job:
    source: str
    external_id: str
    title: str
    company: str
    url: str
    location: str | None = None
    description: str | None = None
    metadata: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        _required(self.source, "source", 64)
        if self.source != self.source.strip():
            raise ValueError("source must be canonical text")
        if not _SOURCE_RE.fullmatch(self.source):
            raise ValueError("source contains invalid characters")
        _required(self.external_id, "external_id", MAX_EXTERNAL_ID)
        if self.external_id != self.external_id.strip():
            raise ValueError("external_id must be canonical text")
        _required(self.title, "title", MAX_TITLE)
        _required(self.company, "company", MAX_COMPANY)
        _required(self.url, "url", MAX_URL)
        if self.url != self.url.strip():
            raise ValueError("url must be canonical text")
        _optional(self.location, "location", MAX_LOCATION)
        _optional(self.description, "description", MAX_DESCRIPTION)
        parsed = urlsplit(self.url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("url must be an absolute HTTP(S) URL")
        if parsed.username is not None or parsed.password is not None:
            raise ValueError("url must not contain credentials")
        if self.metadata is not None and not isinstance(self.metadata, dict):
            raise TypeError("metadata must be a dictionary or None")
        try:
            encoded = json.dumps(
                self.metadata or {}, sort_keys=True, separators=(",", ":"), allow_nan=False
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise ValueError("metadata must contain only JSON values") from exc
        if len(encoded) > MAX_METADATA_BYTES:
            raise ValueError(f"metadata exceeds {MAX_METADATA_BYTES} encoded bytes")


@dataclass(frozen=True, slots=True)
class UpsertResult:
    job_id: int
    created: bool
    updated: bool = False

    @property
    def duplicate(self) -> bool:
        return not self.created and not self.updated


@dataclass(frozen=True, slots=True)
class OutboxEvent:
    id: int
    job_id: int
    event_type: str
    payload: dict[str, Any]
    leased_by: str = ""
    lease_token: str = ""
    attempts: int = 0


@dataclass(frozen=True, slots=True)
class QueueItem:
    id: int
    kind: str
    payload: dict[str, Any]
    idempotency_key: str
    leased_by: str
    attempts: int
    lease_token: str
    max_attempts: int
