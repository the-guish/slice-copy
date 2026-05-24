from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional


class Format(Enum):
    RECORDS = "records"


class FieldType(Enum):
    INT = "int"
    FLOAT = "float"
    STR = "str"
    DATE = "date"
    DATETIME = "datetime"
    LIST = "list"
    DICT = "dict"


@dataclass(frozen=True)
class Schema:
    fields: dict[str, FieldType]


@dataclass(frozen=True)
class PageRequest:
    seek_field: str
    begin: datetime
    end: datetime
    key_value: str


@dataclass(frozen=True)
class SchemaValidationResult:
    valid: bool
    message: str | None = None
    ignored_fields: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class Checkpoint:
    pipeline_id: str
    mode: str
    page_end: datetime
    seek_key_value: str | None = None
    seek_from: datetime | None = None
    seek_to: datetime | None = None
    updated_at: datetime | None = None


@dataclass(frozen=True)
class ReplicationStrategy:
    primary_key: List[str]
    backfill_seek_from: datetime
    update_key: str = "updated_at"
    seek_key: Optional[str] = None
    seek_time_span: Optional[str] = None


@dataclass(frozen=True)
class PipelineConfig:
    pipeline_id: str
    resource: str
    source: Dict[str, Any]
    destination: Dict[str, Any]
    replication_strategy: ReplicationStrategy
