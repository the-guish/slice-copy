from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import List


class Format(Enum):
    RECORDS = "records"


class FieldType(Enum):
    INT = "int"
    FLOAT = "float"
    STR = "str"
    LIST = "list"
    DICT = "dict"


@dataclass(frozen=True)
class Schema:
    fields: dict[str, FieldType]


@dataclass(frozen=True)
class PartitionRange:
    field: str
    begin: datetime | int | str
    end: datetime | int | str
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
    partition_key_value: str | None = None
    updated_at: datetime | None = None
