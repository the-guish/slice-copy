from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from datetime import datetime

    from byteflow.contracts.types import (
        Format,
        PartitionRange,
        Schema,
        ValidationResult,
    )


class Page(ABC):
    @abstractmethod
    def supported_formats(self) -> set[Format]:
        ...

    @abstractmethod
    def to_records(self) -> list[dict[str, Any]]:
        # Every Page implementation must support records — the universal baseline.
        ...


class Source(ABC):
    @abstractmethod
    def get_schema(self) -> Schema:
        ...

    @abstractmethod
    def get_page(
        self,
        page_begin: datetime,
        page_end: datetime,
        partition: PartitionRange | None,
    ) -> Page:
        # Return records where page_begin < updated_at <= page_end. When
        # partition is provided, also filter by the partition key range.
        ...

    @abstractmethod
    def supports_partitions(self) -> bool:
        ...


class Destination(ABC):
    @abstractmethod
    def validate_schema(self, schema: Schema) -> ValidationResult:
        ...

    @abstractmethod
    def write_page(
        self,
        page: Page,
        partition: PartitionRange | None,
    ) -> None:
        ...

    @abstractmethod
    def supports_partitions(self) -> bool:
        ...
