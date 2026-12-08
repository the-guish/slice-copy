from __future__ import annotations

from typing import Any, Dict, List

from slice_copy.core.contracts.interfaces import Page
from slice_copy.core.contracts.types import Format


class RecordsPage(Page):
    """v1 default Page — a plain list of dicts (ADR-001)."""

    def __init__(self, records: List[Dict[str, Any]]) -> None:
        self._records = records

    def supported_formats(self) -> set[Format]:
        return {Format.RECORDS}

    def to_records(self) -> List[Dict[str, Any]]:
        return self._records
