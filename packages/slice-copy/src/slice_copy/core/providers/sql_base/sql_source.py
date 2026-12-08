from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional

from slice_copy.core.providers.sql_base.sql_resource import SQLResource
from slice_copy.core.contracts.interfaces import Page, Source
from slice_copy.core.contracts.page import RecordsPage
from slice_copy.core.contracts.types import FieldType, Schema


class SQLSource(Source):

    def __init__(
        self,
        resource: SQLResource,
        resource_name: str,
        include_fields: Optional[List[str]] = None,
        exclude_fields: Optional[List[str]] = None,
    ) -> None:
        if include_fields and exclude_fields:
            raise ValueError("include_fields and exclude_fields are mutually exclusive")
        self._resource = resource
        self._resource_name = resource_name
        self._include_fields = include_fields
        self._exclude_fields = exclude_fields

    # ---- Source contract ---------------------------------------------------

    def get_schema(self) -> Schema:
        return Schema(fields=self._resolve_columns())

    def get_page(
        self,
        begin: Optional[datetime] = None,
        end: Optional[datetime] = None,
        filter_field: str = "",
    ) -> Page:
        page = self._resource.read(begin, end, filter_field, None)
        if not (self._include_fields or self._exclude_fields):
            return page
        allowed = set(self._resolve_columns().keys())
        records = [
            {k: v for k, v in r.items() if k in allowed} for r in page.to_records()
        ]
        return RecordsPage(records)

    # ---- internals ---------------------------------------------------------

    def _resolve_columns(self) -> Dict[str, FieldType]:
        qualified = self._resource.qualify(self._resource_name)
        try:
            self._resource.execute(f"SELECT * FROM {qualified} LIMIT 1", [])
        except Exception as e:
            raise ValueError(f"resource {qualified!r} does not exist") from e
        all_columns = self._resource.introspect_fields(self._resource_name)
        if not all_columns:
            raise ValueError(f"resource {self._resource_name!r} has no columns")
        if self._include_fields:
            missing = [f for f in self._include_fields if f not in all_columns]
            if missing:
                raise ValueError(
                    f"include_fields {missing!r} "
                    f"do not exist in resource {self._resource_name!r}"
                )
            allowed = set(self._include_fields)
            return {k: v for k, v in all_columns.items() if k in allowed}
        if self._exclude_fields:
            blocked = set(self._exclude_fields)
            return {k: v for k, v in all_columns.items() if k not in blocked}
        return all_columns
