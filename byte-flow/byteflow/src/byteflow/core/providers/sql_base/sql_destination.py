from __future__ import annotations

from datetime import datetime
from typing import List, Optional

from byteflow.core.providers.sql_base.sql_resource import SQLResource
from byteflow.core.contracts.interfaces import Destination, Page
from byteflow.core.contracts.types import PartitionRange, Schema, SchemaValidationResult


class SQLDestination(Destination):

    def __init__(
        self,
        resource: SQLResource,
        resource_name: str,
        primary_key: List[str],
        update_key: str = "updated_at",
    ) -> None:
        if not primary_key:
            raise ValueError("primary_key must contain at least one column")
        self._resource = resource
        self._resource_name = resource_name
        self._primary_key = primary_key
        self._update_key = update_key

    # ---- Destination contract ---------------------------------------------

    def prepare(self, schema: Schema) -> None:
        if not self._resource.introspect_fields(self._resource_name):
            self._resource.prepare(self._resource_name, schema, self._primary_key)

    def validate_schema(self, schema: Schema) -> SchemaValidationResult:
        target = self._resource.introspect_fields(self._resource_name)
        if not target:
            return SchemaValidationResult(
                valid=False,
                message=f"target resource '{self._resource_name}' is missing or has no columns",
            )
        missing_pk_target = [k for k in self._primary_key if k not in target]
        if missing_pk_target:
            return SchemaValidationResult(
                valid=False,
                message=(
                    f"primary key columns {missing_pk_target} not present in "
                    f"target resource '{self._resource_name}'"
                ),
            )
        missing_pk_source = [k for k in self._primary_key if k not in schema.fields]
        if missing_pk_source:
            return SchemaValidationResult(
                valid=False,
                message=(
                    f"primary key columns {missing_pk_source} not present in "
                    "source schema"
                ),
            )
        ignored = [f for f in schema.fields if f not in target]
        return SchemaValidationResult(valid=True, ignored_fields=ignored)

    def get_page(
        self,
        page_begin: datetime,
        page_end: datetime,
        partition: Optional[PartitionRange],
    ) -> Page:
        return self._resource.read(
            self._resource_name, page_begin, page_end, partition, self._update_key
        )

    def write_page(self, page: Page, partition: Optional[PartitionRange]) -> None:
        records = page.to_records()
        if not records:
            return
        target = self._resource.introspect_fields(self._resource_name)
        columns = [c for c in records[0].keys() if c in target]
        if not columns:
            return
        projected = [{c: r.get(c) for c in columns} for r in records]
        self._resource.upsert(self._resource_name, projected, self._primary_key)
