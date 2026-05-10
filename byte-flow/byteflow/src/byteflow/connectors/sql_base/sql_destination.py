from __future__ import annotations

from datetime import datetime
from typing import Any, List, Optional

from byteflow.connectors.sql_base.sql_backend import SQLBackend
from byteflow.contracts.interfaces import Destination, Page
from byteflow.contracts.types import PartitionRange, Schema, SchemaValidationResult
from byteflow.page import RecordsPage


class SQLDestination(Destination):

    def __init__(
        self,
        backend: SQLBackend,
        stream: str,
        primary_key: List[str],
        updated_timestamp_field: str = "updated_at",
    ) -> None:
        if not primary_key:
            raise ValueError("primary_key must contain at least one column")
        self._backend = backend
        self._stream = stream
        self._primary_key = primary_key
        self._updated_timestamp_field = updated_timestamp_field

    # ---- Destination contract ---------------------------------------------

    def prepare(self, schema: Schema) -> None:
        if not self._backend.introspect_columns(self._stream):
            self._backend.create_table(self._stream, schema, self._primary_key)

    def validate_schema(self, schema: Schema) -> SchemaValidationResult:
        target = self._backend.introspect_columns(self._stream)
        if not target:
            return SchemaValidationResult(
                valid=False,
                message=f"target table '{self._stream}' is missing or has no columns",
            )
        missing_pk_target = [k for k in self._primary_key if k not in target]
        if missing_pk_target:
            return SchemaValidationResult(
                valid=False,
                message=(
                    f"primary key columns {missing_pk_target} not present in "
                    f"target table '{self._stream}'"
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
        columns = list(self._backend.introspect_columns(self._stream).keys())
        if not columns:
            return RecordsPage([])
        p = self._backend.param_marker
        col_list = ", ".join(columns)
        where = [
            f"{self._updated_timestamp_field} > {p}",
            f"{self._updated_timestamp_field} <= {p}",
        ]
        params: List[Any] = [page_begin, page_end]
        if partition is not None:
            where.append(f"{partition.field} >= {p}")
            where.append(f"{partition.field} < {p}")
            params.extend([partition.begin, partition.end])
        query = (
            f"SELECT {col_list} FROM {self._stream} "
            f"WHERE {' AND '.join(where)}"
        )
        rows = self._backend.execute(query, params)
        return RecordsPage([dict(zip(columns, row)) for row in rows])

    def write_page(self, page: Page, partition: Optional[PartitionRange]) -> None:
        records = page.to_records()
        if not records:
            return
        target = self._backend.introspect_columns(self._stream)
        columns = [c for c in records[0].keys() if c in target]
        if not columns:
            return
        sql = self._backend.build_upsert_sql(self._stream, columns, self._primary_key)
        rows = [tuple(record.get(c) for c in columns) for record in records]
        self._backend.executemany(sql, rows)
