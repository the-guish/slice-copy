from __future__ import annotations

from abc import abstractmethod
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence, Tuple

from byteflow.contracts.interfaces import Destination, Page
from byteflow.contracts.types import (
    FieldType,
    PartitionRange,
    Schema,
    SchemaValidationResult,
)
from byteflow.page import RecordsPage


class SQLDestination(Destination):
    """Template SQL destination with primary-key upsert semantics.

    Concrete dialects (sqlite, postgres, ...) inherit and provide:
    - ``_connect()`` — a DB-API 2.0 connection.
    - ``_introspect_columns()`` — the target table's column-to-FieldType map.
    - ``_create_table(schema)`` — create the target table from a source schema.
    - ``_build_upsert_sql(columns)`` — dialect-specific upsert statement
      whose parameter order matches ``columns``.

    Subclasses may override ``_PARAM`` to switch DB-API paramstyle.
    """

    _PARAM = "?"

    def __init__(
        self,
        stream: str,
        primary_key: List[str],
        updated_timestamp_field: str = "updated_at",
    ) -> None:
        if not primary_key:
            raise ValueError("primary_key must contain at least one column")
        self._stream = stream
        self._primary_key = primary_key
        self._updated_timestamp_field = updated_timestamp_field

    # ---- dialect hooks -----------------------------------------------------

    @abstractmethod
    def _connect(self) -> Any:
        """Open and return a DB-API 2.0 connection."""

    @abstractmethod
    def _introspect_columns(self) -> Dict[str, FieldType]:
        """Return the target table's column-to-FieldType map (empty if absent)."""

    @abstractmethod
    def _create_table(self, schema: Schema) -> None:
        """Create the target table from a source schema."""

    @abstractmethod
    def _build_upsert_sql(self, columns: List[str]) -> str:
        """Dialect-specific upsert statement keyed on ``self._primary_key``."""

    # ---- Destination contract ---------------------------------------------

    def prepare(self, schema: Schema) -> None:
        if not self._introspect_columns():
            self._create_table(schema)

    def validate_schema(self, schema: Schema) -> SchemaValidationResult:
        target = self._introspect_columns()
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
        columns = list(self._introspect_columns().keys())
        if not columns:
            return RecordsPage([])
        col_list = ", ".join(columns)
        where = [
            f"{self._updated_timestamp_field} > {self._PARAM}",
            f"{self._updated_timestamp_field} <= {self._PARAM}",
        ]
        params: List[Any] = [page_begin, page_end]
        if partition is not None:
            where.append(f"{partition.field} >= {self._PARAM}")
            where.append(f"{partition.field} < {self._PARAM}")
            params.extend([partition.begin, partition.end])
        query = (
            f"SELECT {col_list} FROM {self._stream} "
            f"WHERE {' AND '.join(where)}"
        )
        rows = self._execute(query, params)
        return RecordsPage([dict(zip(columns, row)) for row in rows])

    def write_page(self, page: Page, partition: Optional[PartitionRange]) -> None:
        records = page.to_records()
        if not records:
            return
        target = self._introspect_columns()
        columns = [c for c in records[0].keys() if c in target]
        if not columns:
            return
        sql = self._build_upsert_sql(columns)
        rows = [tuple(record.get(c) for c in columns) for record in records]
        self._executemany(sql, rows)

    # ---- internals ---------------------------------------------------------

    def _executemany(self, sql: str, rows: Sequence[Tuple[Any, ...]]) -> None:
        conn = self._connect()
        try:
            cursor = conn.cursor()
            try:
                cursor.executemany(sql, rows)
                conn.commit()
            finally:
                cursor.close()
        finally:
            conn.close()

    def _execute(self, query: str, params: List[Any]) -> List[Tuple[Any, ...]]:
        conn = self._connect()
        try:
            cursor = conn.cursor()
            try:
                cursor.execute(query, params)
                return cursor.fetchall()
            finally:
                cursor.close()
        finally:
            conn.close()
