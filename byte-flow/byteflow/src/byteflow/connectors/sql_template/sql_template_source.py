from __future__ import annotations

from abc import abstractmethod
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from byteflow.contracts.interfaces import Page, Source
from byteflow.contracts.types import FieldType, PartitionRange, Schema
from byteflow.page import RecordsPage


class SQLSource(Source):
    """Template SQL source.

    Concrete dialects (sqlite, postgres, ...) inherit and provide:
    - ``_connect()`` — a DB-API 2.0 connection.
    - ``_introspect_columns()`` — the stream's column-to-FieldType map.

    Subclasses may override ``_PARAM`` to switch to a different DB-API
    paramstyle (e.g. ``"%s"`` for psycopg2).
    """

    _PARAM = "?"

    def __init__(
        self,
        stream: str,
        updated_timestamp_field: str = "updated_at",
        include_fields: Optional[List[str]] = None,
        exclude_fields: Optional[List[str]] = None,
    ) -> None:
        if include_fields and exclude_fields:
            raise ValueError(
                "include_fields and exclude_fields are mutually exclusive"
            )
        self._stream = stream
        self._updated_timestamp_field = updated_timestamp_field
        self._include_fields = include_fields
        self._exclude_fields = exclude_fields

    # ---- dialect hooks -----------------------------------------------------

    @abstractmethod
    def _connect(self) -> Any:
        """Open and return a DB-API 2.0 connection."""

    @abstractmethod
    def _introspect_columns(self) -> Dict[str, FieldType]:
        """Return the underlying stream's full column-to-FieldType map."""

    # ---- Source contract ---------------------------------------------------

    def get_schema(self) -> Schema:
        return Schema(fields=self._effective_columns())

    def get_page(
        self,
        page_begin: datetime,
        page_end: datetime,
        partition: Optional[PartitionRange],
    ) -> Page:
        columns = list(self._effective_columns().keys())
        query, params = self._build_select(columns, page_begin, page_end, partition)
        rows = self._execute(query, params)
        records = [dict(zip(columns, row)) for row in rows]
        return RecordsPage(records)

    # ---- internals ---------------------------------------------------------

    def _effective_columns(self) -> Dict[str, FieldType]:
        all_columns = self._introspect_columns()
        if self._include_fields:
            allowed = set(self._include_fields)
            return {k: v for k, v in all_columns.items() if k in allowed}
        if self._exclude_fields:
            blocked = set(self._exclude_fields)
            return {k: v for k, v in all_columns.items() if k not in blocked}
        return all_columns

    def _build_select(
        self,
        columns: List[str],
        page_begin: datetime,
        page_end: datetime,
        partition: Optional[PartitionRange],
    ) -> Tuple[str, List[Any]]:
        col_list = ", ".join(columns) if columns else "*"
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
        return query, params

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
