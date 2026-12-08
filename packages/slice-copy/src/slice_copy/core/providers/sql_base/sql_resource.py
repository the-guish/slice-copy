from __future__ import annotations

from abc import abstractmethod
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

from slice_copy.core.contracts.interfaces import Page, Resource
from slice_copy.core.contracts.page import RecordsPage
from slice_copy.core.contracts.types import FieldType, Schema


class SQLResource(Resource):
    """Dialect-specific SQL operations.

    Concrete implementations (SQLite, Postgres, ...) provide connection
    handling, column introspection, DDL, and upsert syntax.  The generic
    DB-API 2.0 execute/executemany methods are concrete and shared.
    """

    def __init__(self, resource_name: str, schema: Optional[str] = None) -> None:
        self._resource_name = resource_name
        self._schema = schema

    def qualify(self, resource_name: str) -> str:
        """Return the schema-qualified table identifier for use in SQL."""
        if self._schema:
            return f"{self._schema}.{resource_name}"
        return resource_name

    @property
    @abstractmethod
    def param_marker(self) -> str: ...

    @abstractmethod
    def connect(self) -> Any: ...

    @abstractmethod
    def introspect_fields(self, resource_name: str) -> Dict[str, FieldType]: ...

    @abstractmethod
    def prepare(
        self, resource_name: str, schema: Schema, primary_key: List[str]
    ) -> None: ...

    @abstractmethod
    def build_upsert_sql(
        self, resource_name: str, columns: List[str], primary_key: List[str]
    ) -> str: ...

    # ---- concrete DB-API 2.0 helpers --------------------------------------

    def execute(self, query: str, params: List[Any]) -> List[Tuple[Any, ...]]:
        conn = self.connect()
        try:
            cursor = conn.cursor()
            try:
                cursor.execute(query, params)
                return cursor.fetchall()
            finally:
                cursor.close()
        finally:
            conn.close()

    def execute_write(self, query: str, params: List[Any]) -> None:
        conn = self.connect()
        try:
            cursor = conn.cursor()
            try:
                cursor.execute(query, params)
                conn.commit()
            finally:
                cursor.close()
        finally:
            conn.close()

    def executemany(self, sql: str, rows: Sequence[Tuple[Any, ...]]) -> None:
        conn = self.connect()
        try:
            cursor = conn.cursor()
            try:
                cursor.executemany(sql, rows)
                conn.commit()
            finally:
                cursor.close()
        finally:
            conn.close()

    def upsert(
        self,
        resource_name: str,
        records: List[Dict[str, Any]],
        primary_key: List[str],
    ) -> None:
        if not records:
            return
        columns = list(records[0].keys())
        sql = self.build_upsert_sql(resource_name, columns, primary_key)
        rows = [tuple(record[c] for c in columns) for record in records]
        self.executemany(sql, rows)

    def post(self, record: Dict[str, Any]) -> None:
        columns = list(record.keys())
        p = self.param_marker
        placeholders = ", ".join(p for _ in columns)
        col_list = ", ".join(columns)
        self.execute_write(
            f"INSERT INTO {self.qualify(self._resource_name)} ({col_list}) VALUES ({placeholders})",
            list(record.values()),
        )

    def update(self, record_key: Dict[str, Any], fields: Dict[str, Any]) -> None:
        if not fields:
            return
        p = self.param_marker
        set_clause = ", ".join(f"{col} = {p}" for col in fields)
        where_clause = " AND ".join(f"{col} = {p}" for col in record_key)
        params: List[Any] = list(fields.values()) + list(record_key.values())
        self.execute_write(
            f"UPDATE {self.qualify(self._resource_name)} SET {set_clause} WHERE {where_clause}",
            params,
        )

    def read(
        self,
        begin: Optional[datetime],
        end: Optional[datetime],
        filter_field: str,
        filter_value: Any,
    ) -> Page:
        self._validate_utc_params(begin, end)
        return self._execute_read(begin, end, filter_field, filter_value)

    def _validate_utc_params(
        self, begin: Optional[datetime], end: Optional[datetime]
    ) -> None:
        for label, dt in (("begin", begin), ("end", end)):
            if dt is not None:
                if dt.tzinfo is None or dt.utcoffset() != timezone.utc.utcoffset(None):
                    raise ValueError(
                        f"{label} must be a UTC-aware datetime, got {dt!r}"
                    )

    def _execute_read(
        self,
        begin: Optional[datetime],
        end: Optional[datetime],
        filter_field: str,
        filter_value: Any,
    ) -> Page:
        columns = list(self.introspect_fields(self._resource_name).keys())
        if not columns:
            return RecordsPage([])
        p = self.param_marker
        col_list = ", ".join(columns)
        where: List[str] = []
        params: List[Any] = []
        if begin is not None:
            where.append(f"{filter_field} >= {p}")
            params.append(begin)
        if end is not None:
            where.append(f"{filter_field} < {p}")
            params.append(end)
        table = self.qualify(self._resource_name)
        query = (
            f"SELECT {col_list} FROM {table} WHERE {' AND '.join(where)}"
            if where
            else f"SELECT {col_list} FROM {table}"
        )
        rows = self.execute(query, params)
        return RecordsPage([dict(zip(columns, row)) for row in rows])
