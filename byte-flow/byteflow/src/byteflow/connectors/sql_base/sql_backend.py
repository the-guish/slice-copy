from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Sequence, Tuple

from byteflow.contracts.types import FieldType, Schema


class SQLBackend(ABC):
    """Dialect-specific SQL operations.

    Concrete implementations (SQLite, Postgres, ...) provide connection
    handling, column introspection, DDL, and upsert syntax.  The generic
    DB-API 2.0 execute/executemany methods are concrete and shared.
    """

    @property
    @abstractmethod
    def param_marker(self) -> str:
        ...

    @abstractmethod
    def connect(self) -> Any:
        ...

    @abstractmethod
    def introspect_columns(self, table: str) -> Dict[str, FieldType]:
        ...

    @abstractmethod
    def create_table(
        self, table: str, schema: Schema, primary_key: List[str]
    ) -> None:
        ...

    @abstractmethod
    def build_upsert_sql(
        self, table: str, columns: List[str], primary_key: List[str]
    ) -> str:
        ...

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
        table: str,
        records: List[Dict[str, Any]],
        primary_key: List[str],
    ) -> None:
        columns = list(records[0].keys())
        sql = self.build_upsert_sql(table, columns, primary_key)
        rows = [tuple(record[c] for c in columns) for record in records]
        self.executemany(sql, rows)
