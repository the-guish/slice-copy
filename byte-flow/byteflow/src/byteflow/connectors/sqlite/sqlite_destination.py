from __future__ import annotations

import sqlite3
from typing import Any, Dict, List

from byteflow.connectors.sql_template.sql_template_destination import SQLDestination
from byteflow.contracts.types import FieldType, Schema


_SQLITE_TYPE_MAP: Dict[str, FieldType] = {
    "INTEGER": FieldType.INT,
    "INT": FieldType.INT,
    "BIGINT": FieldType.INT,
    "SMALLINT": FieldType.INT,
    "TINYINT": FieldType.INT,
    "REAL": FieldType.FLOAT,
    "DOUBLE": FieldType.FLOAT,
    "FLOAT": FieldType.FLOAT,
    "NUMERIC": FieldType.FLOAT,
    "DECIMAL": FieldType.FLOAT,
    "TEXT": FieldType.STR,
    "VARCHAR": FieldType.STR,
    "CHAR": FieldType.STR,
    "DATETIME": FieldType.STR,
    "DATE": FieldType.STR,
    "TIMESTAMP": FieldType.STR,
}


_FIELDTYPE_TO_SQLITE: Dict[FieldType, str] = {
    FieldType.INT: "INTEGER",
    FieldType.FLOAT: "REAL",
    FieldType.STR: "TEXT",
    FieldType.LIST: "TEXT",
    FieldType.DICT: "TEXT",
}


class SQLiteDestination(SQLDestination):
    def __init__(
        self,
        db_path: str,
        stream: str,
        primary_key: List[str],
        updated_timestamp_field: str = "updated_at",
    ) -> None:
        super().__init__(
            stream=stream,
            primary_key=primary_key,
            updated_timestamp_field=updated_timestamp_field,
        )
        self._db_path = db_path

    def _connect(self) -> Any:
        return sqlite3.connect(self._db_path)

    def _introspect_columns(self) -> Dict[str, FieldType]:
        rows = self._execute(f"PRAGMA table_info({self._stream})", [])
        columns: Dict[str, FieldType] = {}
        for _, name, raw_type, *_ in rows:
            normalized = raw_type.upper().split("(", 1)[0].strip()
            field_type = _SQLITE_TYPE_MAP.get(normalized)
            if field_type is None:
                raise ValueError(
                    f"unsupported SQLite column type {raw_type!r} for column {name!r}"
                )
            columns[name] = field_type
        return columns

    def _create_table(self, schema: Schema) -> None:
        col_defs = [
            f"{name} {_FIELDTYPE_TO_SQLITE[field_type]}"
            for name, field_type in schema.fields.items()
        ]
        pk_csv = ", ".join(self._primary_key)
        cols_sql = ", ".join(col_defs)
        sql = (
            f"CREATE TABLE IF NOT EXISTS {self._stream} "
            f"({cols_sql}, PRIMARY KEY ({pk_csv}))"
        )
        conn = self._connect()
        try:
            cursor = conn.cursor()
            try:
                cursor.execute(sql)
                conn.commit()
            finally:
                cursor.close()
        finally:
            conn.close()

    def _build_upsert_sql(self, columns: List[str]) -> str:
        cols_csv = ", ".join(columns)
        placeholders = ", ".join(self._PARAM for _ in columns)
        pk_csv = ", ".join(self._primary_key)
        non_pk = [c for c in columns if c not in self._primary_key]
        if non_pk:
            updates = ", ".join(f"{c} = excluded.{c}" for c in non_pk)
            on_conflict = f"DO UPDATE SET {updates}"
        else:
            on_conflict = "DO NOTHING"
        return (
            f"INSERT INTO {self._stream} ({cols_csv}) VALUES ({placeholders}) "
            f"ON CONFLICT({pk_csv}) {on_conflict}"
        )
