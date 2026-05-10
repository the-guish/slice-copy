from __future__ import annotations

import sqlite3
from typing import Any, Dict, List, Optional

from byteflow.connectors.sql_template.sql_template_source import SQLSource
from byteflow.contracts.types import FieldType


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


class SQLiteSource(SQLSource):
    def __init__(
        self,
        db_path: str,
        stream: str,
        updated_timestamp_field: str = "updated_at",
        partition_field: Optional[str] = None,
        include_fields: Optional[List[str]] = None,
        exclude_fields: Optional[List[str]] = None,
    ) -> None:
        super().__init__(
            stream=stream,
            updated_timestamp_field=updated_timestamp_field,
            partition_field=partition_field,
            include_fields=include_fields,
            exclude_fields=exclude_fields,
        )
        self._db_path = db_path

    def _connect(self) -> Any:
        return sqlite3.connect(self._db_path)

    def _introspect_columns(self) -> Dict[str, FieldType]:
        rows = self._execute(f"PRAGMA table_info({self._stream})", [])
        # PRAGMA table_info returns: (cid, name, type, notnull, dflt_value, pk)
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
