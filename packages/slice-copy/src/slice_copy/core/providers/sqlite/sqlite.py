from __future__ import annotations

import sqlite3
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

from slice_copy.core.providers.sql_base.sql_resource import SQLResource
from slice_copy.core.providers.sql_base.sql_destination import SQLDestination
from slice_copy.core.providers.sql_base.sql_source import SQLSource
from slice_copy.core.contracts.interfaces import (
    ConnectionManager,
    Destination,
    IntegrationProvider,
    Page,
    Source,
    SQLConnectionManager,
    StateStore,
)
from slice_copy.core.contracts.types import FieldType, PipelineConfig, Schema
from slice_copy.core.providers.sql_base.sql_state_store import StateStoreSQL


def _parse_datetime(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    try:
        dt = datetime.fromisoformat(value)
    except (ValueError, TypeError):
        return value
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _coerce_field(value: Any, field_type: FieldType) -> Any:
    if field_type == FieldType.DATE:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, str):
            parsed = _parse_datetime(value)
            if isinstance(parsed, datetime):
                return parsed.date()
            return parsed
        return value
    if field_type == FieldType.DATETIME:
        return _parse_datetime(value)
    return value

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
    "DATE": FieldType.DATE,
    "DATETIME": FieldType.DATETIME,
    "TIMESTAMP": FieldType.DATETIME,
}

_FIELDTYPE_TO_SQLITE: Dict[FieldType, str] = {
    FieldType.INT: "INTEGER",
    FieldType.FLOAT: "REAL",
    FieldType.STR: "TEXT",
    FieldType.DATE: "DATE",
    FieldType.DATETIME: "DATETIME",
    FieldType.LIST: "TEXT",
    FieldType.DICT: "TEXT",
}


class SQLiteResource(SQLResource):

    def __init__(
        self, db_path: str, resource_name: str, schema: Optional[str] = None
    ) -> None:
        super().__init__(resource_name=resource_name, schema=schema)
        self._db_path = db_path
        self._schemas: Dict[str, Schema] = {}

    @property
    def param_marker(self) -> str:
        return "?"

    def connect(self) -> Any:
        return sqlite3.connect(self._db_path)

    def introspect_fields(self, resource_name: str) -> Dict[str, FieldType]:
        # SQLite PRAGMA uses "schema.table_info(table)" rather than
        # "table_info(schema.table)" so it needs special handling.
        if self._schema:
            pragma = f"PRAGMA {self._schema}.table_info({resource_name})"
        else:
            pragma = f"PRAGMA table_info({resource_name})"
        rows = self.execute(pragma, [])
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

    def prepare(
        self, resource_name: str, schema: Schema, primary_key: List[str]
    ) -> None:
        self._schemas[resource_name] = schema
        col_defs = [
            f"{name} {_FIELDTYPE_TO_SQLITE[ft]}" for name, ft in schema.fields.items()
        ]
        pk_csv = ", ".join(primary_key)
        cols_sql = ", ".join(col_defs)
        sql = (
            f"CREATE TABLE IF NOT EXISTS {self.qualify(resource_name)} "
            f"({cols_sql}, PRIMARY KEY ({pk_csv}))"
        )
        self.execute_write(sql, [])

    def build_upsert_sql(
        self, resource_name: str, columns: List[str], primary_key: List[str]
    ) -> str:
        cols_csv = ", ".join(columns)
        placeholders = ", ".join(self.param_marker for _ in columns)
        pk_csv = ", ".join(primary_key)
        non_pk = [c for c in columns if c not in primary_key]
        if non_pk:
            updates = ", ".join(f"{c} = excluded.{c}" for c in non_pk)
            on_conflict = f"DO UPDATE SET {updates}"
        else:
            on_conflict = "DO NOTHING"
        return (
            f"INSERT INTO {self.qualify(resource_name)} ({cols_csv}) VALUES ({placeholders}) "
            f"ON CONFLICT({pk_csv}) {on_conflict}"
        )

    def read(
        self,
        begin: Optional[datetime],
        end: Optional[datetime],
        filter_field: str,
        filter_value: Any,
    ) -> Page:
        # Validate tz-aware UTC via the base class, then strip tzinfo
        # for SQLite's text-based datetime comparison.
        self._validate_utc_params(begin, end)
        page = self._execute_read(
            begin.replace(tzinfo=None) if begin is not None else None,
            end.replace(tzinfo=None) if end is not None else None,
            filter_field,
            filter_value,
        )
        from slice_copy.core.contracts.page import RecordsPage
        schema = self._schemas.get(self._resource_name)
        if schema:
            return RecordsPage([
                {k: _coerce_field(v, schema.fields[k]) if k in schema.fields else v
                 for k, v in record.items()}
                for record in page.to_records()
            ])
        return RecordsPage([
            {k: _parse_datetime(v) for k, v in record.items()}
            for record in page.to_records()
        ])


class SQLiteConnectionManager(SQLConnectionManager):

    def __init__(self, db_path: str) -> None:
        self._db_path = db_path

    @property
    def db_path(self) -> str:
        return self._db_path

    def get_connection(self) -> Any:
        return sqlite3.connect(self._db_path)


class SQLiteIntegrationProvider(IntegrationProvider):

    def new_connection_manager(
        self, connection_config: Dict[str, Any]
    ) -> SQLiteConnectionManager:
        return SQLiteConnectionManager(db_path=connection_config["db_path"])

    def new_source(
        self, config: PipelineConfig, connection_manager: SQLiteConnectionManager | None
    ) -> Source:
        if not connection_manager:
            raise ValueError("connection_manager is required for SQLite provider")
        resource = SQLiteResource(
            db_path=connection_manager.db_path,
            resource_name=config.resource,
            schema=config.source.get("schema"),
        )
        return SQLSource(
            resource=resource,
            resource_name=config.resource,
        )

    def new_destination(
        self, config: PipelineConfig, connection_manager: SQLiteConnectionManager | None
    ) -> Destination:
        if not connection_manager:
            raise ValueError("connection_manager is required for SQLite provider")
        
        rs = config.replication_strategy
        resource = SQLiteResource(
            db_path=connection_manager.db_path,
            resource_name=config.resource,
            schema=config.destination.get("schema"),
        )
        return SQLDestination(
            resource=resource,
            resource_name=config.resource,
            primary_key=list(rs.primary_key),
        )

    def get_state_store(
        self, config: Dict[str, Any], connection_manager: SQLiteConnectionManager | None
    ) -> StateStore:
        if not connection_manager:
            raise ValueError("connection_manager is required for SQLite provider")
        
        db_path = connection_manager.db_path
        if db_path is None and isinstance(connection_manager, SQLConnectionManager):
            conn = connection_manager.get_connection()
            db_path = conn.database if hasattr(conn, "database") else str(conn)
        if db_path is None:
            raise ValueError(
                "sqlite state_store requires 'db_path' in config or a SQLConnectionManager"
            )
        resource = SQLiteResource(
            db_path=db_path,
            resource_name="slice_copy_checkpoints",
            schema=config.get("schema"),
        )
        return StateStoreSQL(resource=resource)
