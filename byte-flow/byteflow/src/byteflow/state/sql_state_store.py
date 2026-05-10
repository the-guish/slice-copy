from __future__ import annotations

from datetime import datetime
from typing import Optional

from byteflow.connectors.sql_base.sql_backend import SQLBackend
from byteflow.contracts.interfaces import StateStore
from byteflow.contracts.types import Checkpoint, FieldType, Schema


_TABLE = "byteflow_checkpoints"
_COLUMNS = ["pipeline_id", "mode", "page_end", "partition_key_value", "updated_at"]
_PK = ["pipeline_id", "mode"]
_SCHEMA = Schema(
    fields={
        "pipeline_id": FieldType.STR,
        "mode": FieldType.STR,
        "page_end": FieldType.STR,
        "partition_key_value": FieldType.STR,
        "updated_at": FieldType.STR,
    }
)


class StateStoreSQL(StateStore):

    def __init__(self, backend: SQLBackend) -> None:
        self._backend = backend
        self._backend.create_table(_TABLE, _SCHEMA, _PK)

    def get_checkpoint(self, pipeline_id: str, mode: str) -> Optional[Checkpoint]:
        p = self._backend.param_marker
        rows = self._backend.execute(
            f"SELECT pipeline_id, mode, page_end, partition_key_value, updated_at "
            f"FROM {_TABLE} WHERE pipeline_id = {p} AND mode = {p}",
            [pipeline_id, mode],
        )
        if not rows:
            return None
        row = rows[0]
        return Checkpoint(
            pipeline_id=row[0],
            mode=row[1],
            page_end=datetime.fromisoformat(row[2]),
            partition_key_value=row[3],
            updated_at=datetime.fromisoformat(row[4]) if row[4] else None,
        )

    def set_checkpoint(self, checkpoint: Checkpoint) -> None:
        now = datetime.utcnow().isoformat()
        sql = self._backend.build_upsert_sql(_TABLE, _COLUMNS, _PK)
        self._backend.execute_write(
            sql,
            [
                checkpoint.pipeline_id,
                checkpoint.mode,
                checkpoint.page_end.isoformat(),
                checkpoint.partition_key_value,
                now,
            ],
        )
