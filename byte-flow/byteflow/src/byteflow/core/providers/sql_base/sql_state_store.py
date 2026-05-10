from __future__ import annotations

from datetime import datetime
from typing import Optional

from byteflow.core.providers.sql_base.sql_resource import SQLResource
from byteflow.core.contracts.interfaces import StateStore
from byteflow.core.contracts.types import Checkpoint, FieldType, Schema

_TABLE = "byteflow_checkpoints"
_COLUMNS = ["pipeline_id", "mode", "page_end", "seek_key_value", "updated_at"]
_PK = ["pipeline_id", "mode"]
_SCHEMA = Schema(
    fields={
        "pipeline_id": FieldType.STR,
        "mode": FieldType.STR,
        "page_end": FieldType.STR,
        "seek_key_value": FieldType.STR,
        "updated_at": FieldType.STR,
    }
)


class StateStoreSQL(StateStore):

    def __init__(self, resource: SQLResource) -> None:
        self._resource = resource
        self._resource.prepare(_TABLE, _SCHEMA, _PK)

    def get_checkpoint(self, pipeline_id: str, mode: str) -> Optional[Checkpoint]:
        p = self._resource.param_marker
        rows = self._resource.execute(
            f"SELECT pipeline_id, mode, page_end, seek_key_value, updated_at "
            f"FROM {self._resource.qualify(_TABLE)} WHERE pipeline_id = {p} AND mode = {p}",
            [pipeline_id, mode],
        )
        if not rows:
            return None
        row = rows[0]
        return Checkpoint(
            pipeline_id=row[0],
            mode=row[1],
            page_end=datetime.fromisoformat(row[2]),
            seek_key_value=row[3],
            updated_at=datetime.fromisoformat(row[4]) if row[4] else None,
        )

    def set_checkpoint(self, checkpoint: Checkpoint) -> None:
        now = datetime.utcnow().isoformat()
        sql = self._resource.build_upsert_sql(_TABLE, _COLUMNS, _PK)
        self._resource.execute_write(
            sql,
            [
                checkpoint.pipeline_id,
                checkpoint.mode,
                checkpoint.page_end.isoformat(),
                checkpoint.seek_key_value,
                now,
            ],
        )
