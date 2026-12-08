from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from slice_copy.core.providers.sql_base.sql_resource import SQLResource
from slice_copy.core.contracts.interfaces import StateStore
from slice_copy.core.contracts.types import Checkpoint, FieldType, Schema

_TABLE = "slice_copy_checkpoints"
_COLUMNS = ["pipeline_id", "mode", "page_end", "seek_key_value", "seek_from", "seek_to", "updated_at"]
_PK = ["pipeline_id", "mode"]
_SCHEMA = Schema(
    fields={
        "pipeline_id": FieldType.STR,
        "mode": FieldType.STR,
        "page_end": FieldType.STR,
        "seek_key_value": FieldType.STR,
        "seek_from": FieldType.STR,
        "seek_to": FieldType.STR,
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
            f"SELECT pipeline_id, mode, page_end, seek_key_value, seek_from, seek_to, updated_at "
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
            seek_from=datetime.fromisoformat(row[4]) if row[4] else None,
            seek_to=datetime.fromisoformat(row[5]) if row[5] else None,
            updated_at=datetime.fromisoformat(row[6]) if row[6] else None,
        )

    def set_checkpoint(self, checkpoint: Checkpoint) -> None:
        now = datetime.now(timezone.utc).isoformat()
        sql = self._resource.build_upsert_sql(_TABLE, _COLUMNS, _PK)
        self._resource.execute_write(
            sql,
            [
                checkpoint.pipeline_id,
                checkpoint.mode,
                checkpoint.page_end.isoformat(),
                checkpoint.seek_key_value,
                checkpoint.seek_from.isoformat() if checkpoint.seek_from else None,
                checkpoint.seek_to.isoformat() if checkpoint.seek_to else None,
                now,
            ],
        )
