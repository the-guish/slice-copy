from __future__ import annotations

import sqlite3
from datetime import datetime
from typing import Optional

from byteflow.contracts.interfaces import StateStore
from byteflow.contracts.types import Checkpoint


class StateStoreSQL(StateStore):
    _TABLE = "byteflow_checkpoints"

    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        self._ensure_table()

    def get_checkpoint(self, pipeline_id: str, mode: str) -> Optional[Checkpoint]:
        conn = sqlite3.connect(self._db_path)
        try:
            cursor = conn.execute(
                f"SELECT pipeline_id, mode, page_end, partition_key_value, updated_at "
                f"FROM {self._TABLE} WHERE pipeline_id = ? AND mode = ?",
                (pipeline_id, mode),
            )
            row = cursor.fetchone()
            if row is None:
                return None
            return Checkpoint(
                pipeline_id=row[0],
                mode=row[1],
                page_end=datetime.fromisoformat(row[2]),
                partition_key_value=row[3],
                updated_at=datetime.fromisoformat(row[4]) if row[4] else None,
            )
        finally:
            conn.close()

    def set_checkpoint(self, checkpoint: Checkpoint) -> None:
        now = datetime.utcnow().isoformat()
        conn = sqlite3.connect(self._db_path)
        try:
            conn.execute(
                f"INSERT INTO {self._TABLE} "
                f"(pipeline_id, mode, page_end, partition_key_value, updated_at) "
                f"VALUES (?, ?, ?, ?, ?) "
                f"ON CONFLICT(pipeline_id, mode) DO UPDATE SET "
                f"page_end = excluded.page_end, "
                f"partition_key_value = excluded.partition_key_value, "
                f"updated_at = excluded.updated_at",
                (
                    checkpoint.pipeline_id,
                    checkpoint.mode,
                    checkpoint.page_end.isoformat(),
                    checkpoint.partition_key_value,
                    now,
                ),
            )
            conn.commit()
        finally:
            conn.close()

    def _ensure_table(self) -> None:
        conn = sqlite3.connect(self._db_path)
        try:
            conn.execute(
                f"CREATE TABLE IF NOT EXISTS {self._TABLE} ("
                f"pipeline_id TEXT NOT NULL, "
                f"mode TEXT NOT NULL, "
                f"page_end TEXT NOT NULL, "
                f"partition_key_value TEXT, "
                f"updated_at TEXT NOT NULL, "
                f"PRIMARY KEY (pipeline_id, mode))"
            )
            conn.commit()
        finally:
            conn.close()
