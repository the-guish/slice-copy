from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional, Type

import yaml

from byteflow.connectors.sql_base.sql_backend import SQLBackend
from byteflow.connectors.sql_base.sql_destination import SQLDestination
from byteflow.connectors.sql_base.sql_source import SQLSource
from byteflow.connectors.sqlite.sqlite_backend import SQLiteBackend
from byteflow.contracts.interfaces import StateStore
from byteflow.contracts.types import Checkpoint
from byteflow.engine.sync_engine import (
    PipelineConfig,
    ReplicationStrategy,
    SyncEngine,
)
from byteflow.state.sql_state_store import StateStoreSQL


BACKEND_REGISTRY: Dict[str, Type[SQLBackend]] = {
    "sqlite": SQLiteBackend,
}


class Runner:
    """Standalone entry point.

    Loads ``<pipeline>.yaml`` from a config folder, resolves source and
    destination connectors from the registries, builds a ``PipelineConfig``
    and a ``SyncEngine``, and invokes the engine for the requested mode.
    """

    def __init__(self, config_dir: Path, pipeline: str) -> None:
        self._config_dir = Path(config_dir)
        self._pipeline = pipeline
        config = self._load_config(pipeline)
        self._source = self._build_source(config)
        self._destination = self._build_destination(config)
        self._state_store = self._build_state_store(config)
        self._engine = SyncEngine(
            source=self._source,
            destination=self._destination,
            config=self._build_pipeline_config(pipeline, config),
            state_store=self._state_store,
        )

    def run(
        self,
        mode: str,
        dry_run: bool = False,
    ) -> Optional[Checkpoint]:
        if mode == "incremental":
            return self._engine.run_incremental(dry_run=dry_run)
        if mode == "backfill":
            return self._engine.run_backfill(dry_run=dry_run)
        raise ValueError(f"unknown run mode: {mode!r}")

    # ---- internals ---------------------------------------------------------

    def _load_config(self, pipeline: str) -> Dict[str, Any]:
        path = self._config_dir / f"{pipeline}.yaml"
        if not path.is_file():
            raise FileNotFoundError(f"pipeline config not found: {path}")
        with path.open("r", encoding="utf-8") as fh:
            data = yaml.safe_load(fh)
        if not isinstance(data, dict):
            raise ValueError(f"pipeline config {path} must be a mapping")
        return data

    def _build_backend(self, connector: str, kwargs: Dict[str, Any]) -> SQLBackend:
        cls = BACKEND_REGISTRY.get(connector)
        if cls is None:
            raise ValueError(f"unknown connector: {connector!r}")
        if connector == "sqlite":
            return cls(db_path=kwargs.pop("db_path"))
        raise ValueError(f"unknown connector: {connector!r}")

    def _build_source(self, config: Dict[str, Any]) -> SQLSource:
        kwargs = dict(config["source"])
        connector = kwargs.pop("connector", None)
        if connector is None:
            raise ValueError("source.connector is required")
        kwargs.pop("seek_from", None)
        replication = config["replication_strategy"]
        if "seek_key" in replication:
            kwargs.setdefault("seek_key", replication["seek_key"])
        kwargs.setdefault(
            "update_key", replication.get("update_key", "updated_at")
        )
        backend = self._build_backend(connector, kwargs)
        return SQLSource(backend=backend, **kwargs)

    def _build_destination(self, config: Dict[str, Any]) -> SQLDestination:
        dest_config = dict(config["destination"])
        connector = dest_config.pop("connector", None)
        if connector is None:
            raise ValueError("destination.connector is required")
        backend = self._build_backend(connector, dest_config)
        replication = config["replication_strategy"]
        dest_config.setdefault("resource", config["source"]["resource"])
        dest_config["primary_key"] = list(replication["primary_key"])
        dest_config.setdefault(
            "update_key", replication.get("update_key", "updated_at")
        )
        return SQLDestination(backend=backend, **dest_config)

    def _build_state_store(self, config: Dict[str, Any]) -> StateStore:
        dest_config = dict(config["destination"])
        connector = dest_config.pop("connector", None)
        if connector is None:
            raise ValueError("destination.connector is required")
        backend = self._build_backend(connector, dest_config)
        return StateStoreSQL(backend=backend)

    def _build_pipeline_config(
        self, pipeline: str, config: Dict[str, Any]
    ) -> PipelineConfig:
        source = config["source"]
        seek_from = source["seek_from"]
        if isinstance(seek_from, str):
            seek_from = datetime.fromisoformat(seek_from)
        rs = config["replication_strategy"]
        seek_time_span = rs.get("seek_time_span")
        replication_strategy = ReplicationStrategy(
            primary_key=list(rs["primary_key"]),
            update_key=rs.get("update_key", "updated_at"),
            seek_key=rs.get("seek_key"),
            seek_time_span=(
                str(seek_time_span) if seek_time_span is not None else None
            ),
        )
        return PipelineConfig(
            pipeline_id=pipeline,
            seek_from=seek_from,
            replication_strategy=replication_strategy,
        )
