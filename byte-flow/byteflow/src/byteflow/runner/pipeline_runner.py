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
    PartitionStrategy,
    PipelineConfig,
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

    def __init__(self, config_dir: Path) -> None:
        self._config_dir = Path(config_dir)

    def run(
        self,
        pipeline: str,
        mode: str,
        dry_run: bool = False,
    ) -> Optional[Checkpoint]:
        config = self._load_config(pipeline)
        source = self._build_source(config)
        destination = self._build_destination(config)
        state_store = self._build_state_store(config)
        engine = SyncEngine(
            source=source,
            destination=destination,
            config=self._build_pipeline_config(pipeline, config),
            state_store=state_store,
        )
        if mode == "incremental":
            return engine.run_incremental(dry_run=dry_run)
        if mode == "backfill":
            return engine.run_backfill(dry_run=dry_run)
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
        kwargs.pop("sync_from", None)
        if "partition_strategy" in config:
            kwargs.setdefault(
                "partition_field", config["partition_strategy"]["partition_field"]
            )
        backend = self._build_backend(connector, kwargs)
        return SQLSource(backend=backend, **kwargs)

    def _build_destination(self, config: Dict[str, Any]) -> SQLDestination:
        dest_config = dict(config["destination"])
        connector = dest_config.pop("connector", None)
        if connector is None:
            raise ValueError("destination.connector is required")
        backend = self._build_backend(connector, dest_config)
        dest_config.setdefault("stream", config["source"]["stream"])
        dest_config["primary_key"] = config["primary_key"]
        dest_config.setdefault(
            "updated_timestamp_field",
            config["source"].get("updated_timestamp_field", "updated_at"),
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
        sync_from = source["sync_from"]
        if isinstance(sync_from, str):
            sync_from = datetime.fromisoformat(sync_from)
        partition_strategy: Optional[PartitionStrategy] = None
        if "partition_strategy" in config:
            ps = config["partition_strategy"]
            partition_strategy = PartitionStrategy(
                partition_field=ps["partition_field"],
                partition_resolution=str(ps["partition_resolution"]),
            )
        return PipelineConfig(
            pipeline_id=pipeline,
            primary_key=list(config["primary_key"]),
            sync_from=sync_from,
            updated_timestamp_field=source.get(
                "updated_timestamp_field", "updated_at"
            ),
            partition_strategy=partition_strategy,
        )
