from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

import yaml

from byteflow.core.contracts.interfaces import ConnectionManager
from byteflow.core.contracts.types import (
    Checkpoint,
    PipelineConfig,
    ReplicationStrategy,
)
from byteflow.core.engine.engine import ReplicationEngine
from byteflow.core.registry.registry import load_providers, registry


def setup_engine(
    config_dir: Path,
    pipeline: str,
    state_store_provider_key: str,
    source_connection_manager: Optional[ConnectionManager] = None,
    destination_connection_manager: Optional[ConnectionManager] = None,
    state_store_connection_manager: Optional[ConnectionManager] = None,
    state_store_config: Optional[Dict[str, Any]] = None,
) -> ReplicationEngine:
    load_providers()
    connections = _load_connections(Path(config_dir))
    config = _load_config(
        Path(config_dir) / "pipelines", pipeline
    )
    config = _resolve_connections(config, connections)
    pipeline_config = _build_pipeline_config(pipeline, config)
    return _setup_from_config(
        pipeline_config,
        state_store_provider_key,
        source_connection_manager,
        destination_connection_manager,
        state_store_connection_manager,
        state_store_config,
    )


def run_incremental(
    config_dir: Path,
    pipeline: str,
    state_store_provider_key: str,
    source_connection_manager: Optional[ConnectionManager] = None,
    destination_connection_manager: Optional[ConnectionManager] = None,
    state_store_connection_manager: Optional[ConnectionManager] = None,
    state_store_config: Optional[Dict[str, Any]] = None,
    dry_run: bool = False,
) -> Optional[Checkpoint]:
    engine = setup_engine(
        config_dir=config_dir,
        pipeline=pipeline,
        state_store_provider_key=state_store_provider_key,
        source_connection_manager=source_connection_manager,
        destination_connection_manager=destination_connection_manager,
        state_store_connection_manager=state_store_connection_manager,
        state_store_config=state_store_config,
    )
    return engine.run_incremental(dry_run=dry_run)


def run_backfill(
    config_dir: Path,
    pipeline: str,
    state_store_provider_key: str,
    source_connection_manager: Optional[ConnectionManager] = None,
    destination_connection_manager: Optional[ConnectionManager] = None,
    state_store_connection_manager: Optional[ConnectionManager] = None,
    state_store_config: Optional[Dict[str, Any]] = None,
    dry_run: bool = False,
) -> Optional[Checkpoint]:
    engine = setup_engine(
        config_dir=config_dir,
        pipeline=pipeline,
        state_store_provider_key=state_store_provider_key,
        source_connection_manager=source_connection_manager,
        destination_connection_manager=destination_connection_manager,
        state_store_connection_manager=state_store_connection_manager,
        state_store_config=state_store_config,
    )
    return engine.run_backfill(dry_run=dry_run)


def _setup_from_config(
    pipeline_config: PipelineConfig,
    state_store_provider_key: str,
    source_connection_manager: Optional[ConnectionManager] = None,
    destination_connection_manager: Optional[ConnectionManager] = None,
    state_store_connection_manager: Optional[ConnectionManager] = None,
    state_store_config: Optional[Dict[str, Any]] = None,
) -> ReplicationEngine:
    source_provider = registry.get_provider(pipeline_config.source["connector"])
    destination_provider = registry.get_provider(
        pipeline_config.destination["connector"]
    )
    state_store_provider = registry.get_provider(state_store_provider_key)
    source = source_provider.new_source(pipeline_config, source_connection_manager)
    destination = destination_provider.new_destination(
        pipeline_config, destination_connection_manager
    )
    state_store = state_store_provider.get_state_store(
        config=state_store_config or {},
        connection_manager=state_store_connection_manager,
    )
    return ReplicationEngine(
        source=source,
        destination=destination,
        config=pipeline_config,
        state_store=state_store,
    )


def _load_config(
    config_dir: Path, pipeline: str
) -> Dict[str, Any]:
    path = config_dir / f"{pipeline}.yaml"
    if not path.is_file():
        raise FileNotFoundError(
            f"pipeline config not found: {path}"
        )
    with path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    if not isinstance(data, dict):
        raise ValueError(
            f"pipeline config {path} must be a mapping"
        )
    return data


def _load_connections(
    config_dir: Path,
) -> Dict[str, Dict[str, Any]]:
    path = config_dir / "connections.yaml"
    if not path.is_file():
        return {}
    with path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    if not isinstance(data, dict):
        raise ValueError(
            f"connections config {path} must be a mapping"
        )
    return data


def _resolve_connections(
    config: Dict[str, Any],
    connections: Dict[str, Dict[str, Any]],
) -> Dict[str, Any]:
    """Merge connection details into source/destination blocks.

    Pipeline YAML uses ``connection: <name>`` to reference a
    named connection from ``connections.yaml``.  This function
    resolves the reference and merges the connection's
    ``connector`` and other keys into the block so the rest
    of the pipeline-building code sees ``connector`` as before.
    """
    for role in ("source", "destination"):
        block = config.get(role, {})
        conn_name = block.get("connection")
        if conn_name is None:
            continue
        if conn_name not in connections:
            raise ValueError(
                f"{role} references unknown connection "
                f"{conn_name!r}"
            )
        conn_cfg = dict(connections[conn_name])
        conn_cfg.update(
            {k: v for k, v in block.items() if k != "connection"}
        )
        config[role] = conn_cfg
    return config


def _build_pipeline_config(pipeline: str, config: Dict[str, Any]) -> PipelineConfig:
    rs = config["replication_strategy"]
    seek_from = rs["backfill_seek_from"]
    if isinstance(seek_from, str):
        seek_from = datetime.fromisoformat(seek_from)
    if seek_from.tzinfo is None:
        raise ValueError(
            f"pipeline '{pipeline}': backfill_seek_from must include a timezone "
            f"(e.g. 2024-01-01T00:00:00+00:00), got {rs['backfill_seek_from']!r}"
        )
    seek_from = seek_from.astimezone(timezone.utc)
    seek_time_span = rs.get("seek_time_span")
    seek_key = rs.get("seek_key")
    if seek_key is not None and seek_time_span is None:
        raise ValueError(
            f"pipeline '{pipeline}': seek_time_span is required when seek_key is set"
        )
    replication_strategy = ReplicationStrategy(
        primary_key=list(rs["primary_key"]),
        backfill_seek_from=seek_from,
        update_key=rs.get("update_key", "updated_at"),
        seek_key=seek_key,
        seek_time_span=(str(seek_time_span) if seek_time_span is not None else None),
    )
    return PipelineConfig(
        pipeline_id=pipeline,
        resource=config["resource"],
        source=dict(config["source"]),
        destination=dict(config["destination"]),
        replication_strategy=replication_strategy,
    )
