import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

from byteflow.core.contracts.interfaces import Destination, Resource
from byteflow.core.contracts.types import FieldType, PipelineConfig, Schema
from byteflow.core.execution.execution import (
    _build_pipeline_config,
    _load_config,
    _load_connections,
    _setup_from_config,
)
from byteflow.core.engine.engine import ReplicationEngine
from byteflow.core.registry.registry import load_providers, registry
from tests.utils.http_api_mock import HttpApiMock
from byteflow.core.providers.sqlite import sqlite

CONFIG_DIR = Path(__file__).parent / "config"
PIPELINES_DIR = CONFIG_DIR / "pipelines"
SOURCE_DB = Path("/tmp/chocolate_factory_source.db")
WAREHOUSE_DB = Path("/tmp/chocolate_factory_warehouse.db")
STATE_DB = Path("/tmp/chocolate_factory_state.db")
SQLITE_FILES = [SOURCE_DB, WAREHOUSE_DB, STATE_DB]
HTTP_PORT = 18766
HTTP_TOKEN = "chocolate-http-token"
SOURCE_JSON_DIR = Path("/tmp/chocolate_factory_source_json")
WAREHOUSE_JSON_DIR = Path("/tmp/chocolate_factory_warehouse_json")
JSON_STATE_DIR = Path("/tmp/chocolate_factory_state_json")
JSON_DIRS = [SOURCE_JSON_DIR, WAREHOUSE_JSON_DIR, JSON_STATE_DIR]

ORDERS_SCHEMA = Schema(
    fields={
        "order_id": FieldType.INT,
        "customer_id": FieldType.INT,
        "ordered_date": FieldType.DATE,
        "amount": FieldType.FLOAT,
        "updated_at": FieldType.DATETIME,
        "created_at": FieldType.DATETIME,
    }
)

SEED_RECORDS: List[Dict[str, Any]] = [
    {
        "order_id": 1,
        "customer_id": 100,
        "ordered_date": "2026-03-15 10:00:00+00:00",
        "amount": 19.99,
        "updated_at": "2026-03-15 10:00:00+00:00",
        "created_at": "2026-03-15 10:00:00+00:00",
    },
    {
        "order_id": 2,
        "customer_id": 200,
        "ordered_date": "2026-04-20 10:00:00+00:00",
        "amount": 29.99,
        "updated_at": "2026-04-20 00:00:00+00:00",
        "created_at": "2026-04-20 00:00:00+00:00",
    },
    {
        "order_id": 3,
        "customer_id": 300,
        "ordered_date": "2026-04-20 14:30:00+00:00",
        "amount": 39.99,
        "updated_at": "2026-04-20 14:30:00+00:00",
        "created_at": "2026-04-20 14:30:00+00:00",
    },
    {
        "order_id": 4,
        "customer_id": 400,
        "ordered_date": "2026-04-21 09:00:00+00:00",
        "amount": 49.99,
        "updated_at": "2026-04-21 09:00:00+00:00",
        "created_at": "2026-04-21 09:00:00+00:00",
    },
]


def _convert_records(schema: Schema, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    converted = []
    for record in records:
        row = {}
        for key, value in record.items():
            ft = schema.fields.get(key)
            if isinstance(value, str) and ft == FieldType.DATETIME:
                dt = datetime.fromisoformat(value)
                row[key] = dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
            elif isinstance(value, str) and ft == FieldType.DATE:
                row[key] = datetime.fromisoformat(value).date()
            else:
                row[key] = value
        converted.append(row)
    return converted


_SEED_BY_ID = {
    r["order_id"]: r for r in _convert_records(ORDERS_SCHEMA, SEED_RECORDS)
}


def seed_state(*order_ids: int) -> List[Dict[str, Any]]:
    return [_SEED_BY_ID[oid] for oid in sorted(order_ids)]


def _read_destination_sorted(destination: Destination) -> List[Dict[str, Any]]:
    records = destination.get_page().to_records()
    return sorted(records, key=lambda r: r["order_id"])


def test_chocolate_factory_incremental_then_backfill():
    for path in SQLITE_FILES:
        path.unlink(missing_ok=True)

    load_providers()
    connections = _load_connections(CONFIG_DIR)
    config = _load_config(PIPELINES_DIR, "orders")
    pipeline_config = _build_pipeline_config("orders", config)
    incremental_then_backfill(
        pipeline_config, "sqlite", {"db_path": str(STATE_DB)},
        connections_config=connections,
    )


def test_chocolate_factory_http():
    SOURCE_DB.unlink(missing_ok=True)
    STATE_DB.unlink(missing_ok=True)

    load_providers()
    connections = _load_connections(CONFIG_DIR)
    config = _load_config(PIPELINES_DIR, "orders")
    pipeline_config = _build_pipeline_config("orders", config)

    connections["http_test_destination"] = {
        "connector": "httpjson_base",
        "arguments": {
            "base_url": f"http://localhost:{HTTP_PORT}",
            "secret_token": HTTP_TOKEN,
        },
    }
    pipeline_config.destination["connection"] = "http_test_destination"

    mock_server = HttpApiMock(secret_token=HTTP_TOKEN, port=HTTP_PORT)
    try:
        incremental_then_backfill(
            pipeline_config, "sqlite", {"db_path": str(STATE_DB)},
            connections_config=connections,
        )
    finally:
        mock_server.stop()


def test_chocolate_factory_json():
    for d in JSON_DIRS:
        shutil.rmtree(d, ignore_errors=True)

    load_providers()
    connections = {
        "json_test_source": {
            "connector": "local_json",
            "arguments": {"data_dir": str(SOURCE_JSON_DIR)},
        },
        "json_test_destination": {
            "connector": "local_json",
            "arguments": {"data_dir": str(WAREHOUSE_JSON_DIR)},
        },
    }
    config = _load_config(PIPELINES_DIR, "orders")
    pipeline_config = _build_pipeline_config("orders", config)
    pipeline_config.source["connection"] = "json_test_source"
    pipeline_config.destination["connection"] = "json_test_destination"
    incremental_then_backfill(
        pipeline_config, "local_json", {"data_dir": str(JSON_STATE_DIR)},
        connections_config=connections,
    )


def incremental_then_backfill(
    pipeline_config: PipelineConfig, state_store_provider_key, state_store_config,
    connections_config,
):
    converted_records = _convert_records(ORDERS_SCHEMA, SEED_RECORDS)

    engine = _setup_from_config(
        pipeline_config,
        state_store_provider_key=state_store_provider_key,
        connections_config=connections_config,
        state_store_config=state_store_config,
    )

    destination: Destination = engine._destination  # type: ignore
    assert isinstance(destination, Destination)
    src_resource: Resource = engine._source._resource  # type: ignore
    assert isinstance(src_resource, Resource)
    src_resource.prepare("orders", ORDERS_SCHEMA, ["order_id"])
    src_resource.upsert("orders", converted_records, ["order_id"])

    engine.run_incremental()
    assert _read_destination_sorted(destination) == seed_state()

    engine.run_backfill()
    assert _read_destination_sorted(destination) == seed_state(2, 3)

    now = datetime.now(timezone.utc)
    new_record = {
        "order_id": 5,
        "customer_id": 500,
        "ordered_date": now.date(),
        "amount": 59.99,
        "updated_at": now,
        "created_at": now,
    }
    src_resource.post(new_record)

    engine.run_backfill()
    assert _read_destination_sorted(destination) == seed_state(2, 3, 4)

    engine.run_incremental()
    assert _read_destination_sorted(destination) == seed_state(2, 3, 4) + [new_record]


def test_sqlite_one_increment():
    converted_records = _convert_records(ORDERS_SCHEMA, SEED_RECORDS)

    load_providers()
    config_data = _load_config(PIPELINES_DIR, "orders")
    config = _build_pipeline_config("orders", config_data)
    provider = registry.get_provider("sqlite")
    conn_manager = sqlite.SQLiteConnectionManager("/tmp/chocolate_factory_source.db")
    source = provider.new_source(config, conn_manager)
    src_resource = source._resource
    dest_conn_manager = sqlite.SQLiteConnectionManager("/tmp/chocolate_factory_warehouse.db")
    destination = provider.new_destination(config, dest_conn_manager)

    state_conn_manager = sqlite.SQLiteConnectionManager("/tmp/chocolate_factory_state.db")
    state_store = provider.get_state_store({}, state_conn_manager)
    engine = ReplicationEngine(
        source=source,
        destination=destination,
        config=config,
        state_store=state_store,
    )




    src_resource.prepare("orders", ORDERS_SCHEMA, ["order_id"])
    src_resource.upsert("orders", converted_records, ["order_id"])

    engine.run_incremental()

"""
def run_first_incremental(source_provider: str, destination_provider: str, state_provider_str: str):
    pipeline_config_filepath="tests/integration/chocolate_factory/config/pipelines/orders.yaml"

    
    src_resource.prepare("orders", ORDERS_SCHEMA, ["order_id"])
    src_resource.upsert("orders", converted_records, ["order_id"])

    engine.run_incremental()
    assert _read_destination_sorted(destination) == seed_state()

    engine.run_backfill()
    assert _read_destination_sorted(destination) == seed_state(2, 3)

    now = datetime.now(timezone.utc)
    new_record = {
        "order_id": 5,
        "customer_id": 500,
        "ordered_date": now.date(),
        "amount": 59.99,
        "updated_at": now,
        "created_at": now,
    }
    src_resource.post(new_record)

    engine.run_backfill()
    assert _read_destination_sorted(destination) == seed_state(2, 3, 4)

    engine.run_incremental()
    assert _read_destination_sorted(destination) == seed_state(2, 3, 4) + [new_record]


def setup_test_engine() -> Tuple[ReplicationEngine, Resource, Destination]:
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


    return engine, src_resource, destination
"""