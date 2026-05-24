import shutil
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List

from byteflow.core.contracts.interfaces import Destination, Resource
from byteflow.core.contracts.types import FieldType, PipelineConfig, Schema
from byteflow.core.execution.execution import (
    _build_pipeline_config,
    _load_config,
    _setup_from_config,
)
from byteflow.core.registry.registry import load_providers
from tests.utils.http_api_mock import HttpApiMock

CONFIG_DIR = Path(__file__).parent / "config"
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

WIDE_BEGIN = datetime(1970, 1, 1)
WIDE_END = datetime(9999, 12, 31)

def _to_dt(val: Any) -> Any:
    if not isinstance(val, str):
        return val
    try:
        dt = datetime.fromisoformat(val)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return val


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
    config = _load_config(CONFIG_DIR, "orders")
    pipeline_config = _build_pipeline_config("orders", config)
    incremental_then_backfill(
        pipeline_config, "sqlite", SimpleNamespace(db_path=str(STATE_DB))
    )


def test_chocolate_factory_http():
    SOURCE_DB.unlink(missing_ok=True)
    STATE_DB.unlink(missing_ok=True)

    load_providers()
    config = _load_config(CONFIG_DIR, "orders")
    pipeline_config = _build_pipeline_config("orders", config)
    pipeline_config.destination["connector"] = "httpjson_base"
    pipeline_config.destination["base_url"] = f"http://localhost:{HTTP_PORT}"
    pipeline_config.destination["secret_token"] = HTTP_TOKEN

    mock_server = HttpApiMock(secret_token=HTTP_TOKEN, port=HTTP_PORT)
    try:
        incremental_then_backfill(
            pipeline_config, "sqlite", SimpleNamespace(db_path=str(STATE_DB))
        )
    finally:
        mock_server.stop()


def test_chocolate_factory_json():
    for d in JSON_DIRS:
        shutil.rmtree(d, ignore_errors=True)

    load_providers()
    config = _load_config(CONFIG_DIR, "orders")
    pipeline_config = _build_pipeline_config("orders", config)
    pipeline_config.source["connector"] = "local_json"
    pipeline_config.source["data_dir"] = str(SOURCE_JSON_DIR)
    pipeline_config.destination["connector"] = "local_json"
    pipeline_config.destination["data_dir"] = str(WAREHOUSE_JSON_DIR)
    incremental_then_backfill(
        pipeline_config, "local_json", SimpleNamespace(data_dir=str(JSON_STATE_DIR))
    )


def incremental_then_backfill(
    pipeline_config: PipelineConfig, state_store_provider_key, state_store_auth_manager
):
    converted_records = _convert_records(ORDERS_SCHEMA, SEED_RECORDS)

    engine = _setup_from_config(
        pipeline_config,
        state_store_provider_key=state_store_provider_key,
        state_store_auth_manager=state_store_auth_manager,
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
    src_resource.upsert("orders", [new_record], ["order_id"])

    engine.run_backfill()
    assert _read_destination_sorted(destination) == seed_state(2, 3, 4)

    engine.run_incremental()
    assert _read_destination_sorted(destination) == seed_state(2, 3, 4) + [new_record]
