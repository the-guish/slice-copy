from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List

from byteflow.connectors.sql_base.sql_backend import SQLBackend
from byteflow.connectors.sql_base.sql_destination import SQLDestination
from byteflow.connectors.sql_base.sql_source import SQLSource
from byteflow.connectors.sqlite.sqlite_backend import SQLiteBackend
from byteflow.contracts.interfaces import StateStore
from byteflow.contracts.types import FieldType, PipelineConfig, Schema
from byteflow.engine.sync_engine import (
    ReplicationStrategy,
    ReplicationEngine,
)
from byteflow.state.sql_state_store import StateStoreSQL


SOURCE_DB = Path("/tmp/chocolate_factory_source.db")
WAREHOUSE_DB = Path("/tmp/chocolate_factory_warehouse.db")
STATE_DB = Path("/tmp/chocolate_factory_state.db")
SQLITE_FILES = [SOURCE_DB, WAREHOUSE_DB, STATE_DB]

ORDERS_SCHEMA = Schema(
    fields={
        "order_id": FieldType.INT,
        "customer_id": FieldType.INT,
        "ordered_date": FieldType.STR,
        "amount": FieldType.FLOAT,
        "updated_at": FieldType.STR,
        "created_at": FieldType.STR,
    }
)

SEED_RECORDS: List[Dict[str, Any]] = [
    {
        "order_id": 1,
        "customer_id": 100,
        "ordered_date": "2026-03-15 10:00:00",
        "amount": 19.99,
        "updated_at": "2026-03-15 10:00:00",
        "created_at": "2026-03-15 10:00:00",
    },
    {
        "order_id": 2,
        "customer_id": 200,
        "ordered_date": "2026-04-20 10:00:00",
        "amount": 29.99,
        "updated_at": "2026-04-20 10:00:00",
        "created_at": "2026-04-20 10:00:00",
    },
    {
        "order_id": 3,
        "customer_id": 300,
        "ordered_date": "2026-04-20 14:30:00",
        "amount": 39.99,
        "updated_at": "2026-04-20 14:30:00",
        "created_at": "2026-04-20 14:30:00",
    },
    {
        "order_id": 4,
        "customer_id": 400,
        "ordered_date": "2026-04-21 09:00:00",
        "amount": 49.99,
        "updated_at": "2026-04-21 09:00:00",
        "created_at": "2026-04-21 09:00:00",
    },
]

SEEK_FROM = datetime(2026, 4, 20)
WIDE_BEGIN = datetime(1970, 1, 1)
WIDE_END = datetime(9999, 12, 31)


def _insert(backend: SQLBackend, records: List[Dict[str, Any]]) -> None:
    columns = list(records[0].keys())
    sql = backend.build_upsert_sql("orders", columns, ["order_id"])
    rows = [tuple(record[c] for c in columns) for record in records]
    backend.executemany(sql, rows)


def _read_destination_sorted(destination: SQLDestination) -> List[Dict[str, Any]]:
    records = destination.get_page(WIDE_BEGIN, WIDE_END, None).to_records()
    return sorted(records, key=lambda r: r["order_id"])


def incremental_then_backfill(
    source: SQLSource,
    destination: SQLDestination,
    src_backend: SQLBackend,
    wh_backend: SQLBackend,
    state_store: StateStore,
) -> None:
    src_backend.create_table("orders", ORDERS_SCHEMA, ["order_id"])
    _insert(src_backend, SEED_RECORDS)

    config = PipelineConfig(
        pipeline_id="orders",
        resource="orders",
        source={"connector": "sqlite", "db_path": str(SOURCE_DB)},
        destination={"connector": "sqlite", "db_path": str(WAREHOUSE_DB)},
        replication_strategy=ReplicationStrategy(
            primary_key=["order_id"],
            seek_from=SEEK_FROM,
            update_key="updated_at",
            seek_key="created_at",
            seek_time_span="daily",
        ),
    )
    engine = ReplicationEngine(
        source=source,
        destination=destination,
        config=config,
        state_store=state_store,
    )

    engine.run_incremental()
    assert _read_destination_sorted(destination) == []

    engine.run_backfill()
    assert _read_destination_sorted(destination) == [SEED_RECORDS[1], SEED_RECORDS[2]]

    now_str = datetime.utcnow().isoformat(" ", timespec="microseconds")
    new_record = {
        "order_id": 5,
        "customer_id": 500,
        "ordered_date": now_str,
        "amount": 59.99,
        "updated_at": now_str,
        "created_at": now_str,
    }
    _insert(src_backend, [new_record])

    engine.run_backfill()
    assert _read_destination_sorted(destination) == [
        SEED_RECORDS[1],
        SEED_RECORDS[2],
        SEED_RECORDS[3],
    ]

    engine.run_incremental()
    assert _read_destination_sorted(destination) == [
        SEED_RECORDS[1],
        SEED_RECORDS[2],
        SEED_RECORDS[3],
        new_record,
    ]


def test_chocolate_factory_incremental_then_backfill():
    for path in SQLITE_FILES:
        path.unlink(missing_ok=True)

    src_backend = SQLiteBackend(db_path=str(SOURCE_DB))
    wh_backend = SQLiteBackend(db_path=str(WAREHOUSE_DB))
    state_backend = SQLiteBackend(db_path=str(STATE_DB))

    source = SQLSource(
        backend=src_backend,
        resource="orders",
        seek_key="created_at",
    )
    destination = SQLDestination(
        backend=wh_backend,
        resource="orders",
        primary_key=["order_id"],
    )
    state_store = StateStoreSQL(backend=state_backend)

    incremental_then_backfill(
        source, destination, src_backend, wh_backend, state_store
    )
