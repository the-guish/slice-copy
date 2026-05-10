from datetime import datetime
from pathlib import Path

from byteflow.connectors.sql_template.sql_template_destination import SQLDestination
from byteflow.connectors.sql_template.sql_template_source import SQLSource
from byteflow.connectors.sqlite.sqlite_destination import SQLiteDestination
from byteflow.connectors.sqlite.sqlite_source import SQLiteSource
from byteflow.contracts.types import FieldType, Schema
from byteflow.engine.sync_engine import (
    PartitionStrategy,
    PipelineConfig,
    SyncEngine,
)
from byteflow.page import RecordsPage


SOURCE_DB = Path("/tmp/chocolate_factory_source.db")
WAREHOUSE_DB = Path("/tmp/chocolate_factory_warehouse.db")
SQLITE_FILES = [SOURCE_DB, WAREHOUSE_DB]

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

SEED_RECORDS = [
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
        "ordered_date": "2026-04-20 14:30:00",
        "amount": 29.99,
        "updated_at": "2026-04-20 14:30:00",
        "created_at": "2026-04-20 14:30:00",
    },
]

SYNC_FROM = datetime(2026, 4, 20)
WIDE_BEGIN = datetime(1970, 1, 1)
WIDE_END = datetime(9999, 12, 31)


def incremental_then_backfill(
    source: SQLSource,
    destination: SQLDestination,
    source_seeder: SQLDestination,
):
    source_seeder.prepare(ORDERS_SCHEMA)
    source_seeder.write_page(RecordsPage(SEED_RECORDS), partition=None)

    config = PipelineConfig(
        pipeline_id="orders",
        primary_key=["order_id"],
        sync_from=SYNC_FROM,
        updated_timestamp_field="updated_at",
        partition_strategy=PartitionStrategy(
            partition_field="created_at",
            partition_resolution="daily",
        ),
    )
    engine = SyncEngine(source=source, destination=destination, config=config)

    engine.run_incremental(last_checkpoint=None)
    after_incremental = destination.get_page(WIDE_BEGIN, WIDE_END, None).to_records()
    assert after_incremental == []

    engine.run_backfill(last_backfill_checkpoint=None, incremental_has_started=True)
    after_backfill = destination.get_page(WIDE_BEGIN, WIDE_END, None).to_records()
    assert after_backfill == [SEED_RECORDS[1]]


def test_chocolate_factory_incremental_then_backfill():
    for path in SQLITE_FILES:
        path.unlink(missing_ok=True)

    source = SQLiteSource(
        db_path=str(SOURCE_DB),
        stream="orders",
        partition_field="created_at",
    )
    destination = SQLiteDestination(
        db_path=str(WAREHOUSE_DB),
        stream="orders",
        primary_key=["order_id"],
    )
    source_seeder = SQLiteDestination(
        db_path=str(SOURCE_DB),
        stream="orders",
        primary_key=["order_id"],
    )

    incremental_then_backfill(source, destination, source_seeder)
