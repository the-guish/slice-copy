import sqlite3
from pathlib import Path

from byteflow.runner.pipeline_runner import Runner


CONFIG_DIR = Path(__file__).parent / "config"

SOURCE_DB = Path("/tmp/chocolate_factory_source.db")
WAREHOUSE_DB = Path("/tmp/chocolate_factory_warehouse.db")
SQLITE_FILES = [SOURCE_DB, WAREHOUSE_DB]


SEED_ROWS = [
    (1, 100, "2026-03-15 10:00:00", 19.99, "2026-03-15 10:00:00", "2026-03-15 10:00:00"),
    (2, 200, "2026-04-20 14:30:00", 29.99, "2026-04-20 14:30:00", "2026-04-20 14:30:00"),
]


SELECT_ALL = (
    "SELECT order_id, customer_id, ordered_date, amount, "
    "updated_at, created_at FROM orders ORDER BY order_id"
)


def _read_warehouse_orders():
    conn = sqlite3.connect(WAREHOUSE_DB)
    try:
        return conn.execute(SELECT_ALL).fetchall()
    finally:
        conn.close()


def test_chocolate_factory_incremental_then_backfill():
    for path in SQLITE_FILES:
        path.unlink(missing_ok=True)

    conn = sqlite3.connect(SOURCE_DB)
    try:
        conn.execute(
            "CREATE TABLE orders ("
            "order_id INTEGER PRIMARY KEY, "
            "customer_id INTEGER, "
            "ordered_date DATETIME, "
            "amount REAL, "
            "updated_at DATETIME, "
            "created_at DATETIME"
            ")"
        )
        conn.executemany(
            "INSERT INTO orders "
            "(order_id, customer_id, ordered_date, amount, updated_at, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            SEED_ROWS,
        )
        conn.commit()
    finally:
        conn.close()

    runner = Runner(config_dir=CONFIG_DIR)
    runner.run(pipeline="orders", mode="incremental")

    assert _read_warehouse_orders() == []

    runner.run(pipeline="orders", mode="backfill", incremental_has_started=True)

    assert _read_warehouse_orders() == [SEED_ROWS[1]]
