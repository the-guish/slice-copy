import sqlite3
from pathlib import Path

from byteflow.runner.pipeline_runner import Runner


CONFIG_DIR = Path(__file__).parent / "config"

SOURCE_DB = Path("/tmp/chocolate_factory_source.db")
WAREHOUSE_DB = Path("/tmp/chocolate_factory_warehouse.db")
SQLITE_FILES = [SOURCE_DB, WAREHOUSE_DB]


def test_chocolate_factory_incremental_update():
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
        conn.commit()
    finally:
        conn.close()

    runner = Runner(config_dir=CONFIG_DIR)
    runner.run(pipeline="orders", mode="incremental")
    # assertions will follow
