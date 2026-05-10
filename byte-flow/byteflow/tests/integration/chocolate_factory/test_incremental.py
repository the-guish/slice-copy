from pathlib import Path

from byteflow.runner.pipeline_runner import Runner


CONFIG_DIR = Path(__file__).parent / "config"

SQLITE_FILES = [
    Path("/tmp/chocolate_factory_source.db"),
    Path("/tmp/chocolate_factory_warehouse.db"),
]


def test_chocolate_factory_incremental_update():
    for path in SQLITE_FILES:
        path.unlink(missing_ok=True)
    runner = Runner(config_dir=CONFIG_DIR)
    runner.run(pipeline="orders", mode="incremental")
    # assertions will follow
