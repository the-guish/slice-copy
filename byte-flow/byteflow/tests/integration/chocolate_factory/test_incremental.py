from pathlib import Path

from byteflow.runner.pipeline_runner import Runner


CONFIG_DIR = Path(__file__).parent / "config"


def test_chocolate_factory_incremental_update():
    runner = Runner(config_dir=CONFIG_DIR)
    runner.run(pipeline="orders", mode="incremental")
    # assertions will follow
