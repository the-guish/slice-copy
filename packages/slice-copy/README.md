# slice-copy

Lightweight ETL engine for replicating data between sources and destinations with checkpoint-based state tracking.

## Install

```bash
pip install slice-copy
```

## Quick Start

```python
from pathlib import Path
from slice_copy.core.execution.execution import run_incremental, run_backfill

run_incremental(
    config_dir=Path("config/"),
    pipeline="orders",
    state_store_provider_key="sqlite",
    state_store_config={"db_path": "/tmp/slice_copy_state.db"},
)

# or

run_backfill(
    config_dir=Path("config/"),
    pipeline="orders",
    state_store_provider_key="sqlite",
    state_store_config={"db_path": "/tmp/slice_copy_state.db"},
)
```

### Configuration

slice-copy uses two YAML files: **connections** for credentials/endpoints and **pipelines** for replication logic.

#### `config/connections.yaml`

```yaml
my_source:
  connector: sqlite                  # Must match a registered provider key
  arguments:
    db_path: /var/data/source.db

my_warehouse:
  connector: sqlite
  arguments:
    db_path: /var/data/warehouse.db
```

#### `config/pipelines/orders.yaml`

```yaml
source:
  connection: my_source              # References a connections.yaml entry

destination:
  connection: my_warehouse

resource: orders

replication_strategy:
  primary_key:
    - order_id
  backfill_seek_from: 2024-01-01T00:00:00+00:00  # Must be timezone-aware
  update_key: updated_at
  # Optional: enables windowed backfill
  seek_key: created_at
  seek_time_span: daily  # hourly | daily | monthly
```

### Custom Connection Managers

Instead of relying on connections.yaml, you can pass your own `ConnectionManager` instances:

```python
from slice_copy.core.execution.execution import setup_engine
from slice_copy.core.providers.sqlite.sqlite import SQLiteConnectionManager

engine = setup_engine(
    config_dir=Path("config/"),
    pipeline="orders",
    state_store_provider_key="sqlite",
    source_connection_manager=SQLiteConnectionManager("/var/data/source.db"),
    destination_connection_manager=SQLiteConnectionManager("/var/data/warehouse.db"),
    state_store_connection_manager=SQLiteConnectionManager("/tmp/state.db"),
)
```

## Replication Modes

slice-copy provides two complementary modes that work together to deliver both low-latency updates and full historical coverage.

### Incremental

```python
engine.run_incremental()
```

Captures new and updated records since the last run.

- On the **first call**, records a checkpoint at the current time (no data moved). This anchors the timeline.
- On **subsequent calls**, fetches records where `update_key` falls within `(last_checkpoint, now]` and writes them to the destination.
- Idempotent: if called again with no time advancement, returns the existing checkpoint without side effects.

### Backfill

```python
engine.run_backfill()
```

Fills in historical data from `backfill_seek_from` forward, one seek window at a time.

- **Requires** an existing incremental checkpoint — backfill always trails behind incremental to guarantee no gaps.
- **Upper bound**: backfill targets up to the timestamp the incremental mode was called for the very first time.
- Supports two strategies:
  - **Full** (no `seek_key`): reads the full historical range `[backfill_seek_from, projected_end)` in one page.
  - **Windowed** (`seek_key` + `seek_time_span`): advances one datetime window per invocation (e.g., one day at a time), enabling safe restarts and bounded memory usage.
- Each completed seek window persists its own checkpoint, so work is never repeated.

### Designed to Run Together

The typical pattern is:

```
┌─────────────────────────────────────────────────────────────┐
│  backfill_seek_from   backfill cursor →     now              │
│  ├──────────────────────┤                    │              │
│        backfill range        incremental ──→ │              │
└─────────────────────────────────────────────────────────────┘
```

1. `run_incremental()` — keeps the destination up to date from its anchor point forward.
2. `run_backfill()` — progressively fills the historical window one seek window at a time until it catches up to the incremental anchor.

This split means you can schedule incremental at high frequency (every few minutes) while backfill runs at a slower cadence, and the two never conflict.

## Guarantees

| Property | Description |
|----------|-------------|
| **At-least-once delivery** | Records may be delivered more than once on crash/retry. Destinations must handle upserts on primary key. |
| **Checkpoint-based progress** | State is durably stored after each successful page write. Resuming after failure replays only the current seek window. |
| **No data gaps** | Backfill cannot start before incremental establishes its anchor. The projected end boundary ensures full coverage. |
| **Bounded pages** | Windowed backfill processes one time bucket per call, keeping memory and transaction sizes predictable. |
| **Schema validation** | Source schema is validated against the destination before any data transfer. Incompatible schemas fail fast. |

## Use in Airflow

```python
from airflow.decorators import task
from pathlib import Path
from slice_copy.core.execution.execution import run_incremental

@task
def sync_orders():
    run_incremental(
        config_dir=Path("/opt/airflow/pipelines"),
        pipeline="orders",
        state_store_provider_key="sqlite",
        state_store_config={"db_path": "/opt/airflow/state/slice_copy.db"},
    )
```

No Airflow-specific adapters needed. The engine is a plain Python object — call it from tasks, scripts, lambdas, or anywhere else.

## Architecture

```
slice-copy (this package)
├── contracts    — Page, Source, Destination, StateStore, ConnectionManager interfaces
├── engine       — ReplicationEngine (incremental + backfill logic)
├── execution    — setup_engine(), run_incremental(), run_backfill() entry points
├── registry     — Plugin discovery via entry points
└── providers    — Built-in: sqlite, local_json, httpjson_base
```

## Extending

Implement `IntegrationProvider` and register via entry point:

```toml
# pyproject.toml
[project.entry-points."slice_copy.providers"]
my_connector = "my_package.provider:MyProvider"
```

```python
from slice_copy.core.contracts.interfaces import IntegrationProvider, Source, Destination, StateStore

class MyProvider(IntegrationProvider):
    def new_source(self, config, connection_manager): ...
    def new_destination(self, config, connection_manager): ...
    def get_state_store(self, config, connection_manager): ...
    def new_connection_manager(self, connection_config): ...  # optional
```

### Destination idempotency requirement

Destinations **must be idempotent**. Destination implementations must use upsert semantics (insert-or-update on primary key) so that replayed writes converge to the correct state without creating duplicates.

## License

Apache License 2.0: see [LICENSE](../../LICENSE) and
[docs/legal/licensing.md](../../docs/legal/licensing.md).
