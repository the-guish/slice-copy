# Review Findings

## Critical: Data Loss / Corruption Risks


### 2. `SQLResource` opens a new connection per call — no transactional batching

`execute`, `execute_write`, and `executemany` each call `self.connect()`, do their work, and `conn.close()`. This means:

- `upsert` calls `executemany` which opens **one** connection and commits — OK for a single batch.
- But `write_page` in `SQLDestination` calls `upsert` which commits, and then `set_checkpoint` in `StateStoreSQL` calls `execute_write` which opens a **different** connection and commits separately. There is **no shared transaction** between data writes and checkpoint updates, even when they target the same database.

This makes issue #1 worse: you can't wrap them in a transaction even if you wanted to with the current design.

## High: Data Inconsistency Risks


## Medium: Correctness / Robustness Issues

### 11. `_validate_utc_params` rejects non-UTC aware datetimes, but `_parse_datetime` creates UTC datetimes from naive strings

The validator checks `dt.utcoffset() != timezone.utc.utcoffset(None)`, which rejects any timezone that isn't exactly `+00:00` — including `datetime` objects with equivalent but differently-represented timezones (e.g., `ZoneInfo("UTC")` would fail because `utcoffset()` comparison may differ depending on implementation).
