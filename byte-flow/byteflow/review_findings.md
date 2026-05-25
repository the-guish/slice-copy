# Review Findings

## Critical: Data Loss / Corruption Risks

### 1. Checkpoint saved AFTER `write_page` — no atomicity (data duplication on crash)

In `engine.py`, `run_incremental` and both backfill methods follow this pattern:

```python
self._destination.write_page(page)   # ← succeeds
# crash here = checkpoint NOT saved
self._state_store.set_checkpoint(new_cp)
```

If the process crashes between `write_page` and `set_checkpoint`, the next run will re-fetch the same page range and write it again. Because the destination uses **upsert**, duplicate primary keys are safe, but:
- Any records whose `updated_at` changed between the two runs will be silently overwritten with the stale version from the repeated page — a **lost update**.
- For `HttpJsonResource.upsert`, each record is POSTed individually with no idempotency key. If the remote API is not truly idempotent on POST, this causes **duplicate inserts**.

**Recommendation:** Either (a) wrap `write_page` + `set_checkpoint` in a single transaction (at least for SQL destinations), or (b) document that providers must be idempotent and the HTTP provider should use PUT.

### 2. `SQLResource` opens a new connection per call — no transactional batching

`execute`, `execute_write`, and `executemany` each call `self.connect()`, do their work, and `conn.close()`. This means:

- `upsert` calls `executemany` which opens **one** connection and commits — OK for a single batch.
- But `write_page` in `SQLDestination` calls `upsert` which commits, and then `set_checkpoint` in `StateStoreSQL` calls `execute_write` which opens a **different** connection and commits separately. There is **no shared transaction** between data writes and checkpoint updates, even when they target the same database.

This makes issue #1 worse: you can't wrap them in a transaction even if you wanted to with the current design.

## High: Data Inconsistency Risks

### 5. Incremental overlap can skip records

In `engine.py`, incremental reads use:
```python
page_begin = last_checkpoint.page_end - timedelta(seconds=self._incremental_overlap_seconds)
```
The overlap window (default 120s) assumes records can appear up to 2 minutes "late." But there is no deduplication guarantee — if the source returns a record that was already written, the upsert overwrites it, which is fine. However, if a record's `updated_at` is **more** than 120 seconds behind the checkpoint `page_end`, it will be **permanently skipped** by incremental mode and only caught if a backfill covers that time range. This is not documented.

### 6. `_run_full_backfill` fetches unbounded page ranges

`_project_end()` rounds up to the next hour. On the first backfill call, `page_begin = backfill_seek_from` and `page_end = min(next_hour, seek_to)`. This means the **entire** backfill range from `backfill_seek_from` to `seek_to` is fetched in a **single page** (unbounded query). For large datasets, this could cause OOM or timeout.

## Medium: Correctness / Robustness Issues

### 9. `LocalJsonResource.post` filename uses all values, not primary key

`post` generates filenames from `record.values()` while `upsert` and `update` use primary-key-based filenames. This means a record inserted via `post` cannot be found by `update` or overwritten by `upsert` — the filenames won't match. Data written via `post` becomes orphaned relative to the upsert path.

### 11. `_validate_utc_params` rejects non-UTC aware datetimes, but `_parse_datetime` creates UTC datetimes from naive strings

The validator checks `dt.utcoffset() != timezone.utc.utcoffset(None)`, which rejects any timezone that isn't exactly `+00:00` — including `datetime` objects with equivalent but differently-represented timezones (e.g., `ZoneInfo("UTC")` would fail because `utcoffset()` comparison may differ depending on implementation).

### 12. Dict ordering dependency in `update` and `post` for LocalJson/HttpJson

`LocalJsonResource.update` and `HttpJsonResource.update` rely on `record_key.values()` iteration order to construct filenames/URLs. While Python 3.7+ dicts are insertion-ordered, if two call sites construct the key dict in different orders, the filenames/URLs won't match — causing silent data corruption (writes to wrong record).
