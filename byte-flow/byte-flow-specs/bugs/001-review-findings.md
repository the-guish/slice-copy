# Review Findings — byteflow-core v0.1.0

## P0 — Critical Bugs

### 1. Records at exactly `seek_from` are permanently lost

**Files**: `engine.py` (full backfill), `sql_resource.py`, `local_json.py`, `httpjson_base.py`

The first backfill page uses `page_begin = seek_from`. Every source filters with strict `>` on `update_key`:

- SQL: `WHERE update_key > ?`
- local_json / httpjson: `not (begin < cursor <= end)`

Records where `updated_at == seek_from` satisfy neither `update_key > seek_from` (backfill) nor `update_key > incremental_anchor` (incremental), so they are **silently and permanently skipped**.

**Fix**: Use `>=` for the initial backfill boundary (when `last_checkpoint is None`). Destination upsert handles any resulting duplicates.

---

### 2. Integer seek-window backfill never terminates

**File**: `engine.py`, `_next_int_seek_window()`

Unlike `_next_date_seek_window()`, which returns `None` when `begin >= project_end()`, the integer variant **always** returns a `PageRequest`. Since `_run_windowed_backfill` only stops when the seek window is `None`, integer-keyed backfill runs forever, processing empty pages indefinitely.

Additionally, integer windows always start from `begin = 0`, ignoring `seek_from` (which is a `datetime` — type mismatch).

**Fix**: Add a termination condition. Require an integer `seek_from` or a separate `seek_start` config field for integer keys.

---

### 3. `get_state_store` crashes — reads `auth_manager.db_path` when `auth_manager` is `None`

**Files**: `sqlite.py`, `local_json.py` (`get_state_store` methods)

The README Quick Start passes `state_store_config={"db_path": "..."}` with no `state_store_auth_manager`. The provider reads `auth_manager.db_path`, which raises `AttributeError: 'NoneType' object has no attribute 'db_path'`.

**Fix**: Read `db_path` / `data_dir` from the `config` dict, falling back to `auth_manager` only when present.

---

## P1 — Data Integrity Issues

### 4. Transaction-visibility gap — concurrent commits permanently skipped

**File**: `engine.py`, `run_incremental()`

The engine captures `page_end = now()` **before** querying the source. If a source transaction commits a record with `updated_at <= page_end` between the timestamp capture and the query execution, that record is invisible to the query. On the next run, `page_begin = page_end`, so `updated_at > page_end` excludes it permanently.

**Mitigation**: Subtract a small lookback window from `page_begin` (e.g., 30 seconds) and rely on destination upsert for dedup. Document this as a tunable parameter.

---

### 5. Retroactive inserts with old timestamps are never caught

Once both incremental and backfill complete their ranges, records inserted into the source with `updated_at` values that fall before the incremental anchor are invisible to both modes. There is no "refresh" or "re-scan" capability.

**Mitigation**: Add a refresh mode that re-scans completed seek windows, or document this as a known limitation requiring manual intervention.

---

### 6. Full backfill re-executes indefinitely, overlapping with incremental

**File**: `engine.py`, `_run_full_backfill()`

After the first full backfill completes (`page_end = project_end`), subsequent calls compute a new `project_end` (time has advanced), so `page_begin < page_end` is true again. The backfill fetches the same time range that incremental already covers — redundant work on every call.

**Fix**: Guard full backfill with a "completed" flag, or cap `page_end` at the original incremental anchor rather than a moving `project_end`.

---

## P2 — Correctness Edge Cases

### 7. Seek window boundaries misaligned for non-boundary-aligned `seek_from`

**File**: `engine.py`, `_next_date_seek_window()`

With `seek_from = 2024-01-15T10:30:00` and `seek_time_span = daily`, windows are `[10:30, 10:30)` instead of midnight-to-midnight. Labels like `"2024-01-15"` are misleading. Monthly windows snap `end` to the 1st of the next month, making the first window a partial month.

---

### 8. String datetime comparison breaks across ISO format variants

**Files**: `httpjson_base.py`, `local_json.py` — `_to_comparable()`

`_to_comparable` converts datetimes using `isoformat(sep=" ")` (space separator), but JSON record values typically use `T` separator. Since `"T" > " "` in ASCII, comparisons produce incorrect results.

---

### 9. `prepare()` + `validate_schema()` called on every incremental run

**File**: `engine.py`, `run_incremental()`

Every incremental tick calls `destination.prepare()` and `validate_schema()`, which for SQL runs DDL + PRAGMA queries, and for HTTP fetches all records to introspect the first row.

---

## P3 — Minor Issues

### 10. `datetime.utcnow()` deprecated since Python 3.12

**Files**: `engine.py`, `sql_state_store.py`

### 11. SQL identifiers (table/column names) unquoted

**File**: `sql_resource.py` — table and column names interpolated directly into SQL strings without quoting.