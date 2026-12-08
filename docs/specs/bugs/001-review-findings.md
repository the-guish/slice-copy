# Review Findings — byteflow-core v0.1.0

## P0 — Critical Bugs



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

