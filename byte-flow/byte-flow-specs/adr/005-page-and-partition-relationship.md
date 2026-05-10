# ADR-005: Page and Partition Relationship

**Status:** Accepted  
**Date:** 2026-05-10

## Context

The relationship between pages, partitions, and backfill execution needs to be documented explicitly. The `partition_field` configuration fundamentally changes how backfill operates — both in how many runs are needed and how much data each page contains.

## Decision

### One page per `get_page()` call

A single call to `source.get_page()` always returns exactly one `Page`. The page contains all records matching the requested time range and partition range. If the underlying data source requires internal pagination (e.g. API cursor loops, chunked SQL queries), the source handles that internally and assembles the results into a single `Page` before returning.

There is no `page_size` parameter. The volume of data in a page is determined entirely by the filters passed to `get_page()`.

### Partitioned backfill: many runs, scoped pages

When a `partition_field` is configured, backfill iterates through partitions one at a time. Each backfill invocation:

1. Computes the next partition range from the last backfill checkpoint (or `sync_from`) using `partition_resolution`.
2. Calls `source.get_page()` with that partition range — the source responds with a page constrained to the requested partition range.
3. Writes the page to the destination.
4. Checkpoints the completed partition.

Backfill completes after multiple runs, one partition per run, until all partitions from `sync_from` to the projected end are covered.

The `partition_resolution` acts as the implicit size control: a `"daily"` resolution produces narrower ranges (and therefore smaller pages) than `"monthly"`.

### Unpartitioned backfill: single run, full page

When no `partition_field` is configured, backfill pulls all data from `sync_from` to the projected end in a single `get_page()` call. The resulting page contains the entire backfill range. One run completes the backfill.

### Summary

| Configuration | Backfill runs | Page scope |
|---|---|---|
| `partition_field` set | Multiple — one per partition | Records within one partition range |
| No `partition_field` | Single | All records from `sync_from` to projected end |

## Consequences

- Partitioned pipelines distribute backfill work across multiple invocations, making each page manageable in size and enabling per-partition checkpointing and retry.
- Unpartitioned pipelines are simpler but load the entire backfill into a single page, which may be impractical for large datasets. Users with large volumes should configure a partition strategy.
- The partition resolution is the primary knob for controlling page size during backfill. Finer resolution (e.g. `"hourly"`) means more runs with smaller pages; coarser resolution (e.g. `"monthly"`) means fewer runs with larger pages.
