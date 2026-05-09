# ADR-003: Duplicate Handling

**Status:** Accepted  
**Date:** 2026-05-09

## Context

A question was raised about whether `updated_at` timestamps could overlap between runs — due to clock skew or page size alignment — causing duplicate ingestion at page boundaries.

## Decision

byte-flow does not implement any deduplication mechanism because its checkpoint design already prevents overlapping requests, and residual edge cases are a destination concern.

### No overlap by design

The incremental run flow works as follows:

1. Read the checkpoint to obtain `page_begin` — the last successful sync timestamp.
2. Request a page from the source where `updated_at > page_begin`, with an upper bound determined by `page_limit` and always in the past.
3. Ingest the page into the destination.
4. Advance the checkpoint to the new upper bound.

Because the lower bound is strictly exclusive (`>`) and the checkpoint advances to the upper bound of the previous run, consecutive runs produce non-overlapping time ranges. byte-flow never requests the same range twice.

### Destination owns write semantics

Even if a source exhibits quirks — such as a record whose `updated_at` shifts due to a late-committing transaction — the impact depends entirely on the destination's write strategy:

- **Upsert destinations** (the expected common case) overwrite the existing row. No harm done.
- **Append-only destinations** may produce a duplicate row. This is an accepted trade-off of the append model and is the destination implementor's responsibility to document.

This is consistent with the existing clarification that write semantics (upsert vs. append) are dependant on each destination implementation.

### byte-flow adds no deduplication layer

Introducing framework-level deduplication (bloom filters, seen-ID caches, staging tables) would violate the core principles of minimal footprint and no brought infrastructure. It would also duplicate logic that upsert-capable destinations already handle natively.

## Consequences

- byte-flow remains simple: checkpoint-driven ranges with no overlap.
- Destination authors choose their write semantics and accept the corresponding trade-offs.
- No additional state, dependencies, or infrastructure is required for duplicate prevention.
