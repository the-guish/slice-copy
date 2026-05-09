# byte-flow — Clarifications

Design decisions and clarifications for the byte-flow spec. Answers are kept as permanent reference.

---

## Data Handling



### What are the write semantics at the destination — upsert or append?
If a record with the same primary key already exists, is it updated or duplicated?

> **Answer:**
> That will be dependant on each destination implementation details.

### How are duplicates handled at page boundaries?
If `updated_at` timestamps overlap between runs (clock skew, page size alignment), what prevents duplicate ingestion?

> **Answer:**
> They don't overlap. The checkpoint design produces strictly sequential, non-overlapping time ranges (`updated_at > page_begin` with an upper bound in the past). byte-flow never requests the same range twice, so there is no page-boundary duplicate scenario.
>
> Residual edge cases (e.g. a source with late-committing transactions) are absorbed by upsert destinations, which is the expected common case. Append-only destinations accept duplicates as an inherent trade-off of the append model.
>
> byte-flow adds no deduplication layer — doing so would violate minimal footprint and duplicate logic that destinations already handle natively. See ADR-003.

### Are pages expected to be ordered by `updated_at`?
What if a source cannot guarantee ordering?

> **Answer:**
> Records inside a page do not need to be ordered. Each request to a source will always result in a single page.
>
> If the external source requires pagination (e.g. byte-flow requested `2026-05-08 13:00` to `2026-05-08 14:00`), the source may loop over the API calls (or equivalent) internally and respond with a single page.

---

## Connector Contract

### What abstract methods must a source implement?
e.g. `get_page()`, `supports_partitions()`, `get_schema()` — what is the full interface?

### What abstract methods must a destination implement?
e.g. `write_page()`, `supports_partitions()` — what is the full interface?

### Where do connection credentials live?
Environment variables? A section in the pipeline YAML? A separate secrets backend?

### What exactly is `page_limit`?
Is it a row count, byte size, or time-range width? Who defines it — the connector or the pipeline YAML?

---

## Checkpoint Table

### Where is the checkpoint table stored?
Same database as the destination? A local SQLite file? User-configured?

### What is the checkpoint table schema?
Pipeline ID, partition key, last timestamp — anything else (run ID, status, row count)?

### What happens if two runs of the same pipeline execute concurrently?
Is there any locking or concurrency control?

---

## Error Handling and Reliability

### What happens if ingestion fails mid-batch?
If a pipeline has multiple pages/partitions and one fails, is the checkpoint updated partially or rolled back entirely?

### Is there a retry policy for transient failures?
Network errors, rate limits, temporary unavailability — does byte-flow retry automatically?

### How are poison records handled?
If a single record fails to ingest, does the entire page fail or is the record skipped/logged?

### Are runs idempotent?
Can a run be safely re-executed without side effects (duplicate rows, corrupted checkpoints)?

---

## Backfill

### How are backfill time ranges determined?
Fixed-width intervals? Source-driven? Configurable?

### Can backfill and incremental run concurrently on the same pipeline?
Is there locking to prevent conflicts?

### How does byte-flow know a backfill is complete?
What marks the end — reaching `now()`, reaching the earliest existing checkpoint, something else?

---

## Invocation and Configuration

### How does a user trigger a run?
CLI command, Python function call, both?

### Where does byte-flow look for pipeline YAML files?
A single file per pipeline? A directory? A config pointing to a location?

### Is there a dry-run or validation-only mode?
Can a user validate a pipeline definition without moving data?

---

## Observability

### What logging does byte-flow provide?
Structured logging? Log levels? Per-page or per-run granularity?

### Is there a run history or audit trail?
Beyond the checkpoint table, is there a record of past runs (start time, end time, rows synced, status)?

---

## Airflow Integration Boundary

### What interface does byte-flow-core expose for the Airflow library to consume?
A callable per pipeline? A class? How does the Airflow library turn a pipeline into a DAG/task?
