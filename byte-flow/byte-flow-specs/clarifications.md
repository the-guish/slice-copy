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

### Where do connection credentials live?
Environment variables? A section in the pipeline YAML? A separate secrets backend?

> **Answer:**
> There will be an abc class "ConfigProvider"
> byte-flow-core will provide and implementation based on environment varibles
> User can extend it with other implementations.
> Source and destination will receive an instance of ConfigProvider with the relevant credentials for each one.


---

## Checkpoint Table

### Where is the checkpoint table stored?
Same database as the destination? A local SQLite file? User-configured?

> **Answer:**
> There will be a dedicated abc class for it.
> There could be file based or sql based implementations for it. For byte-flow It will be different of the destination, but the user is free to setup the credentials to the same database of either source or destination if they prefer.

### What is the checkpoint table schema?
Pipeline ID, partition key, last timestamp — anything else (run ID, status, row count)?

### What happens if two runs of the same pipeline execute concurrently?
Is there any locking or concurrency control?

> Out of the scope of byte-flow-core, but an important concept of byte-flow-air
> byte-flow-air should close the bridge with Airflow and generate DAGs and tasks with the right concurrenty.

---

## Error Handling and Reliability

### What happens if ingestion fails mid-batch?
If a pipeline has multiple pages/partitions and one fails, is the checkpoint updated partially or rolled back entirely?

> **Answer**
> this will be covered in byte-flow-air checkpoints will be per partition, so byte-flow will request only retry of that specific partition.
> It will stay in the same checkpoint until all partitions are complete.
> After retry exhaustion will fail and request user intervention.

### Is there a retry policy for transient failures?
Network errors, rate limits, temporary unavailability — does byte-flow retry automatically?

> TBD

### How are poison records handled?
If a single record fails to ingest, does the entire page fail or is the record skipped/logged?

> A destination concern. byte-flows only enumerate the list of behaviors/capabilities a destination or source must declare. For destination that includes: schema evolution support (eg new fields, data type changes), upsert/append modes, poisoned records. That is informative for the user.


### Are runs idempotent?
Can a run be safely re-executed without side effects (duplicate rows, corrupted checkpoints)?

> byte-flow and the source/destination specs should guarantee idempotency.

---

## Backfill

### How are backfill time ranges determined?
Fixed-width intervals? Source-driven? Configurable?

> ** Answer **
> on each backfill request byte-flow will start from the last backfill checkpoint (different from the incremental checkpoint) and will complete one page per run. If no checkpoint is present will use sync_from of the pipeline config.


### Can backfill and incremental run concurrently on the same pipeline?
Is there locking to prevent conflicts?

> ** Answer **
> that should be handled byt byte-flow-air.
> it is expected for most of the destination to not be able to handle locks.
> upsert mechanism in the destination would be able to handle it, with incoming_record.updated_at >= our_record.updated_at .
> we explicitly update on (=) in case source is not accurate tracking updated_at

### How does byte-flow know a backfill is complete?
What marks the end — reaching `now()`, reaching the earliest existing checkpoint, something else?

> ** Answer **
> the last backfill run will project a bit on the future. E.g., if it is 16:36 byte-flow will request the source a last page with 16:00 to 17:00.
> that will cover all the created so far.
> incremental will fill any gap.
> before the first backfill run byte-flow should verify the incremental has already started by looking for incremental checkpoints.

---

## Invocation and Configuration

### How does a user trigger a run?
CLI command, Python function call, both?

> ** Answer **
> Both

### Where does byte-flow look for pipeline YAML files?
A single file per pipeline? A directory? A config pointing to a location?

> ** Answer **
> single file per pipeline, all in the same directory, defaults to current working directory + /config

### Is there a dry-run or validation-only mode?
Can a user validate a pipeline definition without moving data?

> ** Answer **
> yes, will do the validation schema flow.
> will pull the next page according to config and checkpoints, but calling validate_page on destination. will not update the checkpoints.

---

## Observability

### What logging does byte-flow provide?
Structured logging? Log levels? Per-page or per-run granularity?

> TBD

### Is there a run history or audit trail?
Beyond the checkpoint table, is there a record of past runs (start time, end time, rows synced, status)?

> ** Answer **
> yes

---

## Airflow Integration Boundary

### What interface does byte-flow-core expose for the Airflow library to consume?
A callable per pipeline? A class? How does the Airflow library turn a pipeline into a DAG/task?


> ** Answer **
> byte-flow-air will have a generate_dags function
> it will create a DAG for the incremental update and another for the backfill. User will pass the desired schedule to "generate_dags"
> generate_dags will accept the config dir path as input.