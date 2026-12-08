# slice-copy — Clarifications

Design decisions and clarifications for the slice-copy spec. Answers are kept as permanent reference.

---

## Data Handling



### What are the write semantics at the destination — upsert or append?
If a record with the same primary key already exists, is it updated or duplicated?

> **Answer:**
> That will be dependant on each destination implementation details.

### How are duplicates handled at page boundaries?
If `updated_at` timestamps overlap between runs (clock skew, page size alignment), what prevents duplicate ingestion?

> **Answer:**
> They don't overlap. The checkpoint design produces strictly sequential, non-overlapping time ranges (`updated_at > page_begin` with an upper bound in the past). slice-copy never requests the same range twice, so there is no page-boundary duplicate scenario.
>
> Residual edge cases (e.g. a source with late-committing transactions) are absorbed by upsert destinations, which is the expected common case. Append-only destinations accept duplicates as an inherent trade-off of the append model.
>
> slice-copy adds no deduplication layer — doing so would violate minimal footprint and duplicate logic that destinations already handle natively. See ADR-003.

### Are pages expected to be ordered by `updated_at`?
What if a source cannot guarantee ordering?

> **Answer:**
> Records inside a page do not need to be ordered. Each request to a source will always result in a single page.
>
> If the external source requires pagination (e.g. slice-copy requested `2026-05-08 13:00` to `2026-05-08 14:00`), the source may loop over the API calls (or equivalent) internally and respond with a single page.

---

## Connector Contract

### Where do connection credentials live?
Environment variables? A section in the pipeline YAML? A separate secrets backend?

> **Answer:**
> There will be an abc class "ConfigProvider"
> slice-copy core will provide and implementation based on environment varibles
> User can extend it with other implementations.
> Source and destination will receive an instance of ConfigProvider with the relevant credentials for each one.


---

## Checkpoint Table

### Where is the checkpoint table stored?
Same database as the destination? A local SQLite file? User-configured?

> **Answer:**
> There will be a dedicated abc class for it.
> There could be file based or sql based implementations for it. For slice-copy It will be different of the destination, but the user is free to setup the credentials to the same database of either source or destination if they prefer.

### What is the checkpoint table schema?
Pipeline ID, partition key, last timestamp — anything else (run ID, status, row count)?

### What happens if two runs of the same pipeline execute concurrently?
Is there any locking or concurrency control?

> Out of the scope of slice-copy core, but an important concept of slice-copy-airflow
> slice-copy-airflow should close the bridge with Airflow and generate DAGs and tasks with the right concurrenty.

---

## Error Handling and Reliability

### What happens if ingestion fails mid-batch?
If a pipeline has multiple pages/partitions and one fails, is the checkpoint updated partially or rolled back entirely?

> **Answer**
> this will be covered in slice-copy-airflow checkpoints will be per partition, so slice-copy will request only retry of that specific partition.
> It will stay in the same checkpoint until all partitions are complete.
> After retry exhaustion will fail and request user intervention.

### Is there a retry policy for transient failures?
Network errors, rate limits, temporary unavailability — does slice-copy retry automatically?

> TBD

### How are poison records handled?
If a single record fails to ingest, does the entire page fail or is the record skipped/logged?

> A destination concern. slice-copy only enumerate the list of behaviors/capabilities a destination or source must declare. For destination that includes: schema evolution support (eg new fields, data type changes), upsert/append modes, poisoned records. That is informative for the user.


### Are runs idempotent?
Can a run be safely re-executed without side effects (duplicate rows, corrupted checkpoints)?

> slice-copy and the source/destination specs should guarantee idempotency.

---

## Backfill

### How are backfill time ranges determined?
Fixed-width intervals? Source-driven? Configurable?

> ** Answer **
> on each backfill request slice-copy will start from the last backfill checkpoint (different from the incremental checkpoint) and will complete one page per run. If no checkpoint is present will use seek_from of the pipeline config.


### Can backfill and incremental run concurrently on the same pipeline?
Is there locking to prevent conflicts?

> ** Answer **
> that should be handled byt slice-copy-airflow.
> it is expected for most of the destination to not be able to handle locks.
> upsert mechanism in the destination would be able to handle it, with incoming_record.updated_at >= our_record.updated_at .
> we explicitly update on (=) in case source is not accurate tracking updated_at

### How does slice-copy know a backfill is complete?
What marks the end — reaching `now()`, reaching the earliest existing checkpoint, something else?

> ** Answer **
> the last backfill run will project a bit on the future. E.g., if it is 16:36 slice-copy will request the source a last page with 16:00 to 17:00.
> that will cover all the created so far.
> incremental will fill any gap.
> before the first backfill run slice-copy should verify the incremental has already started by looking for incremental checkpoints.

---

## Invocation and Configuration

### How does a user trigger a run?
CLI command, Python function call, both?

> ** Answer **
> Both

### Where does slice-copy look for pipeline YAML files?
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

### What logging does slice-copy provide?
Structured logging? Log levels? Per-page or per-run granularity?

> TBD

### Is there a run history or audit trail?
Beyond the checkpoint table, is there a record of past runs (start time, end time, rows synced, status)?

> ** Answer **
> yes

---

## Airflow Integration Boundary

### What interface does slice-copy core expose for the Airflow library to consume?
A callable per pipeline? A class? How does the Airflow library turn a pipeline into a DAG/task?


> ** Answer **
> slice-copy-airflow will have a generate_dags function
> it will create a DAG for the incremental update and another for the backfill. User will pass the desired schedule to "generate_dags"
> generate_dags will accept the config dir path as input.

## Modeling

### 1. `Schema` class is undefined
ADR-002 and ADR-004 both reference `Schema` as a return/parameter type but never define its structure. What fields does it contain? Presumably a mapping of field names to canonical types — but the representation matters for modeling. Also: `bool`, `datetime`, `None`, and `bytes` are absent from the canonical type set (`int`, `float`, `str`, `list`, `dict`). Timestamps are core to slice-copy's checkpoint logic, yet there's no canonical way to represent them inside a record.

### 2. Checkpoint schema is unanswered
The clarifications explicitly ask *"What is the checkpoint table schema?"* and leave it unanswered. You can't model the checkpoint abc class or its implementations without knowing the fields. Key unknowns:
- Is there a separate record per partition key value?
- What distinguishes an incremental checkpoint from a backfill checkpoint (confirmed to be separate)?
- Does it store run metadata (run ID, status, row count) or just timestamps?


### 4. Partition value enumeration is an acknowledged gap
ADR-004 explicitly defers this: *"How slice-copy enumerates partition values is an orchestration concern, not a connector contract concern."* But no spec or ADR covers the orchestration side. Without this, partitioned pipelines can't be implemented — slice-copy doesn't know what partition values to iterate over, and the source interface has no `get_partition_values()` method.

> **Answer:**
g> slice-copy derives partition values at runtime from three inputs: the partition key data type (via `source.get_schema()`), the `seek_time_span` in the pipeline config, and the current checkpoint or `seek_from`.
>
> No `get_partition_values()` method is needed on the source. slice-copy computes the partition ranges itself and passes each range to the source via `get_page`.
>
> - **Datetime example** (hourly resolution, starting at `2001-12-25 00:00:00`): slice-copy requests the source for the range `2001-12-25 00:00:00` to `2001-12-25 01:00:00` with partition key value `2001-12-25_00`.
> - **Integer example** (range size 10000, starting at `130000`): slice-copy requests the source for the range `130000` to `140000` with partition key value `130000`.
>
> **Backfill** always uses partitions if a partition strategy is configured.
>
> **Incremental** runs may scan all partitions by `updated_at` (partition key is tracked for checkpoints/destination only), or refresh only the latest N partitions. The exact incremental-with-partitions strategy is TBD.


### 6. Package boundary between `slice-copy` and `slice-copy core` is ambiguous
The spec says *"slice-copy"* is the library and *"slice-copy core"* provides reference implementations. But it also says *"slice-copy core must be able to run standalone."* It's unclear whether the abstract interfaces (`Page`, `Source`, `Destination`, `ConfigProvider`, `CheckpointStore`) live in a `slice-copy` base package that `slice-copy core` depends on, or if everything ships as a single `slice-copy core` package with no separate abstractions package.

> **Answer**
> there will be two libraries
> slice-copy, may contain a `slice_copy.core` package. The library will contain (`Page`, `Source`, `Destination`, `ConfigProvider`, `CheckpointStore`) 
> slice-copy-airflow. Will have airflow dependencies. Probably needs to be implemented as airflow provider.



### 9. Retry policy is TBD
Marked explicitly as TBD. For standalone slice-copy core (no Airflow), there's no defined behavior when a non-partitioned pipeline fails mid-run. This affects whether the orchestrator needs retry state and whether checkpoint updates are transactional.

> slice-copy core does not retry. it can run as a CLI or a python function. User must decide on retries.


### How to handle config changes?
Which one should raise errors? Which a backfill? What's the impact in incremental updates?