
## CONSTITUTION

- project name: byte-flow
- domain: a Python library that handles the Extract and Load stages of ETL. It provides abstract workflow patterns for synchronizing two data sources (source and destination).
- You write your own connectors for: Files, Databases, APIs. byte-flow takes care of:
   - incremental updates
   - backfill
   - checkpoint timestamps
- two minimal reference implementations are provided for standard SQL and file-based connectors in byte-flow core

## CORE PRINCIPLES
   - minimal footprint and dependencies.
   - no pip requirements unless absolutely needed. any dependency added should be mainstream and mature (e.g. requests, pandas, psycopg2).
   - byte-flow does not bring its own infrastructure. The user manages execution. Airflow is natively supported, but byte-flow core must be able to run standalone without Airflow.
   - a separate library should be created for Airflow integration.

## ARCHITECTURE AND CODING PRINCIPLES
   - no granular unit tests — they make refactors harder. Focus on high-level integration tests that cover different code paths by setting up the right scenarios.
   - rely on proper abstractions through `abc` or `Protocol` with dependency injection.
   - no artificial mocks unless absolutely needed. When used, always set `spec=True`.

## CONCEPTS

- **source**: a Python class that pulls data from an external data source.
- **destination**: a Python class that writes data to an external data sink.
- **page**: the unit of data returned by a source on each request from byte-flow.
- **pipeline**: a connection from a source to a destination.
- **partition**: a subset of a pipeline. For partitioned pipelines, pages are produced per partition.
- **stream**: an identifier for a specific resource within a source (e.g. a table, an issue type).


## FUNCTIONAL SPECS



### pipeline definition

the user will define a new pipeline by declaring in a .yaml file:

```yaml
source:
   connector: (postgres, jira, github, snowflake, s3, local folder)
   stream: (table for database connectors, or issues, users for Jira, or pull requests, repos, branches for GitHub, etc.)
   updated_timestamp_field: by default "updated_at"
   sync_from: starting date used as the backfill lower bound.

destination:
   connector: (postgres, snowflake, s3, local folder are typical. API-based destinations like GitHub or Jira are supported as long as source and destination schemas match exactly.)
   # byte-flow does not perform any transformation or field mapping. It transports data as-is.

primary_key: (list of one or more field names that uniquely identify a record. Used by upsert destinations to detect existing rows. Required.)

partition_strategy: (optional)
   partition_field: (none, or a field available in the source stream)
   partition_resolution:
      # date fields: time window size (e.g. hourly, daily, monthly)
      # integer fields: range size (e.g. 1000, 10000, 100000)
      # string fields: prefix length (e.g. 1, 2, 3)
```

#### partition enumeration

byte-flow derives partition values at runtime — no connector method is needed. The orchestrator uses:

1. The `partition_field` value (the field name in the source stream) and its data type from `source.get_schema()`.
2. The `partition_resolution` from the pipeline config.
3. The checkpoint (or `sync_from` if no checkpoint exists) as the starting point.

For each partition, byte-flow computes a range on the partition key field and passes it to the source. The source filters records that fall within that range.

**Backfill** always iterates through partitions when a partition strategy is configured.

**Incremental** runs may either scan across all partitions using `updated_at` alone (partition key value is still tracked for checkpoint/destination purposes), or refresh only the latest N partitions. The exact strategy and configuration format are TBD.

### partition keys

byte-flow handles partition keys of type string, integer, or date. Partitioning is a core capability of the framework: any queryable field can be a partition key. Sources must be able to return a page filtered to a partition range, and destinations must be able to ingest a page associated with a partition value. There is no opt-out — connectors that cannot honour these contracts are not valid byte-flow connectors.

The typical and preferred partition key is creation date.


### incremental runs

when the user executes byte-flow in incremental mode, the flow will:

- read the checkpoint table to get the last successful sync timestamp for that pipeline — call it `page_begin`.
- if no checkpoint exists, the first incremental run anchors the checkpoint at the current time and moves no data. Anything older than this anchor is the responsibility of backfill.
- query the source for a page where `updated_at > page_begin`. If a partition strategy is defined, request pages per partition key.
- ingest the page(s) into the destination.
- update the checkpoint table with the new timestamps for that pipeline (and partition key, if applicable).

### backfill

when the user executes byte-flow in backfill mode, the flow will:

- identify the time ranges and partitions that need to be filled by consulting the checkpoint table and `sync_from`. If no backfill checkpoint exists, backfill starts at `sync_from`.
- request the corresponding pages from the source, segmented by partition if applicable.
- ingest the pages into the destination.
- update the checkpoint table with the backfilled ranges.

