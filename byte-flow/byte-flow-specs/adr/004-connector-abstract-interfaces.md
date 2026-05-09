# ADR-004: Connector Abstract Interfaces

**Status:** Accepted  
**Date:** 2026-05-09

## Context

byte-flow relies on user-implemented connectors (sources and destinations) to interface with external systems. The framework needs a clear, minimal abstract interface for each so that:

- Connector authors know exactly what to implement.
- byte-flow can orchestrate incremental runs and backfills against any conforming connector.
- The interfaces are consistent with ADR-001 (Page data format) and ADR-002 (Schema discovery and validation).

## Decision

### Source interface

A source must implement the following abstract methods:

- **`get_schema() -> Schema`**
  Introspect the external data source and return the current schema.
  The source has no authority to reject or alter the schema — it
  strictly reports what the external system provides. (See ADR-002.)

- **`get_page(page_begin, page_end, partition) -> Page`**
  `page_begin: datetime, page_end: datetime,`
  `partition: PartitionRange | None`
  Return records where `updated_at > page_begin` and
  `updated_at <= page_end`. When `partition` is provided,
  also filter records where the partition key field falls within
  `partition.begin` and `partition.end`. If the external
  source requires multiple API calls or queries to satisfy the range,
  the source handles pagination internally and returns a single `Page`.
  `PartitionRange` contains: `field: str`, `begin`, `end`, `key_value: str`.

- **`supports_partitions() -> bool`**
  Declare whether this source can filter by partition key.

### Destination interface

A destination must implement the following abstract methods:

- **`validate_schema(schema: Schema) -> ValidationResult`**
  Receive the effective schema (after field selection) and determine
  whether the destination can accept it. Returns `valid`, optional
  `message`, and optional `ignored_fields`. (See ADR-002.)

- **`write_page(page, partition) -> None`**
  `page: Page, partition: PartitionRange | None`
  Write the page to the external data sink. When
  `partition` is provided, the destination associates the
  data with that partition. Write semantics (upsert, append, etc.)
  are an implementation detail of each destination.

- **`supports_partitions() -> bool`**
  Declare whether this destination can handle partition-scoped writes.

### Configuration and construction

Both source and destination receive all configuration — connector type, stream, credentials, connection parameters — at construction time via dependency injection. The abstract interface methods deal only with data flow and schema operations; no method accepts raw configuration.

This is consistent with the architecture principle of relying on proper abstractions through `abc` or `Protocol` with dependency injection.

### What the interface does not include

- **Lifecycle hooks** (connect, disconnect, health check): not needed in v1. Connectors manage their own connections internally.
- **Partition discovery** (e.g. `get_partition_values`): byte-flow derives partition values at runtime from the partition key data type (via `get_schema()`), the `partition_resolution` in the pipeline config, and the checkpoint or `sync_from`. No connector method is needed.
- **Retry or error handling methods**: byte-flow's error and retry strategy is a separate concern. Connectors raise exceptions; the framework decides what to do with them.

## Consequences

- Connector authors implement exactly three methods per connector type — the minimum needed for byte-flow to orchestrate runs.
- The `Page` return type ties directly to ADR-001, and the `Schema`/`ValidationResult` types tie to ADR-002, keeping the contract cohesive.
- `supports_partitions` allows byte-flow to validate pipeline definitions at parse time: if the pipeline declares a partition strategy but either connector returns `False`, the pipeline is rejected.
- The interface is narrow enough that adding optional capabilities later (e.g. bulk-load hints, connection pooling) can be done via mixins or protocol extensions without breaking existing connectors.
