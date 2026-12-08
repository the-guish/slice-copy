# ADR-002: Schema Discovery and Validation

**Status:** Accepted  
**Date:** 2026-05-09

## Context

slice-copy transports data as-is between sources and destinations without transformation or field mapping. The page format (ADR-001) is `list[dict[str, Any]]` — effectively schemaless at the transport layer. However, connectors and pipelines still need a shared understanding of what fields exist and what types they carry, especially to detect breaking changes in external systems between runs.

Two questions must be answered:

1. **Discovery** — How does slice-copy learn what a source provides?
2. **Validation** — How does slice-copy decide whether the destination can accept that data before moving it?

## Decision

### Supported data types

slice-copy declares a canonical set of data types limited to Python built-in primitives.

**v1 types:** `int`, `float`, `str`, `list`, `dict`

Values may be nested (e.g. a `dict` containing a `list` of `dict`s), but the top-level record is always `dict[str, Any]`.

### Field selection in the pipeline definition

By default a pipeline pulls **all fields** from the source resource. The user may optionally restrict the field set using one of two mutually exclusive options:

```yaml
source:
  connector: postgres
  resource: orders
  # Option A — pull only these fields:
  include_fields:
    - id
    - customer_id
    - total
    - updated_at

  # Option B — pull everything except these fields:
  exclude_fields:
    - internal_notes
```

Rules:

- `include_fields` and `exclude_fields` **must not** appear together in the same pipeline definition. The runner rejects the definition if both are present.
- The pipeline definition does **not** declare data types or a full schema — only the optional field list.

### Source responsibility: schema introspection and field selection

Every source must expose a `get_schema()` method. The source is responsible for:

1. Introspecting the external data source (database catalog, API metadata, file headers, etc.).
2. Applying the `include_fields` / `exclude_fields` selection it received at construction time, so that `get_schema()` returns the **effective** schema directly.
3. Honouring the same selection in `get_page()` so that emitted records contain only the selected fields.

The source has **no authority to reject or alter** the underlying schema reported by the external system — it strictly reports (and trims, per user configuration) what is there.

### Destination responsibility: schema validation and evolution

Every destination must expose a `validate_schema()` method that receives the schema reported by the source and returns a result containing:

| Field            | Type         | Required | Description                                                                 |
|------------------|--------------|----------|-----------------------------------------------------------------------------|
| `valid`          | `bool`       | yes      | Whether the destination can accept the schema.                              |
| `message`        | `str`        | no       | Human-readable explanation when validation fails.                           |
| `ignored_fields` | `list[str]`  | no       | Fields present in the source schema that the destination will silently skip. |

The destination owns all schema-related decisions:

- Leveraging its configuration, which slice-copy parses from the pipeline YAML and injects at construction.
- Determining whether it can ingest the incoming schema.
- Detecting schema drift when it tracks previous schemas (e.g. comparing against the target table's current columns).
- Handling schema evolution as needed (e.g. adding new columns to the target table).

### Pre-run validation flow

At the beginning of **every** run — incremental or backfill — slice-copy executes the following sequence before any data is moved:

1. Call `source.get_schema()` to obtain the effective source schema (already trimmed by the source per `include_fields` / `exclude_fields`).
2. Call `destination.validate_schema(schema)`.
3. If the destination returns `valid=False`, slice-copy raises `slice_copy.UnsupportedSchemaException` with the destination's message and **stops processing**. The user must intervene (update the destination, adjust the pipeline definition, or evolve the target schema) before retrying.
4. If the destination returns `valid=True`, the run proceeds normally.

## Consequences

- slice-copy never silently ingests data into an incompatible destination. Every run is preceded by an explicit compatibility check.
- Schema evolution is a destination concern, not a framework concern. Different destinations can implement different strategies (strict, additive, permissive) without changes to slice-copy itself.
- The source contract remains lightweight — introspect and report. Sources do not need to understand destination capabilities.
- Field selection keeps pipeline definitions simple (no types, no full schema) while giving users control over what data travels through the pipeline.
- Adding new canonical data types in future versions requires updating the type enum but does not change the discovery or validation flow.
