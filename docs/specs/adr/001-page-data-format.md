# ADR-001: Page Data Format

**Status:** Accepted  
**Date:** 2026-05-09

## Context

slice-copy needs a canonical data format for pages — the unit of data exchanged between sources and destinations. The format defines the connector contract: what a source returns and what a destination accepts.

The two main candidates are:

- **Records** — `list[dict[str, Any]]`, using only Python built-in types.
- **DataFrame** — `pandas.DataFrame`, columnar and widely used in the data ecosystem.

pandas is ubiquitous in the data landscape and most users likely have it installed. However, slice-copy's core principles require a minimal footprint with no mandatory external dependencies. Users with a minimal setup must be able to run everything without pandas.

## Decision

### Terminology

The canonical page format is called **records**: a `list[dict[str, Any]]` using only Python built-in types.

### Abstract `Page` class

An abstract base class `Page` defines the page contract. It exposes a `supported_formats` method that returns the set of formats the page instance can provide, drawn from an enum of all formats recognized by that slice-copy version.

### Version 1: records only

- v1 ships a single concrete implementation of `Page` backed by a plain list of dicts.
- `supported_formats` returns `{Format.RECORDS}`.
- All sources, destinations, and slice-copy internals operate on records exclusively.
- No pandas dependency exists at any level.

### Future version: pandas support

The design accommodates a future `PandasPage` subclass that extends `Page`:

- `PandasPage.supported_formats` returns `{Format.RECORDS, Format.PANDAS}`.
- **Sources** emit a `PandasPage` when **all** of the following conditions are met:
  1. The user explicitly requested pandas in the pipeline definition.
  2. A compatible pandas version is available at runtime.
- If the user requested pandas but no compatible version is found, the source **must raise an exception**. Warnings are not an option — they are too easily ignored. The user can either remove the pandas requirement from the pipeline definition or install a compatible pandas version.
- **Destinations** that support pandas can inspect the page via `supported_formats` and choose the pandas path when both the page and the destination support it. Destinations that do not support pandas simply consume records — every page must support records regardless.
- pandas will be offered as an optional dependency via extras (e.g. `pip install slice-copy[pandas]`).

### Compatibility invariant

Every `Page` implementation must support the records format. This guarantees that any source can talk to any destination through the universal baseline, and pandas becomes a performance optimization rather than a requirement.

## Consequences

- slice-copy core has zero external dependencies in v1.
- Connector authors need no special libraries to implement a source or destination.
- The `Page` abstraction and format enum are in place from v1, so adding pandas does not require a breaking change.
- Sources that benefit from pandas internally (e.g. `pd.read_sql`) can use it in their own implementation and convert to records at the boundary, even before official pandas support ships.
- Destinations never need to handle format negotiation in v1 — there is only one format.
