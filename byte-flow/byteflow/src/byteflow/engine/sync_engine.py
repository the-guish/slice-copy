from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Callable, List, Optional

from byteflow.contracts.interfaces import Destination, Source
from byteflow.contracts.types import (
    FieldType,
    PartitionRange,
    Schema,
    SchemaValidationResult,
)
from byteflow.exceptions import UnsupportedSchemaException


_DATE_RESOLUTIONS = {"hourly", "daily", "monthly"}


@dataclass(frozen=True)
class PartitionStrategy:
    partition_key: str
    partition_resolution: str


@dataclass(frozen=True)
class PipelineConfig:
    pipeline_id: str
    primary_key: List[str]
    sync_from: datetime
    updated_timestamp_field: str = "updated_at"
    include_fields: Optional[List[str]] = None
    exclude_fields: Optional[List[str]] = None
    partition_strategy: Optional[PartitionStrategy] = None


@dataclass(frozen=True)
class Checkpoint:
    page_end: datetime
    partition_key_value: Optional[str] = None


class SyncEngine:
    """Drives a single sync run between an injected source and destination.

    Schema validation, page-range computation, partition enumeration, and
    page transfer happen here. Reading and persisting checkpoints, parsing
    pipeline YAML, and constructing connectors are the runner's job.
    """

    def __init__(
        self,
        source: Source,
        destination: Destination,
        config: PipelineConfig,
        now_fn: Optional[Callable[[], datetime]] = None,
    ) -> None:
        self._source = source
        self._destination = destination
        self._config = config
        self._now_fn = now_fn or datetime.utcnow
        self._reject_invalid_field_selection()

    # ---- public API --------------------------------------------------------

    def validate_schema(self) -> Schema:
        source_schema = self._source.get_schema()
        effective = self._apply_field_selection(source_schema)
        result: SchemaValidationResult = self._destination.validate_schema(effective)
        if not result.valid:
            raise UnsupportedSchemaException(
                result.message or "destination rejected the source schema"
            )
        return effective

    def run_incremental(
        self,
        last_checkpoint: Optional[Checkpoint],
        dry_run: bool = False,
    ) -> Optional[Checkpoint]:
        self.validate_schema()
        page_begin = (
            last_checkpoint.page_end if last_checkpoint else self._config.sync_from
        )
        page_end = self._now_fn()
        if page_end <= page_begin:
            return last_checkpoint
        page = self._source.get_page(page_begin, page_end, partition=None)
        if dry_run:
            return last_checkpoint
        self._destination.write_page(page, partition=None)
        return Checkpoint(page_end=page_end)

    def run_backfill(
        self,
        last_backfill_checkpoint: Optional[Checkpoint],
        incremental_has_started: bool,
        dry_run: bool = False,
    ) -> Optional[Checkpoint]:
        # Backfill must trail incremental so the projected upper bound is
        # always covered by an incremental run that fills the residual gap.
        if not incremental_has_started:
            raise RuntimeError(
                f"pipeline '{self._config.pipeline_id}' cannot start backfill "
                "before incremental has produced its first checkpoint"
            )
        self.validate_schema()
        if self._config.partition_strategy is None:
            return self._run_unpartitioned_backfill(last_backfill_checkpoint, dry_run)
        return self._run_partitioned_backfill(last_backfill_checkpoint, dry_run)

    # ---- internals ---------------------------------------------------------

    def _reject_invalid_field_selection(self) -> None:
        if self._config.include_fields and self._config.exclude_fields:
            raise ValueError(
                "include_fields and exclude_fields are mutually exclusive"
            )

    def _apply_field_selection(self, schema: Schema) -> Schema:
        if self._config.include_fields:
            allowed = set(self._config.include_fields)
            return Schema(
                fields={k: v for k, v in schema.fields.items() if k in allowed}
            )
        if self._config.exclude_fields:
            blocked = set(self._config.exclude_fields)
            return Schema(
                fields={k: v for k, v in schema.fields.items() if k not in blocked}
            )
        return schema

    def _run_unpartitioned_backfill(
        self,
        last_checkpoint: Optional[Checkpoint],
        dry_run: bool,
    ) -> Optional[Checkpoint]:
        page_begin = (
            last_checkpoint.page_end if last_checkpoint else self._config.sync_from
        )
        page_end = self._project_end()
        if page_begin >= page_end:
            return last_checkpoint
        page = self._source.get_page(page_begin, page_end, partition=None)
        if dry_run:
            return last_checkpoint
        self._destination.write_page(page, partition=None)
        return Checkpoint(page_end=page_end)

    def _run_partitioned_backfill(
        self,
        last_checkpoint: Optional[Checkpoint],
        dry_run: bool,
    ) -> Optional[Checkpoint]:
        partition = self._compute_next_partition(last_checkpoint)
        if partition is None:
            return last_checkpoint
        page = self._source.get_page(
            self._config.sync_from, self._project_end(), partition=partition
        )
        if dry_run:
            return last_checkpoint
        self._destination.write_page(page, partition=partition)
        return self._checkpoint_for_partition(partition)

    def _project_end(self) -> datetime:
        # Project the upper bound to the next hour boundary so the union of
        # backfill pages covers everything created so far; incremental fills
        # any residual gap.
        now = self._now_fn()
        return now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)

    def _compute_next_partition(
        self, last_checkpoint: Optional[Checkpoint]
    ) -> Optional[PartitionRange]:
        strategy = self._config.partition_strategy
        assert strategy is not None
        if strategy.partition_resolution in _DATE_RESOLUTIONS:
            return self._next_date_partition(strategy, last_checkpoint)
        schema = self._source.get_schema()
        field_type = schema.fields.get(strategy.partition_key)
        if field_type is None:
            raise ValueError(
                f"partition_key '{strategy.partition_key}' not in source schema"
            )
        if field_type is FieldType.INT:
            return self._next_int_partition(strategy, last_checkpoint)
        if field_type is FieldType.STR:
            raise NotImplementedError(
                "string-prefix partition enumeration is not implemented in v1"
            )
        raise ValueError(
            f"partition_key '{strategy.partition_key}' has unsupported "
            f"type {field_type!r}"
        )

    def _next_date_partition(
        self,
        strategy: PartitionStrategy,
        last_checkpoint: Optional[Checkpoint],
    ) -> Optional[PartitionRange]:
        begin = (
            last_checkpoint.page_end if last_checkpoint else self._config.sync_from
        )
        if begin >= self._project_end():
            return None
        end = _advance_date(begin, strategy.partition_resolution)
        return PartitionRange(
            field=strategy.partition_key,
            begin=begin,
            end=end,
            key_value=_date_partition_label(begin, strategy.partition_resolution),
        )

    def _next_int_partition(
        self,
        strategy: PartitionStrategy,
        last_checkpoint: Optional[Checkpoint],
    ) -> PartitionRange:
        try:
            range_size = int(strategy.partition_resolution)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"integer partition_resolution must be an integer, got "
                f"{strategy.partition_resolution!r}"
            ) from exc
        if last_checkpoint is None or last_checkpoint.partition_key_value is None:
            begin = 0
        else:
            begin = int(last_checkpoint.partition_key_value) + range_size
        end = begin + range_size
        return PartitionRange(
            field=strategy.partition_key,
            begin=begin,
            end=end,
            key_value=str(begin),
        )

    def _checkpoint_for_partition(self, partition: PartitionRange) -> Checkpoint:
        if isinstance(partition.end, datetime):
            return Checkpoint(
                page_end=partition.end, partition_key_value=partition.key_value
            )
        return Checkpoint(
            page_end=self._now_fn(), partition_key_value=partition.key_value
        )


def _advance_date(begin: datetime, resolution: str) -> datetime:
    if resolution == "hourly":
        return begin + timedelta(hours=1)
    if resolution == "daily":
        return begin + timedelta(days=1)
    if resolution == "monthly":
        if begin.month == 12:
            return begin.replace(year=begin.year + 1, month=1, day=1,
                                 hour=0, minute=0, second=0, microsecond=0)
        return begin.replace(month=begin.month + 1, day=1,
                             hour=0, minute=0, second=0, microsecond=0)
    raise ValueError(f"unknown date partition_resolution: {resolution!r}")


def _date_partition_label(begin: datetime, resolution: str) -> str:
    if resolution == "hourly":
        return begin.strftime("%Y-%m-%d_%H")
    if resolution == "daily":
        return begin.strftime("%Y-%m-%d")
    if resolution == "monthly":
        return begin.strftime("%Y-%m")
    raise ValueError(f"unknown date partition_resolution: {resolution!r}")
