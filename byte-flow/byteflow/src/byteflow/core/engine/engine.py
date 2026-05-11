from __future__ import annotations

from datetime import datetime, timedelta
from typing import Callable, Optional

from byteflow.core.contracts.interfaces import Destination, Source, StateStore
from byteflow.core.contracts.types import (
    Checkpoint,
    FieldType,
    PageRequest,
    PipelineConfig,
    ReplicationStrategy,
    Schema,
    SchemaValidationResult,
)
from byteflow.core.contracts.exceptions import UnsupportedSchemaException

_DATE_RESOLUTIONS = {"hourly", "daily", "monthly"}


class ReplicationEngine:
    """Drives a single sync run between an injected source and destination.

    Schema validation, page-range computation, seek-window enumeration, and
    page transfer happen here. Reading and persisting checkpoints, parsing
    pipeline YAML, and constructing connectors are the runner's job.
    """

    def __init__(
        self,
        source: Source,
        destination: Destination,
        config: PipelineConfig,
        state_store: StateStore,
        now_fn: Optional[Callable[[], datetime]] = None,
    ) -> None:
        self._source = source
        self._destination = destination
        self._config = config
        self._state_store = state_store
        self._now_fn = now_fn or datetime.utcnow

    # ---- public API --------------------------------------------------------

    def validate_schema(self) -> Schema:
        schema = self._source.get_schema()
        result: SchemaValidationResult = self._destination.validate_schema(schema)
        if not result.valid:
            raise UnsupportedSchemaException(
                result.message or "destination rejected the source schema"
            )
        return schema

    def run_incremental(self, dry_run: bool = False) -> Optional[Checkpoint]:
        # TODO: only call prepare when there is no previous checkpoint records
        self._destination.prepare(self._source.get_schema())
        self.validate_schema()
        page_end = self._now_fn()
        last_checkpoint = self._state_store.get_checkpoint(
            self._config.pipeline_id, "incremental"
        )
        if last_checkpoint is None:
            new_cp = Checkpoint(
                pipeline_id=self._config.pipeline_id,
                mode="incremental",
                page_end=page_end,
            )
            if not dry_run:
                self._state_store.set_checkpoint(new_cp)
            return new_cp
        page_begin = last_checkpoint.page_end
        if page_end <= page_begin:
            return last_checkpoint
        page = self._source.get_page(
            page_begin, page_end, self._config.replication_strategy.update_key, None
        )
        if dry_run:
            return last_checkpoint
        self._destination.write_page(page)
        new_cp = Checkpoint(
            pipeline_id=self._config.pipeline_id,
            mode="incremental",
            page_end=page_end,
        )
        self._state_store.set_checkpoint(new_cp)
        return new_cp

    def run_backfill(self, dry_run: bool = False) -> Optional[Checkpoint]:
        # Backfill must trail incremental so the projected upper bound is
        # always covered by an incremental run that fills the residual gap.
        incremental_cp = self._state_store.get_checkpoint(
            self._config.pipeline_id, "incremental"
        )
        if incremental_cp is None:
            raise RuntimeError(
                f"pipeline '{self._config.pipeline_id}' cannot start backfill "
                "before incremental has produced its first checkpoint"
            )
        self.validate_schema()
        last_checkpoint = self._state_store.get_checkpoint(
            self._config.pipeline_id, "backfill"
        )
        if self._config.replication_strategy.seek_key is None:
            return self._run_full_backfill(last_checkpoint, dry_run)
        return self._run_windowed_backfill(last_checkpoint, dry_run)

    # ---- internals ---------------------------------------------------------

    def _run_full_backfill(
        self,
        last_checkpoint: Optional[Checkpoint],
        dry_run: bool,
    ) -> Optional[Checkpoint]:
        page_begin = (
            last_checkpoint.page_end
            if last_checkpoint
            else self._config.replication_strategy.seek_from
        )
        page_end = self._project_end()
        if page_begin >= page_end:
            return last_checkpoint
        page = self._source.get_page(
            page_begin, page_end, self._config.replication_strategy.seek_key, None
        )
        if dry_run:
            return last_checkpoint
        self._destination.write_page(page)
        new_cp = Checkpoint(
            pipeline_id=self._config.pipeline_id,
            mode="backfill",
            page_end=page_end,
        )
        self._state_store.set_checkpoint(new_cp)
        return new_cp

    def _run_windowed_backfill(
        self,
        last_checkpoint: Optional[Checkpoint],
        dry_run: bool,
    ) -> Optional[Checkpoint]:
        seek_window = self._compute_next_seek_window(last_checkpoint)
        if seek_window is None:
            return last_checkpoint
        page = self._source.get_page(
            seek_window.begin,
            seek_window.end,
            seek_window.seek_field,
            None,
        )
        if dry_run:
            return last_checkpoint
        self._destination.write_page(page)
        new_cp = self._checkpoint_for_seek_window(seek_window)
        self._state_store.set_checkpoint(new_cp)
        return new_cp

    def _project_end(self) -> datetime:
        # Project the upper bound to the next hour boundary so the union of
        # backfill pages covers everything created so far; incremental fills
        # any residual gap.
        now = self._now_fn()
        return now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)

    def _compute_next_seek_window(
        self, last_checkpoint: Optional[Checkpoint]
    ) -> Optional[PageRequest]:
        strategy = self._config.replication_strategy
        assert strategy.seek_key is not None
        if strategy.seek_time_span in _DATE_RESOLUTIONS:
            return self._next_date_seek_window(strategy, last_checkpoint)
        schema = self._source.get_schema()
        field_type = schema.fields.get(strategy.seek_key)
        if field_type is None:
            raise ValueError(f"seek_key '{strategy.seek_key}' not in source schema")
        if field_type is FieldType.INT:
            return self._next_int_seek_window(strategy, last_checkpoint)
        if field_type is FieldType.STR:
            raise NotImplementedError(
                "string-prefix seek-window enumeration is not implemented in v1"
            )
        raise ValueError(
            f"seek_key '{strategy.seek_key}' has unsupported " f"type {field_type!r}"
        )

    def _next_date_seek_window(
        self,
        strategy: ReplicationStrategy,
        last_checkpoint: Optional[Checkpoint],
    ) -> Optional[PageRequest]:
        begin = (
            last_checkpoint.page_end
            if last_checkpoint
            else self._config.replication_strategy.seek_from
        )
        if begin >= self._project_end():
            return None
        end = _advance_date(begin, strategy.seek_time_span)
        return PageRequest(
            seek_field=strategy.seek_key,
            begin=begin,
            end=end,
            key_value=_date_seek_window_label(begin, strategy.seek_time_span),
        )

    def _next_int_seek_window(
        self,
        strategy: ReplicationStrategy,
        last_checkpoint: Optional[Checkpoint],
    ) -> PageRequest:
        try:
            range_size = int(strategy.seek_time_span)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"integer seek_time_span must be an integer, got "
                f"{strategy.seek_time_span!r}"
            ) from exc
        if last_checkpoint is None or last_checkpoint.seek_key_value is None:
            begin = 0
        else:
            begin = int(last_checkpoint.seek_key_value) + range_size
        end = begin + range_size
        return PageRequest(
            seek_field=strategy.seek_key,
            begin=begin,
            end=end,
            key_value=str(begin),
        )

    def _checkpoint_for_seek_window(self, seek_window: PageRequest) -> Checkpoint:
        if isinstance(seek_window.end, datetime):
            return Checkpoint(
                pipeline_id=self._config.pipeline_id,
                mode="backfill",
                page_end=seek_window.end,
                seek_key_value=seek_window.key_value,
            )
        return Checkpoint(
            pipeline_id=self._config.pipeline_id,
            mode="backfill",
            page_end=self._now_fn(),
            seek_key_value=seek_window.key_value,
        )


def _advance_date(begin: datetime, resolution: str) -> datetime:
    if resolution == "hourly":
        return begin + timedelta(hours=1)
    if resolution == "daily":
        return begin + timedelta(days=1)
    if resolution == "monthly":
        if begin.month == 12:
            return begin.replace(
                year=begin.year + 1,
                month=1,
                day=1,
                hour=0,
                minute=0,
                second=0,
                microsecond=0,
            )
        return begin.replace(
            month=begin.month + 1, day=1, hour=0, minute=0, second=0, microsecond=0
        )
    raise ValueError(f"unknown date seek_time_span: {resolution!r}")


def _date_seek_window_label(begin: datetime, resolution: str) -> str:
    if resolution == "hourly":
        return begin.strftime("%Y-%m-%d_%H")
    if resolution == "daily":
        return begin.strftime("%Y-%m-%d")
    if resolution == "monthly":
        return begin.strftime("%Y-%m")
    raise ValueError(f"unknown date seek_time_span: {resolution!r}")
