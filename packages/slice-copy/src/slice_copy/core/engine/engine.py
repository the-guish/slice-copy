from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

from slice_copy.core.contracts.interfaces import Destination, Source, StateStore
from slice_copy.core.contracts.types import (
    Checkpoint,
    PageRequest,
    PipelineConfig,
    ReplicationStrategy,
    Schema,
    SchemaValidationResult,
)
from slice_copy.core.contracts.exceptions import UnsupportedSchemaException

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
        incremental_overlap_seconds: float = 120.0
    ) -> None:
        self._source = source
        self._destination = destination
        self._config = config
        self._state_store = state_store
        self._now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self._incremental_overlap_seconds = incremental_overlap_seconds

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
        last_checkpoint = self._state_store.get_checkpoint(
            self._config.pipeline_id, "incremental"
        )
        if last_checkpoint is None:
            self._destination.prepare(self._source.get_schema())
            self.validate_schema()
            now = self._now_fn()
            new_cp = Checkpoint(
                pipeline_id=self._config.pipeline_id,
                mode="incremental",
                page_end=now,
                seek_from=now,
            )
            if not dry_run:
                self._state_store.set_checkpoint(new_cp)
            return new_cp
        page_begin = last_checkpoint.page_end - timedelta(seconds=self._incremental_overlap_seconds)

        if self._config.replication_strategy.seek_time_span:
            # when the dataset is big, user would have chosen seek_key and seek_time_span
            # we need to put a cap, in case incremental has not been running on time, and needs to catchup
            page_end = min(_advance_date(last_checkpoint.page_end, self._config.replication_strategy.seek_time_span), self._now_fn())
        else:
            page_end = self._now_fn()

        page = self._source.get_page(
            begin=page_begin,
            end=page_end,
            filter_field=self._config.replication_strategy.update_key
        )
        if dry_run:
            return last_checkpoint
        self._destination.write_page(page)
        new_cp = Checkpoint(
            pipeline_id=self._config.pipeline_id,
            mode="incremental",
            page_end=page_end,
            seek_from=last_checkpoint.seek_from,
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
            return self._run_full_backfill(last_checkpoint, incremental_cp, dry_run)
        return self._run_windowed_backfill(last_checkpoint, incremental_cp, dry_run)

    # ---- internals ---------------------------------------------------------

    def _run_full_backfill(
        self,
        last_checkpoint: Optional[Checkpoint],
        incremental_cp: Checkpoint,
        dry_run: bool,
    ) -> Optional[Checkpoint]:
        if not incremental_cp.seek_from:
            raise ValueError(f"incremental checkpoint does not have seek from")
        if last_checkpoint:
            assert last_checkpoint.seek_from is not None
            assert last_checkpoint.seek_to is not None
            seek_from = last_checkpoint.seek_from
            seek_to = last_checkpoint.seek_to
            page_begin = last_checkpoint.page_end
        else:
            seek_from = self._config.replication_strategy.backfill_seek_from
            seek_to = incremental_cp.seek_from
            page_begin = seek_from

        if page_begin >= seek_to:
            return last_checkpoint
        page_end = min(self._project_end(), seek_to)
        page = self._source.get_page(
            page_begin, page_end, self._config.replication_strategy.update_key
        )
        if dry_run:
            return last_checkpoint
        self._destination.write_page(page)
        new_cp = Checkpoint(
            pipeline_id=self._config.pipeline_id,
            mode="backfill",
            page_end=page_end,
            seek_from=seek_from,
            seek_to=seek_to,
        )
        self._state_store.set_checkpoint(new_cp)
        return new_cp

    def _run_windowed_backfill(
        self,
        last_checkpoint: Optional[Checkpoint],
        incremental_cp: Checkpoint,
        dry_run: bool,
    ) -> Optional[Checkpoint]:
        if not incremental_cp.seek_from:
            raise ValueError(f"Incremental endpoint does not have seek_from")

        seek_to: datetime = (
            last_checkpoint.seek_to
            if last_checkpoint and last_checkpoint.seek_to is not None
            else incremental_cp.seek_from
        )
        seek_from: datetime = (
            last_checkpoint.seek_from
            if last_checkpoint and last_checkpoint.seek_from is not None
            else self._config.replication_strategy.backfill_seek_from
        )
        seek_window = self._compute_next_seek_window(last_checkpoint, seek_to)
        if seek_window is None:
            return last_checkpoint
        page = self._source.get_page(
            seek_window.begin,
            seek_window.end,
            seek_window.seek_field,
        )
        if dry_run:
            return last_checkpoint
        self._destination.write_page(page)
        new_cp = self._checkpoint_for_seek_window(seek_window, seek_from, seek_to)
        self._state_store.set_checkpoint(new_cp)
        return new_cp

    def _project_end(self) -> datetime:
        # Project the upper bound to the next hour boundary so the union of
        # backfill pages covers everything created so far; incremental fills
        # any residual gap.
        now = self._now_fn()
        return now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)

    def _compute_next_seek_window(
        self, last_checkpoint: Optional[Checkpoint], seek_to: datetime
    ) -> Optional[PageRequest]:
        strategy = self._config.replication_strategy
        assert strategy.seek_key is not None
        assert strategy.seek_time_span is not None
        return self._next_date_seek_window(strategy, last_checkpoint, seek_to)

    def _next_date_seek_window(
        self,
        strategy: ReplicationStrategy,
        last_checkpoint: Optional[Checkpoint],
        seek_to: datetime,
    ) -> Optional[PageRequest]:
        begin = (
            last_checkpoint.page_end
            if last_checkpoint
            else self._config.replication_strategy.backfill_seek_from
        )
        if begin >= seek_to:
            return None
        assert strategy.seek_time_span is not None
        assert strategy.seek_key is not None
        end = min(_advance_date(begin, strategy.seek_time_span), seek_to)
        return PageRequest(
            seek_field=strategy.seek_key,
            begin=begin,
            end=end,
            key_value=_date_seek_window_label(begin, strategy.seek_time_span),
        )

    def _checkpoint_for_seek_window(self, seek_window: PageRequest, seek_from: datetime, seek_to: datetime) -> Checkpoint:
        return Checkpoint(
            pipeline_id=self._config.pipeline_id,
            mode="backfill",
            page_end=seek_window.end,
            seek_key_value=seek_window.key_value,
            seek_from=seek_from,
            seek_to=seek_to,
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
