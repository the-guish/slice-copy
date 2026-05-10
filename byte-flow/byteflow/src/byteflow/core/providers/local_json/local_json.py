from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from byteflow.core.contracts.interfaces import (
    AuthManager,
    Destination,
    IntegrationProvider,
    Page,
    Resource,
    Source,
    StateStore,
)
from byteflow.core.contracts.page import RecordsPage
from byteflow.core.contracts.types import (
    Checkpoint,
    FieldType,
    PageRequest,
    PipelineConfig,
    Schema,
    SchemaValidationResult,
)

_PYTYPE_TO_FIELDTYPE: List[tuple] = [
    (bool, FieldType.INT),
    (int, FieldType.INT),
    (float, FieldType.FLOAT),
    (str, FieldType.STR),
    (list, FieldType.LIST),
    (dict, FieldType.DICT),
]


def _infer_field_type(value: Any) -> FieldType:
    for py, ft in _PYTYPE_TO_FIELDTYPE:
        if isinstance(value, py):
            return ft
    return FieldType.STR


def _to_comparable(value: Any) -> Any:
    # Match Python's default str(datetime) so values that the destination
    # writes via json.dump(default=str) round-trip correctly.
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    return value


def _read_records(table_dir: Path) -> List[Dict[str, Any]]:
    if not table_dir.is_dir():
        return []
    records: List[Dict[str, Any]] = []
    for path in sorted(table_dir.iterdir()):
        if path.suffix != ".json" or not path.is_file():
            continue
        with path.open("r", encoding="utf-8") as fh:
            records.append(json.load(fh))
    return records


def _filter_records(
    records: List[Dict[str, Any]],
    update_key: str,
    page_begin: datetime,
    page_end: datetime,
    seek_window: Optional[PageRequest],
) -> List[Dict[str, Any]]:
    begin = _to_comparable(page_begin)
    end = _to_comparable(page_end)
    p_begin = _to_comparable(seek_window.begin) if seek_window else None
    p_end = _to_comparable(seek_window.end) if seek_window else None
    out: List[Dict[str, Any]] = []
    for record in records:
        cursor = _to_comparable(record.get(update_key))
        if cursor is None or not (begin < cursor <= end):
            continue
        if seek_window is not None:
            key = _to_comparable(record.get(seek_window.seek_field))
            if key is None or not (p_begin <= key < p_end):
                continue
        out.append(record)
    return out


def _record_filename(record: Dict[str, Any], primary_key: List[str]) -> str:
    parts = [str(record[k]).replace("/", "_") for k in primary_key]
    return "__".join(parts) + ".json"


class LocalJsonResource(Resource):

    def __init__(self, data_dir: Path) -> None:
        self._data_dir = Path(data_dir)

    def introspect_fields(self, resource_name: str) -> Dict[str, FieldType]:
        records = _read_records(self._resource_dir(resource_name))
        if not records:
            return {}
        sample = records[0]
        return {k: _infer_field_type(v) for k, v in sample.items()}

    def prepare(self, resource_name: str, schema: Schema, primary_key: List[str]) -> None:
        self._resource_dir(resource_name).mkdir(parents=True, exist_ok=True)

    def upsert(
        self,
        resource_name: str,
        records: List[Dict[str, Any]],
        primary_key: List[str],
    ) -> None:
        if not records:
            return
        resource_dir = self._resource_dir(resource_name)
        resource_dir.mkdir(parents=True, exist_ok=True)
        for record in records:
            path = resource_dir / _record_filename(record, primary_key)
            with path.open("w", encoding="utf-8") as fh:
                json.dump(record, fh, default=str)

    def read(
        self,
        resource_name: str,
        page_begin: datetime,
        page_end: datetime,
        seek_window: Optional[PageRequest],
        update_key: str,
    ) -> Page:
        records = _read_records(self._resource_dir(resource_name))
        return RecordsPage(
            _filter_records(records, update_key, page_begin, page_end, seek_window)
        )

    def _resource_dir(self, resource_name: str) -> Path:
        return self._data_dir / resource_name


class LocalJsonSource(Source):

    def __init__(
        self,
        resource: LocalJsonResource,
        resource_name: str,
        update_key: str = "updated_at",
        seek_key: Optional[str] = None,
    ) -> None:
        self._resource = resource
        self._resource_name = resource_name
        self._update_key = update_key
        self._seek_key = seek_key

    def get_schema(self) -> Schema:
        columns = self._resource.introspect_fields(self._resource_name)
        if not columns:
            raise ValueError(f"resource {self._resource_name!r} has no records")
        if self._update_key not in columns:
            raise ValueError(
                f"cursor field {self._update_key!r} not present in "
                f"resource {self._resource_name!r}"
            )
        if self._seek_key is not None and self._seek_key not in columns:
            raise ValueError(
                f"seek key {self._seek_key!r} not present in "
                f"resource {self._resource_name!r}"
            )
        return Schema(fields=columns)

    def get_page(
        self,
        page_begin: datetime,
        page_end: datetime,
        seek_window: Optional[PageRequest],
    ) -> Page:
        return self._resource.read(
            self._resource_name, page_begin, page_end, seek_window, self._update_key
        )


class LocalJsonDestination(Destination):

    def __init__(
        self,
        resource: LocalJsonResource,
        resource_name: str,
        primary_key: List[str],
        update_key: str = "updated_at",
    ) -> None:
        if not primary_key:
            raise ValueError("primary_key must contain at least one column")
        self._resource = resource
        self._resource_name = resource_name
        self._primary_key = primary_key
        self._update_key = update_key

    def prepare(self, schema: Schema) -> None:
        self._resource.prepare(self._resource_name, schema, self._primary_key)

    def validate_schema(self, schema: Schema) -> SchemaValidationResult:
        missing = [k for k in self._primary_key if k not in schema.fields]
        if missing:
            return SchemaValidationResult(
                valid=False,
                message=(
                    f"primary key columns {missing} not present in " "source schema"
                ),
            )
        return SchemaValidationResult(valid=True)

    def get_page(
        self,
        page_begin: datetime,
        page_end: datetime,
        seek_window: Optional[PageRequest],
    ) -> Page:
        return self._resource.read(
            self._resource_name, page_begin, page_end, seek_window, self._update_key
        )

    def write_page(self, page: Page, seek_window: Optional[PageRequest]) -> None:
        records = page.to_records()
        if not records:
            return
        self._resource.upsert(self._resource_name, records, self._primary_key)


class LocalJsonStateStore(StateStore):

    def __init__(self, data_dir: Path) -> None:
        self._dir = Path(data_dir) / "_checkpoints"
        self._dir.mkdir(parents=True, exist_ok=True)

    def get_checkpoint(self, pipeline_id: str, mode: str) -> Optional[Checkpoint]:
        path = self._path(pipeline_id, mode)
        if not path.is_file():
            return None
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        return Checkpoint(
            pipeline_id=data["pipeline_id"],
            mode=data["mode"],
            page_end=datetime.fromisoformat(data["page_end"]),
            seek_key_value=data.get("seek_key_value"),
            updated_at=(
                datetime.fromisoformat(data["updated_at"])
                if data.get("updated_at")
                else None
            ),
        )

    def set_checkpoint(self, checkpoint: Checkpoint) -> None:
        payload = {
            "pipeline_id": checkpoint.pipeline_id,
            "mode": checkpoint.mode,
            "page_end": checkpoint.page_end.isoformat(),
            "seek_key_value": checkpoint.seek_key_value,
            "updated_at": datetime.utcnow().isoformat(),
        }
        with self._path(checkpoint.pipeline_id, checkpoint.mode).open(
            "w", encoding="utf-8"
        ) as fh:
            json.dump(payload, fh)

    def _path(self, pipeline_id: str, mode: str) -> Path:
        return self._dir / f"{pipeline_id}__{mode}.json"


class LocalJsonIntegrationProvider(IntegrationProvider):

    def new_source(
        self, config: PipelineConfig, auth_manager: AuthManager | None
    ) -> Source:
        rs = config.replication_strategy
        resource = LocalJsonResource(data_dir=Path(config.source["data_dir"]))
        return LocalJsonSource(
            resource=resource,
            resource_name=config.resource,
            update_key=rs.update_key,
            seek_key=rs.seek_key,
        )

    def new_destination(
        self, config: PipelineConfig, auth_manager: AuthManager | None
    ) -> Destination:
        rs = config.replication_strategy
        resource = LocalJsonResource(data_dir=Path(config.destination["data_dir"]))
        return LocalJsonDestination(
            resource=resource,
            resource_name=config.resource,
            primary_key=list(rs.primary_key),
            update_key=rs.update_key,
        )

    def get_state_store(
        self, config: Dict[str, Any], auth_manager: AuthManager | None
    ) -> StateStore:
        return LocalJsonStateStore(data_dir=Path(auth_manager.data_dir))
