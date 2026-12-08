from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from slice_copy.core.contracts.interfaces import (
    ConnectionManager,
    Destination,
    IntegrationProvider,
    Page,
    Resource,
    Source,
    StateStore,
)
from slice_copy.core.contracts.page import RecordsPage
from slice_copy.core.contracts.types import (
    Checkpoint,
    FieldType,
    PipelineConfig,
    Schema,
    SchemaValidationResult,
)

_PYTYPE_TO_FIELDTYPE: List[tuple] = [
    (bool, FieldType.INT),
    (int, FieldType.INT),
    (float, FieldType.FLOAT),
    (datetime, FieldType.DATETIME),
    (date, FieldType.DATE),
    (str, FieldType.STR),
    (list, FieldType.LIST),
    (dict, FieldType.DICT),
]


def _infer_field_type(value: Any) -> FieldType:
    for py, ft in _PYTYPE_TO_FIELDTYPE:
        if isinstance(value, py):
            return ft
    return FieldType.STR


def _parse_datetime(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    try:
        dt = datetime.fromisoformat(value)
    except (ValueError, TypeError):
        return value
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _coerce_field(value: Any, field_type: FieldType) -> Any:
    if field_type == FieldType.DATE:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, str):
            parsed = _parse_datetime(value)
            if isinstance(parsed, datetime):
                return parsed.date()
            return parsed
        return value
    if field_type == FieldType.DATETIME:
        return _parse_datetime(value)
    return value


def _apply_schema(
    record: Dict[str, Any], schema: Optional[Schema]
) -> Dict[str, Any]:
    if schema is None:
        return {k: _parse_datetime(v) for k, v in record.items()}
    return {
        k: _coerce_field(v, schema.fields[k]) if k in schema.fields else v
        for k, v in record.items()
    }


def _read_records(
    table_dir: Path, schema: Optional[Schema] = None
) -> List[Dict[str, Any]]:
    if not table_dir.is_dir():
        return []
    records: List[Dict[str, Any]] = []
    for path in sorted(table_dir.iterdir()):
        if path.suffix != ".json" or not path.is_file():
            continue
        with path.open("r", encoding="utf-8") as fh:
            raw = json.load(fh)
        records.append(_apply_schema(raw, schema))
    return records


def _filter_records(
    records: List[Dict[str, Any]],
    filter_field: str,
    begin: Optional[datetime],
    end: Optional[datetime],
) -> List[Dict[str, Any]]:
    if begin is None and end is None:
        return list(records)
    out: List[Dict[str, Any]] = []
    for record in records:
        cursor = record.get(filter_field)
        if cursor is None:
            continue
        if begin is not None and cursor < begin:
            continue
        if end is not None and cursor >= end:
            continue
        out.append(record)
    return out


def _record_filename(record: Dict[str, Any], primary_key: List[str]) -> str:
    parts = [str(record[k]).replace("/", "_") for k in sorted(primary_key)]
    return "__".join(parts) + ".json"


class LocalJsonResource(Resource):

    def __init__(self, data_dir: Path, resource_name: str) -> None:
        self._data_dir = Path(data_dir)
        self._resource_name = resource_name
        self._schemas: Dict[str, Schema] = {}
        self._primary_keys: Dict[str, List[str]] = {}

    def introspect_fields(self, resource_name: str) -> Dict[str, FieldType]:
        records = _read_records(
            self._resource_dir(resource_name), self._schemas.get(resource_name)
        )
        if not records:
            return {}
        sample = records[0]
        return {k: _infer_field_type(v) for k, v in sample.items()}

    def prepare(
        self, resource_name: str, schema: Schema, primary_key: List[str]
    ) -> None:
        self._schemas[resource_name] = schema
        self._primary_keys[resource_name] = primary_key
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

    def post(self, record: Dict[str, Any]) -> None:
        resource_dir = self._resource_dir(self._resource_name)
        resource_dir.mkdir(parents=True, exist_ok=True)
        pk = self._primary_keys.get(self._resource_name)
        if pk is None:
            raise RuntimeError(
                f"primary key unknown for '{self._resource_name}'; call prepare() first"
            )
        filename = _record_filename(record, pk)
        path = resource_dir / filename
        with path.open("w", encoding="utf-8") as fh:
            json.dump(record, fh, default=str)

    def update(self, record_key: Dict[str, Any], fields: Dict[str, Any]) -> None:
        if not fields:
            return
        filename = "__".join(str(record_key[k]).replace("/", "_") for k in sorted(record_key)) + ".json"
        path = self._resource_dir(self._resource_name) / filename
        if not path.is_file():
            return
        with path.open("r", encoding="utf-8") as fh:
            record = json.load(fh)
        record.update(fields)
        with path.open("w", encoding="utf-8") as fh:
            json.dump(record, fh, default=str)

    def read(
        self,
        begin: Optional[datetime],
        end: Optional[datetime],
        filter_field: str,
        filter_value: Any,
    ) -> Page:
        records = _read_records(
            self._resource_dir(self._resource_name),
            self._schemas.get(self._resource_name),
        )
        return RecordsPage(_filter_records(records, filter_field, begin, end))

    def _resource_dir(self, resource_name: str) -> Path:
        return self._data_dir / resource_name


class LocalJsonSource(Source):

    def __init__(
        self,
        resource: LocalJsonResource,
        resource_name: str,
    ) -> None:
        self._resource = resource
        self._resource_name = resource_name

    def get_schema(self) -> Schema:
        columns = self._resource.introspect_fields(self._resource_name)
        if not columns:
            raise ValueError(f"resource {self._resource_name!r} has no records")
        return Schema(fields=columns)

    def get_page(
        self,
        begin: Optional[datetime] = None,
        end: Optional[datetime] = None,
        filter_field: str = "",
    ) -> Page:
        return self._resource.read(begin, end, filter_field, None)


class LocalJsonDestination(Destination):

    def __init__(
        self,
        resource: LocalJsonResource,
        resource_name: str,
        primary_key: List[str],
    ) -> None:
        if not primary_key:
            raise ValueError("primary_key must contain at least one column")
        self._resource = resource
        self._resource_name = resource_name
        self._primary_key = primary_key

    def prepare(self, schema: Schema) -> None:
        self._resource.prepare(self._resource_name, schema, self._primary_key)

    def validate_schema(self, schema: Schema) -> SchemaValidationResult:
        missing = [k for k in self._primary_key if k not in schema.fields]
        if missing:
            return SchemaValidationResult(
                valid=False,
                message=f"primary key columns {missing} not present in source schema",
            )
        return SchemaValidationResult(valid=True)

    def get_page(
        self,
        begin: Optional[datetime] = None,
        end: Optional[datetime] = None,
        filter_field: str = "",
    ) -> Page:
        return self._resource.read(begin, end, filter_field, None)

    def write_page(self, page: Page) -> None:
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
            page_end=_parse_datetime(data["page_end"]),
            seek_key_value=data.get("seek_key_value"),
            seek_from=(
                _parse_datetime(data["seek_from"])
                if data.get("seek_from")
                else None
            ),
            seek_to=(
                _parse_datetime(data["seek_to"])
                if data.get("seek_to")
                else None
            ),
            updated_at=(
                _parse_datetime(data["updated_at"])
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
            "seek_from": checkpoint.seek_from.isoformat() if checkpoint.seek_from else None,
            "seek_to": checkpoint.seek_to.isoformat() if checkpoint.seek_to else None,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        with self._path(checkpoint.pipeline_id, checkpoint.mode).open(
            "w", encoding="utf-8"
        ) as fh:
            json.dump(payload, fh)

    def _path(self, pipeline_id: str, mode: str) -> Path:
        return self._dir / f"{pipeline_id}__{mode}.json"


class LocalJsonIntegrationProvider(IntegrationProvider):

    def new_source(
        self, config: PipelineConfig, connection_manager: ConnectionManager | None
    ) -> Source:
        rs = config.replication_strategy
        resource = LocalJsonResource(
            data_dir=Path(config.source["data_dir"]),
            resource_name=config.resource,
        )
        return LocalJsonSource(
            resource=resource,
            resource_name=config.resource,
        )

    def new_destination(
        self, config: PipelineConfig, connection_manager: ConnectionManager | None
    ) -> Destination:
        rs = config.replication_strategy
        resource = LocalJsonResource(
            data_dir=Path(config.destination["data_dir"]),
            resource_name=config.resource,
        )
        return LocalJsonDestination(
            resource=resource,
            resource_name=config.resource,
            primary_key=list(rs.primary_key),
        )

    def get_state_store(
        self, config: Dict[str, Any], connection_manager: ConnectionManager | None
    ) -> StateStore:
        return LocalJsonStateStore(data_dir=Path(config["data_dir"]))
