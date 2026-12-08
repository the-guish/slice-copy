from __future__ import annotations

import json
import urllib.error
import urllib.request
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

from slice_copy.core.contracts.interfaces import (
    ConnectionManager,
    Destination,
    HTTPConnectionManager,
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


def _build_auth_headers(cfg: dict, connection_manager: Optional[ConnectionManager]) -> dict:
    if isinstance(connection_manager, HTTPConnectionManager):
        return connection_manager.get_auth_headers()
    token = cfg.get("secret_token")
    if token:
        return {"Authorization": f"Bearer {token}"}
    return {}


class HttpJsonResource(Resource):

    def __init__(self, base_url: str, auth_headers: dict, resource_name: str) -> None:
        self._base_url = base_url.rstrip("/")
        self._auth_headers = auth_headers
        self._resource_name = resource_name
        self._schemas: Dict[str, Schema] = {}

    def introspect_fields(self, resource_name: str) -> Dict[str, FieldType]:
        records = self._fetch_all(resource_name)
        if not records:
            return {}
        return {k: _infer_field_type(v) for k, v in records[0].items()}

    def prepare(
        self, resource_name: str, schema: Schema, primary_key: List[str]
    ) -> None:
        self._schemas[resource_name] = schema

    def upsert(
        self,
        resource_name: str,
        records: List[Dict[str, Any]],
        primary_key: List[str],
    ) -> None:
        for record in records:
            pk_val = "__".join(str(record[k]) for k in sorted(primary_key))
            url = f"{self._base_url}/{resource_name}/{pk_val}"
            data = json.dumps(record, default=str).encode()
            req = urllib.request.Request(
                url,
                data=data,
                headers={**self._auth_headers, "Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req):
                pass

    def post(self, record: Dict[str, Any]) -> None:
        url = f"{self._base_url}/{self._resource_name}"
        data = json.dumps(record, default=str).encode()
        req = urllib.request.Request(
            url,
            data=data,
            headers={**self._auth_headers, "Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req):
            pass

    def update(self, record_key: Dict[str, Any], fields: Dict[str, Any]) -> None:
        if not fields:
            return
        pk_val = "__".join(str(record_key[k]) for k in sorted(record_key))
        url = f"{self._base_url}/{self._resource_name}/{pk_val}"
        data = json.dumps(fields, default=str).encode()
        req = urllib.request.Request(
            url,
            data=data,
            headers={**self._auth_headers, "Content-Type": "application/json"},
            method="PATCH",
        )
        with urllib.request.urlopen(req):
            pass

    def read(
        self,
        begin: Optional[datetime],
        end: Optional[datetime],
        filter_field: str,
        filter_value: Any,
    ) -> Page:
        records = self._fetch_all(self._resource_name)
        return RecordsPage(_filter_records(records, filter_field, begin, end))

    def _fetch_all(self, resource_name: str) -> List[Dict[str, Any]]:
        url = f"{self._base_url}/{resource_name}"
        req = urllib.request.Request(url, headers=self._auth_headers, method="GET")
        try:
            with urllib.request.urlopen(req) as resp:
                raw = json.loads(resp.read())
            schema = self._schemas.get(resource_name)
            return [
                _apply_schema(record, schema)
                for record in raw
            ]
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return []
            raise


class HttpJsonSource(Source):

    def __init__(
        self,
        resource: HttpJsonResource,
        resource_name: str,
    ) -> None:
        self._resource = resource
        self._resource_name = resource_name

    def get_schema(self) -> Schema:
        fields = self._resource.introspect_fields(self._resource_name)
        if not fields:
            raise ValueError(
                f"resource {self._resource_name!r} has no records to introspect schema from"
            )
        return Schema(fields=fields)

    def get_page(
        self,
        begin: Optional[datetime] = None,
        end: Optional[datetime] = None,
        filter_field: str = "",
    ) -> Page:
        return self._resource.read(begin, end, filter_field, None)


class HttpJsonDestination(Destination):

    def __init__(
        self,
        resource: HttpJsonResource,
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


class HttpJsonStateStore(StateStore):

    def __init__(self) -> None:
        self._store: Dict[tuple, Checkpoint] = {}

    def get_checkpoint(self, pipeline_id: str, mode: str) -> Optional[Checkpoint]:
        return self._store.get((pipeline_id, mode))

    def set_checkpoint(self, checkpoint: Checkpoint) -> None:
        self._store[(checkpoint.pipeline_id, checkpoint.mode)] = checkpoint


class HttpJsonIntegrationProvider(IntegrationProvider):

    def new_source(
        self, config: PipelineConfig, connection_manager: Optional[ConnectionManager] = None
    ) -> Source:
        src_cfg = config.source
        auth_headers = _build_auth_headers(src_cfg, connection_manager)
        resource = HttpJsonResource(
            base_url=src_cfg["base_url"],
            auth_headers=auth_headers,
            resource_name=config.resource,
        )
        return HttpJsonSource(
            resource=resource,
            resource_name=config.resource,
        )

    def new_destination(
        self, config: PipelineConfig, connection_manager: Optional[ConnectionManager] = None
    ) -> Destination:
        dst_cfg = config.destination
        auth_headers = _build_auth_headers(dst_cfg, connection_manager)
        resource = HttpJsonResource(
            base_url=dst_cfg["base_url"],
            auth_headers=auth_headers,
            resource_name=config.resource,
        )
        rs = config.replication_strategy
        return HttpJsonDestination(
            resource=resource,
            resource_name=config.resource,
            primary_key=list(rs.primary_key),
        )

    def get_state_store(
        self, config: Dict[str, Any], connection_manager: Optional[ConnectionManager] = None
    ) -> StateStore:
        return HttpJsonStateStore()
