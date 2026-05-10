from __future__ import annotations

import json
import urllib.error
import urllib.request
from datetime import datetime
from typing import Any, Dict, List, Optional

from byteflow.core.contracts.interfaces import (
    AuthManager,
    Destination,
    HTTPAuthManager,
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
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    return value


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


def _build_auth_headers(cfg: dict, auth_manager: Optional[AuthManager]) -> dict:
    if isinstance(auth_manager, HTTPAuthManager):
        return auth_manager.get_auth_headers()
    token = cfg.get("secret_token")
    if token:
        return {"Authorization": f"Bearer {token}"}
    return {}


class HttpJsonResource(Resource):

    def __init__(self, base_url: str, auth_headers: dict) -> None:
        self._base_url = base_url.rstrip("/")
        self._auth_headers = auth_headers

    def introspect_fields(self, resource_name: str) -> Dict[str, FieldType]:
        records = self._fetch_all(resource_name)
        if not records:
            return {}
        return {k: _infer_field_type(v) for k, v in records[0].items()}

    def prepare(self, resource_name: str, schema: Schema, primary_key: List[str]) -> None:
        pass

    def upsert(
        self,
        resource_name: str,
        records: List[Dict[str, Any]],
        primary_key: List[str],
    ) -> None:
        for record in records:
            pk_val = "__".join(str(record[k]) for k in primary_key)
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

    def read(
        self,
        resource_name: str,
        page_begin: datetime,
        page_end: datetime,
        seek_window: Optional[PageRequest],
        update_key: str,
    ) -> Page:
        records = self._fetch_all(resource_name)
        return RecordsPage(
            _filter_records(records, update_key, page_begin, page_end, seek_window)
        )

    def _fetch_all(self, resource_name: str) -> List[Dict[str, Any]]:
        url = f"{self._base_url}/{resource_name}"
        req = urllib.request.Request(url, headers=self._auth_headers, method="GET")
        try:
            with urllib.request.urlopen(req) as resp:
                return json.loads(resp.read())
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return []
            raise


class HttpJsonSource(Source):

    def __init__(
        self,
        resource: HttpJsonResource,
        resource_name: str,
        update_key: str = "updated_at",
        seek_key: Optional[str] = None,
    ) -> None:
        self._resource = resource
        self._resource_name = resource_name
        self._update_key = update_key
        self._seek_key = seek_key

    def get_schema(self) -> Schema:
        fields = self._resource.introspect_fields(self._resource_name)
        if not fields:
            raise ValueError(
                f"resource {self._resource_name!r} has no records to introspect schema from"
            )
        return Schema(fields=fields)

    def get_page(
        self,
        page_begin: datetime,
        page_end: datetime,
        seek_window: Optional[PageRequest],
    ) -> Page:
        return self._resource.read(
            self._resource_name, page_begin, page_end, seek_window, self._update_key
        )


class HttpJsonDestination(Destination):

    def __init__(
        self,
        resource: HttpJsonResource,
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
                message=f"primary key columns {missing} not present in source schema",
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


class HttpJsonStateStore(StateStore):

    def __init__(self) -> None:
        self._store: Dict[tuple, Checkpoint] = {}

    def get_checkpoint(self, pipeline_id: str, mode: str) -> Optional[Checkpoint]:
        return self._store.get((pipeline_id, mode))

    def set_checkpoint(self, checkpoint: Checkpoint) -> None:
        self._store[(checkpoint.pipeline_id, checkpoint.mode)] = checkpoint


class HttpJsonIntegrationProvider(IntegrationProvider):

    def new_source(
        self, config: PipelineConfig, auth_manager: Optional[AuthManager] = None
    ) -> Source:
        src_cfg = config.source
        auth_headers = _build_auth_headers(src_cfg, auth_manager)
        resource = HttpJsonResource(
            base_url=src_cfg["base_url"], auth_headers=auth_headers
        )
        rs = config.replication_strategy
        return HttpJsonSource(
            resource=resource,
            resource_name=config.resource,
            update_key=rs.update_key,
            seek_key=rs.seek_key,
        )

    def new_destination(
        self, config: PipelineConfig, auth_manager: Optional[AuthManager] = None
    ) -> Destination:
        dst_cfg = config.destination
        auth_headers = _build_auth_headers(dst_cfg, auth_manager)
        resource = HttpJsonResource(
            base_url=dst_cfg["base_url"], auth_headers=auth_headers
        )
        rs = config.replication_strategy
        return HttpJsonDestination(
            resource=resource,
            resource_name=config.resource,
            primary_key=list(rs.primary_key),
            update_key=rs.update_key,
        )

    def get_state_store(
        self, config: Dict[str, Any], auth_manager: Optional[AuthManager] = None
    ) -> StateStore:
        return HttpJsonStateStore()
