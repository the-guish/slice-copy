from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any, Dict, List, Optional

from byteflow.core.contracts.types import PipelineConfig

from byteflow.core.contracts.types import (
    Checkpoint,
    FieldType,
    Format,
    Schema,
    SchemaValidationResult,
)


class Page(ABC):
    @abstractmethod
    def supported_formats(self) -> set[Format]: ...

    @abstractmethod
    def to_records(self) -> list[dict[str, Any]]:
        # Every Page implementation must support records — the universal baseline.
        ...


class Resource(ABC):
    """Per-storage CRUD handle over named tables/collections.
    Used by Sources, Destinations, and tests.
    """

    @abstractmethod
    def introspect_fields(self, resource_name: str) -> Dict[str, FieldType]: ...

    @abstractmethod
    def prepare(
        self, resource_name: str, schema: Schema, primary_key: List[str]
    ) -> None: ...

    @abstractmethod
    def upsert(
        self,
        resource_name: str,
        records: List[Dict[str, Any]],
        primary_key: List[str],
    ) -> None: ...

    @abstractmethod
    def read(
        self,
        begin: Optional[datetime],
        end: Optional[datetime],
        filter_field: str,
        filter_value: Any,
    ) -> Page: ...

    @abstractmethod
    def update(self, record_id: Dict[str, Any], fields: Dict[str, Any]) -> None: ...


class Source(ABC):
    @abstractmethod
    def get_schema(self) -> Schema: ...

    @abstractmethod
    def get_page(
        self,
        begin: Optional[datetime] = None,
        end: Optional[datetime] = None,
        filter_field: str = "",
    ) -> Page: ...


class Destination(ABC):
    @abstractmethod
    def prepare(self, schema: Schema) -> None:
        # Bring the destination into a state where ``write_page`` can be
        # called for the given schema (e.g. create the target table).
        ...

    @abstractmethod
    def validate_schema(self, schema: Schema) -> SchemaValidationResult: ...

    @abstractmethod
    def get_page(
        self,
        begin: Optional[datetime] = None,
        end: Optional[datetime] = None,
        filter_field: str = "",
    ) -> Page: ...

    @abstractmethod
    def write_page(self, page: Page) -> None: ...


class StateStore(ABC):
    @abstractmethod
    def get_checkpoint(self, pipeline_id: str, mode: str) -> Checkpoint | None: ...

    @abstractmethod
    def set_checkpoint(self, checkpoint: Checkpoint) -> None: ...


class AuthManager(ABC):
    pass


class SQLAuthManager(AuthManager):
    @abstractmethod
    def get_connection(self) -> Any: ...


class HTTPAuthManager(AuthManager):
    @abstractmethod
    def get_auth_headers(self) -> dict[str, str]: ...


class IntegrationProvider(ABC):
    @abstractmethod
    def new_source(
        self, config: PipelineConfig, auth_manager: AuthManager | None
    ) -> Source: ...

    @abstractmethod
    def new_destination(
        self, config: PipelineConfig, auth_manager: AuthManager | None
    ) -> Destination: ...

    @abstractmethod
    def get_state_store(
        self, config: Dict[str, Any], auth_manager: AuthManager | None
    ) -> StateStore: ...
