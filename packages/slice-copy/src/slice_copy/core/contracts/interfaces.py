from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any, Dict, List, Optional

from slice_copy.core.contracts.types import PipelineConfig

from slice_copy.core.contracts.types import (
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
    def post(self, record: Dict[str, Any]) -> None:
        """Insert a single new record.

        Args:
            record: Column-value pairs for the new record.
        """
        ...

    @abstractmethod
    def update(self, record_key: Dict[str, Any], fields: Dict[str, Any]) -> None:
        """Update specific fields of a record identified by a composite key.

        Args:
            record_key: Column-value pairs that uniquely identify the record
                        (supports composite keys, e.g. {"org_id": 1, "user_id": 42}).
            fields: Column-value pairs to set on the matched record.
        """
        ...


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


class ConnectionManager(ABC):
    """Owns connection details (credentials, endpoints, paths) for a
    single storage system.  Shared across pipelines that target the same
    backend so connections are created once and reused."""
    pass


class SQLConnectionManager(ConnectionManager):
    @abstractmethod
    def get_connection(self) -> Any: ...


class HTTPConnectionManager(ConnectionManager):
    @abstractmethod
    def get_auth_headers(self) -> dict[str, str]: ...


class IntegrationProvider(ABC):
    @abstractmethod
    def new_source(
        self, config: PipelineConfig, connection_manager: ConnectionManager | None
    ) -> Source: ...

    @abstractmethod
    def new_destination(
        self, config: PipelineConfig, connection_manager: ConnectionManager | None
    ) -> Destination: ...

    @abstractmethod
    def get_state_store(
        self, config: Dict[str, Any], connection_manager: ConnectionManager | None
    ) -> StateStore: ...

    def new_connection_manager(
        self, connection_config: Dict[str, Any]
    ) -> ConnectionManager | None:
        return None
