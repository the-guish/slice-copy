from __future__ import annotations

from typing import Dict

from byteflow.contracts.interfaces import IntegrationProvider


class Registry:
    def __init__(self) -> None:
        self._providers: Dict[str, IntegrationProvider] = {}

    def register_provider(self, key: str, provider: IntegrationProvider) -> None:
        self._providers[key] = provider

    def get_provider(self, key: str) -> IntegrationProvider:
        if key not in self._providers:
            raise KeyError(f"no provider registered for connector {key!r}")
        return self._providers[key]


registry = Registry()
