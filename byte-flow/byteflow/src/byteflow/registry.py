from __future__ import annotations

from typing import Dict

from byteflow.contracts.interfaces import ConnectorProvider


class Registry:
    def __init__(self) -> None:
        self._providers: Dict[str, ConnectorProvider] = {}

    def register_provider(self, key: str, provider: ConnectorProvider) -> None:
        self._providers[key] = provider


registry = Registry()
