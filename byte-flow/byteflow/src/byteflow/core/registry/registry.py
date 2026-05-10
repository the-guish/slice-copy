from __future__ import annotations

from importlib.metadata import entry_points
from typing import Dict

from byteflow.core.contracts.interfaces import IntegrationProvider


class Registry:
    def __init__(self) -> None:
        self._providers: Dict[str, IntegrationProvider] = {}

    def register_provider(self, key: str, provider: IntegrationProvider) -> None:
        self._providers[key] = provider

    def has_provider(self, key: str) -> bool:
        return key in self._providers

    def get_provider(self, key: str) -> IntegrationProvider:
        if key not in self._providers:
            raise KeyError(f"no provider registered for connector {key!r}")
        return self._providers[key]


registry = Registry()


def load_providers() -> None:
    # Discovers every IntegrationProvider declared under the
    # "byteflow.providers" entry-point group — including byteflow's own
    # built-ins (declared in our pyproject.toml as
    #   [project.entry-points."byteflow.providers"]
    # ) and any third-party packages that opt in. Entry points whose name
    # is already registered are skipped, so manual overrides survive and
    # repeated calls are cheap.
    for ep in entry_points(group="byteflow.providers"):
        if registry.has_provider(ep.name):
            continue
        provider_cls = ep.load()
        registry.register_provider(ep.name, provider_cls())
