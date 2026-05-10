from byteflow.providers.sqlite.sqlite import SQLiteIntegrationProvider
from byteflow.registry.registry import registry

registry.register_provider("sqlite", SQLiteIntegrationProvider())
