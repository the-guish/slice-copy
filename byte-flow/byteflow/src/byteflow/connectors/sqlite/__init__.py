from byteflow.connectors.sqlite.sqlite import SQLiteIntegrationProvider
from byteflow.registry import registry

registry.register_provider("sqlite", SQLiteIntegrationProvider())
