from byteflow.connectors.sqlite.sqlite import SQLiteConnectorProvider
from byteflow.registry import registry

registry.register_provider("sqlite", SQLiteConnectorProvider())
