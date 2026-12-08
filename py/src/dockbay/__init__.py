from typing import TYPE_CHECKING, Any

from .core import (
    ConvexOperationContext,
    ConvexOperationDriver,
    ConvexOperationKind,
    ConvexOperationKindError,
    ConvexStoreOperation,
    InMemoryConvexOperationHost,
    InMemoryStoreDriver,
    JsonValue,
    MigrationSet,
    MissingConvexOperationError,
    Row,
    ScanOptions,
    SQLiteStoreDriver,
    SQLiteStoreDriverOptions,
    StoreDriver,
    Transaction,
    canonicalize,
    compare_rows,
    create_in_memory_driver,
    create_sqlite_driver,
    key_of,
    matches_prefix,
)
from .read_only import ReadOnlySQLiteStoreDriver, ReadOnlyStoreUnavailable

if TYPE_CHECKING:
    from .postgres import PostgresStoreDriver, PostgresStoreDriverOptions, create_postgres_driver

POSTGRES = frozenset(
    {"PostgresStoreDriver", "PostgresStoreDriverOptions", "create_postgres_driver"}
)


def __getattr__(name: str) -> Any:
    if name in POSTGRES:
        from . import postgres

        return getattr(postgres, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "ConvexOperationContext",
    "ConvexOperationDriver",
    "ConvexOperationKind",
    "ConvexOperationKindError",
    "ConvexStoreOperation",
    "InMemoryConvexOperationHost",
    "InMemoryStoreDriver",
    "JsonValue",
    "MigrationSet",
    "MissingConvexOperationError",
    "PostgresStoreDriver",
    "PostgresStoreDriverOptions",
    "Row",
    "ReadOnlySQLiteStoreDriver",
    "ReadOnlyStoreUnavailable",
    "SQLiteStoreDriver",
    "SQLiteStoreDriverOptions",
    "ScanOptions",
    "StoreDriver",
    "Transaction",
    "canonicalize",
    "compare_rows",
    "create_in_memory_driver",
    "create_postgres_driver",
    "create_sqlite_driver",
    "key_of",
    "matches_prefix",
]
