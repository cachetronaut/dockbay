from __future__ import annotations

import asyncio
import json
import re
import sqlite3
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Protocol, TypeAlias

Row = dict[str, Any]
JsonValue: TypeAlias = None | bool | int | float | str | list["JsonValue"] | dict[str, "JsonValue"]
ConvexOperationKind: TypeAlias = Literal["mutation", "query"]


@dataclass(frozen=True)
class ScanOptions:
    after: Row | None = None
    limit: int | None = None


@dataclass(frozen=True)
class MigrationSet:
    backend: str
    statements: list[str]


class Transaction(Protocol):
    async def upsert(self, table: str, key: Row, row: Row) -> None: ...
    async def get(self, table: str, key: Row) -> Row | None: ...
    def scan(
        self, table: str, prefix: Row, opts: ScanOptions | None = None
    ) -> AsyncIterator[Row]: ...
    async def compare_and_apply(
        self, table: str, key: Row, expect: Any, next_value: Any
    ) -> bool: ...


class StoreDriver(Protocol):
    backend: str

    async def transaction(self, work: Callable[[Transaction], Awaitable[Any]]) -> Any: ...
    async def close(self) -> None: ...


class ConvexOperationDriver(Protocol):
    async def call(self, operation: str, input_value: JsonValue) -> JsonValue: ...


@dataclass(frozen=True)
class ConvexOperationContext:
    kind: ConvexOperationKind


@dataclass(frozen=True)
class ConvexStoreOperation:
    name: str
    kind: ConvexOperationKind
    run: Callable[[ConvexOperationContext, JsonValue], Awaitable[JsonValue]]


class MissingConvexOperationError(Exception):
    def __init__(self, operation: str) -> None:
        super().__init__(f"Unknown Convex store operation: {operation}")
        self.operation = operation


class ConvexOperationKindError(Exception):
    def __init__(
        self, operation: str, expected: ConvexOperationKind, actual: ConvexOperationKind
    ) -> None:
        super().__init__(f"Convex store operation {operation} is {actual}; expected {expected}")
        self.operation = operation
        self.expected = expected
        self.actual = actual


class InMemoryConvexOperationHost:
    def __init__(self, operations: list[ConvexStoreOperation] | None = None) -> None:
        self._operations: dict[str, ConvexStoreOperation] = {}
        for operation in operations or []:
            self.register(operation)

    def register(self, operation: ConvexStoreOperation) -> None:
        if operation.name in self._operations:
            raise ValueError(f"Duplicate Convex store operation: {operation.name}")
        self._operations[operation.name] = operation

    async def call(self, operation: str, input_value: JsonValue) -> JsonValue:
        handler = self._operation(operation)
        return await handler.run(ConvexOperationContext(kind=handler.kind), input_value)

    async def call_mutation(self, operation: str, input_value: JsonValue) -> JsonValue:
        return await self._call_kind(operation, input_value, "mutation")

    async def call_query(self, operation: str, input_value: JsonValue) -> JsonValue:
        return await self._call_kind(operation, input_value, "query")

    def create_driver(self) -> ConvexOperationDriver:
        return _HostedConvexOperationDriver(self)

    async def _call_kind(
        self, operation: str, input_value: JsonValue, expected: ConvexOperationKind
    ) -> JsonValue:
        handler = self._operation(operation)
        if handler.kind != expected:
            raise ConvexOperationKindError(operation, expected, handler.kind)
        return await self.call(operation, input_value)

    def _operation(self, operation: str) -> ConvexStoreOperation:
        handler = self._operations.get(operation)
        if handler is None:
            raise MissingConvexOperationError(operation)
        return handler


class _HostedConvexOperationDriver:
    def __init__(self, host: InMemoryConvexOperationHost) -> None:
        self._host = host

    async def call(self, operation: str, input_value: JsonValue) -> JsonValue:
        return await self._host.call(operation, input_value)


def canonicalize(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=_json_default)


def key_of(key: Row) -> str:
    return canonicalize(key)


def matches_prefix(key: Row, prefix: Row) -> bool:
    for name, expected in prefix.items():
        if canonicalize(key.get(name)) != canonicalize(expected):
            return False
    return True


def compare_rows(left: Row, right: Row) -> int:
    left_key = key_of(left)
    right_key = key_of(right)
    if left_key < right_key:
        return -1
    if left_key > right_key:
        return 1
    return 0


class InMemoryStoreDriver:
    backend = "memory"

    def __init__(self) -> None:
        self._tables: dict[str, dict[str, _Entry]] = {}
        self._lock = asyncio.Lock()
        self._closed = False

    async def transaction(self, work: Callable[[Transaction], Awaitable[Any]]) -> Any:
        if self._closed:
            raise RuntimeError("Store driver is closed")
        async with self._lock:
            return await work(_InMemoryTransaction(self._tables))

    async def close(self) -> None:
        self._closed = True


def create_in_memory_driver() -> InMemoryStoreDriver:
    return InMemoryStoreDriver()


@dataclass(frozen=True)
class SQLiteStoreDriverOptions:
    table: str = "store_driver_rows"


class SQLiteStoreDriver:
    backend = "sqlite"

    def __init__(
        self,
        path: str | Path,
        options: SQLiteStoreDriverOptions | None = None,
    ):
        self._path = str(path)
        self._table = (options or SQLiteStoreDriverOptions()).table
        if not _IDENTIFIER.match(self._table):
            raise ValueError(f"Invalid SQLite store-driver table: {self._table}")
        if self._table.upper() in _SQLITE_RESERVED:
            raise ValueError(f"SQLite reserved word cannot be used as table name: {self._table}")
        self._quoted_table = f'"{self._table}"'
        self._lock = asyncio.Lock()
        self._conn: sqlite3.Connection | None = None
        self._closed = False

    async def transaction(self, work: Callable[[Transaction], Awaitable[Any]]) -> Any:
        async with self._lock:
            if self._closed:
                raise RuntimeError("Store driver is closed")
            conn = self._ensure_open()
            txn = _SQLiteTransaction(conn, self._quoted_table)
            try:
                result = await work(txn)
                conn.commit()
                return result
            except BaseException:
                conn.rollback()
                raise

    async def close(self) -> None:
        async with self._lock:
            self._closed = True
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    async def with_connection(
        self, work: Callable[[Transaction, sqlite3.Connection], Awaitable[Any]]
    ) -> Any:
        """Run a projection in its transaction; do not retain, commit or close the connection."""

        async def connected(transaction: Transaction) -> Any:
            assert self._conn is not None
            if not self._conn.in_transaction:
                self._conn.execute("BEGIN")
            return await work(transaction, self._conn)

        return await self.transaction(connected)

    def _ensure_open(self) -> sqlite3.Connection:
        if self._conn is None:
            conn = sqlite3.connect(self._path, isolation_level="DEFERRED")
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute(
                f"CREATE TABLE IF NOT EXISTS {self._quoted_table} ("
                " table_name TEXT NOT NULL,"
                " key_json TEXT NOT NULL,"
                " key_json_data TEXT NOT NULL,"
                " row_data TEXT NOT NULL,"
                " value_data TEXT NOT NULL,"
                " PRIMARY KEY (table_name, key_json)"
                ")"
            )
            conn.commit()
            self._conn = conn
        return self._conn


def create_sqlite_driver(
    path: str | Path, options: SQLiteStoreDriverOptions | None = None
) -> SQLiteStoreDriver:
    return SQLiteStoreDriver(path, options)


# Never valid JSON, so none can be mistaken for a key or value stored by an earlier version.
_SAME_AS_KEY = "="
_SAME_AS_ROW = "="
_WRAPPED_IN_ROW = "."


class _SQLiteTransaction:
    def __init__(self, conn: sqlite3.Connection, quoted_table: str) -> None:
        self._conn = conn
        self._quoted_table = quoted_table

    async def upsert(self, table: str, key: Row, row: Row) -> None:
        key_json = key_of(key)
        row_json = canonicalize(row)
        self._conn.execute(
            f"INSERT INTO {self._quoted_table}"
            " (table_name, key_json, key_json_data, row_data, value_data)"
            " VALUES (?, ?, ?, ?, ?)"
            " ON CONFLICT (table_name, key_json) DO UPDATE SET"
            " key_json_data = excluded.key_json_data,"
            " row_data = excluded.row_data,"
            " value_data = excluded.value_data",
            (table, key_json, _SAME_AS_KEY, row_json, _SAME_AS_ROW),
        )

    async def get(self, table: str, key: Row) -> Row | None:
        cursor = self._conn.execute(
            f"SELECT row_data FROM {self._quoted_table} WHERE table_name = ? AND key_json = ?",
            (table, key_of(key)),
        )
        result = cursor.fetchone()
        return None if result is None else json.loads(result[0])

    async def scan(
        self, table: str, prefix: Row, opts: ScanOptions | None = None
    ) -> AsyncIterator[Row]:
        options = opts or ScanOptions()
        cursor = self._conn.execute(
            f"SELECT key_json, row_data FROM {self._quoted_table}"
            " WHERE table_name = ? ORDER BY key_json",
            (table,),
        )
        emitted = 0
        for key_json, row_data in cursor.fetchall():
            entry_key = json.loads(key_json)
            if not matches_prefix(entry_key, prefix):
                continue
            if options.after is not None and compare_rows(entry_key, options.after) <= 0:
                continue
            if options.limit is not None and emitted >= options.limit:
                break
            emitted += 1
            yield json.loads(row_data)

    async def compare_and_apply(self, table: str, key: Row, expect: Any, next_value: Any) -> bool:
        key_json = key_of(key)
        row = next_value if isinstance(next_value, dict) else {"value": next_value}
        row_json = canonicalize(row)
        value_data = _SAME_AS_ROW if row is next_value else _WRAPPED_IN_ROW
        if expect is None:
            cursor = self._conn.execute(
                f"INSERT OR IGNORE INTO {self._quoted_table}"
                " (table_name, key_json, key_json_data, row_data, value_data)"
                " VALUES (?, ?, ?, ?, ?)",
                (table, key_json, _SAME_AS_KEY, row_json, value_data),
            )
            return cursor.rowcount == 1
        expect_json = canonicalize(expect)
        cursor = self._conn.execute(
            f"UPDATE {self._quoted_table} SET key_json_data = ?, row_data = ?, value_data = ?"
            " WHERE table_name = ? AND key_json = ?"
            " AND (value_data = ? OR (value_data = ? AND row_data = ?)"
            " OR (value_data = ? AND row_data = ?))",
            (
                _SAME_AS_KEY,
                row_json,
                value_data,
                table,
                key_json,
                expect_json,
                _SAME_AS_ROW,
                expect_json,
                _WRAPPED_IN_ROW,
                canonicalize({"value": expect}),
            ),
        )
        return cursor.rowcount == 1


@dataclass(frozen=True)
class _Entry:
    key: Row
    row: Row
    value: Any


class _InMemoryTransaction:
    def __init__(self, tables: dict[str, dict[str, _Entry]]) -> None:
        self._tables = tables

    async def upsert(self, table: str, key: Row, row: Row) -> None:
        self._table(table)[key_of(key)] = _Entry(key=key, row=row, value=row)

    async def get(self, table: str, key: Row) -> Row | None:
        entry = self._table(table).get(key_of(key))
        return entry.row if entry is not None else None

    async def scan(
        self, table: str, prefix: Row, opts: ScanOptions | None = None
    ) -> AsyncIterator[Row]:
        options = opts or ScanOptions()
        rows = sorted(
            [entry for entry in self._table(table).values() if matches_prefix(entry.key, prefix)],
            key=lambda entry: key_of(entry.key),
        )
        emitted = 0
        for entry in rows:
            if options.after is not None and compare_rows(entry.key, options.after) <= 0:
                continue
            if options.limit is not None and emitted >= options.limit:
                break
            emitted += 1
            yield entry.row

    async def compare_and_apply(self, table: str, key: Row, expect: Any, next_value: Any) -> bool:
        rows = self._table(table)
        entry_id = key_of(key)
        current = rows.get(entry_id)
        current_value = current.value if current is not None else None
        if key_of({"value": current_value}) != key_of({"value": expect}):
            return False
        row = next_value if isinstance(next_value, dict) else {"value": next_value}
        rows[entry_id] = _Entry(key=key, row=row, value=next_value)
        return True

    def _table(self, name: str) -> dict[str, _Entry]:
        if name not in self._tables:
            self._tables[name] = {}
        return self._tables[name]


def _json_default(value: object) -> object:
    if hasattr(value, "__dict__"):
        return {key: item for key, item in vars(value).items() if item is not None}
    raise TypeError(f"Cannot serialize {type(value)!r}")


_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_SQLITE_RESERVED = frozenset(
    {
        "ABORT",
        "ACTION",
        "ADD",
        "AFTER",
        "ALL",
        "ALTER",
        "ALWAYS",
        "ANALYZE",
        "AND",
        "AS",
        "ASC",
        "ATTACH",
        "AUTOINCREMENT",
        "BEFORE",
        "BEGIN",
        "BETWEEN",
        "BY",
        "CASCADE",
        "CASE",
        "CAST",
        "CHECK",
        "COLLATE",
        "COLUMN",
        "COMMIT",
        "CONFLICT",
        "CONSTRAINT",
        "CREATE",
        "CROSS",
        "CURRENT",
        "CURRENT_DATE",
        "CURRENT_TIME",
        "CURRENT_TIMESTAMP",
        "DATABASE",
        "DEFAULT",
        "DEFERRABLE",
        "DEFERRED",
        "DELETE",
        "DESC",
        "DETACH",
        "DISTINCT",
        "DO",
        "DROP",
        "EACH",
        "ELSE",
        "END",
        "ESCAPE",
        "EXCEPT",
        "EXCLUDE",
        "EXCLUSIVE",
        "EXISTS",
        "EXPLAIN",
        "FAIL",
        "FILTER",
        "FIRST",
        "FOLLOWING",
        "FOR",
        "FOREIGN",
        "FROM",
        "FULL",
        "GENERATED",
        "GLOB",
        "GROUP",
        "GROUPS",
        "HAVING",
        "IF",
        "IGNORE",
        "IMMEDIATE",
        "IN",
        "INDEX",
        "INDEXED",
        "INITIALLY",
        "INNER",
        "INSERT",
        "INSTEAD",
        "INTERSECT",
        "INTO",
        "IS",
        "ISNULL",
        "JOIN",
        "KEY",
        "LAST",
        "LEFT",
        "LIKE",
        "LIMIT",
        "MATCH",
        "MATERIALIZED",
        "NATURAL",
        "NO",
        "NOT",
        "NOTHING",
        "NOTNULL",
        "NULL",
        "NULLS",
        "OF",
        "OFFSET",
        "ON",
        "OR",
        "ORDER",
        "OTHERS",
        "OUTER",
        "OVER",
        "PARTITION",
        "PLAN",
        "PRAGMA",
        "PRECEDING",
        "PRIMARY",
        "QUERY",
        "RAISE",
        "RANGE",
        "RECURSIVE",
        "REFERENCES",
        "REGEXP",
        "REINDEX",
        "RELEASE",
        "RENAME",
        "REPLACE",
        "RESTRICT",
        "RETURNING",
        "RIGHT",
        "ROLLBACK",
        "ROW",
        "ROWS",
        "SAVEPOINT",
        "SELECT",
        "SET",
        "TABLE",
        "TEMP",
        "TEMPORARY",
        "THEN",
        "TIES",
        "TO",
        "TRANSACTION",
        "TRIGGER",
        "UNBOUNDED",
        "UNION",
        "UNIQUE",
        "UPDATE",
        "USING",
        "VACUUM",
        "VALUES",
        "VIEW",
        "VIRTUAL",
        "WHEN",
        "WHERE",
        "WINDOW",
        "WITH",
        "WITHOUT",
    }
)
