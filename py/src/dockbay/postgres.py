from __future__ import annotations

import json
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from .core import (
    _IDENTIFIER,
    Row,
    ScanOptions,
    Transaction,
    compare_rows,
    key_of,
    matches_prefix,
)

# The key is read back from key_json and the value from row, so neither is stored again.
_STORED_ELSEWHERE = Jsonb(None)


@dataclass(frozen=True)
class PostgresStoreDriverOptions:
    table: str = "store_driver_rows"


class PostgresStoreDriver:
    backend = "postgres"

    def __init__(
        self, pool: AsyncConnectionPool, options: PostgresStoreDriverOptions | None = None
    ):
        self._pool = pool
        self._table = (options or PostgresStoreDriverOptions()).table
        if not _IDENTIFIER.match(self._table):
            raise ValueError(f"Invalid Postgres store-driver table: {self._table}")
        self._ready = False

    async def transaction(self, work: Callable[[Transaction], Awaitable[Any]]) -> Any:
        await self._ensure_ready()
        async with self._pool.connection() as conn, conn.transaction():
            return await work(_PostgresTransaction(conn, self._table_sql()))

    async def close(self) -> None:
        await self._pool.close()

    def _table_sql(self) -> sql.Identifier:
        return sql.Identifier(self._table)

    async def _ensure_ready(self) -> None:
        if self._ready:
            return
        async with self._pool.connection() as conn:
            await conn.execute(
                sql.SQL(
                    "CREATE TABLE IF NOT EXISTS {table} ("
                    " table_name text NOT NULL,"
                    " key_json text NOT NULL,"
                    " key jsonb NOT NULL,"
                    " row jsonb NOT NULL,"
                    " value jsonb NOT NULL,"
                    " PRIMARY KEY (table_name, key_json)"
                    ")"
                ).format(table=self._table_sql())
            )
        self._ready = True


def create_postgres_driver(
    pool: AsyncConnectionPool, options: PostgresStoreDriverOptions | None = None
) -> PostgresStoreDriver:
    return PostgresStoreDriver(pool, options)


class _PostgresTransaction:
    def __init__(self, conn: AsyncConnection[Any], table_sql: sql.Identifier) -> None:
        self._conn = conn
        self._table_sql = table_sql

    async def upsert(self, table: str, key: Row, row: Row) -> None:
        key_json = key_of(key)
        statement = sql.SQL(
            "INSERT INTO {table} (table_name, key_json, key, row, value) "
            "VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (table_name, key_json) DO UPDATE SET "
            "key = EXCLUDED.key, row = EXCLUDED.row, value = EXCLUDED.value"
        ).format(table=self._table_sql)
        await self._conn.execute(
            statement, (table, key_json, _STORED_ELSEWHERE, Jsonb(row), _STORED_ELSEWHERE)
        )

    async def get(self, table: str, key: Row) -> Row | None:
        statement = sql.SQL(
            "SELECT row FROM {table} WHERE table_name = %s AND key_json = %s"
        ).format(table=self._table_sql)
        cursor = await self._conn.execute(statement, (table, key_of(key)))
        result = await cursor.fetchone()
        return None if result is None else result[0]

    async def scan(
        self, table: str, prefix: Row, opts: ScanOptions | None = None
    ) -> AsyncIterator[Row]:
        options = opts or ScanOptions()
        statement = sql.SQL("SELECT key_json, row FROM {table} WHERE table_name = %s").format(
            table=self._table_sql
        )
        cursor = await self._conn.execute(statement, (table,))
        rows = sorted(
            [
                {"key": key, "row": row}
                for key, row in [
                    (json.loads(key_json), row) for key_json, row in await cursor.fetchall()
                ]
                if matches_prefix(key, prefix)
            ],
            key=lambda entry: key_of(entry["key"]),
        )
        emitted = 0
        for entry in rows:
            if options.after is not None and compare_rows(entry["key"], options.after) <= 0:
                continue
            if options.limit is not None and emitted >= options.limit:
                break
            emitted += 1
            yield entry["row"]

    async def compare_and_apply(self, table: str, key: Row, expect: Any, next_value: Any) -> bool:
        row = next_value if isinstance(next_value, dict) else {"value": next_value}
        key_json = key_of(key)
        if expect is None:
            statement = sql.SQL(
                "INSERT INTO {table} (table_name, key_json, key, row, value) "
                "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (table_name, key_json) DO NOTHING"
            ).format(table=self._table_sql)
            cursor = await self._conn.execute(
                statement, (table, key_json, _STORED_ELSEWHERE, Jsonb(row), _STORED_ELSEWHERE)
            )
            return cursor.rowcount == 1
        statement = sql.SQL(
            "UPDATE {table} SET key = %s, row = %s, value = %s "
            "WHERE table_name = %s AND key_json = %s AND row = %s"
        ).format(table=self._table_sql)
        cursor = await self._conn.execute(
            statement,
            (_STORED_ELSEWHERE, Jsonb(row), _STORED_ELSEWHERE, table, key_json, Jsonb(expect)),
        )
        return cursor.rowcount == 1
