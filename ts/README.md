---
status: current
updated: 2026-10-20
description: TypeScript package installation and SQLite store driver usage.
keywords: [typescript, sqlite, node, bun, store-driver]
---

# dockbay

TypeScript implementation of DockBay.

For shared contracts and cross-language repository information, see the public repository: https://github.com/cachetronaut/dockbay.

## Install

```sh
npm install dockbay
```

## SQLite store driver

Import `createSQLiteDriver` or `SQLiteStoreDriver` from `dockbay/sqlite`.
The driver uses `node:sqlite` on Node 24 or later and `bun:sqlite` on Bun.
It adds no native npm dependencies.

```ts
import { createSQLiteDriver } from "dockbay/sqlite";

const driver = createSQLiteDriver("store.db"); // Use ":memory:" for an in-memory database.
await driver.transaction(async (txn) => {
  await txn.upsert("items", { id: "one" }, { count: 1 });
  const row = await txn.get("items", { id: "one" });
});
await driver.close();
```

Pass an already-open `DatabaseSync` from `node:sqlite` or `Database` from
`bun:sqlite` to share a connection. Explicit adapters are also available as
`createNodeSQLiteConnection(database)` and `createBunSQLiteConnection(database)`.

```ts
import { DatabaseSync } from "node:sqlite";
import { createSQLiteDriver } from "dockbay/sqlite";

const database = new DatabaseSync(":memory:");
const driver = createSQLiteDriver(database);
database.exec("CREATE TABLE other_rows (id TEXT); BEGIN");
database.exec("INSERT INTO other_rows VALUES ('one')");
await driver.transaction((txn) => txn.upsert("items", { id: "one" }, { count: 1 }));
database.exec("ROLLBACK"); // Rolls back both writes.
await driver.close(); // Leaves the supplied connection open.
database.close();
```

Owned connections use WAL, foreign keys, and `BEGIN IMMEDIATE`. Supplied connections
retain their existing connection settings and use savepoints, including inside an
existing transaction. A successful callback commits or releases its savepoint;
a rejected callback rolls back its writes. The driver serializes its callbacks
and waits for them before closing. Await each callback before using the same
connection elsewhere, and keep transaction objects within their callback.

The default physical table is `store_driver_rows`; set `{ table: "custom_rows" }`
as the second factory argument to change it. Logical table names remain separate
namespaces. Keys and values use the TS core JSON codec, and scans use its key order,
prefix matching, exclusive `after`, and `limit` rules. `compareAndApply` atomically
compares the raw value; it returns `false` without changing a row on conflict.
Use `undefined` as the expected value to insert only when absent. Scalar, array,
and null values read back as `{ value: next }` and compare against the raw value.
JSON encoding omits undefined object properties; a top-level undefined CAS value
uses an empty `value_data` marker and reads back as `{}`.

Each key and value is stored once. `key_json` holds the key and `row_data` holds the
row; `key_json_data` holds the marker `=`, and `value_data` holds `=` when the value is
the row or `.` when the row wraps it as `{ value: next }`. Tables written by earlier
versions keep working and shrink as their rows are rewritten. Earlier versions cannot
scan rows that carry the markers, so upgrade every reader and writer of a shared table
together.

### Synchronous transactions

For an already-open synchronous SQLite connection, `transactionSync` returns the
callback result directly. It uses the same savepoint and row encoding as the
asynchronous API, so writes roll back with a surrounding database transaction.

```ts
const count = driver.transactionSync((transaction) => {
  transaction.upsert("items", { id: "one" }, { count: 1 });
  return transaction.get("items", { id: "one" })?.count;
});
```

The typed synchronous transaction supports `get`, `upsert`, `scan` returning an
array, `compareAndApply`, and `delete` returning whether a key was removed.
`readTable(name)` reads rows from an existing physical SQLite table for migrations;
an absent table returns `undefined`. Names are validated and quoted, and table
reads and logical writes share the same savepoint.

Synchronous callbacks cannot return promises or overlap another transaction on
the same driver. Async functions are rejected before execution; a returned promise
rolls back the callback's synchronous writes. Keep callbacks and transaction objects
within their lifetime. Different drivers sharing a connection still require caller
coordination. Filename-owned connections use the asynchronous API.

### Bun Git dependencies

The repository root exposes TypeScript sources for Bun without lifecycle scripts
or a local build. Pin an immutable commit when installing an unreleased change:

```sh
bun add github:cachetronaut/dockbay#<full-commit-sha>
```

The npm package continues to publish built ESM and declarations from `ts/` for
Node and Bun. The root manifest is private and provides Bun-only runtime exports.

## Development

Run from `ts/`:

```sh
pnpm install
pnpm verify
pnpm build
```

Run the SQLite tests under Bun with `bun test ./packages/sqlite/tests/sqlite.test.ts`.

## License

MIT
