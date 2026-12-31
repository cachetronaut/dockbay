---
status: current
updated: 2026-10-20
description: Library release history.
keywords: [changelog, releases, sqlite, typescript, python]
---

# Changelog

## 0.1.0

- Changed the SQLite and Postgres drivers to store each key and each value once. Earlier versions wrote every key twice and every row twice. Existing tables keep working, and each row drops its second copies the next time it is written. Upgrade every reader and writer of a shared table together: earlier versions cannot scan the new rows.
- Added SQLite store driver (`SQLiteStoreDriver`) for the Python package.
- Consolidated TypeScript and Python implementations into one primitive repository.

## 0.0.1

- Added a TypeScript SQLite store driver with Node and Bun adapters and shared connection support.
- Fixed npm release metadata quoting and bumped the TypeScript package version so the SQLite export can be published.
