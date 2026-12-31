---
status: current
updated: 2026-10-20
description: Library release history.
keywords: [changelog, releases, sqlite, typescript, python]
---

# Changelog

## Unreleased

- Changed the SQLite drivers to store a value once when it equals its row. Existing tables keep working; upgrade every writer of a shared file together, because `compare_and_apply` in earlier versions does not match rows written this way.
- Added SQLite store driver (`SQLiteStoreDriver`) for the Python package.
- Consolidated TypeScript and Python implementations into one primitive repository.

## 0.0.1

- Added a TypeScript SQLite store driver with Node and Bun adapters and shared connection support.
- Fixed npm release metadata quoting and bumped the TypeScript package version so the SQLite export can be published.
