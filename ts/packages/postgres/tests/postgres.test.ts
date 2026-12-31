import { randomUUID } from "node:crypto";
import { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createPostgresDriver, type PostgresStoreDriver } from "../src/index.js";

const POSTGRES_URL = process.env.DOCKBAY_TEST_POSTGRES_URL;

describe.skipIf(POSTGRES_URL === undefined)("PostgresStoreDriver", () => {
  let pool: Pool;
  let table: string;
  let driver: PostgresStoreDriver;

  beforeAll(() => {
    table = `store_driver_test_${randomUUID().replaceAll("-", "_")}`;
    pool = new Pool({ connectionString: POSTGRES_URL });
    driver = createPostgresDriver(pool, { table });
  });

  afterAll(async () => {
    await pool.query(`DROP TABLE IF EXISTS "${table}"`);
    await driver.close();
  });

  it("upserts, scans, and admits exactly one CAS winner", async () => {
    await driver.transaction(async (txn) => {
      await txn.upsert("events", { runId: "run_1", seq: 2 }, { seq: 2 });
      await txn.upsert("events", { runId: "run_1", seq: 1 }, { seq: 1 });
      expect(await txn.get("events", { runId: "run_1", seq: 1 })).toEqual({ seq: 1 });
    });

    const scanned: unknown[] = [];
    await driver.transaction(async (txn) => {
      for await (const row of txn.scan("events", { runId: "run_1" })) {
        scanned.push(row);
      }
    });
    expect(scanned).toEqual([{ seq: 1 }, { seq: 2 }]);

    await driver.transaction((txn) =>
      txn.compareAndApply("locks", { id: "budget" }, undefined, { owner: "seed" }),
    );
    const results = await Promise.all(
      Array.from({ length: 10 }, (_, index) =>
        driver.transaction((txn) =>
          txn.compareAndApply("locks", { id: "budget" }, { owner: "seed" }, { owner: index }),
        ),
      ),
    );
    expect(results.filter(Boolean)).toHaveLength(1);

    const copies = async () => (await pool.query(`SELECT key, value FROM "${table}"`)).rows;
    const once = (count: number) =>
      Array.from({ length: count }, () => ({ key: null, value: null }));
    const events = async () => {
      const rows: unknown[] = [];
      await driver.transaction(async (txn) => {
        for await (const row of txn.scan("events", { runId: "run_1" })) rows.push(row);
      });
      return rows;
    };
    expect(await copies()).toEqual(once(3));
    await driver.transaction((txn) =>
      txn.compareAndApply("locks", { id: "new" }, undefined, { owner: "seed" }),
    );
    expect(await copies()).toEqual(once(4));
    for (const seq of [3, 4]) {
      const key = JSON.stringify({ runId: "run_1", seq });
      const row = JSON.stringify({ seq });
      await pool.query(`INSERT INTO "${table}" VALUES ($1, $2, $3, $4, $5)`, [
        "events",
        key,
        key,
        row,
        row,
      ]);
    }
    expect(await events()).toEqual([{ seq: 1 }, { seq: 2 }, { seq: 3 }, { seq: 4 }]);
    const applied = await driver.transaction(async (txn) => {
      await txn.upsert("events", { runId: "run_1", seq: 3 }, { seq: 30 });
      return txn.compareAndApply("events", { runId: "run_1", seq: 4 }, { seq: 4 }, { seq: 40 });
    });
    expect(applied).toBe(true);
    expect(await copies()).toEqual(once(6));
    expect(await events()).toEqual([{ seq: 1 }, { seq: 2 }, { seq: 30 }, { seq: 40 }]);
  });
});
