import { afterAll, describe, expect, it } from "vitest";
import { topicsFor } from "../src/config.ts";
import { closeSql, eventsApplied, evt, oid, produceEvents, readTopic, sql, startConsumer, testConfig, waitFor } from "./helpers.ts";

afterAll(closeSql);

const FLOW = ["order.created", "order.paid", "order.shipped"] as const;

describe("ordering per key", () => {
  it("events for one order are applied in the order they were sent", async () => {
    const cfg = testConfig({ partitions: 3 });
    const ids = Array.from({ length: 8 }, (_, i) => oid(`o${i}`));
    // Interleave: every order's step 1, then every order's step 2, then step 3.
    const batch = FLOW.flatMap((type) => ids.map((id) => evt(id, type)));
    await produceEvents(cfg, batch);
    const c = await startConsumer(cfg);
    try {
      await waitFor(() => c.svc.stats.applied === 24, 40000, "24 applied");
      for (const id of ids) {
        expect((await eventsApplied(id)).map((e) => e.type)).toEqual([...FLOW]);
      }
      expect(c.svc.stats.deadLettered).toBe(0);
    } finally {
      await c.stop();
    }
  });

  it("the producer puts every event of one key on one partition", async () => {
    const cfg = testConfig({ partitions: 3 });
    const ids = Array.from({ length: 10 }, (_, i) => oid(`p${i}`));
    await produceEvents(cfg, FLOW.flatMap((type) => ids.map((id) => evt(id, type))));
    const seen = await readTopic(cfg, topicsFor(cfg).events);
    for (const id of ids) {
      const parts = new Set(seen.filter((m) => m.key === id).map((m) => m.partition));
      expect(parts.size).toBe(1);
    }
    expect(new Set(seen.map((m) => m.partition)).size).toBeGreaterThan(1);
  });

  it("an order whose events arrive out of order ends in the dead-letter topic, not in a wrong state", async () => {
    const cfg = testConfig();
    const id = oid("swapped");
    await produceEvents(cfg, [evt(id, "order.paid"), evt(id, "order.created")]);
    const c = await startConsumer(cfg);
    try {
      await waitFor(() => c.svc.stats.deadLettered === 1 && c.svc.stats.applied === 1, 30000, "settled");
      const row = (await sql().query("select status from orders where order_id=$1", [id])).rows[0];
      expect(row.status).toBe("created");
      const dlq = await readTopic(cfg, topicsFor(cfg).dlq);
      expect(dlq[0]?.headers["dlq-error"]).toMatch(/order\.paid is not allowed when the order is unknown/);
    } finally {
      await c.stop();
    }
  });

  it("ordering holds while one order is retrying, because the partition waits for it", async () => {
    const cfg = testConfig({ partitions: 1, backoffBaseMs: 100 });
    const a = oid("slow");
    const b = oid("fast");
    await produceEvents(cfg, [evt(a, "order.created"), evt(b, "order.created"), evt(a, "order.paid")]);
    const order: string[] = [];
    const failed = new Set<string>();
    const c = await startConsumer(cfg, {
      beforeAttempt: (m) => {
        if (m === `${a}:order.created` && !failed.has(m)) {
          failed.add(m);
          throw new Error("first try fails");
        }
      },
      afterCommit: (m) => void order.push(m ?? ""),
    });
    try {
      await waitFor(() => order.length === 3, 30000, "three applied");
      expect(order).toEqual([`${a}:order.created`, `${b}:order.created`, `${a}:order.paid`]);
    } finally {
      await c.stop();
    }
  });

  it("applied order across 200 events for 20 keys matches send order for every key", async () => {
    const cfg = testConfig({ partitions: 4 });
    const ids = Array.from({ length: 20 }, (_, i) => oid(`m${i}`));
    const batch = [...ids.map((id) => evt(id, "order.created"))];
    for (const id of ids) batch.push(evt(id, "order.paid"), evt(id, "order.shipped"));
    await produceEvents(cfg, batch);
    const c = await startConsumer(cfg);
    try {
      await waitFor(() => c.svc.stats.applied === 60, 60000, "60 applied");
      for (const id of ids) expect((await eventsApplied(id)).map((e) => e.type)).toEqual([...FLOW]);
    } finally {
      await c.stop();
    }
  });
});
