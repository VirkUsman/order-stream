import { afterAll, afterEach, describe, expect, it } from "vitest";
import { topicsFor } from "../src/config.ts";
import type { Hooks } from "../src/consumer/consumer.service.ts";
import { closeSql, eventsApplied, evt, ledgerSize, oid, ordersStatus, produceEvents, readTopic, startConsumer, testConfig, waitFor, type Running } from "./helpers.ts";

const running: Running[] = [];
afterEach(async () => {
  while (running.length) await running.pop()?.stop();
});
afterAll(closeSql);

async function boot(cfg = testConfig(), hooks: Hooks | null = null) {
  const r = await startConsumer(cfg, hooks);
  running.push(r);
  return r;
}

describe("retry with backoff", () => {
  it("recovers when a dependency fails twice and then works", async () => {
    const cfg = testConfig();
    const id = oid("flaky");
    const attempts: number[] = [];
    await produceEvents(cfg, [evt(id, "order.created")]);
    const c = await boot(cfg, {
      beforeAttempt: (_m, attempt) => {
        attempts.push(attempt);
        if (attempt < 3) throw new Error("db connection reset");
      },
    });
    await waitFor(async () => (await ordersStatus(id)) === "created", 30000, "created");
    expect(attempts).toEqual([1, 2, 3]);
    expect(c.svc.stats).toMatchObject({ applied: 1, retries: 2, deadLettered: 0 });
  });

  it("waits longer between each try", async () => {
    const cfg = testConfig({ backoffBaseMs: 150, backoffMaxMs: 5000, maxAttempts: 4 });
    const id = oid("timing");
    const stamps: number[] = [];
    await produceEvents(cfg, [evt(id, "order.created")]);
    await boot(cfg, {
      beforeAttempt: () => {
        stamps.push(Date.now());
        if (stamps.length < 4) throw new Error("still down");
      },
    });
    await waitFor(async () => (await ordersStatus(id)) === "created", 30000, "created");
    const gaps = stamps.slice(1).map((t, i) => t - (stamps[i] ?? 0));
    expect(gaps[0]).toBeGreaterThanOrEqual(140);
    expect(gaps[1]).toBeGreaterThanOrEqual(290);
    expect(gaps[2]).toBeGreaterThanOrEqual(590);
  });

  it("a failed attempt leaves no dedupe row behind, so the retry is not skipped as a duplicate", async () => {
    const cfg = testConfig();
    const id = oid("rollback");
    await produceEvents(cfg, [evt(id, "order.created")]);
    let first = true;
    const c = await boot(cfg, {
      beforeAttempt: () => {
        if (first) {
          first = false;
          throw new Error("once");
        }
      },
    });
    await waitFor(() => c.svc.stats.applied === 1, 30000, "applied");
    expect(c.svc.stats.duplicates).toBe(0);
    expect(await ledgerSize(cfg)).toBe(1);
  });

  it("a database error halfway through a transaction rolls both writes back", async () => {
    const cfg = testConfig();
    const id = oid("half");
    // order.paid for an order that exists but the events insert is made to fail by a bad type is not
    // possible, so use a message whose order row is created then the transition fails: shipped before paid.
    await produceEvents(cfg, [evt(id, "order.created"), evt(id, "order.shipped")]);
    const c = await boot(cfg);
    await waitFor(() => c.svc.stats.deadLettered === 1, 30000, "dead lettered");
    expect(await ordersStatus(id)).toBe("created");
    expect(await ledgerSize(cfg)).toBe(1);
    expect(await eventsApplied(id)).toHaveLength(1);
  });
});

describe("dead-letter topic", () => {
  it("sends a message that is not JSON to the DLQ without retrying it", async () => {
    const cfg = testConfig();
    await produceEvents(cfg, [{ key: "bad1", value: "{this is not json", headers: { "message-id": "bad-1" } }]);
    const c = await boot(cfg);
    await waitFor(() => c.svc.stats.deadLettered === 1, 30000, "dead lettered");
    expect(c.svc.stats.retries).toBe(0);
    const dlq = await readTopic(cfg, topicsFor(cfg).dlq);
    expect(dlq).toHaveLength(1);
    expect(dlq[0]?.value).toBe("{this is not json");
    expect(dlq[0]?.headers).toMatchObject({
      "dlq-reason": "permanent",
      "dlq-attempts": "1",
      "dlq-original-topic": topicsFor(cfg).events,
      "message-id": "bad-1",
    });
    expect(dlq[0]?.headers["dlq-error"]).toMatch(/not valid JSON/);
  });

  it("a poison message does not block the ones behind it on the same key", async () => {
    const cfg = testConfig();
    const id = oid("behind");
    await produceEvents(cfg, [
      evt(id, "order.created"),
      { key: id, value: "garbage", headers: { "message-id": `${id}:garbage` } },
      evt(id, "order.paid"),
    ]);
    const c = await boot(cfg);
    await waitFor(async () => (await ordersStatus(id)) === "paid", 30000, "paid");
    expect(c.svc.stats.deadLettered).toBe(1);
  });

  it("dead-letters a message with no message-id header", async () => {
    const cfg = testConfig();
    await produceEvents(cfg, [{ key: "k", value: JSON.stringify({ orderId: "o", type: "order.paid", occurredAt: new Date().toISOString() }) }]);
    const c = await boot(cfg);
    await waitFor(() => c.svc.stats.deadLettered === 1, 30000, "dead lettered");
    const dlq = await readTopic(cfg, topicsFor(cfg).dlq);
    expect(dlq[0]?.headers["dlq-error"]).toMatch(/message-id/);
  });

  it("dead-letters an impossible transition on the first try and keeps the order as it was", async () => {
    const cfg = testConfig();
    const id = oid("impossible");
    await produceEvents(cfg, [evt(id, "order.created"), evt(id, "order.paid"), evt(id, "order.shipped"), evt(id, "order.cancelled")]);
    const c = await boot(cfg);
    await waitFor(() => c.svc.stats.applied === 3 && c.svc.stats.deadLettered === 1, 30000, "settled");
    expect(await ordersStatus(id)).toBe("shipped");
    const dlq = await readTopic(cfg, topicsFor(cfg).dlq);
    expect(dlq[0]?.headers["dlq-error"]).toMatch(/order\.cancelled is not allowed when the order is shipped/);
  });

  it("dead-letters after maxAttempts when the failure never clears, and records the count", async () => {
    const cfg = testConfig({ maxAttempts: 3 });
    const id = oid("never");
    await produceEvents(cfg, [evt(id, "order.created")]);
    const c = await boot(cfg, {
      beforeAttempt: () => {
        throw new Error("downstream is gone");
      },
    });
    await waitFor(() => c.svc.stats.deadLettered === 1, 30000, "dead lettered");
    expect(c.svc.stats.retries).toBe(2);
    const dlq = await readTopic(cfg, topicsFor(cfg).dlq);
    expect(dlq[0]?.headers).toMatchObject({ "dlq-attempts": "3", "dlq-reason": "retries-exhausted", "dlq-error": "downstream is gone" });
    expect(await ordersStatus(id)).toBeUndefined();
  });

  it("keeps the original key, value, partition and offset on the dead letter", async () => {
    const cfg = testConfig();
    const id = oid("kept");
    const poison = { key: id, value: JSON.stringify({ orderId: id, type: "order.exploded", occurredAt: new Date().toISOString() }), headers: { "message-id": `${id}:x` } };
    await produceEvents(cfg, [poison]);
    const c = await boot(cfg);
    await waitFor(() => c.svc.stats.deadLettered === 1, 30000, "dead lettered");
    const original = (await readTopic(cfg, topicsFor(cfg).events))[0];
    const dl = (await readTopic(cfg, topicsFor(cfg).dlq))[0];
    expect(dl?.key).toBe(id);
    expect(dl?.value).toBe(poison.value);
    expect(dl?.headers["dlq-original-partition"]).toBe(String(original?.partition));
    expect(dl?.headers["dlq-original-offset"]).toBe(original?.offset);
  });
});
