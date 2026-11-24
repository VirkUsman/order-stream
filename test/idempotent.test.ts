import { afterAll, afterEach, describe, expect, it } from "vitest";
import { closeSql, eventsApplied, evt, ledgerSize, oid, ordersStatus, produceEvents, sql, startConsumer, testConfig, waitFor, type Running } from "./helpers.ts";

const cfg = testConfig();
const running: Running[] = [];

afterEach(async () => {
  while (running.length) await running.pop()?.stop();
});
afterAll(closeSql);

async function boot(c = cfg): Promise<Running> {
  const r = await startConsumer(c);
  running.push(r);
  return r;
}

describe("duplicate delivery", () => {
  it("applies a message once when it is on the topic twice", async () => {
    const id = oid("dup");
    await produceEvents(cfg, [evt(id, "order.created"), evt(id, "order.created")]);
    const c = await boot();
    await waitFor(() => c.svc.stats.applied + c.svc.stats.duplicates >= 2, 30000, "both seen");
    expect(c.svc.stats).toMatchObject({ applied: 1, duplicates: 1, deadLettered: 0 });
    expect(await eventsApplied(id)).toHaveLength(1);
  });

  it("a duplicate does not touch the version or the updated_at of the order", async () => {
    const id = oid("ver");
    await produceEvents(cfg, [evt(id, "order.created"), evt(id, "order.paid")]);
    const c = await boot();
    await waitFor(async () => (await ordersStatus(id)) === "paid", 30000, "paid");
    const before = (await sql().query("select version, updated_at from orders where order_id=$1", [id])).rows[0];
    await produceEvents(cfg, [evt(id, "order.paid")]);
    await waitFor(() => c.svc.stats.duplicates >= 1, 30000, "dup seen");
    const after = (await sql().query("select version, updated_at from orders where order_id=$1", [id])).rows[0];
    expect(after).toEqual(before);
    expect(after.version).toBe(2);
  });

  it("20 copies of one message, sent as separate records, change the order once", async () => {
    const id = oid("many");
    await produceEvents(cfg, [evt(id, "order.created"), ...Array.from({ length: 19 }, () => evt(id, "order.created"))]);
    const c = await boot();
    await waitFor(() => c.svc.stats.applied + c.svc.stats.duplicates >= 20, 30000, "all 20 seen");
    expect(c.svc.stats.applied).toBe(1);
    expect(c.svc.stats.duplicates).toBe(19);
    expect((await eventsApplied(id)).length).toBe(1);
  });

  it("the same message id on a different order id is still a duplicate, because the id is the identity", async () => {
    const a = oid("a");
    const b = oid("b");
    const first = evt(a, "order.created");
    const second = { ...evt(b, "order.created"), headers: first.headers };
    await produceEvents(cfg, [first, second]);
    const c = await boot();
    await waitFor(() => c.svc.stats.applied + c.svc.stats.duplicates >= 2, 30000, "both seen");
    // Different keys sit on different partitions, so which one arrives first is not defined.
    // Whichever it is, the other must be dropped.
    const made = [await ordersStatus(a), await ordersStatus(b)].filter(Boolean);
    expect(made).toEqual(["created"]);
  });

  it("two consumers in one group share the work and still apply each message once", async () => {
    const c2 = testConfig({ partitions: 4 });
    const ids = Array.from({ length: 12 }, (_, i) => oid(`g${i}`));
    const one = await startConsumer(c2);
    const two = await startConsumer(c2);
    running.push(one, two);
    // Each message is sent three times.
    for (let round = 0; round < 3; round++) await produceEvents(c2, ids.map((i) => evt(i, "order.created")));
    await waitFor(() => one.svc.stats.applied + two.svc.stats.applied === 12, 40000, "12 applied");
    await waitFor(() => one.svc.stats.duplicates + two.svc.stats.duplicates === 24, 40000, "24 duplicates");
    for (const id of ids) expect(await eventsApplied(id)).toHaveLength(1);
    expect(await ledgerSize(c2)).toBe(12);
  });

  it("two groups with different consumer names each get their own ledger", async () => {
    // Same events, two prefixes: each projector applies them. Order ids differ per run, so no clash.
    const id = oid("shared");
    const one = testConfig();
    const two = testConfig();
    await produceEvents(one, [evt(id, "order.created")]);
    await produceEvents(two, [evt(`${id}x`, "order.created")]);
    const a = await startConsumer(one);
    const b = await startConsumer(two);
    running.push(a, b);
    await waitFor(() => a.svc.stats.applied === 1 && b.svc.stats.applied === 1, 30000, "both applied");
    expect(await ledgerSize(one)).toBe(1);
    expect(await ledgerSize(two)).toBe(1);
  });

  it("a restart does not reprocess what was already committed", async () => {
    const id = oid("restart");
    await produceEvents(cfg, [evt(id, "order.created"), evt(id, "order.paid")]);
    const first = await boot();
    await waitFor(() => first.svc.stats.applied === 2, 30000, "applied");
    await first.stop();
    running.pop();
    const second = await boot();
    await new Promise((r) => setTimeout(r, 3000));
    expect(second.svc.stats).toMatchObject({ applied: 0, duplicates: 0 });
    expect(await eventsApplied(id)).toHaveLength(2);
  });
});
