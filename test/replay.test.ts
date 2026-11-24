import { afterAll, afterEach, describe, expect, it } from "vitest";
import { topicsFor } from "../src/config.ts";
import { replayDeadLetters } from "../src/replay/replay.ts";
import { closeSql, eventsApplied, evt, oid, ordersStatus, produceEvents, readTopic, startConsumer, testConfig, waitFor, type Running } from "./helpers.ts";

const running: Running[] = [];
afterEach(async () => {
  while (running.length) await running.pop()?.stop();
});
afterAll(closeSql);

/** A consumer whose first `n` attempts at a given message id fail, so the message ends up in the DLQ. */
async function bootFailing(cfg: ReturnType<typeof testConfig>, failFor: (id: string | undefined) => boolean) {
  const r = await startConsumer(cfg, {
    beforeAttempt: (m) => {
      if (failFor(m)) throw new Error("injected outage");
    },
  });
  running.push(r);
  return r;
}

describe("replay", () => {
  it("puts dead letters back on the main topic and the order completes once the cause is gone", async () => {
    const cfg = testConfig({ maxAttempts: 2 });
    const id = oid("heal");
    await produceEvents(cfg, [evt(id, "order.created")]);
    let outage = true;
    const c = await bootFailing(cfg, () => outage);
    await waitFor(() => c.svc.stats.deadLettered === 1, 30000, "dead lettered");
    expect(await ordersStatus(id)).toBeUndefined();

    outage = false;
    const report = await replayDeadLetters(cfg);
    expect(report).toMatchObject({ scanned: 1, matched: 1, replayed: 1 });
    await waitFor(async () => (await ordersStatus(id)) === "created", 30000, "created after replay");
  });

  it("a replayed message keeps its key and message-id and drops the dlq headers", async () => {
    const cfg = testConfig({ maxAttempts: 1 });
    const id = oid("hdr");
    await produceEvents(cfg, [evt(id, "order.created")]);
    const c = await bootFailing(cfg, () => true);
    await waitFor(() => c.svc.stats.deadLettered === 1, 30000, "dead lettered");
    await replayDeadLetters(cfg);
    const main = (await readTopic(cfg, topicsFor(cfg).events)).filter((m) => m.key === id);
    expect(main).toHaveLength(2);
    const again = main[1];
    expect(again?.headers["message-id"]).toBe(`${id}:order.created`);
    expect(again?.headers["replayed-at"]).toBeDefined();
    expect(Object.keys(again?.headers ?? {}).filter((k) => k.startsWith("dlq-"))).toEqual([]);
  });

  it("a dry run lists what would go back and sends nothing", async () => {
    const cfg = testConfig({ maxAttempts: 1 });
    const id = oid("dry");
    await produceEvents(cfg, [evt(id, "order.created")]);
    const c = await bootFailing(cfg, () => true);
    await waitFor(() => c.svc.stats.deadLettered === 1, 30000, "dead lettered");
    const before = (await readTopic(cfg, topicsFor(cfg).events)).length;
    const report = await replayDeadLetters(cfg, { dryRun: true });
    expect(report).toMatchObject({ matched: 1, replayed: 0, ids: [`${id}:order.created`] });
    expect((await readTopic(cfg, topicsFor(cfg).events)).length).toBe(before);
  });

  it("--id replays one message and leaves the rest in the DLQ", async () => {
    const cfg = testConfig({ maxAttempts: 1 });
    const a = oid("one");
    const b = oid("two");
    await produceEvents(cfg, [evt(a, "order.created"), evt(b, "order.created")]);
    let outage = true;
    const c = await bootFailing(cfg, () => outage);
    await waitFor(() => c.svc.stats.deadLettered === 2, 30000, "both dead lettered");
    outage = false;
    const report = await replayDeadLetters(cfg, { messageId: `${b}:order.created` });
    expect(report).toMatchObject({ scanned: 2, matched: 1, replayed: 1 });
    await waitFor(async () => (await ordersStatus(b)) === "created", 30000, "b created");
    expect(await ordersStatus(a)).toBeUndefined();
  });

  it("--limit stops after that many", async () => {
    const cfg = testConfig({ maxAttempts: 1 });
    const ids = [oid("l1"), oid("l2"), oid("l3")];
    await produceEvents(cfg, ids.map((i) => evt(i, "order.created")));
    const c = await bootFailing(cfg, () => true);
    await waitFor(() => c.svc.stats.deadLettered === 3, 30000, "all dead lettered");
    const report = await replayDeadLetters(cfg, { dryRun: true, limit: 2 });
    expect(report).toMatchObject({ scanned: 3, matched: 2 });
  });

  it("running replay twice does not apply anything twice", async () => {
    const cfg = testConfig({ maxAttempts: 1 });
    const id = oid("twice");
    await produceEvents(cfg, [evt(id, "order.created"), evt(id, "order.paid")]);
    let outage = true;
    const c = await bootFailing(cfg, () => outage);
    await waitFor(() => c.svc.stats.deadLettered === 2, 30000, "dead lettered");
    outage = false;
    // Both are in the DLQ, so replay the pair together.
    await replayDeadLetters(cfg);
    await waitFor(async () => (await ordersStatus(id)) === "paid", 30000, "paid");
    await replayDeadLetters(cfg);
    await waitFor(() => c.svc.stats.duplicates >= 2, 30000, "second pass dropped");
    expect(await eventsApplied(id)).toHaveLength(2);
  });

  it("returns zeros for an empty DLQ", async () => {
    const cfg = testConfig();
    expect(await replayDeadLetters(cfg)).toEqual({ scanned: 0, matched: 0, replayed: 0, ids: [] });
  });

  it("replaying an impossible transition sends it to the DLQ again instead of looping", async () => {
    const cfg = testConfig();
    const id = oid("again");
    await produceEvents(cfg, [evt(id, "order.paid")]);
    const c = await startConsumer(cfg);
    running.push(c);
    await waitFor(() => c.svc.stats.deadLettered === 1, 30000, "first dead letter");
    await replayDeadLetters(cfg);
    await waitFor(() => c.svc.stats.deadLettered === 2, 30000, "second dead letter");
    expect(await ordersStatus(id)).toBeUndefined();
  });
});
