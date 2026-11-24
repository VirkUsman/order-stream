import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { closeSql, eventsApplied, evt, ledgerSize, oid, produceEvents, sql, startConsumer, testConfig, waitFor } from "./helpers.ts";

afterAll(closeSql);

// The child runs compiled output: Node's type stripping does not take decorators.
const OUT = "dist-test";
beforeAll(() => {
  execFileSync("node_modules/.bin/tsc", ["-p", "tsconfig.build.json", "--outDir", OUT], { stdio: "inherit" });
});

const kids: ChildProcess[] = [];
afterEach(() => {
  for (const k of kids.splice(0)) if (k.exitCode === null && k.signalCode === null) k.kill("SIGKILL");
});

function child(cfg: ReturnType<typeof testConfig>, env: Record<string, string> = {}): ChildProcess {
  const k = spawn("node", [`${OUT}/cli.js`, "consumer"], {
    env: {
      ...process.env,
      TOPIC_PREFIX: cfg.prefix,
      PARTITIONS: String(cfg.partitions),
      BACKOFF_BASE_MS: String(cfg.backoffBaseMs),
      ...env,
    },
    stdio: "ignore",
  });
  kids.push(k);
  return k;
}

async function applied(cfg: ReturnType<typeof testConfig>): Promise<number> {
  const r = await sql().query("select count(*)::int n from processed_messages where consumer=$1", [`${cfg.prefix}order-projector`]);
  return r.rows[0].n;
}

describe("a consumer that dies and comes back", () => {
  it("dies after committing to Postgres but before committing its offset, and the redelivery is dropped", async () => {
    const cfg = testConfig({ partitions: 1 });
    const id = oid("crash");
    await produceEvents(cfg, [evt(id, "order.created"), evt(id, "order.paid"), evt(id, "order.shipped")]);

    const first = child(cfg, { CONSUMER_EXIT_AFTER_COMMITS: "2" });
    await once(first, "exit");
    expect(first.signalCode).toBe("SIGKILL");
    // Two rows are committed in Postgres. The offset of the second was never committed.
    expect(await applied(cfg)).toBe(2);

    const second = await startConsumer(cfg);
    try {
      await waitFor(async () => (await eventsApplied(id)).length === 3, 45000, "all three applied");
      await waitFor(() => second.svc.stats.duplicates >= 1, 45000, "redelivery seen");
      expect(second.svc.stats.duplicates).toBe(1);
      expect((await eventsApplied(id)).map((e) => e.type)).toEqual(["order.created", "order.paid", "order.shipped"]);
      expect(await ledgerSize(cfg)).toBe(3);
    } finally {
      await second.stop();
    }
  });

  it("is killed with SIGKILL in the middle of a slow message, and a new consumer finishes the work", async () => {
    const cfg = testConfig({ partitions: 2 });
    const ids = Array.from({ length: 6 }, (_, i) => oid(`k${i}`));
    await produceEvents(cfg, ids.map((i) => evt(i, "order.created")));

    const slow = child(cfg, { CONSUMER_SLOW_MS: "400" });
    await waitFor(async () => (await applied(cfg)) >= 2, 40000, "some progress");
    slow.kill("SIGKILL");
    await once(slow, "exit");
    const partial = await applied(cfg);
    expect(partial).toBeLessThan(6);

    const next = await startConsumer(cfg);
    try {
      await waitFor(async () => (await applied(cfg)) === 6, 60000, "all applied");
      for (const id of ids) expect(await eventsApplied(id)).toHaveLength(1);
    } finally {
      await next.stop();
    }
  });

  it("loses nothing and applies nothing twice across three crashes in a row", async () => {
    const cfg = testConfig({ partitions: 1 });
    const ids = Array.from({ length: 9 }, (_, i) => oid(`r${i}`));
    await produceEvents(cfg, ids.map((i) => evt(i, "order.created")));
    for (let round = 0; round < 3; round++) {
      const k = child(cfg, { CONSUMER_EXIT_AFTER_COMMITS: "3" });
      await once(k, "exit");
    }
    const last = await startConsumer(cfg);
    try {
      await waitFor(async () => (await applied(cfg)) === 9, 60000, "all nine applied");
      const rows = await sql().query("select order_id, count(*)::int n from order_events where order_id = any($1) group by order_id", [ids]);
      expect(rows.rows).toHaveLength(9);
      expect(rows.rows.every((r) => r.n === 1)).toBe(true);
    } finally {
      await last.stop();
    }
  });
});
