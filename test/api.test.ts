import { NestFactory } from "@nestjs/core";
import type { INestApplication } from "@nestjs/common";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { AppModule } from "../src/app.module.ts";
import { topicsFor } from "../src/config.ts";
import { Db } from "../src/db.ts";
import { closeSql, ordersStatus, readTopic, startConsumer, testConfig, waitFor, type Running } from "./helpers.ts";

const cfg = testConfig();
// Orders live in a shared database, and an Idempotency-Key always maps to the same order id.
// Keys that repeat from one run to the next would meet the rows the last run left behind.
const RUN = cfg.prefix;
let app: INestApplication;
let base: string;

async function post(path: string, body: unknown, headers: Record<string, string> = {}) {
  const res = await fetch(base + path, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(body),
  });
  return { status: res.status, body: (await res.json()) as Record<string, unknown> };
}

beforeAll(async () => {
  app = await NestFactory.create(AppModule.register(cfg), { logger: false });
  await app.get(Db).migrate();
  await app.listen(0);
  base = await app.getUrl();
});

afterAll(async () => {
  await app.close();
  await closeSql();
});

describe("orders API", () => {
  it("answers health", async () => {
    const res = await fetch(`${base}/health`);
    expect(await res.json()).toEqual({ ok: true });
  });

  it("accepts an order with 202 and puts one keyed message on the topic", async () => {
    const r = await post("/orders", { customerId: "cust_9", totalCents: 4200 });
    expect(r.status).toBe(202);
    const orderId = r.body.orderId as string;
    const onTopic = (await readTopic(cfg, topicsFor(cfg).events)).filter((m) => m.key === orderId);
    expect(onTopic).toHaveLength(1);
    expect(onTopic[0]?.headers["message-id"]).toBe(`${orderId}:created`);
    expect(onTopic[0]?.headers["event-type"]).toBe("order.created");
    expect(JSON.parse(onTopic[0]?.value ?? "{}")).toMatchObject({ orderId, customerId: "cust_9", totalCents: 4200 });
  });

  it("rejects a missing customer with 400 and publishes nothing", async () => {
    const before = (await readTopic(cfg, topicsFor(cfg).events)).length;
    const r = await post("/orders", { totalCents: 100 });
    expect(r.status).toBe(400);
    expect(String(r.body.message)).toMatch(/customerId/);
    expect((await readTopic(cfg, topicsFor(cfg).events)).length).toBe(before);
  });

  it("rejects a fractional total", async () => {
    expect((await post("/orders", { customerId: "c", totalCents: 10.5 })).status).toBe(400);
  });

  it("rejects an empty body", async () => {
    const res = await fetch(`${base}/orders`, { method: "POST" });
    expect(res.status).toBe(400);
  });

  it("gives the same order id for the same Idempotency-Key", async () => {
    const a = await post("/orders", { customerId: "c", totalCents: 1 }, { "idempotency-key": `${RUN}k-123` });
    const b = await post("/orders", { customerId: "c", totalCents: 1 }, { "idempotency-key": `${RUN}k-123` });
    const c = await post("/orders", { customerId: "c", totalCents: 1 }, { "idempotency-key": `${RUN}k-124` });
    expect(a.body.orderId).toBe(b.body.orderId);
    expect(a.body.orderId).not.toBe(c.body.orderId);
  });

  it("refuses order.created through the events endpoint and unknown types", async () => {
    expect((await post("/orders/o1/events", { type: "order.created" })).status).toBe(400);
    expect((await post("/orders/o1/events", { type: "nope" })).status).toBe(400);
  });

  it("returns 404 for an order nobody has applied", async () => {
    const res = await fetch(`${base}/orders/ord_missing`);
    expect(res.status).toBe(404);
  });
});

describe("API and consumer together", () => {
  let consumer: Running;
  beforeAll(async () => {
    consumer = await startConsumer(cfg);
  });
  afterAll(async () => {
    await consumer.stop();
  });

  it("an order created over HTTP becomes a readable row, and follow-up events move it", async () => {
    const r = await post("/orders", { customerId: "cust_1", totalCents: 999 });
    const id = r.body.orderId as string;
    await waitFor(async () => (await ordersStatus(id)) === "created", 30000, "created");
    await post(`/orders/${id}/events`, { type: "order.paid" });
    await post(`/orders/${id}/events`, { type: "order.shipped" });
    await waitFor(async () => (await ordersStatus(id)) === "shipped", 30000, "shipped");
    const res = await fetch(`${base}/orders/${id}`);
    expect(await res.json()).toMatchObject({ orderId: id, status: "shipped", totalCents: 999, version: 3 });
  });

  it("a retried request with the same Idempotency-Key is applied once", async () => {
    const key = { "idempotency-key": `${RUN}once-please` };
    const a = await post("/orders", { customerId: "c", totalCents: 5 }, key);
    await post("/orders", { customerId: "c", totalCents: 5 }, key);
    await post("/orders", { customerId: "c", totalCents: 5 }, key);
    const id = a.body.orderId as string;
    await waitFor(async () => (await ordersStatus(id)) === "created", 30000, "created");
    await waitFor(() => consumer.svc.stats.duplicates >= 2, 30000, "two duplicates seen");
    const res = await fetch(`${base}/orders/${id}`);
    expect(await res.json()).toMatchObject({ version: 1 });
  });
});
