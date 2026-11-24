import { randomUUID } from "node:crypto";
import { NestFactory } from "@nestjs/core";
import { Kafka, logLevel, type IHeaders } from "kafkajs";
import pg from "pg";
import "reflect-metadata";
import { loadConfig, topicsFor, type Config } from "../src/config.ts";
import { ConsumerModule } from "../src/consumer/consumer.module.ts";
import { ConsumerService, type Hooks } from "../src/consumer/consumer.service.ts";
import { createKafka, ensureTopics } from "../src/kafka.ts";
import type { EventType } from "../src/messages.ts";

/** Every test gets its own topics and its own consumer name, so nothing leaks between them. */
export function testConfig(overrides: Partial<Config> = {}): Config {
  return loadConfig(process.env, {
    prefix: `ostest.${randomUUID().slice(0, 8)}.`,
    backoffBaseMs: 40,
    backoffMaxMs: 400,
    maxAttempts: 4,
    ...overrides,
  });
}

let pool: pg.Pool | undefined;
export function sql(): pg.Pool {
  pool ??= new pg.Pool({
    connectionString: process.env.DATABASE_URL ?? "postgres://postgres:postgres@localhost:5432/order_stream",
    max: 4,
  });
  return pool;
}
export async function closeSql(): Promise<void> {
  await pool?.end();
  pool = undefined;
}

export interface Running {
  svc: ConsumerService;
  stop: () => Promise<void>;
}

export async function startConsumer(cfg: Config, hooks: Hooks | null = null): Promise<Running> {
  const app = await NestFactory.createApplicationContext(ConsumerModule.register(cfg, hooks), { logger: false });
  const svc = app.get(ConsumerService);
  await svc.start();
  return {
    svc,
    stop: async () => {
      await svc.stop();
      await app.close();
    },
  };
}

export interface Raw {
  key: string;
  value: string | Buffer;
  headers?: IHeaders;
}

export async function produceRaw(cfg: Config, topic: string, messages: Raw[]): Promise<void> {
  const kafka = createKafka(cfg, "test-producer");
  await ensureTopics(kafka, cfg);
  const producer = kafka.producer();
  await producer.connect();
  try {
    await producer.send({ topic, messages });
  } finally {
    await producer.disconnect();
  }
}

export function evt(orderId: string, type: EventType, extra: Record<string, unknown> = {}): Raw {
  const body: Record<string, unknown> = { orderId, type, occurredAt: new Date().toISOString(), ...extra };
  if (type === "order.created") {
    body.customerId ??= "cust_1";
    body.totalCents ??= 1999;
  }
  return {
    key: orderId,
    value: JSON.stringify(body),
    headers: { "message-id": (extra.messageId as string | undefined) ?? `${orderId}:${type}` },
  };
}

export async function produceEvents(cfg: Config, messages: Raw[]): Promise<void> {
  await produceRaw(cfg, topicsFor(cfg).events, messages);
}

export interface Seen {
  partition: number;
  offset: string;
  key: string;
  value: string;
  headers: Record<string, string>;
}

/** Everything on a topic as it stands now. Reads with a throwaway group up to the current high watermarks. */
export async function readTopic(cfg: Config, topic: string): Promise<Seen[]> {
  const kafka = new Kafka({ brokers: cfg.brokers, logLevel: logLevel.NOTHING });
  const admin = kafka.admin();
  await admin.connect();
  const offsets = await admin.fetchTopicOffsets(topic);
  await admin.disconnect();
  const last = new Map<number, number>();
  for (const o of offsets) if (Number(o.high) > Number(o.low)) last.set(o.partition, Number(o.high) - 1);
  const out: Seen[] = [];
  if (last.size === 0) return out;

  const consumer = kafka.consumer({ groupId: `reader-${randomUUID()}`, sessionTimeout: 6000 });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  await new Promise<void>((resolve) => {
    const pending = new Set(last.keys());
    void consumer.run({
      eachMessage: async ({ partition, message }) => {
        const headers: Record<string, string> = {};
        for (const [k, v] of Object.entries(message.headers ?? {})) headers[k] = String(v);
        out.push({
          partition,
          offset: message.offset,
          key: message.key?.toString() ?? "",
          value: message.value?.toString() ?? "",
          headers,
        });
        if (Number(message.offset) >= (last.get(partition) ?? -1)) pending.delete(partition);
        if (pending.size === 0) resolve();
      },
    });
  });
  await consumer.disconnect();
  return out;
}

export async function waitFor(check: () => Promise<boolean> | boolean, ms = 30000, what = "condition"): Promise<void> {
  const end = Date.now() + ms;
  for (;;) {
    if (await check()) return;
    if (Date.now() > end) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 100));
  }
}

export async function eventsApplied(orderId: string): Promise<{ type: string; message_id: string }[]> {
  const r = await sql().query("select type, message_id from order_events where order_id = $1 order by id", [orderId]);
  return r.rows;
}

export async function ordersStatus(orderId: string): Promise<string | undefined> {
  const r = await sql().query("select status from orders where order_id = $1", [orderId]);
  return r.rows[0]?.status;
}

export async function ledgerSize(cfg: Config): Promise<number> {
  const r = await sql().query("select count(*)::int as n from processed_messages where consumer = $1", [`${cfg.prefix}order-projector`]);
  return r.rows[0].n;
}

export function oid(label: string): string {
  return `${label}_${randomUUID().slice(0, 8)}`;
}
