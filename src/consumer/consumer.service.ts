import { Inject, Injectable, type OnApplicationShutdown } from "@nestjs/common";
import type { Consumer, EachMessagePayload, IHeaders } from "kafkajs";
import { CONFIG, consumerNameFor, topicsFor, type Config } from "../config.ts";
import { Db } from "../db.ts";
import { createKafka, ensureTopics, headerString, Publisher } from "../kafka.ts";
import { PermanentError } from "../messages.ts";
import { runWithRetry } from "../retry.ts";
import { OrderProcessor, type Outcome } from "./processor.ts";

export interface Stats {
  applied: number;
  duplicates: number;
  retries: number;
  deadLettered: number;
}

/** Test seams. Nothing here is read from the environment except by the CLI. */
export interface Hooks {
  /** Runs before every attempt. Throw to simulate a failing dependency. */
  beforeAttempt?: (messageId: string | undefined, attempt: number) => Promise<void> | void;
  /** Runs after the database commit and before the offset is committed. */
  afterCommit?: (messageId: string | undefined, outcome: Outcome) => Promise<void> | void;
  /** Replace the sleep between attempts. */
  sleep?: (ms: number) => Promise<void>;
}

export const HOOKS = Symbol("HOOKS");

const CHUNK_MS = 1000;

@Injectable()
export class ConsumerService implements OnApplicationShutdown {
  readonly stats: Stats = { applied: 0, duplicates: 0, retries: 0, deadLettered: 0 };
  private consumer: Consumer | undefined;
  private readonly hooks: Hooks;

  constructor(
    @Inject(CONFIG) private readonly cfg: Config,
    @Inject(Db) private readonly db: Db,
    @Inject(Publisher) private readonly publisher: Publisher,
    @Inject(OrderProcessor) private readonly processor: OrderProcessor,
    @Inject(HOOKS) hooks: Hooks | null,
  ) {
    this.hooks = hooks ?? {};
  }

  get groupId(): string {
    return consumerNameFor(this.cfg);
  }

  async start(): Promise<void> {
    await this.db.migrate();
    const kafka = createKafka(this.cfg, `${this.groupId}-${process.pid}`);
    await ensureTopics(kafka, this.cfg);
    const { events } = topicsFor(this.cfg);

    const consumer = kafka.consumer({
      groupId: this.groupId,
      sessionTimeout: 6000,
      heartbeatInterval: 1500,
      maxWaitTimeInMs: 200,
    });
    this.consumer = consumer;
    await consumer.connect();
    await consumer.subscribe({ topic: events, fromBeginning: true });
    // Offsets are committed after eachMessage resolves, one message at a time.
    await consumer.run({
      autoCommit: true,
      autoCommitThreshold: 1,
      partitionsConsumedConcurrently: 1,
      eachMessage: (p) => this.handle(p),
    });
  }

  async handle(p: EachMessagePayload): Promise<void> {
    const { message, topic, partition } = p;
    const messageId = headerString(message.headers?.["message-id"]);

    const result = await runWithRetry(
      async (attempt) => {
        await this.hooks.beforeAttempt?.(messageId, attempt);
        return this.processor.apply({ messageId, value: message.value });
      },
      {
        maxAttempts: this.cfg.maxAttempts,
        baseMs: this.cfg.backoffBaseMs,
        maxMs: this.cfg.backoffMaxMs,
        isPermanent: (e) => e instanceof PermanentError,
        onRetry: () => {
          this.stats.retries += 1;
        },
        // Sleep in chunks and heartbeat between them, or a long backoff
        // outlives the session timeout and the group rebalances mid-retry.
        sleep:
          this.hooks.sleep ??
          (async (ms) => {
            let left = ms;
            while (left > 0) {
              const step = Math.min(left, CHUNK_MS);
              await new Promise((r) => setTimeout(r, step));
              left -= step;
              await p.heartbeat();
            }
          }),
      },
    );

    if (result.ok) {
      if (result.value === "applied") this.stats.applied += 1;
      else this.stats.duplicates += 1;
      await this.hooks.afterCommit?.(messageId, result.value);
      return;
    }

    const headers: IHeaders = { ...message.headers };
    headers["dlq-original-topic"] = topic;
    headers["dlq-original-partition"] = String(partition);
    headers["dlq-original-offset"] = message.offset;
    headers["dlq-attempts"] = String(result.attempts);
    headers["dlq-reason"] = result.permanent ? "permanent" : "retries-exhausted";
    headers["dlq-error"] = result.error instanceof Error ? result.error.message : String(result.error);
    headers["dlq-failed-at"] = new Date().toISOString();

    // If this send fails the error propagates, the offset is not committed
    // and the message comes back. Better a second delivery than a lost one.
    await this.publisher.send(topicsFor(this.cfg).dlq, [
      { key: message.key?.toString() ?? "", value: message.value ?? Buffer.alloc(0), headers },
    ]);
    this.stats.deadLettered += 1;
  }

  async onApplicationShutdown(): Promise<void> {
    await this.stop();
  }

  async stop(): Promise<void> {
    const c = this.consumer;
    this.consumer = undefined;
    if (c) await c.disconnect();
  }
}
