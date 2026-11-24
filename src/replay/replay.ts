import { randomUUID } from "node:crypto";
import type { IHeaders } from "kafkajs";
import { topicsFor, type Config } from "../config.ts";
import { createKafka, ensureTopics, headerString, Publisher } from "../kafka.ts";

export interface ReplayOptions {
  dryRun?: boolean;
  messageId?: string;
  limit?: number;
}

export interface ReplayReport {
  scanned: number;
  matched: number;
  replayed: number;
  /** Message ids that went back to the main topic (or would have, on a dry run). */
  ids: string[];
}

function plain(headers: IHeaders | undefined): IHeaders {
  const out: IHeaders = {};
  for (const [k, v] of Object.entries(headers ?? {})) {
    if (!k.startsWith("dlq-") && v !== undefined) out[k] = v;
  }
  return out;
}

/**
 * Reads the whole dead-letter topic as it stands now and puts the matching
 * messages back on the topic they came from, with the original key, value and
 * message-id. Running it twice is safe: a message that already went through is
 * dropped by the consumer's dedupe table the second time.
 */
export async function replayDeadLetters(cfg: Config, opts: ReplayOptions = {}): Promise<ReplayReport> {
  const kafka = createKafka(cfg, `${cfg.prefix}order-stream-replay`);
  await ensureTopics(kafka, cfg);
  const { dlq } = topicsFor(cfg);

  const admin = kafka.admin();
  await admin.connect();
  const offsets = await admin.fetchTopicOffsets(dlq);
  await admin.disconnect();

  const last = new Map<number, number>();
  for (const o of offsets) {
    if (Number(o.high) > Number(o.low)) last.set(o.partition, Number(o.high) - 1);
  }

  const found: { key: Buffer | null; value: Buffer | null; headers: IHeaders | undefined; offset: string; originalTopic: string }[] = [];
  let scanned = 0;

  if (last.size > 0) {
    // A fresh group every run, so this never depends on offsets left by an earlier run.
    const consumer = kafka.consumer({ groupId: `${cfg.prefix}order-stream-replay-${randomUUID()}`, sessionTimeout: 6000 });
    await consumer.connect();
    await consumer.subscribe({ topic: dlq, fromBeginning: true });
    await new Promise<void>((resolve, reject) => {
      const pending = new Set(last.keys());
      consumer
        .run({
          eachMessage: async ({ partition, message }) => {
            scanned += 1;
            found.push({
              key: message.key,
              value: message.value,
              headers: message.headers,
              offset: message.offset,
              originalTopic: headerString(message.headers?.["dlq-original-topic"]) ?? topicsFor(cfg).events,
            });
            if (Number(message.offset) >= (last.get(partition) ?? -1)) pending.delete(partition);
            if (pending.size === 0) resolve();
          },
        })
        .catch(reject);
    });
    await consumer.disconnect();
  }

  const matched = found
    .filter((m) => opts.messageId === undefined || headerString(m.headers?.["message-id"]) === opts.messageId)
    .slice(0, opts.limit ?? Infinity);

  const report: ReplayReport = { scanned, matched: matched.length, replayed: 0, ids: [] };
  const publisher = new Publisher(cfg);
  try {
    for (const m of matched) {
      report.ids.push(headerString(m.headers?.["message-id"]) ?? "");
      if (opts.dryRun) continue;
      await publisher.send(m.originalTopic, [
        {
          key: m.key?.toString() ?? "",
          value: m.value ?? Buffer.alloc(0),
          headers: { ...plain(m.headers), "replayed-at": new Date().toISOString(), "replayed-from-dlq-offset": m.offset },
        },
      ]);
      report.replayed += 1;
    }
  } finally {
    await publisher.close();
  }
  return report;
}
