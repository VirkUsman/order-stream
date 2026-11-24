import { Inject, Injectable, type OnApplicationShutdown } from "@nestjs/common";
import { Kafka, logLevel, type IHeaders, type Producer } from "kafkajs";
import { CONFIG, topicsFor, type Config } from "./config.ts";

export function createKafka(cfg: Config, clientId: string): Kafka {
  return new Kafka({
    clientId,
    brokers: cfg.brokers,
    logLevel: logLevel.NOTHING,
    retry: { retries: 8, initialRetryTime: 200 },
  });
}

export async function ensureTopics(kafka: Kafka, cfg: Config): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const t = topicsFor(cfg);
    await admin.createTopics({
      waitForLeaders: true,
      topics: [
        { topic: t.events, numPartitions: cfg.partitions, replicationFactor: 1 },
        { topic: t.dlq, numPartitions: 1, replicationFactor: 1 },
      ],
    });
  } finally {
    await admin.disconnect();
  }
}

export interface Outgoing {
  key: string;
  value: Buffer | string;
  headers?: IHeaders;
}

@Injectable()
export class Publisher implements OnApplicationShutdown {
  private producer: Producer | undefined;
  private connecting: Promise<Producer> | undefined;

  constructor(@Inject(CONFIG) private readonly cfg: Config) {}

  private connect(): Promise<Producer> {
    this.connecting ??= (async () => {
      const kafka = createKafka(this.cfg, `${this.cfg.prefix}order-stream-producer`);
      await ensureTopics(kafka, this.cfg);
      // Idempotent producer: a broker-side retry cannot write a message twice.
      const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
      await producer.connect();
      this.producer = producer;
      return producer;
    })();
    return this.connecting;
  }

  async send(topic: string, messages: Outgoing[]): Promise<void> {
    const producer = await this.connect();
    await producer.send({ topic, acks: -1, messages });
  }

  async onApplicationShutdown(): Promise<void> {
    await this.close();
  }

  async close(): Promise<void> {
    const p = this.producer;
    this.producer = undefined;
    this.connecting = undefined;
    if (p) await p.disconnect();
  }
}

export function headerString(h: Buffer | string | (Buffer | string)[] | undefined): string | undefined {
  if (h === undefined) return undefined;
  const one = Array.isArray(h) ? h[0] : h;
  return one === undefined ? undefined : one.toString();
}
