import { Kafka, logLevel } from "kafkajs";
import pg from "pg";

export const TEST_PREFIX = "ostest.";

/**
 * A broker has a fixed room for partitions, set by its memory. Every test makes
 * its own topics, and nothing used to delete them, so after a few runs topic
 * creation failed with INVALID_PARTITIONS. Both ends of the run now clear
 * whatever carries the test prefix.
 */
async function dropTestTopics(brokers: string[]): Promise<void> {
  const admin = new Kafka({ brokers, logLevel: logLevel.NOTHING }).admin();
  await admin.connect();
  try {
    const stale = (await admin.listTopics()).filter((t) => t.startsWith(TEST_PREFIX));
    if (stale.length) await admin.deleteTopics({ topics: stale });
  } finally {
    await admin.disconnect();
  }
}

/** Fail in one line when the broker or Postgres is missing, instead of a wall of timeouts. */
export default async function setup(): Promise<() => Promise<void>> {
  const brokers = (process.env.KAFKA_BROKERS ?? "localhost:9092").split(",");
  const admin = new Kafka({ brokers, logLevel: logLevel.NOTHING, retry: { retries: 1 } }).admin();
  try {
    await admin.connect();
    await admin.listTopics();
  } catch {
    throw new Error(`No Kafka broker at ${brokers.join(",")}. Start one with docker compose up -d, or set KAFKA_BROKERS.`);
  } finally {
    await admin.disconnect().catch(() => undefined);
  }

  const url = process.env.DATABASE_URL ?? "postgres://postgres:postgres@localhost:5432/order_stream";
  const client = new pg.Client({ connectionString: url });
  try {
    await client.connect();
    await client.query("select 1");
  } catch {
    throw new Error("Postgres is not reachable. Set DATABASE_URL to a scratch database.");
  } finally {
    await client.end().catch(() => undefined);
  }

  await dropTestTopics(brokers);
  return () => dropTestTopics(brokers);
}
