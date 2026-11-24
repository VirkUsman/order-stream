import { Kafka, logLevel } from "kafkajs";
import pg from "pg";

/** Fail in one line when the broker or Postgres is missing, instead of a wall of timeouts. */
export default async function setup(): Promise<void> {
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
}
