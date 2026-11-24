import { Inject, Injectable, type OnApplicationShutdown } from "@nestjs/common";
import pg from "pg";
import { CONFIG, type Config } from "./config.ts";

export const SCHEMA = `
create table if not exists orders (
  order_id     text primary key,
  customer_id  text not null,
  status       text not null,
  total_cents  integer not null,
  version      integer not null default 0,
  updated_at   timestamptz not null default now()
);

-- One row per event actually applied, in the order it was applied.
create table if not exists order_events (
  id          bigserial primary key,
  order_id    text not null,
  type        text not null,
  message_id  text not null,
  applied_at  timestamptz not null default now()
);
create index if not exists order_events_order_idx on order_events (order_id, id);

-- The dedupe ledger. Written in the same transaction as the change it guards.
create table if not exists processed_messages (
  consumer      text not null,
  message_id    text not null,
  processed_at  timestamptz not null default now(),
  primary key (consumer, message_id)
);
`;

@Injectable()
export class Db implements OnApplicationShutdown {
  readonly pool: pg.Pool;

  constructor(@Inject(CONFIG) cfg: Config) {
    this.pool = new pg.Pool({ connectionString: cfg.databaseUrl, max: 10 });
  }

  async migrate(): Promise<void> {
    // Two processes starting together can race on create-if-not-exists.
    const client = await this.pool.connect();
    try {
      await client.query("select pg_advisory_lock(727001)");
      await client.query(SCHEMA);
      await client.query("select pg_advisory_unlock(727001)");
    } finally {
      client.release();
    }
  }

  async tx<T>(fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query("begin");
      const out = await fn(client);
      await client.query("commit");
      return out;
    } catch (err) {
      await client.query("rollback").catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }
  }

  async onApplicationShutdown(): Promise<void> {
    await this.close();
  }

  async close(): Promise<void> {
    if (!this.pool.ended) await this.pool.end();
  }
}
