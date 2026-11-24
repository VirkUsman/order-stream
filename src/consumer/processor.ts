import { Inject, Injectable } from "@nestjs/common";
import { CONFIG, consumerNameFor, type Config } from "../config.ts";
import { Db } from "../db.ts";
import { nextStatus, parseEvent, PermanentError, type Status } from "../messages.ts";

export type Outcome = "applied" | "duplicate";

export interface Delivery {
  messageId: string | undefined;
  value: Buffer | null;
}

/**
 * Applies one event to the orders table. The dedupe row and the change commit
 * together, so a crash can leave neither or both, never one.
 */
@Injectable()
export class OrderProcessor {
  private readonly consumer: string;

  constructor(
    @Inject(Db) private readonly db: Db,
    @Inject(CONFIG) cfg: Config,
  ) {
    this.consumer = consumerNameFor(cfg);
  }

  async apply(msg: Delivery): Promise<Outcome> {
    if (!msg.messageId) throw new PermanentError("message has no message-id header");
    if (!msg.value) throw new PermanentError("message has no value");
    const event = parseEvent(msg.value);
    const messageId = msg.messageId;

    return this.db.tx(async (c) => {
      const seen = await c.query(
        "insert into processed_messages (consumer, message_id) values ($1, $2) on conflict do nothing",
        [this.consumer, messageId],
      );
      if (seen.rowCount === 0) return "duplicate";

      // Lock the row so two consumers handling the same order cannot interleave.
      const cur = await c.query<{ status: Status; version: number }>(
        "select status, version from orders where order_id = $1 for update",
        [event.orderId],
      );
      const current = cur.rows[0]?.status ?? null;
      const next = nextStatus(current, event.type);

      if (current === null) {
        await c.query(
          "insert into orders (order_id, customer_id, status, total_cents, version) values ($1, $2, $3, $4, 1)",
          [event.orderId, event.customerId, next, event.totalCents],
        );
      } else {
        await c.query(
          "update orders set status = $2, version = version + 1, updated_at = now() where order_id = $1",
          [event.orderId, next],
        );
      }
      await c.query("insert into order_events (order_id, type, message_id) values ($1, $2, $3)", [
        event.orderId,
        event.type,
        messageId,
      ]);
      return "applied";
    });
  }
}
