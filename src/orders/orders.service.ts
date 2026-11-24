import { createHash, randomUUID } from "node:crypto";
import { Inject, Injectable } from "@nestjs/common";
import { CONFIG, topicsFor, type Config } from "../config.ts";
import { Db } from "../db.ts";
import { Publisher } from "../kafka.ts";
import { EVENT_TYPES, parseEvent, PermanentError, type EventType, type Status } from "../messages.ts";

export interface Accepted {
  orderId: string;
  messageId: string;
}

export interface OrderRow {
  orderId: string;
  customerId: string;
  status: Status;
  totalCents: number;
  version: number;
}

function digest(s: string): string {
  return createHash("sha256").update(s).digest("hex");
}

@Injectable()
export class OrdersService {
  constructor(
    @Inject(CONFIG) private readonly cfg: Config,
    @Inject(Publisher) private readonly publisher: Publisher,
    @Inject(Db) private readonly db: Db,
  ) {}

  /**
   * With an Idempotency-Key the order id and the message id are both derived
   * from it, so a retried request publishes the same message again and the
   * consumer's dedupe table absorbs it. The API itself keeps no state.
   */
  async create(input: { customerId: unknown; totalCents: unknown }, idempotencyKey?: string): Promise<Accepted> {
    const orderId = idempotencyKey ? `ord_${digest(`order:${idempotencyKey}`).slice(0, 24)}` : `ord_${randomUUID()}`;
    const event = {
      orderId,
      type: "order.created",
      customerId: input.customerId,
      totalCents: input.totalCents,
      occurredAt: new Date().toISOString(),
    };
    const value = JSON.stringify(event);
    parseEvent(value);
    const messageId = `${orderId}:created`;
    await this.publish(orderId, messageId, "order.created", value);
    return { orderId, messageId };
  }

  async addEvent(orderId: string, type: unknown, idempotencyKey?: string): Promise<Accepted> {
    if (typeof type !== "string" || !(EVENT_TYPES as readonly string[]).includes(type) || type === "order.created") {
      throw new PermanentError(`type must be one of ${EVENT_TYPES.filter((t) => t !== "order.created").join(", ")}`);
    }
    const value = JSON.stringify({ orderId, type, occurredAt: new Date().toISOString() });
    parseEvent(value);
    const messageId = idempotencyKey ? `evt_${digest(`event:${orderId}:${idempotencyKey}`).slice(0, 24)}` : `evt_${randomUUID()}`;
    await this.publish(orderId, messageId, type as EventType, value);
    return { orderId, messageId };
  }

  async get(orderId: string): Promise<OrderRow | null> {
    const r = await this.db.pool.query(
      "select order_id, customer_id, status, total_cents, version from orders where order_id = $1",
      [orderId],
    );
    const row = r.rows[0];
    if (!row) return null;
    return {
      orderId: row.order_id,
      customerId: row.customer_id,
      status: row.status,
      totalCents: row.total_cents,
      version: row.version,
    };
  }

  private publish(orderId: string, messageId: string, type: EventType, value: string): Promise<void> {
    // The key is the order id, so one order's events share a partition and keep their order.
    return this.publisher.send(topicsFor(this.cfg).events, [
      { key: orderId, value, headers: { "message-id": messageId, "event-type": type } },
    ]);
  }
}
