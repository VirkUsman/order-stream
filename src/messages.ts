export const EVENT_TYPES = ["order.created", "order.paid", "order.shipped", "order.cancelled"] as const;
export type EventType = (typeof EVENT_TYPES)[number];

export type Status = "created" | "paid" | "shipped" | "cancelled";

export interface OrderEvent {
  orderId: string;
  type: EventType;
  /** Only on order.created. */
  customerId?: string;
  totalCents?: number;
  occurredAt: string;
}

/**
 * A failure that a retry cannot fix: bad bytes, a bad shape, a transition that
 * makes no sense. These go to the dead-letter topic on the first try.
 */
export class PermanentError extends Error {
  override readonly name = "PermanentError";
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

export function parseEvent(raw: Buffer | string): OrderEvent {
  let data: unknown;
  try {
    data = JSON.parse(raw.toString());
  } catch {
    throw new PermanentError("payload is not valid JSON");
  }
  if (!isRecord(data)) throw new PermanentError("payload is not a JSON object");

  const { orderId, type, customerId, totalCents, occurredAt } = data;
  if (typeof orderId !== "string" || orderId.length === 0 || orderId.length > 100) {
    throw new PermanentError("orderId must be a non-empty string of at most 100 characters");
  }
  if (typeof type !== "string" || !(EVENT_TYPES as readonly string[]).includes(type)) {
    throw new PermanentError(`unknown event type: ${String(type)}`);
  }
  if (typeof occurredAt !== "string" || Number.isNaN(Date.parse(occurredAt))) {
    throw new PermanentError("occurredAt must be an ISO timestamp");
  }
  const event: OrderEvent = { orderId, type: type as EventType, occurredAt };
  if (type === "order.created") {
    if (typeof customerId !== "string" || customerId.length === 0) {
      throw new PermanentError("order.created needs a customerId");
    }
    if (typeof totalCents !== "number" || !Number.isInteger(totalCents) || totalCents < 0) {
      throw new PermanentError("order.created needs totalCents as a non-negative integer");
    }
    event.customerId = customerId;
    event.totalCents = totalCents;
  }
  return event;
}

const TRANSITIONS: Record<EventType, { from: (Status | null)[]; to: Status }> = {
  "order.created": { from: [null], to: "created" },
  "order.paid": { from: ["created"], to: "paid" },
  "order.shipped": { from: ["paid"], to: "shipped" },
  "order.cancelled": { from: ["created", "paid"], to: "cancelled" },
};

export function nextStatus(current: Status | null, type: EventType): Status {
  const rule = TRANSITIONS[type];
  if (!rule.from.includes(current)) {
    throw new PermanentError(`${type} is not allowed when the order is ${current ?? "unknown"}`);
  }
  return rule.to;
}
