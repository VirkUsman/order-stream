import { describe, expect, it } from "vitest";
import { nextStatus, parseEvent, PermanentError } from "../src/messages.ts";

const base = { orderId: "o1", occurredAt: "2026-11-24T10:00:00Z" };
const created = { ...base, type: "order.created", customerId: "c1", totalCents: 500 };

describe("parseEvent", () => {
  it("accepts a well formed order.created", () => {
    expect(parseEvent(JSON.stringify(created))).toMatchObject({ orderId: "o1", customerId: "c1", totalCents: 500 });
  });

  it("accepts a bare follow-up event with no customer or total", () => {
    expect(parseEvent(JSON.stringify({ ...base, type: "order.paid" })).type).toBe("order.paid");
  });

  it("rejects bytes that are not JSON", () => {
    expect(() => parseEvent("{not json")).toThrow(PermanentError);
  });

  it("rejects JSON that is not an object", () => {
    expect(() => parseEvent("[1,2]")).toThrow(/not a JSON object/);
    expect(() => parseEvent("42")).toThrow(/not a JSON object/);
  });

  it("rejects a missing or oversized orderId", () => {
    expect(() => parseEvent(JSON.stringify({ ...created, orderId: "" }))).toThrow(/orderId/);
    expect(() => parseEvent(JSON.stringify({ ...created, orderId: "x".repeat(101) }))).toThrow(/orderId/);
  });

  it("rejects an unknown event type and names it", () => {
    expect(() => parseEvent(JSON.stringify({ ...base, type: "order.teleported" }))).toThrow(/order\.teleported/);
  });

  it("rejects a bad timestamp", () => {
    expect(() => parseEvent(JSON.stringify({ ...created, occurredAt: "yesterday-ish" }))).toThrow(/occurredAt/);
  });

  it("requires a customer and an integer total on order.created", () => {
    expect(() => parseEvent(JSON.stringify({ ...created, customerId: undefined }))).toThrow(/customerId/);
    expect(() => parseEvent(JSON.stringify({ ...created, totalCents: 9.5 }))).toThrow(/totalCents/);
    expect(() => parseEvent(JSON.stringify({ ...created, totalCents: -1 }))).toThrow(/totalCents/);
    expect(() => parseEvent(JSON.stringify({ ...created, totalCents: "500" }))).toThrow(/totalCents/);
  });
});

describe("nextStatus", () => {
  it("walks the happy path", () => {
    expect(nextStatus(null, "order.created")).toBe("created");
    expect(nextStatus("created", "order.paid")).toBe("paid");
    expect(nextStatus("paid", "order.shipped")).toBe("shipped");
  });

  it("allows cancelling before shipment, from created or paid", () => {
    expect(nextStatus("created", "order.cancelled")).toBe("cancelled");
    expect(nextStatus("paid", "order.cancelled")).toBe("cancelled");
  });

  it("refuses to ship an unpaid order", () => {
    expect(() => nextStatus("created", "order.shipped")).toThrow(PermanentError);
  });

  it("refuses anything after shipped or cancelled", () => {
    expect(() => nextStatus("shipped", "order.cancelled")).toThrow(/shipped/);
    expect(() => nextStatus("cancelled", "order.paid")).toThrow(/cancelled/);
  });

  it("refuses a follow-up for an order that was never created", () => {
    expect(() => nextStatus(null, "order.paid")).toThrow(/unknown/);
  });

  it("refuses a second order.created", () => {
    expect(() => nextStatus("created", "order.created")).toThrow(PermanentError);
  });
});
