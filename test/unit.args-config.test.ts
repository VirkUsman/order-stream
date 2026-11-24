import { describe, expect, it } from "vitest";
import { parseReplayArgs } from "../src/args.ts";
import { consumerNameFor, loadConfig, topicsFor } from "../src/config.ts";

describe("parseReplayArgs", () => {
  it("defaults to a real run of everything", () => {
    expect(parseReplayArgs([])).toEqual({ dryRun: false });
  });

  it("reads --dry-run, --id and --limit", () => {
    expect(parseReplayArgs(["--dry-run", "--id", "abc", "--limit", "5"])).toEqual({ dryRun: true, messageId: "abc", limit: 5 });
  });

  it("rejects a limit that is not a positive integer", () => {
    expect(() => parseReplayArgs(["--limit", "0"])).toThrow(/positive/);
    expect(() => parseReplayArgs(["--limit", "two"])).toThrow(/positive/);
  });

  it("rejects an unknown flag instead of ignoring it", () => {
    expect(() => parseReplayArgs(["--all"])).toThrow();
  });
});

describe("config", () => {
  it("uses defaults and splits the broker list", () => {
    const cfg = loadConfig({ KAFKA_BROKERS: "a:9092, b:9092" });
    expect(cfg.brokers).toEqual(["a:9092", "b:9092"]);
    expect(cfg.maxAttempts).toBe(4);
  });

  it("rejects a non numeric setting by name", () => {
    expect(() => loadConfig({ MAX_ATTEMPTS: "lots" })).toThrow(/MAX_ATTEMPTS/);
  });

  it("rejects zero attempts", () => {
    expect(() => loadConfig({ MAX_ATTEMPTS: "0" })).toThrow(/at least 1/);
  });

  it("prefixes topics and the consumer name together", () => {
    const cfg = loadConfig({}, { prefix: "x." });
    expect(topicsFor(cfg)).toEqual({ events: "x.orders.events", dlq: "x.orders.events.dlq" });
    expect(consumerNameFor(cfg)).toBe("x.order-projector");
  });
});
