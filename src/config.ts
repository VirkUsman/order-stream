export interface Config {
  brokers: string[];
  databaseUrl: string;
  /** Prepended to every topic name and to the consumer name. Tests give each run its own. */
  prefix: string;
  partitions: number;
  /** Total tries per message, the first one included. */
  maxAttempts: number;
  backoffBaseMs: number;
  backoffMaxMs: number;
  port: number;
}

export interface Topics {
  events: string;
  dlq: string;
}

export function topicsFor(cfg: Pick<Config, "prefix">): Topics {
  return {
    events: `${cfg.prefix}orders.events`,
    dlq: `${cfg.prefix}orders.events.dlq`,
  };
}

/** The dedupe table is keyed by this, so two different consumers never share a ledger. */
export function consumerNameFor(cfg: Pick<Config, "prefix">): string {
  return `${cfg.prefix}order-projector`;
}

function int(value: string | undefined, fallback: number, name: string): number {
  if (value === undefined || value === "") return fallback;
  const n = Number(value);
  if (!Number.isInteger(n) || n < 0) throw new Error(`${name} must be a non-negative integer, got "${value}"`);
  return n;
}

export function loadConfig(
  env: NodeJS.ProcessEnv = process.env,
  overrides: Partial<Config> = {},
): Config {
  const cfg: Config = {
    brokers: (env.KAFKA_BROKERS ?? "localhost:9092").split(",").map((s) => s.trim()).filter(Boolean),
    databaseUrl: env.DATABASE_URL ?? "postgres://postgres:postgres@localhost:5432/order_stream",
    prefix: env.TOPIC_PREFIX ?? "",
    partitions: int(env.PARTITIONS, 3, "PARTITIONS"),
    maxAttempts: int(env.MAX_ATTEMPTS, 4, "MAX_ATTEMPTS"),
    backoffBaseMs: int(env.BACKOFF_BASE_MS, 500, "BACKOFF_BASE_MS"),
    backoffMaxMs: int(env.BACKOFF_MAX_MS, 10000, "BACKOFF_MAX_MS"),
    port: int(env.PORT, 3000, "PORT"),
    ...overrides,
  };
  if (cfg.maxAttempts < 1) throw new Error("MAX_ATTEMPTS must be at least 1");
  if (cfg.partitions < 1) throw new Error("PARTITIONS must be at least 1");
  if (cfg.brokers.length === 0) throw new Error("KAFKA_BROKERS is empty");
  return cfg;
}

export const CONFIG = Symbol("CONFIG");
