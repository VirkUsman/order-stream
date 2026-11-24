import { parseArgs } from "node:util";

export interface ReplayArgs {
  dryRun: boolean;
  /** Only replay dead letters carrying this message-id header. */
  messageId?: string;
  limit?: number;
}

export function parseReplayArgs(argv: string[]): ReplayArgs {
  const { values } = parseArgs({
    args: argv,
    options: {
      "dry-run": { type: "boolean", default: false },
      id: { type: "string" },
      limit: { type: "string" },
    },
    strict: true,
  });
  const out: ReplayArgs = { dryRun: values["dry-run"] === true };
  if (values.id !== undefined) {
    if (values.id.length === 0) throw new Error("--id needs a value");
    out.messageId = values.id;
  }
  if (values.limit !== undefined) {
    const n = Number(values.limit);
    if (!Number.isInteger(n) || n < 1) throw new Error("--limit must be a positive integer");
    out.limit = n;
  }
  return out;
}
