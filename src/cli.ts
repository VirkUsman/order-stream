import "reflect-metadata";
import { NestFactory } from "@nestjs/core";
import { parseReplayArgs } from "./args.ts";
import { loadConfig } from "./config.ts";
import { ConsumerModule } from "./consumer/consumer.module.ts";
import { ConsumerService, type Hooks } from "./consumer/consumer.service.ts";
import { replayDeadLetters } from "./replay/replay.ts";

/**
 * Fault switches for the crash tests. They are read here and nowhere else, so
 * the library code never looks at the environment.
 */
function hooksFromEnv(env: NodeJS.ProcessEnv): Hooks | null {
  const slow = Number(env.CONSUMER_SLOW_MS ?? 0);
  const exitAfter = Number(env.CONSUMER_EXIT_AFTER_COMMITS ?? 0);
  if (!slow && !exitAfter) return null;
  let commits = 0;
  return {
    beforeAttempt: slow ? () => new Promise((r) => setTimeout(r, slow)) : undefined,
    afterCommit: exitAfter
      ? () => {
          commits += 1;
          // Die after the database commit and before the offset commit.
          if (commits >= exitAfter) process.kill(process.pid, "SIGKILL");
        }
      : undefined,
  };
}

async function main(): Promise<void> {
  const [cmd, ...rest] = process.argv.slice(2);
  const cfg = loadConfig();

  if (cmd === "consumer") {
    const app = await NestFactory.createApplicationContext(ConsumerModule.register(cfg, hooksFromEnv(process.env)), {
      logger: ["error", "warn"],
    });
    app.enableShutdownHooks();
    await app.get(ConsumerService).start();
    console.log(`consumer running, group ${app.get(ConsumerService).groupId}`);
    return;
  }

  if (cmd === "replay") {
    const report = await replayDeadLetters(cfg, parseReplayArgs(rest));
    console.log(JSON.stringify(report, null, 2));
    return;
  }

  console.error("usage: cli.js consumer | replay [--dry-run] [--id <message-id>] [--limit <n>]");
  process.exit(2);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
