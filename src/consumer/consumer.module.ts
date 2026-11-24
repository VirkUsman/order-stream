import { Module, type DynamicModule } from "@nestjs/common";
import { CONFIG, type Config } from "../config.ts";
import { Db } from "../db.ts";
import { Publisher } from "../kafka.ts";
import { ConsumerService, HOOKS, type Hooks } from "./consumer.service.ts";
import { OrderProcessor } from "./processor.ts";

@Module({})
export class ConsumerModule {
  static register(cfg: Config, hooks: Hooks | null = null): DynamicModule {
    return {
      module: ConsumerModule,
      providers: [
        { provide: CONFIG, useValue: cfg },
        { provide: HOOKS, useValue: hooks },
        Db,
        Publisher,
        OrderProcessor,
        ConsumerService,
      ],
      exports: [ConsumerService, Db, Publisher],
    };
  }
}
