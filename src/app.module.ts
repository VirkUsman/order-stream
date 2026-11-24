import { Module, type DynamicModule } from "@nestjs/common";
import { CONFIG, type Config } from "./config.ts";
import { Db } from "./db.ts";
import { Publisher } from "./kafka.ts";
import { OrdersController } from "./orders/orders.controller.ts";
import { OrdersService } from "./orders/orders.service.ts";

@Module({})
export class AppModule {
  static register(cfg: Config): DynamicModule {
    return {
      module: AppModule,
      controllers: [OrdersController],
      providers: [{ provide: CONFIG, useValue: cfg }, Db, Publisher, OrdersService],
    };
  }
}
