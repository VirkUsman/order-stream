import {
  BadRequestException,
  Body,
  Controller,
  Get,
  Headers,
  HttpCode,
  Inject,
  NotFoundException,
  Param,
  Post,
} from "@nestjs/common";
import { PermanentError } from "../messages.ts";
import { OrdersService, type Accepted, type OrderRow } from "./orders.service.ts";

function bad<T>(fn: () => Promise<T>): Promise<T> {
  return fn().catch((e: unknown) => {
    if (e instanceof PermanentError) throw new BadRequestException(e.message);
    throw e;
  });
}

@Controller()
export class OrdersController {
  constructor(@Inject(OrdersService) private readonly orders: OrdersService) {}

  @Get("health")
  health(): { ok: true } {
    return { ok: true };
  }

  @Post("orders")
  @HttpCode(202)
  create(
    @Body() body: { customerId?: unknown; totalCents?: unknown } | undefined,
    @Headers("idempotency-key") key?: string,
  ): Promise<Accepted> {
    return bad(() => this.orders.create({ customerId: body?.customerId, totalCents: body?.totalCents }, key));
  }

  @Post("orders/:id/events")
  @HttpCode(202)
  event(
    @Param("id") id: string,
    @Body() body: { type?: unknown } | undefined,
    @Headers("idempotency-key") key?: string,
  ): Promise<Accepted> {
    return bad(() => this.orders.addEvent(id, body?.type, key));
  }

  @Get("orders/:id")
  async get(@Param("id") id: string): Promise<OrderRow> {
    const order = await this.orders.get(id);
    if (!order) throw new NotFoundException("no such order, or the consumer has not applied it yet");
    return order;
  }
}
