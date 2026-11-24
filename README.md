# order-stream

_Built with AI assistance._

An orders API and an orders consumer joined by Kafka. The API publishes order
events, the consumer applies them to Postgres. The part worth reading is the
consumer: it can be handed the same message twice, a message it cannot parse,
a database that fails for two seconds, or a `kill -9` between the database
commit and the offset commit, and the orders table still ends up right.

NestJS 12, TypeScript in strict mode, Node 24, kafkajs, `pg`. The tests run
against a real Redpanda broker (Kafka API) and a real Postgres, not a mock.
74 tests, 9 files, about 63 seconds.

## What happens to a message

```
POST /orders ──> orders.events (keyed by order id) ──> consumer ──> Postgres
                                                          │
                                       fails, retries with backoff
                                                          │
                                       gives up ──> orders.events.dlq ──> replay
```

Every message carries a `message-id` header. The consumer does this for each
one, in one Postgres transaction:

1. `insert into processed_messages (consumer, message_id) ... on conflict do nothing`.
   If no row was inserted, the message was seen before. Skip it.
2. Lock the order row, check the state machine, write the change and one row to
   `order_events`.
3. Commit. Only then does kafkajs commit the offset.

Because the ledger row and the change commit together, a crash leaves both or
neither. A failed attempt rolls the ledger row back, so the retry is not
mistaken for a duplicate.

Failures split in two:

- **Permanent**: not JSON, wrong shape, no `message-id`, a transition that makes
  no sense (`order.shipped` for an unpaid order). Straight to the dead-letter
  topic on the first try.
- **Anything else**: retried in place with exponential backoff (base, 2x, 4x,
  capped), then dead-lettered after `MAX_ATTEMPTS`.

A dead letter keeps the original key, value and headers and adds
`dlq-original-topic`, `-partition`, `-offset`, `dlq-attempts`, `dlq-reason`
(`permanent` or `retries-exhausted`), `dlq-error` and `dlq-failed-at`.

`replay` reads the dead-letter topic and puts messages back on the topic they
came from with the same key and `message-id`. Running it twice is safe, because
anything that already went through is dropped by the ledger the second time.

## Layout

```
src/messages.ts             event parsing and the order state machine
src/retry.ts                backoff and the retry loop
src/db.ts                   schema, transaction helper
src/kafka.ts                idempotent producer, topic creation
src/orders/                 the HTTP side: create, add event, read
src/consumer/processor.ts   the dedupe-plus-apply transaction
src/consumer/consumer.service.ts   kafkajs loop, retry, dead-lettering
src/replay/replay.ts        read the DLQ, republish
src/cli.ts                  consumer | replay
test/                       74 tests, see below
```

## Behaviours, and the test that holds each one

| Behaviour | How the test proves it |
|---|---|
| A duplicate is applied once | The same message twice, 20 times as separate records, and 3 copies each across two consumers in one group on 4 partitions. Each order has exactly one `order_events` row, and the version does not move |
| The id is the identity | The same `message-id` on two different order ids applies only one of them |
| Failed attempts leave nothing behind | A handler that throws once. The retry applies, the duplicate count is 0, the ledger has 1 row |
| Backoff is real | With a 150 ms base the gaps between four attempts are at least 140, 290 and 590 ms |
| Poison goes to the DLQ without retries | Invalid JSON gives `dlq-attempts` 1 and 0 retries. A good message behind it on the same key is still applied |
| Exhausted retries go to the DLQ | A handler that always throws, 3 attempts, `dlq-attempts` 3, `retries-exhausted` |
| Order per key | 8 orders, 3 events each, interleaved across 3 partitions. Each order's applied events match send order. Again with 20 orders on 4 partitions |
| A retrying message holds its partition | One partition, the first message fails once. The second message waits behind it, so applied order is unchanged |
| Crash before the offset commit | A child process is `SIGKILL`ed by the consumer itself after the second Postgres commit. A new consumer gets message 2 again, drops it as a duplicate, applies message 3 |
| Crash in the middle of a slow message | A child process with a 400 ms delay per message is killed after some progress. A new one finishes. 6 orders, 6 rows |
| Three crashes in a row | Killed after every 3 commits, three times. 9 orders, each applied once |
| Replay | Dead letters go back, the order completes, headers keep `message-id` and lose `dlq-*`. `--dry-run`, `--id` and `--limit` work. Twice is safe. A message that is still invalid goes back to the DLQ instead of looping |

The crash tests run `dist-test/cli.js` as a separate process. They compile it
first.

## Run it

You need Node 22 or newer, Docker, and a Postgres.

    docker compose up -d
    export KAFKA_BROKERS=localhost:19092
    export DATABASE_URL=postgres://postgres:postgres@localhost:5433/order_stream
    npm ci
    npm test
    npm run build
    node dist/main.js                 # API on :3000, creates the tables
    node dist/cli.js consumer         # in another shell
    curl -XPOST localhost:3000/orders -H 'content-type: application/json' \
      -d '{"customerId":"c1","totalCents":1250}'
    node dist/cli.js replay --dry-run

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BROKERS` | `localhost:9092` | comma separated |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/order_stream` | |
| `TOPIC_PREFIX` | empty | goes in front of topic names and the consumer name |
| `PARTITIONS` | 3 | for the events topic, when it has to be created |
| `MAX_ATTEMPTS` | 4 | tries per message, the first included |
| `BACKOFF_BASE_MS`, `BACKOFF_MAX_MS` | 500, 10000 | retry delay |
| `PORT` | 3000 | API |

`POST /orders` takes an optional `Idempotency-Key`. The order id and message id
are derived from it, so a retried request publishes the same message again and
the ledger drops it. The API keeps no state of its own. `POST /orders/:id/events`
takes `{"type": "order.paid" | "order.shipped" | "order.cancelled"}`.
`GET /orders/:id` reads the projection and returns 404 until the consumer has
applied the order.

## What went wrong on the way

**The crash tests died on start.** I ran the consumer child with
`node --experimental-strip-types src/cli.ts`, as I did in another repo. Nest's
decorators are not erasable syntax, so Node refused the file and the child
exited at once. The tests now compile to `dist-test/` and run that.

**One test assumed an order across keys.** "Same message id on two orders"
expected the first order to be the one applied. Different keys sit on different
partitions, so either can arrive first. It now checks that exactly one exists.

**Redpanda ran out of partitions.** Each test creates its own topics and
nothing deleted them. After a few runs topic creation failed with
`INVALID_PARTITIONS: unable to create topic ... due to hardware constraints`,
a limit that comes from the broker's memory (1 GB here). Test topics now share
a prefix and are deleted before and after the run.

**Idempotency keys collided across runs.** A key always maps to the same order
id, and the orders table outlives a test run. The second run found the order
from the first and sent the "new" one to the DLQ as a second `order.created`.
The test keys now carry the run's prefix. (That the ledger is per consumer name
and the orders table is not is the correct behaviour and is why it showed up.)

## Where this stops being true

- **A retrying message blocks its partition.** Backoff happens in place so that
  order per key survives. With the defaults a message can hold its partition for
  about 3.5 seconds (500 + 1000 + 2000 ms) before it is dead-lettered. Retry
  topics would avoid that and would give up the ordering guarantee. I did not
  build them.
- **One broker, replication factor 1.** Nothing here was tried against a
  multi-broker cluster or a leader change.
- **The ledger only grows.** `processed_messages` is never pruned. A real
  deployment needs a retention rule that is longer than the topic's.
- **The API publishes straight to Kafka.** If Kafka is down, `POST /orders`
  fails. There is no outbox table behind it.
- **If sending to the DLQ fails, the message is redelivered.** That is on
  purpose, so nothing is lost, and it means a crash between the DLQ send and the
  offset commit can leave two copies in the DLQ. I did not test that case, and
  replay would handle it through the ledger.
- **A rebalance in the middle of a retry** is not tested. The backoff sleeps in
  one-second chunks and heartbeats between them, so it should survive, but
  "should" is all I have.
- **Replay holds the whole DLQ in memory** before filtering.
- kafkajs is lightly maintained. On Node 24 it prints a `TimeoutNegativeWarning`
  during the test run. I saw no failure from it and did not chase it.
- Tested on macOS with Redpanda v24.3.7 in Docker (Colima, arm64) and a local
  Postgres. The tests used a `docker run` with the same flags as
  `docker-compose.yml`, not the compose file itself. The CI workflow has not run
  yet. It starts Redpanda with a `docker run` step because a service container
  cannot pass the start flags Redpanda needs for its advertised address.

MIT licence.
