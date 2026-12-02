# ShelfSync

Sellers list the same stock on several sales channels, and each channel keeps its own count.
When one channel sells an item, the other channels can still show it as available and sell it too.
ShelfSync keeps one ledger of stock and pushes every change to every channel, so the counts agree.

## Run it

Start the stack (Postgres, Redis, the API, the order and push workers, and the simulated channels):

```sh
docker compose up -d --build
```

Run the end-to-end smoke test from the Mac. It resets the database, seeds SKUs across every channel,
places orders, cancels some, makes seller adjustments, waits for the system to go quiet and checks every count:

```sh
uv run python scripts/smoke.py
```

Add `--faults` to turn on duplicate webhook deliveries and lost responses on the simulators before the run.
It proves that deduplication and idempotent pushes hold end to end:

```sh
uv run python scripts/smoke.py --faults
```

Host ports: Postgres 5440, Redis 6390, API 8100, simulators 8111 to 8113.

## Run the tests

```sh
docker compose up -d postgres redis
uv run pytest -q
```

The tests use their own database, `shelfsync_test` (created automatically), and Redis database 15,
so they can run while the rest of the stack is up.

## How it fits together

```
 channel (sim)                       ShelfSync
 -------------                       ---------------------------------------------------------------
 order placed
   |  signed webhook
   +--------------------------------> webhook endpoint: verify HMAC, store inbound_event (deduped)
                                       |  200 returned fast
                                       v
                                     order worker: one transaction
                                       ledger (sku.on_hand, stock_movement, orders)
                                       + pending_delta for every other channel (the outbox)
                                       |
                                       v
                                     push worker: one lane per channel, rate limited
                                       batches pending_delta into push_batch (one key per batch)
   <-----------------------------------+ idempotent adjust (the batch id is the idempotency key)
 channel count now matches the ledger
```

Seller adjustments and cancellations follow the same path: the ledger changes first, then deltas
go out to the channels as idempotent batches.

## Not built yet

- Reconciler: order backfill and drift repair for listings that went out of step
- Shopify adapter (the MVP only talks to simulated channels)
- Replay harness and its strategies
- Load test
- Fault drills beyond the smoke test's `--faults` switch
