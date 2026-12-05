# Billing holder

`cgr-billing` applies a JetStream stream of billing messages (`billing/contract`) to a `cgr-engine` running beside
it. One holder is active at a time under a NATS key-value lease; every message is applied idempotently, so a
replay or a short overlap of two holders charges nothing twice.

## Engine requirements

- DataDB on Redis (or MongoDB) with money records: usage and top-ups are written with their key in one step.
- `general.rounding_decimals` at least 9: the engine rounds each counted unit's cost. The holder checks it at start.
- CDRs are not stored by the holder's calls; the money records answer repeats.
- `billing/engine/cgrates.json` is a minimal engine config for tests.

## Positions and replay

After each message the holder stores the stream sequence it applied in the engine's Redis (`<prefix>position`).
Redis recovers its append-only file as a prefix of its writes, so with `appendfsync everysec` a crash loses the
last money writes and the position together, and the holder applies those messages again. Messages that break the
contract are kept in `<prefix>refused` and skipped; a message of a newer contract version waits for an upgraded
holder.

## Parent accounts

An account may name a parent account (any tenant, one level): each usage line is then charged to the account at
its card and to the parent at `wholesale_card_version`, each with its own key. Parents live in `<prefix>parent:*`.

## Stream and bucket

Created by the operator, not by the holder: stream `BILLING` with subjects `billing.in.>` (file storage, three
replicas in production), key-value bucket `billing_holder` with TTL equal to `-lease-ttl`.

## Tests

`go test ./billing/...`; with `-tags integration` also against a running engine (`BILLING_ENGINE`, gob on
`BILLING_ENGINE_GOB`), NATS with JetStream (`BILLING_NATS`) and the engine's Redis (`BILLING_REDIS`, database 11).
