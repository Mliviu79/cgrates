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
last money writes and the position together, and the holder applies those messages again. Redis can lose them
while the holder keeps running (Redis restarts, the holder does not), so the holder moves the position only from the
value it last wrote; when the stored position is older, it reloads the credit states and reads the stream again from
the stored position. Messages that break the
contract are kept in `<prefix>refused` and skipped; a message of a newer contract version waits for an upgraded
holder.

## Parent accounts

An account may name a parent account (any tenant, one level): each usage line is then charged to the account at
its card and to the parent at `wholesale_card_version`, each with its own key. Parents live in `<prefix>parent:*`.

## Billing methods and provider cost

A call reports its duration once per priced item: a `call_seconds` line for the platform (role `base`) and one for
each model it used (LLM, STT, TTS, realtime), each with the call's conversation seconds and priced at that model's
per-minute price on the card (card rows are per model). It also reports each provider's own usage (tokens,
characters, audio seconds, in whatever unit the provider bills). The account's `billing_method` (`minute`, the
default, or `usage`) says which of the two is charged; the entitlement carries it to the runtime, which stamps it on
the call at admission, and each usage line arrives with `bill` = `charge` or `rate`. A charged line paid with our key
(`key_owner` platform) takes money; every other line is only rated, so switching methods needs no new data and both
methods can be compared on real calls.

Provider cost: a provider usage line paid with our key is also priced at the `platform` tenant's cost cards (Prices
with `kind` cost, engine `GetCost`, nothing debited). The sender names no cost card: each cost card version is an
activation from its `effective_at` on one rating subject per model (`cost/<model>`), so the engine uses the card in
effect when the usage happened, and the charge names that version (`cost_card_version`). A model with no cost card
has no provider cost. The cost goes as `provider_cost` on the charge to the account that pays us: the account's own
charge, or for a reseller's customer the reseller's wholesale charge, so a reseller's tenant never carries our cost.
What was charged less the provider cost is the call's profit or loss.

## Included seconds and concurrency

`billing.in.allowance` grants an account included call seconds for some roles (a plan's included minutes) from
`starts_at` until `expires_at`, once per `allowance_id`. A charged `call_seconds` line paid with our key uses them
first, soonest to expire first: the covered part becomes a priced, unbilled charge (key `<line>/included`,
`included: true`) and the rest is charged as usual. Allowances and each line's covered amount live in
`<prefix>allowance:*`, `<prefix>allowances:*` and `<prefix>covered:*` (kept 90 days), so a replayed line uses what it
used the first time. An account's `concurrency` (its plan's lines plus extra lines) goes to the runtime with the
entitlement.

## Credit states

Each account is healthy, low or exhausted, from its balance plus credit limit less its calls' estimated cost (rate
stamped at answer times seconds, kept for `-settle-grace` after the end until the usage lines are charged). Low:
what is left would not cover one more `-grant-window` for each running call and one new call; healthy again at
`-recovery` times that. Exhausted: nothing left, or the account is not active. A child's state is the worse of its
own and its parent's. Each change is written to the `entitle` bucket (key `tenant.account`) and published on
`billing.out.state`; running calls get `{"v":1,"cmd":"grant-required"|"stop","reason":...}` on `call.<id>.cmd`. A
postpaid account is warned once at `-warn-at` of its credit limit. A child's calls also drain its parent at the
`wholesale_rate` stamped at admission.

Included seconds: a call answered (or granted) with `included_rate`, the part of its rate the account's included
seconds pay (the price of its covered call seconds), drains only the rest while the account's running allowances
last. An account with no money left but included seconds is low, not exhausted, so each call asks for a grant at
its own rates: a call the seconds pay in full is granted, one that also needs money is refused.

## Charge feed

Every applied charge is published on `billing.out.charge` (contract `Charge`: key, layer own/wholesale, line, call,
tenant, account, org, campaign, model, dimension, count, card version, cost, billed, provider cost). The key is the message id, so the
stream drops a resend within its duplicate window; a reader keeps one charge per key for any later replay. This is
the usage history: the holder stores no CDRs.

## Grants

The active holder answers `billing.grant` (request/reply): call time up to what the account and its parent can
still pay for, held from both until spent or released by a final `billing.grant.report`. A repeated request (same
call id and sequence) gets the same reply. Refusals: `insufficient_credit`, `suspended`, `invalid_request`. Grants
are holds, not money: the call's usage lines settle what it cost, so a grant lost in a Redis crash loses nothing.

## Stream and bucket

Created by the operator, not by the holder: stream `BILLING` with subjects `billing.in.>` (file storage, three
replicas in production), key-value bucket `billing_holder` with TTL equal to `-lease-ttl`, key-value bucket `entitle`, and a stream
capturing `billing.out.>` (state notices and charges).

## Tests

`go test ./billing/...`; with `-tags integration` also against a running engine (`BILLING_ENGINE`, gob on
`BILLING_ENGINE_GOB`), NATS with JetStream (`BILLING_NATS`) and the engine's Redis (`BILLING_REDIS`, database 11).
