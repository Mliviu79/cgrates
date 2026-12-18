# Billing holder

`cgr-billing` applies a JetStream stream of billing messages (`billing/contract`) to a `cgr-engine` running beside
it. One holder is active at a time under a NATS key-value lease; every message is applied idempotently, so a
replay or a short overlap of two holders charges nothing twice.

## Foundation: billing independence

This is the foundation of the billing engine, billing-api and billing-admin. Every
change is checked against it.

- Billing is an independent service for charging AI calls: minutes, tokens, models, concurrency and the
  capabilities a call uses. It serves several platforms and resellers.
- Billing knows the AI-call domain in full and knows nothing about how a consumer organises users, configuration or
  screens around calls.
- Nothing is added to Billing that only one consumer's application needs.
- Admission boundary (owner's ruling, 2026-12-17): Billing authorizes each call. It counts an account's lines (plan
  lines, then burst lines) through the engine's ResourceS and refuses a call when they are full or its credit cannot
  cover it. The consumer's runtime asks before it admits a call and may still refuse it for its own reasons. The
  engine charges burst seconds.
- Concept admission test: a concept belongs in Billing if any platform selling AI calls on this engine would need it
  and the engine or the invoice acts on it.

Existing code is evidence of what exists, not of where a responsibility belongs.

## Engine requirements

- DataDB on Redis (or MongoDB) with money records: usage and credits are written with their key in one step.
- `general.rounding_decimals` from 0 to 9: the holder reads it at start and keeps amounts to it; the engine refuses an
  amount finer (`INVALID_AMOUNT`). billing-api's `BILLING_API_CREDIT_DECIMALS` must be the same: the holder asks
  billing-api for it (`billing.decimals`) at start and stops on a mismatch; unanswered, it starts, warns, and keeps
  asking every 10 s. A top-up or withdrawal of other decimals is refused and told (`credit_refused` notice): billing-api
  counts it for nothing.
- ResourceS (`resources.enabled`, with `*allMatched`) when the holder counts lines (`-count-lines`, as production):
  each account's lines and plan lines are two resource profiles in tenant `billing.lines`, which Authorize claims by
  id (`*rsProfileIDs`); a claim naming a resource that is not there is refused (`lines_unconfigured`). Without
  `-count-lines` the holder does not answer `billing.authorize`.
- `APIerSv1.DebitAmount` (this fork): takes an amount the holder priced, once per charge key, from the account's
  monetary balances in spending order, below zero on the default balance, counting units and running the account's
  action triggers after the debit is stored (and again when the same charge is asked again, for a trigger a crash
  left unrun).
- The engine stores no CDR of an amount debit: the rated records are the holder's (published with each message's
  outcome and kept by the rated record writer, see "Charge feed"). The DataDB's money records, not stored CDRs, decide what was charged: a CDR that
  fails to store refunds nothing (the retry is answered from the money record). Upstream refunds, which on Redis +
  Postgres loses the charge.
- Money records are keyed by the request's id and hold the hash of its content: the same request again is answered
  from its record, and a request that reuses an id with other content is refused (`ID_REUSED`), neither charged
  again nor answered as the first. A debit's or refund's id is its account, method, session run (CgrID, RunID) and
  its offset into the run; its content the subject, category, destination, type, length, usage and increments. No
  clock time is in either, so a line sent again in a later second is answered from its record. A top-up's or withdrawal's
  id is its key; its content the account, balance and amount. The holder refuses such a line and keeps it.
- `data_db.opts.redisMoneyRecordTTL`: how long a money record is kept (`0` for good). It must outlive every way a
  message can come back (the stream's max age, or `-replay-horizon` for restored backups and kept refusals applied
  by hand) by `-retention-margin` (14 days); the holder refuses to start otherwise. Production keeps 44 days, for a
  stream that keeps 30.
- `billing/engine/cgrates.json` is a minimal engine config for tests.

## Positions and replay

After each message the holder stores the stream sequence it applied in the engine's Redis (`<prefix>position`).
Redis recovers its append-only file as a prefix of its writes, so with `appendfsync everysec` a crash loses the
last credit writes and the position together, and the holder applies those messages again. Redis can lose them
while the holder keeps running (Redis restarts, the holder does not), so the holder moves the position only from the
value it last wrote; when the stored position is older, it reloads the credit states and reads the stream again from
the stored position. When the message after the stored position is gone from the stream (Redis came back without
the position of messages applied long ago, or the stream dropped messages never applied), the holder stops
(`ErrStreamGap`) rather than skip them; `-accept-gap` lets an operator who has looked go on. Messages that break the
contract are kept in `<prefix>refused` and skipped; a message of a newer contract version waits for an upgraded
holder.

## Parent accounts

An account may name a parent account (any tenant, one level): each usage line is then charged to the account at
its card and to the parent at `wholesale_card_version`, each with its own key. Parents live in `<prefix>parent:*`.
A call's lines go to the parent its stamp names (the account's parent when the call was answered): a line of a call
made while the account was linked charges that parent however late it comes, after the link ended too, and a call
answered before a link charges no parent. Stamps made before they named the parent and that carry a wholesale card
take the account's parent when the line is applied.

## Billing methods and provider cost

A call reports its duration once (dimension `call_seconds`, role `base`, at the seller's own model, named as the
seller likes) and its usage per model
(tokens, characters, audio seconds, in whatever unit each provider bills). A model's card rows hold its usage prices
and its per-minute price (dimension `call_seconds`). The account's `billing_method`, kept by the holder from the
account message (`minute`, the default, or `usage`), decides what takes credits. The duration at the seller's own
per-minute price is the call's base and is taken under either method, and so is every other line of role `base`: a transfer that reached its destination (`transfer`, count 1) and the length of the call's stored
recording (`recording_seconds`), each at the card's row for it (none: nothing taken). On top of the base:

- minute: the duration at the per-minute price of each model the call's usage names (key
  `<duration line>/<role>/<model>`, once per call and model, whichever line arrives first: the holder joins them in
  `<prefix>call:<call id>`). The usage lines are only priced.
- usage: each usage line at its usage price; the models' per-minute items are only priced.

Both are priced either way, so switching methods needs no new data and both can be compared on real calls. A model
the card has no per-minute row for (a carrier's seconds, say) adds nothing per minute. Only lines paid with the seller's
key (`key_owner` seller) take credits; a child tenant's customer's lines are charged to the parent at its own method.

Provider cost: a usage line paid with the seller's key carries what the provider bills the seller for it: the base price of the
provider's model on the call's sheet (below), from the system of record's model catalogue, nothing debited. The charge
names when that base price took effect (`cost_from`). A dimension with no base price has no provider cost. The cost
goes as `provider_cost` on the charge to the topmost payer: the account's own charge, or for a child tenant's
customer the parent's wholesale charge, so a child tenant never carries its parent's cost. What was charged less the
provider cost is the call's profit or loss.

## Sheets: a call's prices, asked for when needed

The holder holds no price cards. When a call first needs the prices of a model at a card (its first line of that
provider and model, or its rate estimate), the holder asks the system of record on `billing.prices.sheet`
(request/reply, `contract.SheetRequest` -> `contract.Sheet`) for that one model as the prices stood when the call was
answered, so a call keeps the prices it started with. A sheet lists the card's price per dimension and the provider's
base cost per dimension. The holder keeps the sheet (`<prefix>sheet:<id>`, the id made from everything it holds)
and records which sheet the call uses (`<prefix>sheets:<call id>`, kept as long as the call's lines). Calls whose
models cost the same share one sheet. The engine prices nothing: no sheet is loaded into it. A dimension a sheet does not price moves no credits and publishes a `usage_unpriced` notice (line, provider, model,
dimension, reason) after the message is applied, so the gap is seen instead of silently free. No answer is retried;
an answer naming an error (an unknown card) refuses the line.

## Whose account a call is charged to

The input stream is billing's own: only the system of record (billing-api) writes to it. Producers of usage never
reach the stream; they send their events to billing-api, which checks each one (the tenant's API key, the account,
the tenant every id belongs to) before it is written here. The holder therefore applies what the stream carries and
checks no producer credential of its own. Call and line ids reach the holder already made unique across tenants.

## Amounts: what each line takes

The holder decides what a line costs; the engine only takes it. A billed charge is one `APIerSv1.DebitAmount` of its
amount under its charge key, the line's dimension its category, at the time the line was first applied; a replay is
answered from its money record. A charge that only prices (the tenant's own key, or a billing method under which the
line takes no credits) asks nothing of the engine; the holder makes its rated record.

A line is charged the change it makes to a running total, rounded once to the engine's decimals (six in production),
so a measured quantity costs the same however it is split into lines:

- a unit row: over the call (per payer, row and whether its lines take credits), each counted unit the call started at
  the price per unit units. 60 one-second lines at 0.13 a minute take 0.13, as one 60-second line does.
- a tiered row: over its accumulation (call, cycle or account), as the row's charge model says.
- the provider cost of a line: over the call, at the exact count, the same way.

What each charge took (`<prefix>accrual:<charge key>`) is kept with the hash of the line it charged: a replay of the
same line is charged what it was the first time, and another line under the same id is refused (`ID_REUSED`) before
anything is priced, charged or counted. It belongs to the line's call and moves to the archive with it.

## A call's evidence: Redis while busy, then the archive

A line may come any time after its call: billing accounts for every legitimate late line, with no window. What
prices a call is its hash of lines (`<prefix>call:<call id>`), its stamp (`<prefix>stamp:<call id>`), its sheets
(`<prefix>sheets:<call id>`), when each line was first applied (`<prefix>applied:<call id>`), its per-call tier
counts and what each of its lines accrued (both listed in `<prefix>callkeys:<call id>`). Redis keeps them while the call may still be busy: every message of a
call lists it in `<prefix>touched` by when. With an archive (`CGR_BILLING_ARCHIVE_URL`, the engine's own Postgres),
a call untouched for `-archive-window` (72 hours by default) moves to the table `billing_calls`, saved before its keys
go, a sweep every 10 seconds of at most `-archive-batch` calls, between messages. A call whose lines wait for its
answer stays. A message of an archived call brings its evidence back first, then applies as it would have. The
window only says how long a call stays in memory; it is no limit on late lines. Sheets themselves
(`<prefix>sheet:<id>`) are kept once per content, shared by every call priced at them, and stay in Redis.

The first holder with an archive lists the calls already in Redis once, as touched at its start (`<prefix>archive_indexed`
marks it done). Without an archive every call stays in Redis, about 20 KB a priced call with its money records.

## Postgres

The engine's StorDB (database `cgrates`, `BILLING_POSTGRES_HOST`, `_USER`, `_PASSWORD`) is made once before the
engine first starts by `cgr-billing -prepare-stordb /usr/share/cgrates/postgres` (an init container beside the
engine), at `CGR_BILLING_ARCHIVE_URL`: from the files the image keeps there, `create_cdrs_tables.sql`,
`create_tariffplan_tables.sql` (it holds the versions table the engine checks), then `postgres.sql` (costs to nine
decimals, prices to twelve, the archive table), and the schema's versions as the engine checks them. A StorDB that
has its versions table is left as it is: the stock files drop their tables before making them. The holder reaches the
same database through `CGR_BILLING_ARCHIVE_URL`.

## Stamps: which card prices a call

A call's price time is its answer, whatever order its messages arrive in. Only its answer (`call.answered`) fixes its
stamp (`<prefix>stamp:<call id>`), at `answered_at`: the account's card and, for a
reseller's customer, the parent's, with the per-second rates its credit states count. A sender may name them
(`card_version`, `wholesale_card_version`, `rate`, `wholesale_rate`); what it leaves empty comes from the card each
account is on (the account message's `card_version`) and, for a rate, from that card's per-minute prices (dimension
`call_seconds`): the row of each model in the answer's or grant's `models` (the models the call uses, the seller's
own model of its base items among them), each from its sheet. The producer names no price: prices stay in billing. A call of an
account on no card is refused. The stamp's time is the time its sheets are asked for.

- A grant before the answer is priced at the cards now, as an estimate for admission only: it stores no stamp and
  keeps no sheet for the call.
- A usage line before its call's answer waits (field `pending:<line id>` of the call's hash, the call listed in
  `<prefix>waiting`) and moves no credits; the call's grant already holds its credit. The answer applies the waiting
  lines, earliest `occurred_at` first, then the credit states hear of them.
- A call that ends unanswered (`call.ended` with `answered` false) is stamped at its earliest waiting line's
  `occurred_at` and its lines applied; a line after that end takes that stamp, or makes it at its own `occurred_at`
  when none came before. Work that is not a call (an evaluation, a job) sends `call.ended` with `answered` false.
- Lines that wait an hour with neither answer nor end publish one `usage_waiting` notice for their call (call id, the
  first line, how many) instead of being priced at a guessed time. A waiting line refused when applied publishes a
  `usage_unpriced` notice with the reason.

## Late lines: usage time and apply time

A line carries when its usage happened (`occurred_at`); the holder takes its credits when it first applies it
(`applied_at`, whole seconds, on every charge), recorded per line (`-prefix` + `applied:<call>`, kept with the
call's other evidence) so a retry or a replay takes it at the same time, which the engine's money records know a
repeat by: a line applied again is never charged twice. Neither stands in for the other, nor for when billing
received the line. No line is too old to apply: billing accounts for all legitimate
usage, and a line is identified, checked and applied once however late it comes. Its price is the call's: the
sheets asked for at answer time (above). Its credits are taken from what the account can spend when it is applied (the
credits running then, the top-ups, below zero past them), never from a credit that has expired since the usage
happened, so nothing already billed is reopened. What a charge belongs to (its period, its bill, its budget period) follows
`applied_at`.

## Credits and concurrency

An account's credits arrive one by one on `billing.in.credit`, each `{credit_id, amount, expires_at, source}`.
Source is plan, topup, promotional, staff, goodwill, refund or free; a top-up never expires, every other source may.
Top-ups go to the main balance. Every other credit is a monetary balance of its own, `credit_<credit_id>`, that
stops being spent after `expires_at` (judged when the line is applied, never at its `occurred_at`; the engine drops
an expired balance when it next writes the account).

An account has one balance that may go below zero: work stops at zero credits, so only usage reported after that
(a late line the engine still charges) takes past every credit, into the engine's default balance. To billing that is
the top-ups' balance going negative (a charge's debit says `topups`); there is no separate amount owed. Every credit
in fills the negative first (`APIerSv1.TopUpOnce`, in the same write): a top-up's fill stays inside that balance; any
other credit's fill is published on `billing.out.fill` as `{key: "fill:<tenant>/<credit_id>", credit_id, amount, at}`, once per
credit (a repeat answers what the first one filled), so the system of record moves it from that credit to the
balance.

A payment disputed or refunded after its credit was given comes back on `billing.in.withdrawal`,
`{withdrawal_id, amount, credit_id?}`: the engine takes up to `amount` once per id from the main balance of
top-ups, or from `credit_<credit_id>` when named (`APIerSv1.WithdrawOnce`), never below zero; what was already
spent stays spent.

Usage is debited in a fixed order, set by the balances' weights: the plan's credit first, then credit by soonest
expiry, then credit without expiry, and the top-ups last. Equal weights go by balance id, so the order never
depends on how the balances were stored. Each charge is one exact amount (`APIerSv1.DebitAmount`): it takes each
credit in that order down to zero and the rest from the next, so a charge can be paid partly by two credits, and what
is left after the last credit goes below zero on the top-ups. Credit states count only balances that have not expired. An
account's `concurrency` (its plan's lines plus extra lines) goes to the runtime with the entitlement, and so do its plan `options` (recording, burst lines, events, add-ons), which the holder carries without reading; an account message always writes the entitlement again. A call answered while its account already has `concurrency` calls under way came past the plan's lines (the runtime admits up to lines plus the plan's burst lines): it is stamped burst, and its duration is charged a second time as `burst_seconds` at the card's row (none: nothing added).

## Credit states

Each account is healthy, low or exhausted, from what it can still spend: its credits less its calls' estimated cost
(rate stamped at answer times seconds, kept after the end until the call's duration line is charged, for
`-settle-grace` at most (default 24h; a call that ended unanswered is let go at once); a final grant report ends the call; a report naming `accounts` is refused for a call of any other account) and
the call time its grants hold, capped by what is left of its org budgets after the same calls. Low: what is left
would not cover one more grant window for each running call and one new call, at the highest running rate (with
no call running, the highest rate the account has seen, else `-idle-rate`); credit expiring within one grant window
does not count towards staying healthy; healthy again at `-recovery` times the threshold. Exhausted: nothing left, or
the account is not active. An account spends only the credit it has; only a late line takes it below zero. A child's state is
the worse of its own and its parent's, and a child's calls also drain its parent at the `wholesale_rate` stamped at
admission. A call is never stopped while a grant it holds covers it, also when that grant took the
last credit: it runs the grant out, is refused the next one, and is stopped if it still runs once the grant is over.

A grant window is the account's average call length, once answered calls of it ended (kept in
`<prefix>calltime:<tenant>:<account>`), else `-grant-window` (3 minutes). One grant covers one window at most; cut to
it, a grant is not final and the call asks again. A grant is decided at once on the records billing has applied: usage
still queued is never waited for. A call that was granted time holds all of it from its first grant until it is known
answered, then what it ran and what its grants hold ahead, until its final report or end.

A call belongs to the consumer's resources it names (`resources` `[{kind, id}]` on answer, grant and usage: a
campaign, an assistant, a number; billing never knows what a kind means). Each budgeted resource has a state too: the
worse of the account's and what its own budgets leave after the calls belonging to it. Each change is written to the
`entitle` bucket (key `tenant.account`, with `resources` listing each budgeted resource's `{kind, id, state}`; a
resource not listed follows `credit_state`) and published on `billing.out.state`. A call is held to the worst state
of its resources. Running calls whose state got worse get `{"v":1,"account":...,"cmd":"grant-required"|"stop","reason":...}` on
`billing.call.<id>`: a resource's budget stops only its calls (reason `budget_exhausted`), the account's credit or
org budget all of them.

## Budgets

An account message's `budgets` cap what the org (`scope: org`), or one resource (`scope: resource`, `kind`, `id`),
spends from the credits per day, week, billing
cycle or overall; days and weeks start at the subscription anchor's time of day in its `time_zone` (weeks on its
weekday), cycles at its monthly anniversaries (day clamped to the month's end); without a subscription, UTC midnight
and calendar months. Every billed charge counts at its `applied_at`, in the budget period it is deducted in (a late line counts now, never in the period it happened in): an own charge against the org's budgets and each of its
resources', a wholesale charge against the parent's org budgets. Spend lives in the holder's Redis per budget and
period, and a charge is counted once even when applied again (`-prefix` + `spent:`). Crossing a budget's `warn_at`
percentage publishes a `budget_warning` notice (scope, resource, period, percent, budget, spent). At 0 left the scope
is exhausted, its calls stop and grants for it are refused with `budget_exhausted`.

An account's plan `limits` (`{metric, period, max, burst, warn_at}`) bound how much of a metric it uses: in one usage
line (`request`), one call (`call`), or a day, week or billing cycle (the budget periods, by the line's
`occurred_at`). The holder counts each usage line once against the limits of its dimension (`-prefix` +
`spent:limit:...`) as it applies it, once the line is priced (a refused line is not counted) and before its part past
the limit is, and publishes `limit_warning` on crossing a `warn_at` percentage,
`limit_reached` on reaching `max` and `limit_exhausted` on reaching `max` plus `burst` (a request's limit: on a line
over it), with the metric (`dimension`), period, percent, limit, burst, used, and the call or line.

Usage past `max` is taken and charged a second time at the account's own card's burst price of the metric: dimension
`<metric>_burst`, key `<line>/limit`, the most the line went past any one limit (kept in `spent:beyond:...`), billed
whoever's key paid the provider, never at a parent's wholesale card. A card with no burst price for the metric adds
nothing and tells `usage_unpriced`. Past `max` plus `burst`:

- reservations are refused (`limit_exhausted`); usage still reported is still counted and charged;
- `call_seconds` of a day, week or cycle (counted lines plus the time running calls spent since their answer, until
  their duration line counts) exhausts the account: its calls are stopped (reason `limit_exhausted`) and grants
  refused with `limit_exhausted`; a grant never holds past what the limit leaves;
- `call_seconds` per call stops that call alone, once.

Other metrics stop nothing in the holder: the service that runs the action reserves before it and is refused.

The active holder answers `billing.limit.reserve` (request/reply, contract `ReserveRequest`: id, tenant, account,
metric, quantity, call): the quantity is held for 10 minutes if every limit of the metric has room for it within
`max` plus `burst` (a request's limit: the quantity alone; a call's and a period's: what was used and is held). The
reply says what the tightest limit has left and its period; asking again with the id answers the same. A usage line
naming the `reservation` lets it go once counted; `billing.limit.release` lets go of one no line will use. Holds live
in `-prefix` + `reserved:<tenant>:<account>`.

## Charge feed

Each applied message's outcome (contract `Outcome`: the input message's stream sequence, its charges and its rated
records) is stored in a group commit on `billing.out.outcomes` (contract `Outcomes`): each
worker's outcomes go to its own lane, which keeps at most two commits unacknowledged and sends everything queued since
as the next one, with no timer and no minimum. A commit's message id is its first and last sequence and a hash of its
content (`outcomes/<first>-<last>/<hash>`): the same commit sent again within the duplicate window is stored once,
other outcomes of the same sequences are stored. An acknowledgement not come within `-call-timeout` fails its commit
and its messages are applied again.
A message is done (the position moves past it) only once its outcome is stored. A charge (key, layer own/wholesale,
line, call, tenant, account, resources, `occurred_at`, `applied_at`, model, dimension, count, card version, cost,
billed, provider cost, and for a billed charge its debits: what it took from each credit, or from the top-ups, in the
order spent) can come again in a later outcome (a repeated line, a replay past the window) with the same key and
content: a reader keeps one charge per key. This is the usage history: the holder stores no CDRs. The rated record
writer (`-write-rated`, stream `-out-stream`, default `BILLING_OUT`) keeps the outcomes' rated records in the StorDB.

## Grants

The active holder answers `billing.grant` (request/reply): call time up to what the account and its parent can
still pay for, held from both until spent or released by a final `billing.grant.report`. A repeated request (same
call id and sequence) gets the same reply; a grant is also capped by what the org's and each of the call's resources' budgets
leave. Refusals: `insufficient_credit`, `budget_exhausted`, `limit_exhausted`, `suspended`, `invalid_request`. Grants
are holds, not credits taken: the call's usage lines settle what it cost, so a grant lost in a Redis crash loses nothing.

From a call's second grant, its replies are kept in the call's decision hash (`<prefix>decided:<tenant>:<account>:<call>`)
and the call record keeps only the newest. A holder older than this layout (before 36d9e1dc8) cannot answer a repeat
from that hash: do not roll back to one while calls with indexed grants are running; let them end first.

## Stream and bucket

Created by the operator, not by the holder: stream `BILLING` with subjects `billing.in.>` (file storage, three
replicas in production), key-value bucket `billing_holder` with TTL equal to `-lease-ttl`, key-value bucket `entitle`, and a stream
capturing `billing.out.>` (state notices and charges).

## Telemetry

`cgr-billing` sends traces, metrics and logs over OpenTelemetry, set only by the standard `OTEL_*` variables
(`OTEL_SDK_DISABLED=true` sends nothing; `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER`, `OTEL_LOGS_EXPORTER`:
`otlp` by default, `console` or `none`; `OTEL_EXPORTER_OTLP_ENDPOINT`; `OTEL_SERVICE_NAME`, default `cgr-billing`).
Each stream message is applied in a span continuing the `traceparent` header it came with; engine calls, price sheet
requests, grants and grant reports are spans too, and charges, fills and notices go out with the trace they were made
in. Metrics: `billing.holder.messages` (applied or refused), `billing.holder.apply.duration`, `billing.holder.grants`
(granted, refused or unanswered) and the Go runtime. Logs keep going to stderr as JSON and also to the logs
exporter.

## Tests

`go test ./billing/...`; with `-tags integration` also against a running engine (`BILLING_ENGINE`, gob on
`BILLING_ENGINE_GOB`), NATS with JetStream (`BILLING_NATS`) and the engine's Redis (`BILLING_REDIS`, database 11).
