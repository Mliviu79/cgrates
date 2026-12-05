# CGRateS v0.11.0 against our billing cases, 2026-12-04

Throwaway stack: cgr-engine built from the v0.11.0 source (no release image found), Redis 7 as DataDB, Postgres 17 as StorDB,
NATS 2.12.2 with JetStream, one PC (8 threads, shared with the dev stack). API: JSON-RPC over HTTP, plus one two-way JSON connection.
Debit interval shortened from 60 s to 5 s. M = measured here, S = read in the source, I = inferred.

## Cases
| # | Case | Result |
|---|---|---|
| 1 | Tenant t1, account a1, 5.00 EUR | Works (M) |
| 2 | Voice per second, tokens, TTS characters | Works (M). One finished-call event became 4 charge rows and debited exactly 0.106 EUR |
| 2 | Several units inside one live session | No (M, S). Every run of a session gets the same usage number. Charge tokens as separate events beside the voice session: works, same balance (M) |
| 2 | More than 1,000,000 units in one event | **Charges nothing (M).** 1,000,001 tokens: row says 2.00 EUR, balance unchanged, only a log warning. Raise max_increments or use a bigger rate increment |
| 2 | Precision | Per-second price is rounded before it is summed: 1 min cost 0.0199998 at rounding_decimals 8; default is 5, I used 12 (M). The Postgres cost column keeps 4 decimals, so small token costs store as 0 (M); balances stay exact |
| 3 | Authorize, start, extend, end | Works, exact refunds (M) |
| 3 | Balance hits zero, client asks for grants | Grants 30 s of 60 s, then 0. MaxUsage 0 is not an error, and a start at zero still opens a session (M) |
| 3 | Balance hits zero, automatic debits | Two-way JSON client gets AgentV1.DisconnectSession with INSUFFICIENT_CREDIT on time (15.0 s). Plain HTTP client gets nothing; the engine ends the session itself (M) |
| 3 | Repeated requests | **Not safe.** Repeated Terminate, Update and ProcessMessage charged again (M). The response cache (off by default) stops that but then skips later debits of the same session: a 0.12 EUR call debited 0.02 (M, S) |
| 4 | Cap of 10 per account | Works, also with 50 starts at once: exactly 10. Error RESOURCES_ERROR:RESOURCE_UNAVAILABLE; authorize gives RESOURCE_UNAUTHORIZED (M) |
| 4 | Campaign cap 3 inside the account cap | **Does not nest.** 6 started, because one cap with room is enough (M, S). Works if the caller takes two slots itself (M) |
| 5 | End events from JetStream | Charged correctly, balance right after a duplicate, a redelivery and an engine restart (M) |
| 5 | Acknowledgement | **Never acknowledges (M, S).** Every message comes back every 30 s; after 1,000 messages it stops: 1,000 of 1,500 charged |
| 5 | Live call from answer and end events | Drains and settles exactly (M), but the redelivered answer event reopens the ended call and charges it again every 30 s (M) |
| 6 | Speed, 32 clients, authorize + initiate + terminate | 1,262 calls/s, p50 23 ms, p99 55 ms (M). With the CDR to Postgres 901/s, 32 / 83 ms. All on one account 538/s, 56 / 110 ms |
| 7 | Footprint | Engine 19 MB idle, 300-440 MB under load at about 3 cores; Redis 5-6 MB; Postgres 53-220 MB (M) |

## Two ways it froze
1. Threshold with an action on an account update, without Async: the account lock is taken twice and that account hangs for good (M, S). locking_timeout is 0 by default.
2. sessions.backup_interval on (needed for crash recovery): in 1 of 7 load runs every new session start hung for good. The backup loop and session end take two locks in opposite order (M, S).

## Compared with our design
| Topic | CGRateS | Better than ours? |
|---|---|---|
| Three credit states | ThresholdS pushed one "low" message at 1.00 EUR and one "recovered" at 1.50 to NATS, with a pair of thresholds that reset each other (M). ActionTriggers are the older per-account form (S) | The push is equal. It needs one pair per account, and the levels are fixed amounts, so "concurrency x grant" has to be recomputed on our side. The message names the threshold, not the account |
| Healthy state, debit from events | Automatic debit per session from the answer event (M). One timer and one debit per call per interval (S) | Simpler: one mechanism for all states. Ours costs less at scale, because it keeps one sum per account |
| Low state, per-call grants | The same model: grant, extend, partial last grant, refund (M) | Equal. Confirms our design |
| Campaign budgets | A separate balance with Blocker stops the campaign exactly at its budget while the account continues (M). The money is taken out of the account up front | Good if budgets are reserved money. Ours is better if campaign budgets may add up to more than the balance |
| SharedGroup | Several accounts draw from one balance, no cap per member (M) | Not for campaign budgets. Fits a reseller paying for several accounts |
| Concurrent reservations | Exact inside one engine: 50 grants at once, money for 10, 10 granted (M) | Equal to one holder per account |
| Several engines | **Two engines on one Redis lost about half the debits**: 1.63 EUR was taken for 3.20 EUR of charges (M). The account lock is per process (S) | Ours is better: the lease gives one writer. CGRateS needs routing by account in front |
| HA | Session backup restored 3 of 3 sessions after kill -9 and settled exactly; without it the sessions were gone and the three calls were charged 0.03 EUR instead of 0.02 in total (M). Active/passive session replication exists (S, not run) | Ours is better: no fencing against two active engines (S) |
| DispatcherS | Routes requests to engines, sticky by *routeID (docs only, not run) | Routing, not ownership. No replacement for the lease |
| Postpaid | No credit limit: *postpaid is always authorized and goes negative (M). AllowNegative removes the limit for prepaid too (M) | No. Useful trick: treat postpaid as prepaid with the credit limit as balance |
| Rate stamped at admission | Rate plans have activation times and are chosen by answer time (S, not run) | Possibly simpler than stamping, if price changes are always dated |

## Operations
- 1 engine config file of about 500 lines of JSON as used here, 7 small CSV files for rates, chargers and caps.
- An empty database needs cgr-migrator *set_versions before the engine starts.
- Rules made only of *exists or *gt filters are silently never matched; they need an indexed string filter beside them. Not stated in filters.rst.
- The reader needs the *accounts flag before a start event debits anything.
- AGPL-3.0: changes to a network service have to be offered to its users.

## Verdict (my judgement)
Its model confirms ours, and several parts are worth copying. I would not put it in the money path: we would have to add or fix acknowledgement,
repeat-safe requests, nested caps and single-writer routing ourselves, which is most of what our billing service is.

## Running it again
The source tree and binaries were deleted. Unpack the v0.11.0 source into src/, build cgr-engine, cgr-migrator and loadgen into bin/ (static, CGO_ENABLED=0), then up.sh, 1-load.py and the numbered scripts; down.sh removes everything.
