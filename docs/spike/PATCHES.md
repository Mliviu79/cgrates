# CGRateS v0.11.0: smallest fix for each defect, 2026-12-04

Throwaway copy of the v0.11.0 source with throwaway Redis, Postgres and NATS. Nothing was pushed or committed. The whole change is
`fixes.patch` here: 12 files, +367 -126 lines. 27 blocks of it are the same three-line change to the response cache.
"Leaf" means a reader, an option or a client; "core" means SessionS, RALs, CDRs or locking. M = measured, S = read in the source, I = inferred.

| # | Defect | Fix | Where | Before (M) | After (M) |
|---|---|---|---|---|---|
| 1 | JetStream never acknowledged | Acknowledge after processing, retry with a growing delay, give up after 60 tries, drop unreadable messages | Leaf: ers/nats.go, ers/ers.go, +64 -6 | 1,000 of 1,500 calls charged, then stopped | 1,500 of 1,500, nothing waiting, no redelivery |
| 2 | Redelivered answer reopens a finished call | Refuse a start or an extension when the call is in the closed-session cache or has a charge row; one request per call at a time; don't restore ended calls | Core: sessions.go | Balance kept falling after the end | Exact, also when the answer is sent again and after a restart |
| 3 | Repeated requests charge twice; response cache skips real debits | Repeated end: same check as 2. Cache key per run and per debit, and failures no longer stored as success | Core: sessions.go, responder.go; same cache change in cdrs.go, resources.go, ips.go | End, extend and token events charged again; cache on: 4.99 instead of 4.95 | 4.95 in both cases for start, extend, end and token event with the cache on |
| 4 | Over 1,000,000 units charges nothing | Config: max_increments, or price steps of 1,000 tokens. Patch: an error instead of silence | Config, plus core: timespans.go and its callers, about +33 -10 | 2,000,000 tokens: row 4.00, balance unchanged | max_increments 10,000,000: exact, 1.2 s and more memory (5M tokens: 2.5 s, 1 GB). Steps of 1,000: 0.01 s, rounds up to the next 1,000. Patch: row -1 MAX_INCREMENTS_EXCEEDED, prepaid gets the same error |
| 5 | Freeze with session backup on | Release the backup lock before locking a session; copy the session while it is locked | Core: sessions.go, session.go, about 20 lines | 6 of 8 runs froze with a 50 ms backup | 0 of 8 at 50 ms, 0 of 20 full 60 s runs at 1 s |
| 6 | Alert with an action locks the account | No patch. Async: true on the threshold | Config | Every charge hangs. locking_timeout 2s: each charge takes 2 s | 300 of 300 charges in 0.7 s |
| 7 | Campaign caps don't nest | No patch. The client takes the account slot, then the campaign slot, and gives the first back on refusal | Client | 6 started against a cap of 3 | 60 clients for 20 s: at most 8 of 10 and 3 of 3, no slot left over |
| 8 | Two engines lose debits | No patch. One active engine and a standby that starts when it gets a lease | Outside | 1.63 EUR taken for 3.20 EUR | Takeover about 5 s after a kill with a 3 s lease. See the gaps below |

Money check over the 20 full runs: 698,993 calls, charge rows 6,989.93 EUR, balances down by the same amount plus 0.0066 for the 20 check sessions.
Speed cost of the patch, 32 clients, two rounds each: 1,027-1,097 calls/s before, 1,019-1,038 after; with the charge row 730-773 before, 706-711 after.

Cases 6, 7 and 8 and the two-engine gaps below ran on the first round of the patch; 1 to 5 were run again on the final version.

## What the first round got wrong
A second reader went through the first version and found money errors around outages. Two I reproduced and fixed (16-outage.out):
- Postgres down for 7 s: three finished calls ended up free, with no row. Now exact.
- Postgres down while a live call ends: the call was refunded in full. Now exact.
- An end event sent twice was retried 12 times in 25 s. Now 2 deliveries.
Also fixed on reading only: ended sessions restored after a crash (not reproduced in one try), a lock on the wrong session in storeSessions, two refunds sharing a cache key.
The data race behind one crash was found by testing and proven with the race detector: 36 reports before, 1 after, at startup in other code. It is in the original too.

## Still open
1. **A hard kill charges one event twice (M, 5 of 5 kills).** The balance is in Redis and the charge row in Postgres, written one after the other. Needs an event key written together with the balance in Redis, or reconciliation after a crash. Core.
2. **A lease alone is not enough (M).** An engine that was paused, lost the lease and woke up again overwrote the balance: 7 charges lost in 1 of 3 tries. The write itself has to check who owns the account. Core: storage_redis.go SetAccountDrv and the debit and refund callers. The same change, compare-and-set with a retry, is what active-active would need (I).
3. A call that the engine ended itself (balance empty, or one failed debit) is closed. When the real end event comes with more usage, the rest is free (S).
4. A several-unit event whose second row fails to store is repeated as "exists", and the second row is never written (S).
5. ERs flags *message and *event, and partial events, have no repeat protection (S). Use *initiate, *terminate and *cdrs only.
6. Rating errors are stored as a row with cost -1 and acknowledged (S). They need watching and re-rating.
7. An existing durable consumer has to be recreated, because its acknowledge policy can't be changed (S).
Token events: send them as charge events (ProcessCDR), not ProcessMessage. The database key then catches repeats without any cache (M).

## Tests and upstream
- Unit tests of ers, sessions and engine: all pass before. After: 10 need changing. 9 in responder_test.go look up the old cache key, 1 expects the exact text of a JSON error.
- Contributing: each contributor signs CONTRIBUTORS.md and lets ITsysCOM also license the code under MIT. In practice fixes need unit and integration tests. 2 of about 514 pull requests merged in the last 12 months came from outsiders.
- Fix 1 is known: issue #5333 is open, and PR #5337 was closed only for the missing signature and tests. Likely accepted (I).
- Fixes 2 to 5 were not found in the tracker. 3, 4 and 5 touch code that no longer exists on the main branch (1.0); on main sessions work differently too. They could only go to the v0.11 line. 5 is the most likely of these, 2 the least, because it changes behaviour (I).
- So a fork of v0.11 would be ours to maintain, and moving to 1.0 later is a new integration (I).

## Running it again
Unpack v0.11.0 into src/, apply fixes.patch with -p1 inside it, build with build.sh, then up.sh, 1-load.py and scripts 10 to 18.
