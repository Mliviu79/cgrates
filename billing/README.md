# The billing engine

This fork is the ledger of an independent billing service for charging AI calls. `cgr-engine` keeps every balance and
every allowance (call lines, call time, budgets, limits) and decides, in one step per request, what an account may
hold and what it is charged. Prices, call sessions, grant sizes and the order of a call's usage belong to the policy
service that runs beside it in one pod (its holder), an image of its own that reaches the engine only over RPC.

## Foundation: billing independence

Every change is checked against it.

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

## What the engine does for it

- `APIerSv1.DebitAmount` takes an exact amount once per key from an account's monetary balances in spending order,
  below zero on the default balance, and with it the request's steps on allowances (claim, capture, final, release),
  all or none. The same request again is answered from its record; one that reuses a key with other content is refused
  (`ID_REUSED`).
- Allowances are ResourceS profiles. A claim holds units for a call; what the call reported used and no capture posted
  yet is the claim's liability (`Covered` past `Captured`), which a claim again keeps and only a capture or the final
  settles. A final's `Covered` is what was used in all.
- Amounts are exact to `general.rounding_decimals` (0 to 9); a finer one is refused (`INVALID_AMOUNT`), and so is one
  past 2^50 smallest units.
- Credits come in by `APIerSv1.TopUpOnce` and go out by `APIerSv1.WithdrawOnce`, each once per id. An expired balance is
  never spent. Every credit in fills the negative first.

## How it runs

- `billing/Dockerfile` builds the image; `billing/engine/production.json` is its configuration: RPC only inside the
  pod, Redis named by the environment, no StorDB and no stored CDRs.
- With `data_db.opts.redisMoneyDeferred` credits and allowances change in memory and are stored in Redis at each
  checkpoint the holder asks for (`APIerSv1.MoneyCheckpoint`); after a crash the holder applies again what came after the
  last one. The value is how long a stored record is still answered from memory.

## Tests

`go test ./engine/ ./apier/v1/`. `docs/spike/harness/allowance-crash` kills the engine with -9 while calls run and checks the end
state is exact.
