-- Run once on the engine's StorDB after create_cdrs_tables.sql and create_tariffplan_tables.sql (README "Postgres").
-- A rated record keeps its cost to 9 decimals, as the engine rounds money.
ALTER TABLE cdrs ALTER COLUMN cost TYPE NUMERIC(30, 9);

-- Finished calls' evidence, moved out of Redis after the archive window (cgr-billing makes it too).
CREATE TABLE IF NOT EXISTS billing_calls (
    call        text PRIMARY KEY,
    evidence    jsonb NOT NULL,
    archived_at timestamptz NOT NULL
);

-- The holder loads every sheet as a tariff plan through the StorDB: its prices go down to billionths of a unit, which
-- the stock columns (four decimals) would round away.
ALTER TABLE tp_rates ALTER COLUMN rate TYPE NUMERIC(30, 12), ALTER COLUMN connect_fee TYPE NUMERIC(30, 12);
ALTER TABLE tp_destination_rates ALTER COLUMN max_cost TYPE NUMERIC(30, 12);
