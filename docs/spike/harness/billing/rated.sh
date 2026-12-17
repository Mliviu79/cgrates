#!/bin/bash
# The rated records the writer kept: written (distinct CGRID and run), conflicts, rejected, and outcomes still pending.
cd "$(dirname "$0")"
q(){ docker exec cgrbill-pg psql -U postgres -d cgrates -tAc "$1"; }
pending=$(docker run --rm --network host natsio/nats-box:latest nats -s nats://127.0.0.1:14222 consumer info BILLING_OUT rated-writer --json | python3 -c 'import json,sys; c=json.load(sys.stdin); print(c["num_pending"]+c["num_ack_pending"])')
echo "rated records written $(q 'SELECT count(*) FROM cdrs'), conflicts $(q 'SELECT count(*) FROM rated_conflicts'), rejected $(q 'SELECT count(*) FROM rated_rejected'), pending $pending"
