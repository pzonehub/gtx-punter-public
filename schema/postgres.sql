-- Punter state: bets and their lifecycle, stream bookkeeping, controls.
-- GTX race data (races, runners, pools, odds, triggers, wagers, transactions) is in schema `gtx` (gtx_data.sql).

-- Your bets. One row per bet; `state` only moves forward (see bet_rank).
CREATE TABLE IF NOT EXISTS bets (
  bet_id char(21) PRIMARY KEY,          -- our id, sent to GTX as betId
  run_id text, mode text,
  race_key text, pool_key text, pool_type text,
  currency text,                        -- bet currency (= wallet currency)
  selections jsonb,                     -- [["1","2","3"], ...] one list per leg / position
  per_sel_amt numeric, combinations int, total_cost numeric,
  model text, features jsonb,           -- strategy name and what it decided on
  state text NOT NULL,                  -- NEW SUBMITTING UNKNOWN ACKED_PENDING CONFIRMED RESULTED_UNPAID SETTLED REFUNDED FAILED CANCELLED
  gtx_status text, payout_status text,  -- GTX BetStatus / PayoutStatus as last seen
  error_code text, error_args jsonb,
  wager_key text, tsn text, attempts int DEFAULT 0,
  created_at timestamptz DEFAULT now(),
  submit_ms bigint, resp_ms bigint, http_status int, resp_body jsonb, ack_status text,
  confirmed_seen_ms bigint, confirmed_gtx_ts bigint, confirm_source text, resulted_seen_ms bigint,
  gtx_created_at text, gtx_confirmed_at text, gtx_resulted_at text, gtx_paid_at text,
  total_winnings numeric, total_refunds numeric, pnl numeric, settled_at timestamptz,
  deadline_ms bigint, process_start bigint,
  updated_at timestamptz DEFAULT now());
CREATE INDEX IF NOT EXISTS bets_state ON bets (state);
CREATE INDEX IF NOT EXISTS bets_wk ON bets (wager_key);
CREATE INDEX IF NOT EXISTS bets_race ON bets (race_key);
CREATE INDEX IF NOT EXISTS bets_created ON bets (created_at);

-- Every state change of a bet and where we learned it (http, sse, query, backfill).
CREATE TABLE IF NOT EXISTS bet_events (
  id bigserial PRIMARY KEY, bet_id char(21), at timestamptz DEFAULT now(), source text,
  from_state text, to_state text, gtx_status text, payout_status text, gtx_ts bigint, recv_ms bigint,
  detail jsonb, moved boolean, error_code text);
CREATE INDEX IF NOT EXISTS bet_events_b ON bet_events (bet_id);

-- One fan-out per race, ever (two betting services running at once cannot both bet a race).
CREATE TABLE IF NOT EXISTS race_claims (race_key text PRIMARY KEY, run_id text, claimed_at timestamptz DEFAULT now());

-- A pool type is tried with one bet first; after a failure it is held back (probation).
CREATE TABLE IF NOT EXISTS pool_probation (
  pool_type text PRIMARY KEY, state text, last_error text, hits int DEFAULT 0, updated_at timestamptz DEFAULT now());

-- Switches: k='halt' stops betting (python -m punter.main kill / resume); k='bettor_hb' betting heartbeat.
CREATE TABLE IF NOT EXISTS control (k text PRIMARY KEY, v text, updated_at timestamptz DEFAULT now());

-- Stream bookkeeping (ingest service).
CREATE TABLE IF NOT EXISTS stream_sessions (
  id serial PRIMARY KEY, connected_at timestamptz NOT NULL DEFAULT now(), closed_at timestamptz,
  close_reason text, last_seq bigint, events bigint DEFAULT 0, http_status int, types text);
CREATE TABLE IF NOT EXISTS stream_gaps (           -- periods with no stream; re-pulled from the data API
  id bigserial PRIMARY KEY, session_id int, expected_seq bigint, got_seq bigint,
  detected_at timestamptz DEFAULT now(), backfilled_at timestamptz,
  window_start_ms bigint, window_end_ms bigint, kind text);
CREATE TABLE IF NOT EXISTS silent_misses (         -- updates the stream did not deliver, found and re-pulled
  id bigserial PRIMARY KEY, at timestamptz DEFAULT now(), race_key text, kind text, detail text);
CREATE TABLE IF NOT EXISTS rest_calls (            -- data API call log (rate-limit troubleshooting)
  id bigserial PRIMARY KEY, op text, method text, path text, sent_at timestamptz, ms double precision,
  status int, server_date text, error text);
CREATE INDEX IF NOT EXISTS rest_calls_at ON rest_calls (sent_at);
CREATE TABLE IF NOT EXISTS ingest_heartbeat (
  id int PRIMARY KEY DEFAULT 1, last_frame_ms bigint, live_sessions int, ready boolean, pid int,
  updated_at timestamptz DEFAULT now());

-- Ingest -> betting service event feed (NOTIFY carries only the id; the betting service reads id > cursor).
CREATE TABLE IF NOT EXISTS bus_events (
  id bigserial PRIMARY KEY, et text NOT NULL, race_key text, payload jsonb, recv_ms bigint, gtx_ts bigint,
  pub_ms bigint, created_at timestamptz DEFAULT now());
CREATE INDEX IF NOT EXISTS bus_events_at ON bus_events (created_at);

-- State ranks for atomic forward-only transitions.
CREATE OR REPLACE FUNCTION bet_rank(s text) RETURNS int LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE s WHEN 'NEW' THEN 0 WHEN 'SUBMITTING' THEN 1 WHEN 'UNKNOWN' THEN 2 WHEN 'ACKED_PENDING' THEN 3
    WHEN 'CONFIRMED' THEN 4 WHEN 'RESULTED_UNPAID' THEN 5 ELSE 9 END $$;
