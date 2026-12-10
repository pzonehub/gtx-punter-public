# GTX punter

A complete, self-hosted betting bot for the GTX partner API. It:

- loads every race, runner and pool, then follows the live stream;
- runs your strategy on each race and places bets in every eligible tote pool;
- tracks each bet through **confirmed → resulted → paid**;
- stores everything in Postgres, and shows it all in a web console.

The only thing you need is a GTX partner **client ID and secret**. Everything runs in Docker.
You don't need a database of your own or any other services.

## Start in 3 steps

```bash
cp .env.example .env              # then put your GTX_CLIENT_ID and GTX_CLIENT_SECRET in .env
docker compose up -d --build      # starts the database, the two services and the console
open http://localhost:8095        # the console
```

It connects to **UAT** by default and **does not place any bets** until you set `PUNTER_BETTING=on` in `.env`.
Leave it off first to watch data arrive and see bets tracked in the console, then turn it on when you're ready.

Useful commands:

| What | Command |
|---|---|
| See what it is doing | `docker compose logs -f ingest bettor` |
| Stop betting now (data keeps flowing) | `docker compose exec bettor python -m punter.main kill` |
| Resume betting | `docker compose exec bettor python -m punter.main resume` |
| One-line status | `docker compose exec bettor python -m punter.main status` |
| Restart after a strategy change | `docker compose up -d --build bettor` |
| Stop everything (data is kept) | `docker compose down` |
| Delete all data too | `docker compose down -v` |

## How it works

```
             GTX partner API (your client ID and secret only)
        data API (pull) + live stream (push)          wager + wallet API
                    │                                         ▲
                    ▼                                         │
 ┌───────────────────────────────┐   race snapshot   ┌────────┴──────────────┐
 │ ingest                        │ ────────────────▶ │ bettor                │
 │ • loads races/runners/pools   │   event feed      │ • runs your strategy  │
 │ • follows the live stream     │ ────────────────▶ │ • checks pool limits  │
 │ • re-pulls anything missed    │                   │ • places the bets     │
 │ • tracks bets to settlement   │                   │ • safety stops        │
 └──────────────┬────────────────┘                   └────────┬──────────────┘
                ▼                                             ▼
         ┌──────────────────────── Postgres ─────────────────────────┐
         │ gtx.*  race data as GTX sends it   public.bets  your bets │
         └───────────────────────────┬───────────────────────────────┘
                                     ▼
                       console (http://localhost:8095)
```

- **ingest** is the only service that calls the data API and holds the stream. It keeps within the GTX limits:
  120 data calls a minute per client and at most 2 streams. It writes race data to the `gtx` schema.
  If the stream drops, it re-pulls whatever changed during the break.
- **bettor** never calls the data API. It reads races from ingest, and you can restart it at any time without
  losing data. It bets a race at most once, even if it is restarted mid-race.
- **console** is read-only. It shows dashboard, bets (click one to see its full life), races and service health.

### When a race is bet

A race is bet when a pre-race trigger arrives (THREE_TO_GO, TWO_TO_GO, ONE_TO_GO, BEHIND_THE_GATE,
FIRST_HORSE_IN), or about 90 s before the jump (`PUNTER_BET_AT_S`), whichever comes first. It is never
bet inside the last 20 s (`PUNTER_BET_CUTOFF_S`).

Before any bet is sent, each pool is checked:
- it is an open tote pool and enabled;
- the runners are not scratched;
- the selection count and combinations are within the pool's limits;
- the stake is on the pool's minimum + increment grid and within the maximum bet;
- for multi-leg pools, every leg race is open.

A bet that would break a rule is skipped, and the log says why.

### Currency

Every bet is placed in your **wallet currency**. It is read from your GTX account at start-up, so you
don't have to set it. GTX maps it onto the race's pool, whatever currency that pool is in.

## Your strategy: the only part you change

Your strategy is in two files:

- **`strategy/model.json`** holds the settings. Edit it and run `docker compose restart bettor`. No rebuild is needed.
  - `top_n`: how many runners to pick;
  - `max_combinations_per_bet`;
  - the win-probability model: `probCoefficients` and `probFunctions`.
- **`punter/strategy.py`** holds the code: `decide(ctx) -> list[BetIntent]`. It receives the race, the active
  runners, the open pools and the win probabilities. It returns the bets you want: pool, selections, and
  amount per combination (`None` = pool minimum). After editing, run `docker compose up -d --build bettor`.

The default strategy is an example to start from, not a tuned model:
1. Turns the WIN odds into a win probability for each runner. The example `model.json` uses the market's own
   implied probability; replace the coefficients with your own model.
2. Takes the top 3 runners, and boxes them in every pool at the pool minimum.

Validation, stake rounding, placement and settlement are handled for you. A strategy can't place a bet
that GTX would reject for pool limits.

## Settings (`.env`)

| Setting | Default | Meaning |
|---|---|---|
| `GTX_CLIENT_ID`, `GTX_CLIENT_SECRET` | — | Your partner credentials (required) |
| `GTX_ENV` | `uat` | `uat` or `prod` |
| `PUNTER_BETTING` | `off` | `off` = collect data and track bets only; `on` = place bets |
| `PUNTER_WALLET_CCY` | `GBP` | Used only if the account currency cannot be read at start-up |
| `PUNTER_BUDGET` | `unlimited` | Maximum total stake per day |
| `PUNTER_POOL_EXCLUDE` | — | Pool types never to bet, e.g. `SUPERFECTA,PICK6` |
| `PUNTER_BET_AT_S` / `PUNTER_BET_CUTOFF_S` | `90` / `20` | Clock fallback / last moment to bet, seconds before jump |
| `PUNTER_CONCURRENCY` | `8` | Bets sent at the same time |
| `PUNTER_TZ`, `PUNTER_TZ_LABEL` | `UTC`, `UTC` | Console clock |
| `CONSOLE_BIND`, `CONSOLE_PORT` | `127.0.0.1`, `8095` | Where the console listens (it has no login) |
| `POSTGRES_PASSWORD`, `DB_PORT` | — , `5433` | Database password (required, no default); port on 127.0.0.1 for your SQL tools |
| `PUNTER_RETAIN_DAYS` | `14` | Odds and update history older than this are deleted |

**Prod** needs three deliberate settings: `GTX_ENV=prod`, `PUNTER_ALLOW_PROD=I-HAVE-APPROVAL`, and
`PUNTER_PROD_BETS=1`. Prod is refused without the first two, and no bet is placed without the third.

### Safety stops

Betting halts and stays halted until you run `resume` when any of these happens:
- more than half of the last 10–20 placements fail;
- bets stay unconfirmed for 2 minutes;
- placement becomes very slow;
- GTX reports the operator balance is exhausted.

Betting pauses and resumes by itself while the live stream is down. A pool type that fails is held back,
then retried with a single bet.

## Your data

Connect any SQL tool to `postgresql://punter:<POSTGRES_PASSWORD>@127.0.0.1:5433/punter`.

| Table | What is in it |
|---|---|
| `bets` | One row per bet: race, pool, selections, stake, state, GTX status, winnings, refunds |
| `bet_events` | Every state change of every bet, and where it was learned |
| `gtx.race_details`, `gtx.race_trip_details`, `gtx.pool_details` | Latest race, runner and pool state (one typed column per GTX field) |
| `gtx.*_history` | Every update received for races, runners, pools, books and wagers |
| `gtx.timed_tote_details` | Odds over time, per pool |
| `gtx.race_trigger`, `gtx.race_changes` | Pre-race triggers, race-day changes (scratchings etc.) |
| `gtx.wager_details`, `gtx.transactions` | Your wagers and wallet transactions as GTX reports them |

Keys follow GTX: `local_date`, `pzone_code`, `race_no` (race key `20261210~AU-SANDOWN_PARK-DO~06`),
plus `pool_type` and `pool_type_key` for pools. Every row has `recv_ms`, the time it was received
(epoch ms, UTC), and `source` (`sse` for the live stream, `rest` for the data API).

Example: return on investment by pool type.

```sql
SELECT pool_type, count(*) bets, sum(total_cost) staked,
       sum(coalesce(total_winnings,0) + coalesce(total_refunds,0)) returned
FROM bets WHERE state IN ('SETTLED','RESULTED_UNPAID','REFUNDED')
GROUP BY 1 ORDER BY 3 DESC;
```

## Files

```
punter/strategy.py     your strategy (the part you change)
strategy/model.json    strategy settings
punter/main.py         commands: ingest, bet, kill, resume, status
punter/ingest.py       data service
punter/bettor.py       betting service
punter/bets.py         pool checks, combinations, stake grid, placement, safety stops
punter/ledger.py       bet state machine (forward-only)
punter/api.py          partner API client (login, rate limit, data, wager, wallet)
punter/sse.py          live stream
punter/recovery.py     re-pulls anything the stream missed
punter/store.py        writes race data to Postgres
punter/web.py          console
schema/postgres.sql    bets and bookkeeping tables
schema/gtx_data.sql    GTX race data tables (generated from punter/tables.py by tools/pg_schema.py)
```

## Licence

Copyright © 2026 Global Tote. All rights reserved. See [LICENSE](LICENSE).
