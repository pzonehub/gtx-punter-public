"""Ingest -> betting service event feed.

Lossless by construction: the ingest service INSERTs each event the bettor must not miss into Postgres
`bus_events` (bigserial id) and sends NOTIFY with only the id as a wake-up. The bettor keeps a cursor and
reads `id > cursor` on start, on every wake-up, on every listener reconnect and on a 1 s safety poll.
Wager lifecycle is NOT on this feed: the ingest service applies wager events to `bets` itself (ledger.py)."""
import asyncio, time, json, logging

import asyncpg

from . import config
from .util import now_ms

log = logging.getLogger("bus")
CHANNEL = "gtx_events"
FEED = {"trigger", "raceDetails", "poolDetails", "raceTrip", "raceDayChanges"}


class Publisher:
    def __init__(self, pg):
        self.pg = pg
        self.q = asyncio.Queue()
        self.sent = 0

    def publish(self, et, d, m):
        if et in FEED and isinstance(d, dict):
            self.q.put_nowait((et, d, m))

    async def loop(self):
        while True:
            et, d, m = await self.q.get()
            for attempt in range(5):
                try:
                    pub = now_ms()
                    i = await self.pg.fetchval(
                        "INSERT INTO bus_events(et,race_key,payload,recv_ms,gtx_ts,pub_ms) VALUES($1,$2,$3,$4,$5,$6) RETURNING id",
                        et, d.get("raceKey"), json.dumps(d, default=str), m.get("recv_ms"), m.get("gtx_ts"), pub)
                    await self.pg.execute("SELECT pg_notify($1, $2)", CHANNEL, str(i))
                    self.sent += 1
                    break
                except Exception as e:
                    log.warning("publish %s failed (attempt %d): %r", et, attempt + 1, e)
                    await asyncio.sleep(0.5 * (attempt + 1))

    async def prune_loop(self):
        """Hourly: the feed keeps 2 days; raw GTX history, odds and the API call log keep PUNTER_RETAIN_DAYS.
        Latest-state tables and bets are never pruned."""
        from . import config
        from .tables import TABLES
        big = [f"gtx.{t}_history" for t, s in TABLES.items() if s["history"]] + ["gtx.timed_tote_details", "gtx.will_pay_details"]
        await asyncio.sleep(60)
        while True:
            cut_ms = int(time.time() * 1000) - config.RETAIN_DAYS * 86_400_000
            stmts = ["DELETE FROM bus_events WHERE created_at < now() - interval '2 days'",
                     f"DELETE FROM rest_calls WHERE sent_at < now() - interval '{config.RETAIN_DAYS} days'"]
            stmts += [f"DELETE FROM {t} WHERE recv_ms < {cut_ms}" for t in big]
            for q in stmts:
                try:
                    r = await self.pg.execute(q)
                    if r != "DELETE 0":
                        log.info("retention: %s -> %s", q.split(" WHERE")[0], r)
                except Exception as e:
                    log.warning("retention %s failed: %r", q[:60], e)
            await asyncio.sleep(3600)


class Follower:
    """Bettor side: calls `cb(et, d, m)` for every feed row in id order, exactly once per process."""
    def __init__(self, pg, cb, replay_s=60):
        self.pg, self.cb, self.replay_s = pg, cb, replay_s
        self.cursor = None
        self.wake = asyncio.Event()
        self.last_ms = 0

    async def run(self):
        self.cursor = await self.pg.fetchval(
            "SELECT coalesce(min(id)-1, (SELECT coalesce(max(id),0) FROM bus_events)) FROM bus_events "
            "WHERE created_at > now() - make_interval(secs => $1)", float(self.replay_s))
        log.info("feed cursor %s (replaying the last %ss)", self.cursor, self.replay_s)
        asyncio.create_task(self._listen())
        while True:
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=1.0)
            except asyncio.TimeoutError:
                pass
            self.wake.clear()
            try:
                await self._read()
            except Exception:
                log.exception("feed read failed")

    async def _read(self):
        while True:
            rows = await self.pg.fetch("SELECT id, et, payload, recv_ms, gtx_ts, pub_ms FROM bus_events WHERE id > $1 "
                                       "ORDER BY id LIMIT 500", self.cursor)
            if not rows:
                return
            got = now_ms()
            for r in rows:
                self.cursor = r["id"]
                self.last_ms = got
                m = {"recv_ms": r["recv_ms"], "gtx_ts": r["gtx_ts"], "pub_ms": r["pub_ms"], "bus_recv_ms": got,
                     "source": "sse", "bus_id": r["id"]}
                try:
                    await self.cb(r["et"], json.loads(r["payload"]), m)
                except Exception:
                    log.exception("feed event %s %s failed", r["id"], r["et"])

    async def _listen(self):
        while True:
            conn = None
            try:
                conn = await asyncpg.connect(config.PG_DSN)
                await conn.add_listener(CHANNEL, lambda *a: self.wake.set())
                log.info("listening on %s", CHANNEL)
                self.wake.set()              # catch up anything published while we were not listening
                while not conn.is_closed():
                    await asyncio.sleep(5)
                    await conn.execute("SELECT 1")
            except Exception as e:
                log.warning("listener error %r; reconnecting", e)
            finally:
                if conn is not None and not conn.is_closed():
                    await conn.close()
            await asyncio.sleep(2)
