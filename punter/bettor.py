"""BETTING service: strategy, fan-out, placement, unknown-outcome resolution, breakers.
Restartable at any time without reloading data. Never calls api-mgr (pull API / stream): race data comes
from the ingest service's in-memory snapshot (localhost), events from the Postgres feed, bet outcomes from
`bets` / `bet_events` (written by ingest for SSE wager events). Uses only the wager + wallet APIs.

    python -m punter.main bet
"""
import asyncio, json, logging, os

import httpx

from . import config
from .api import Api
from .bets import Engine
from .bus import Follower
from .store import Store
from .strategy import load_strategy
from .util import now_ms

log = logging.getLogger("bettor")
LOCK_ID = 727102       # one betting service at a time


class NoPullApi(Api):
    """The betting service must not spend the api-mgr budget or hold the pull lock."""
    async def pull(self, *a, **k):
        raise RuntimeError("betting service must not call api-mgr; race data comes from the ingest snapshot")


class IngestHealth:
    """Engine's view of stream health: ingest heartbeat row (stale -> betting pauses, recovers by itself)."""
    def __init__(self, pg):
        self.pg = pg
        self.ready = asyncio.Event()
        self.last_frame_ms = 0
        self.hb_ms = 0

    def frame_age_s(self):
        now = now_ms()
        if now - self.hb_ms > 15_000:     # ingest itself not writing heartbeats
            return 1e9
        return (now - self.last_frame_ms) / 1000 if self.last_frame_ms else 1e9

    async def loop(self):
        while True:
            try:
                r = await self.pg.fetchrow("SELECT last_frame_ms, ready, (extract(epoch from updated_at)*1000)::bigint u "
                                           "FROM ingest_heartbeat WHERE id=1")
                if r:
                    self.last_frame_ms, self.hb_ms = r["last_frame_ms"] or 0, r["u"]
                    if r["ready"]:
                        self.ready.set()
            except Exception as e:
                log.warning("heartbeat read failed: %r", e)
            await asyncio.sleep(2)


class SnapshotLoader:
    """Engine loader: GET the ingest service's authoritative in-memory view of a race."""
    def __init__(self, state):
        self.st = state
        self.client = httpx.AsyncClient(base_url=config.INGEST_URL, timeout=5)

    async def races(self):
        r = await self.client.get("/races")
        if r.status_code != 200:
            return False
        j = r.json()
        for s in j["races"]:
            rk = s["raceKey"]
            cur = self.st.races.get(rk, {})
            cur.update({k: v for k, v in s.items() if k != "poolKeys"})
            self.st.races[rk] = cur
            for pk in s.get("poolKeys") or []:
                self.st.race_pools[rk].add(pk)
        for rk, t in (j.get("triggers") or {}).items():
            if t and (rk not in self.st.triggers or (self.st.triggers[rk][2] or 0) < (t[2] or 0)):
                self.st.triggers[rk] = tuple(t)
        return len(j["races"])

    async def load(self, rk):
        r = await self.client.get("/race", params={"rk": rk})
        if r.status_code != 200:
            return False
        j = r.json()
        self.st.races[rk] = j["race"]
        for pk in j.get("poolKeys") or []:
            self.st.race_pools[rk].add(pk)
        for p in j.get("pools") or []:
            self.st.pools[p["poolKey"]] = p
        self.st.runners[rk] = {str(t.get("programNo")): t for t in j.get("runners") or []}
        for pk, o in (j.get("odds") or {}).items():
            self.st.odds[pk] = tuple(o)
        for pk, h in (j.get("odds_hist") or {}).items():
            self.st.odds_hist[pk] = [tuple(x) for x in h]
        if j.get("trigger"):
            t = tuple(j["trigger"])
            if rk not in self.st.triggers or (self.st.triggers[rk][2] or 0) < (t[2] or 0):
                self.st.triggers[rk] = t
        self.st.fetched[rk] = now_ms()
        return bool(j.get("pools"))


async def start(strategy_loop=True):
    store = Store(persist=False)
    await store.open()
    lock = await store.pg.acquire()
    if not await lock.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_ID):
        raise SystemExit("another betting service is running (advisory lock held)")
    api = NoPullApi(store.pg)
    await api.login_blocking(log)
    try:
        bal = await api.balance()
        log.info("login ok; wallet %s", json.dumps(bal, default=str))
        ccy = (bal or {}).get("currency")
        if ccy and ccy != config.WALLET_CCY:
            log.warning("account wallet currency is %s; betting in it (ignoring PUNTER_WALLET_CCY=%s) so bets are not "
                        "rejected with CURRENCY_MISMATCH", ccy, config.WALLET_CCY)
        if ccy:
            config.WALLET_CCY = ccy
            await store.pg.execute("INSERT INTO control(k,v) VALUES('wallet_ccy',$1) "
                                   "ON CONFLICT (k) DO UPDATE SET v=$1, updated_at=now()", ccy)
    except Exception as e:
        log.warning("wallet balance unavailable at startup (continuing with PUNTER_WALLET_CCY=%s): %r",
                    config.WALLET_CCY, e)
    health = IngestHealth(store.pg)
    asyncio.create_task(health.loop())
    loader = SnapshotLoader(store.state)
    while True:
        try:
            n = await loader.races()
            if n:
                log.info("race list from ingest snapshot: %d races", n)
                break
        except Exception as e:
            log.warning("ingest snapshot not available yet: %r", e)
        await asyncio.sleep(3)
    strategy = load_strategy()
    log.info("strategy %s", strategy.name)
    engine = Engine(api, store, strategy, health, loader=loader)
    await engine.load()

    async def on_feed(et, d, m):
        if et == "trigger":
            store.handle("trigger", d, m)            # keeps st.triggers for the clock tick
            asyncio.create_task(engine.on_trigger(d, m))   # never block the feed on a fan-out
        else:
            store.handle(et, d, m)

    feed = Follower(store.pg, on_feed)

    async def race_list_loop():
        while True:
            await asyncio.sleep(30)
            try:
                await loader.races()
            except Exception as e:
                log.warning("race list refresh failed: %r", e)

    async def health_loop():
        while True:
            await asyncio.sleep(10)
            r = await store.pg.fetchrow(
                "SELECT count(*) FILTER (WHERE created_at > now()-interval '1 day') bets_24h, "
                "count(*) FILTER (WHERE state IN ('ACKED_PENDING','UNKNOWN','SUBMITTING')) open, "
                "count(*) FILTER (WHERE state='CONFIRMED') confirmed, "
                "count(*) FILTER (WHERE state IN ('SETTLED','REFUNDED','RESULTED_UNPAID')) resulted, "
                "count(*) FILTER (WHERE state='FAILED') failed FROM bets")
            try:
                await store.pg.execute(
                    "INSERT INTO control(k,v) VALUES('bettor_hb',$1) ON CONFLICT (k) DO UPDATE SET v=$1, updated_at=now()",
                    json.dumps({"pid": os.getpid(), "halted": engine.halted, "paused": engine.paused,
                                "inflight": len(engine.inflight), "strategy": strategy.name, "feed_cursor": feed.cursor, "races": len(store.state.races)}))
            except Exception as e:
                log.warning("bettor heartbeat failed: %r", e)
            log.info("health halted=%s paused=%s stream_age=%.1fs feed_cursor=%s races=%d inflight=%d bets=%s",
                     engine.halted, engine.paused, min(health.frame_age_s(), 99999), feed.cursor, len(store.state.races),
                     len(engine.inflight), dict(r))

    tasks = [("guard", engine.guard_loop), ("outcomes", engine.outcome_loop), ("reconcile", engine.reconcile_loop),
             ("feed", feed.run), ("races", race_list_loop), ("health", health_loop)]
    if strategy_loop:
        tasks.append(("strategy", engine.strategy_loop))
    return store, api, engine, tasks
