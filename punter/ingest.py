"""INGEST service: everything that talks to api-mgr (pull API + SSE stream), persistence, recovery, the
wager lifecycle (SSE/backfilled `wager` events -> bets table), the event feed for the betting service,
the heartbeat and a local race snapshot endpoint. Always running; never places bets.

    python -m punter.main ingest
"""
import asyncio, json, logging, os

from aiohttp import web

from . import config, ledger
from .api import Api, P_BET
from .bootstrap import load, load_rest
from .bus import Publisher
from .recovery import Recovery
from .sse import Consumer
from .store import Store
from .util import now_ms, parse_iso_ms

log = logging.getLogger("ingest")
LOCK_ID = 727101       # pg advisory lock: one ingest service at a time
SNAP_HOST, SNAP_PORT = config.SNAPSHOT_BIND, config.SNAPSHOT_PORT
META = lambda src="rest": {"recv_ms": now_ms(), "source": src, "gtx_ts": None, "sse_id_ms": None, "seq": None, "session": None}


def _jump(r):
    return parse_iso_ms(r.get("predictedJumpTime")) or parse_iso_ms(r.get("postTime"))


class Ingest:
    def __init__(self):
        self.store = Store(persist=True)
        self.api = None
        self.sse = None
        self.st = self.store.state
        self.ready = False
        self.prefetched = {}       # race_key -> ms of last REST prefetch
        self.lock_conn = None

    # ------------------------------------------------------------------ startup
    async def start(self):
        await self.store.open()
        self.lock_conn = await self.store.pg.acquire()
        if not await self.lock_conn.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_ID):
            raise SystemExit("another ingest service is running (advisory lock held)")
        self.api = Api(self.store.pg)
        await self.api.login_blocking(log)
        while True:
            ping = await self.api.ping() or {}
            missing = config.REQUIRED_PUSH - set(ping.get("pushScopes") or [])
            if not missing:
                break
            log.error("waiting for push scopes to be granted to this client: missing %s", sorted(missing))
            await asyncio.sleep(300)
        log.info("scopes ok; tenant=%s env=%s base=%s", config.TENANT, config.ENV, config.BASE)
        pub = Publisher(self.store.pg)
        self.store.publisher = pub

        async def on_event(name, data, meta):
            self.store.handle(name, data, meta)
            if name == "wager" and isinstance(data, dict):
                await ledger.on_wager(self.store.pg, data, meta)

        self.sse = Consumer(self.api, self.store, on_event)
        async def supervised(label, fn):
            while True:
                try:
                    await fn()
                    return
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("ingest task %s crashed; restarting in 5s", label)
                    await asyncio.sleep(5)

        loop = asyncio.get_running_loop()
        for label, fn in (("writer", self.store.writer_loop), ("publisher", pub.loop),
                          ("prune", pub.prune_loop), ("sse", self.sse.run),
                          ("heartbeat", self.heartbeat_loop), ("snapshot", self.snapshot_server)):
            loop.create_task(supervised(label, fn))
        later = await load(self.api, self.store, self.sse)
        self.sse.ready.set()
        self.ready = True

        async def backfill_wager(d, m):
            await ledger.on_wager(self.store.pg, d, m)
        rec = Recovery(self.api, self.store, self.sse, backfill_wager)
        return [("prefetch", self.prefetch_loop), ("windows", rec.window_loop), ("detector", rec.detector_loop),
                ("sweep", rec.sweep_loop), ("health", self.health_loop), ("load_rest", lambda: load_rest(self.api, self.store, later))]

    # ------------------------------------------------------------------ REST prefetch (owns the pull budget)
    async def prefetch(self, rk):
        ok = True
        for kind, fn in (("detail", self.api.race_detail), ("runners", self.api.runners), ("pools", self.api.pools)):
            sent = now_ms()
            try:
                j = await fn(rk, prio=P_BET)
            except Exception as e:
                log.warning("prefetch %s %s: %r", kind, rk, e)
                j = None
            if j is None:
                ok = False
                continue
            items = j if isinstance(j, list) else (j.get("data") if isinstance(j, dict) and isinstance(j.get("data"), list) else [j])
            m = META()
            for d in items:
                if not isinstance(d, dict):
                    continue
                if kind == "detail":
                    self.st.race_snap_ms[rk] = max(self.st.race_snap_ms.get(rk, 0), sent)
                    self.store.handle("raceDetails", d, m)
                elif kind == "runners":
                    self.st.runner_snap_ms[rk] = max(self.st.runner_snap_ms.get(rk, 0), sent)
                    self.store.handle("raceTrip", d, m)
                else:
                    self.store.handle("poolDetails", d, m)
        return ok

    async def prefetch_loop(self):
        """Detail + runners + pools for every race at ~T-10 min and again at ~T-3 min (and legs of its
        multi-leg pools). Backfill can force a refresh by dropping st.fetched[rk]."""
        while True:
            await asyncio.sleep(3)
            now = now_ms()
            due = []
            for rk, r in list(self.st.races.items()):
                if r.get("status") not in (None, "OPEN") or r.get("cancelled"):
                    continue
                j = _jump(r)
                if not j or not (0 < j - now <= config.PREFETCH_S * 1000):
                    continue
                last = self.prefetched.get(rk, 0) if rk in self.st.fetched else 0
                if last == 0 or (j - now < 200_000 and now - last > 150_000):
                    due.append((j, rk))
            for _, rk in sorted(due)[:10]:
                if await self.prefetch(rk):
                    self.prefetched[rk] = self.st.fetched[rk] = now_ms()
                await self._legs(rk)

    async def _legs(self, rk):
        meet = rk.rsplit("~", 1)[0]
        legs = set()
        for pk in self.st.race_pools.get(rk, ()):
            p = self.st.pools.get(pk) or {}
            if int(p.get("noOfLegs") or 1) > 1:
                legs.update(str(x) for x in p.get("otherLegs") or [])
        for leg in legs:
            try:
                lrk = f"{meet}~{int(leg):02d}"
            except ValueError:
                continue
            if lrk != rk and not self.st.runners.get(lrk):
                if await self.prefetch(lrk):
                    self.prefetched[lrk] = self.st.fetched[lrk] = now_ms()

    # ------------------------------------------------------------------ heartbeat + snapshot for the bettor
    async def heartbeat_loop(self):
        while True:
            try:
                await self.store.pg.execute(
                    "INSERT INTO ingest_heartbeat(id,last_frame_ms,live_sessions,ready,pid,updated_at) "
                    "VALUES(1,$1,$2,$3,$4,now()) ON CONFLICT (id) DO UPDATE SET last_frame_ms=$1, live_sessions=$2, "
                    "ready=$3, pid=$4, updated_at=now()",
                    self.sse.last_frame_ms if self.sse else 0, len(self.sse.live_sessions) if self.sse else 0,
                    self.ready, os.getpid())
            except Exception as e:
                log.warning("heartbeat failed: %r", e)
            await asyncio.sleep(2)

    def race_summary(self, r):
        return {k: r.get(k) for k in ("raceKey", "status", "cancelled", "postTime", "predictedJumpTime",
                                      "predictedFinishTime", "poolKeys", "trigger", "triggerTime")}

    async def snapshot_server(self):
        async def races(req):
            if not self.ready:
                return web.json_response({"ready": False}, status=503)
            cutoff = now_ms() - 6 * 3600_000
            out = []
            for rk, r in list(self.st.races.items()):
                j = _jump(r)
                if j and j < cutoff:
                    continue
                s = self.race_summary(r)
                s["poolKeys"] = sorted(self.st.race_pools.get(rk, ()))
                out.append(s)
            return web.json_response({"as_of_ms": now_ms(), "races": out,
                                      "triggers": {k: v for k, v in self.st.triggers.items()}})

        async def race(req):
            rk = req.query.get("rk")
            if not self.ready:
                return web.json_response({"ready": False}, status=503)
            r = self.st.races.get(rk)
            if r is None:
                return web.json_response({"found": False}, status=404)
            pks = sorted(self.st.race_pools.get(rk, ()))
            since = now_ms() - 360_000
            odds, hist = {}, {}
            for pk in pks:
                if "|TO|WIN|" in pk:
                    if pk in self.st.odds:
                        odds[pk] = self.st.odds[pk]
                    h = [x for x in self.st.odds_hist.get(pk, []) if x[0] and x[0] >= since]
                    if not h and self.st.odds_hist.get(pk):
                        h = self.st.odds_hist[pk][-1:]
                    hist[pk] = h
            body = {"as_of_ms": now_ms(), "race": r, "poolKeys": pks,
                    "pools": [self.st.pools[pk] for pk in pks if pk in self.st.pools],
                    "runners": list((self.st.runners.get(rk) or {}).values()),
                    "odds": odds, "odds_hist": hist, "trigger": self.st.triggers.get(rk),
                    "prefetched_ms": self.prefetched.get(rk)}
            return web.Response(text=json.dumps(body, default=str), content_type="application/json")

        app = web.Application()
        app.add_routes([web.get("/races", races), web.get("/race", race)])
        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        await web.TCPSite(runner, SNAP_HOST, SNAP_PORT).start()
        log.info("snapshot endpoint on http://%s:%s", SNAP_HOST, SNAP_PORT)

    async def health_loop(self):
        while True:
            await asyncio.sleep(30)
            log.info("health sse_sessions=%s last_frame=%.1fs races=%d pools=%d q=%d "
                     "write_queue=%d write_failed=%d feed_sent=%d", len(self.sse.live_sessions), self.sse.frame_age_s(),
                     len(self.st.races), len(self.st.pools), self.sse.q.qsize(), self.store.pending,
                     self.store.cx_failed, self.store.publisher.sent)
