"""Missed-update recovery (design reviewed by Fable against GTX source, 10 Dec 2026).

1. Outage windows (sse.windows): re-pull races for the dates in play, diff against state; pull pools for
   races whose status changed / RESULTED without payoff / jumping within 30 min; runners for races within
   30 min; wagers for the race dates we bet on; transactions for the exact window.
2. Silent-miss detector (no pull cost): compare each 60 s activeRaces snapshot with state. A race whose
   status / predicted jump differs for > 90 s, or that left the snapshot while we don't hold it RESULTED
   or cancelled, gets one detail+pools pull and a `silent_misses` row.
3. Result sweep (every 5 min): races we bet on, > 10 min past predicted finish, with no payoff /
   resultConfirmed on any of our pools -> pools pull, with back-off 5/10/20 min, max 4 tries.
All rows written here carry source='rest_backfill'."""
import asyncio, datetime as dt, logging

from .api import P_BACKFILL
from .bets import jump_ms
from .util import IST, now_ms, parse_iso_ms

log = logging.getLogger("recovery")
META = lambda: {"recv_ms": now_ms(), "source": "rest_backfill", "gtx_ts": None, "sse_id_ms": None, "seq": None,
                "session": None}


def _items(j):
    if isinstance(j, list):
        return j
    if isinstance(j, dict):
        for k in ("data", "races", "runners", "pools", "items", "wagers", "transactions"):
            if isinstance(j.get(k), list):
                return j[k]
    return []


class Recovery:
    def __init__(self, api, store, sse, on_wager):
        """on_wager(d, m): applies a backfilled wager row to `bets` (ledger.on_wager)."""
        self.api, self.store, self.sse, self.on_wager = api, store, sse, on_wager
        self.st = store.state
        self.sweep_try = {}      # race_key -> (tries, next_ms)

    def _days(self):
        today = dt.datetime.now(IST).date()
        return [(today + dt.timedelta(days=o)).strftime("%Y%m%d") for o in (-1, 0, 1)]

    async def _pull_pools(self, rk, why):
        j = await self.api.pools(rk, prio=P_BACKFILL)
        m = META()
        for d in _items(j) if j is not None else []:
            if isinstance(d, dict):
                self.store.handle("poolDetails", d, m)
        return j is not None

    async def _pull_detail(self, rk):
        sent = now_ms()
        j = await self.api.race_detail(rk, prio=P_BACKFILL)
        if isinstance(j, dict) and j.get("raceKey"):
            self.st.race_snap_ms[rk] = max(self.st.race_snap_ms.get(rk, 0), sent)
            self.store.handle("raceDetails", j, META())

    async def _pull_runners(self, rk):
        sent = now_ms()
        j = await self.api.runners(rk, prio=P_BACKFILL)
        if j is not None:
            self.st.runner_snap_ms[rk] = max(self.st.runner_snap_ms.get(rk, 0), sent)
            m = META()
            for d in _items(j):
                if isinstance(d, dict):
                    self.store.handle("raceTrip", d, m)

    # ---------------------------------------------------------------- 1. outage windows
    async def window_loop(self):
        while True:
            start, end, kind = await self.sse.windows.get()
            # merge windows that queued up meanwhile
            while not self.sse.windows.empty():
                s2, e2, _ = self.sse.windows.get_nowait()
                start, end = min(start, s2), max(end, e2)
            try:
                await self.backfill_window(start, end, kind)
                await self.store.pg.execute("UPDATE stream_gaps SET backfilled_at=now() WHERE window_start_ms=$1", start)
            except Exception:
                log.exception("backfill failed")

    async def backfill_window(self, start, end, kind):
        t0 = now_ms()
        calls = 0
        changed, now = [], now_ms()
        our_races = {r["race_key"] for r in await self.store.pg.fetch(
            "SELECT DISTINCT race_key FROM bets WHERE created_at > now() - interval '2 days'")}
        for day in self._days():
            sent = now_ms()
            j = await self.api.races(day, prio=P_BACKFILL)
            calls += 1
            m = META()
            for d in _items(j) if j is not None else []:
                if not isinstance(d, dict) or not d.get("raceKey"):
                    continue
                rk = d["raceKey"]
                prev = self.st.races.get(rk, {})
                diff = (prev.get("status") != d.get("status") or prev.get("trigger") != d.get("trigger")
                        or prev.get("finishingOrder") != d.get("finishingOrder")
                        or bool(prev.get("cancelled")) != bool(d.get("cancelled")))
                self.st.race_snap_ms[rk] = max(self.st.race_snap_ms.get(rk, 0), sent)
                self.store.handle("raceDetails", d, m)
                jm = jump_ms(d) or 0
                soon = now - 600_000 < jm < now + 1_800_000
                resulted_no_payoff = d.get("status") == "RESULTED" and rk in our_races and not any(
                    (self.st.pools.get(pk) or {}).get("payoff") for pk in self.st.race_pools.get(rk, ()))
                if diff or soon or resulted_no_payoff:
                    changed.append((rk, soon, diff))
        for rk, soon, diff in changed:
            await self._pull_pools(rk, "window")
            calls += 1
            if soon:
                await self._pull_runners(rk)
                calls += 1
                self.st.fetched.pop(rk, None)    # let prefetch refresh before betting
        # our wagers: one api-mgr pull per race date we bet on in the window (same shape as SSE `wager`)
        days = {r["d"] for r in await self.store.pg.fetch(
            "SELECT DISTINCT left(race_key,8) d FROM bets WHERE submit_ms > $1 - 86400000", start)}
        for day in sorted(days):
            page = None
            for _ in range(10):
                j = await self.api.wagers(day, page)
                calls += 1
                for w in _items(j) if j is not None else []:
                    if isinstance(w, dict):
                        self.store.handle("wager", w, META())
                        await self.on_wager(w, META())
                page = j.get("pageState") if isinstance(j, dict) else None
                if not page:
                    break
        # transactions for the exact window (halve on more=true)
        calls += await self._transactions(start - 5_000, end + 5_000)
        n = await self.store.pg.fetchval("SELECT count(*) FROM stream_gaps WHERE window_start_ms IS NOT NULL")
        log.info("backfill %s window %.1fs: %d races refreshed, %d REST calls, %.1fs (windows so far %s)",
                 kind, (end - start) / 1000, len(changed), calls, (now_ms() - t0) / 1000, n)

    async def _transactions(self, a, b, depth=0):
        iso = lambda ms: dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        j = await self.api.transactions(iso(a), iso(b))
        calls = 1
        if isinstance(j, dict) and j.get("more") and depth < 6 and b - a > 2000:
            mid = (a + b) // 2
            return calls + await self._transactions(a, mid, depth + 1) + await self._transactions(mid, b, depth + 1)
        for t in _items(j) if j is not None else []:
            if isinstance(t, dict):
                self.store.handle("transaction", t, META())
        return calls

    # ---------------------------------------------------------------- 2. activeRaces silent-miss detector
    async def detector_loop(self):
        seen_snap = 0
        while True:
            await asyncio.sleep(15)
            try:
                if self.st.active_ms == seen_snap or not self.sse.ready.is_set():
                    continue
                seen_snap = self.st.active_ms
                await self._detect()
            except Exception:
                log.exception("detector failed")

    async def _detect(self):
        now, snap = now_ms(), self.st.active
        todo = []
        for rk, v in snap.items():
            r = self.st.races.get(rk)
            if r is None or r.get("_from_snapshot"):
                continue
            s_status, s_jump = v.get("s"), parse_iso_ms(v.get("predJ"))
            mism = None
            if s_status and r.get("status") and s_status != r.get("status"):
                # the snapshot lags; only a snapshot AHEAD of us counts (e.g. snapshot CLOSED, we OPEN)
                order = {"INIT": 0, "OPEN": 1, "CLOSED": 2, "RESULTED": 3}
                if order.get(s_status, 0) > order.get(r.get("status"), 0):
                    mism = f"status snap={s_status} state={r.get('status')}"
            if not mism and s_jump and jump_ms(r) and abs(s_jump - jump_ms(r)) > 60_000:
                mism = f"predJ snap={v.get('predJ')} state={r.get('predictedJumpTime')}"
            if mism:
                first = self.st.mismatch.setdefault(rk, now)
                if now - first > 90_000:
                    todo.append((rk, "snapshot_mismatch", mism))
            else:
                self.st.mismatch.pop(rk, None)
        # races that left the snapshot (terminal) while we still hold them non-terminal
        for rk, r in list(self.st.races.items()):
            if rk in snap or r.get("status") == "RESULTED" or r.get("cancelled") or r.get("_from_snapshot"):
                continue
            j = jump_ms(r)
            if j and now - 6 * 3600_000 < j < now - 120_000 and rk in self.st.race_pools:
                first = self.st.mismatch.setdefault(rk, now)
                if now - first > 90_000:
                    todo.append((rk, "left_snapshot", f"state={r.get('status')}"))
        for rk, kind, detail in todo[:20]:
            self.st.mismatch[rk] = now + 600_000   # don't re-pull the same race for 10 min
            await self.store.pg.execute("INSERT INTO silent_misses(race_key,kind,detail) VALUES($1,$2,$3)", rk, kind, detail)
            log.warning("silent miss %s %s: %s -> re-pull", rk, kind, detail)
            await self._pull_detail(rk)
            await self._pull_pools(rk, kind)

    # ---------------------------------------------------------------- 3. result sweep for our races
    async def sweep_loop(self):
        while True:
            await asyncio.sleep(300)
            try:
                await self._sweep()
            except Exception:
                log.exception("sweep failed")

    async def _sweep(self):
        now = now_ms()
        rows = await self.store.pg.fetch(
            "SELECT DISTINCT race_key FROM bets WHERE state NOT IN ('FAILED') AND created_at > now() - interval '2 days'")
        for row in rows:
            rk = row["race_key"]
            r = self.st.races.get(rk, {})
            fin = parse_iso_ms(r.get("predictedFinishTime")) or ((jump_ms(r) or now) + 300_000)
            if now < fin + 600_000:
                continue
            ours = [pk for pk in await self._our_pools(rk)]
            if ours and all((self.st.pools.get(pk) or {}).get("payoff") or (self.st.pools.get(pk) or {}).get("resultConfirmed")
                            for pk in ours):
                continue
            tries, nxt = self.sweep_try.get(rk, (0, 0))
            if tries >= 4 or now < nxt:
                continue
            self.sweep_try[rk] = (tries + 1, now + 300_000 * (2 ** tries))
            got_before = sum(1 for pk in ours if (self.st.pools.get(pk) or {}).get("payoff"))
            await self._pull_pools(rk, "sweep")
            got_after = sum(1 for pk in ours if (self.st.pools.get(pk) or {}).get("payoff"))
            if got_after > got_before:
                await self.store.pg.execute("INSERT INTO silent_misses(race_key,kind,detail) VALUES($1,'result_sweep',$2)",
                                            rk, f"{got_after - got_before} pools got payoff by pull")
                log.warning("sweep: %s payoff found by pull, not seen on stream", rk)

    async def _our_pools(self, rk):
        return [r["pool_key"] for r in await self.store.pg.fetch(
            "SELECT DISTINCT pool_key FROM bets WHERE race_key=$1 AND state<>'FAILED'", rk)]
