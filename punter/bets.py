"""All-pool fan-out builder, concurrent executor, bet state machine and settlement.

Identity: GTX keys a wager as  localDate#tenantId#betId  (race local date). The wager API returns it
Base64-encoded (`wagerKey`); SSE / api-mgr wagers carry the raw form (`wagerKey`) plus `encodedWagerKey`.
`referenceId` is NOT our betId (exchange wagers only). We always resolve bets by betId parsed from the key."""
import asyncio, logging, math, time
from collections import deque
from decimal import Decimal


from . import config
from .api import EdgeBlocked, P_BET, wager_key_b64
from . import ledger
from .ledger import TERMINAL
from .strategy import RaceContext
from .util import new_bet_id, now_ms, parse_iso_ms, jdump

log = logging.getLogger("bets")

LOCAL_CODES = {"LOCAL_HALT", "LOCAL_BUDGET", "LOCAL_LATE", "LOCAL_BACKPRESSURE", "EDGE_429", "NOT_CREATED"}
OPENISH = ("NEW", "SUBMITTING", "UNKNOWN", "ACKED_PENDING")
# Probation: only these mean "our bet shape is wrong for this pool type".
SHAPE_CODES = {"INVALID_SELECTIONS", "INVALID_COMBINATION", "INVALID_INVESTMENT", "INVALID_BET_MIN",
               "INVALID_BET_INCREMENT", "INVALID_BET_MAX"}
# Pool types whose shape we cannot build as one plain combination: never probe them.
UNSUPPORTED = {"TWIN_TRI", "TWIN_SUPER", "TWIN_QNL", "DOUBLE_TRIO", "TRIPPLE_TRIO", "TRIPLETRIO", "DOUBLE_QNL",
               "DOUBLE_EXA", "PARLAY", "VPICK", "ONETWOTHREE"}
# Bet as soon as one of these race triggers arrives (fallback: T-BET_AT_S by the clock).
BET_TRIGGERS = {"THREE_TO_GO", "TWO_TO_GO", "ONE_TO_GO", "BEHIND_THE_GATE", "FIRST_HORSE_IN"}
# Seen live (Warrnambool R7, 10 Dec): BEHIND_THE_GATE, FIRST_HORSE_IN and THREE_TO_GO arrived together 35 s
# before RACE_JUMP, so every pre-race trigger means "about 30 s left".
TRIGGER_WINDOW_S = {"THREE_TO_GO": 30, "TWO_TO_GO": 30, "ONE_TO_GO": 25, "BEHIND_THE_GATE": 30, "FIRST_HORSE_IN": 25}
LATE_TRIGGERS = {"LAST_HORSE_IN", "RACE_JUMP", "RACE_FINISH"}
COMPONENTS = {"WP": 2, "WS": 2, "PS": 2, "WPS": 3}


def jump_ms(race):
    return parse_iso_ms(race.get("predictedJumpTime")) or parse_iso_ms(race.get("postTime"))


def _num(x):
    try:
        return None if x is None else float(x)
    except Exception:
        return None




def _on_grid(x, mn, inc):
    """GTX MinimumIncrementRounding: x must equal min + k*inc (k >= 0)."""
    if inc <= 0:
        return abs(x - mn) < 1e-9
    k = (x - mn) / inc
    return x >= mn - 1e-9 and abs(k - round(k)) < 1e-6


def stake(pool, combos, want=None):
    """Smallest per-selection stake GTX will accept for `combos` combinations, or (None, reason).
    Mirrors WagerService.poolValidateAndGetActiveRunners: perSel >= minBetAmt and on min+k*inc,
    perSel <= maxBetAmt; total (perSel*combos) also on min+k*inc, <= maxBetCost; and >= minBetCost /
    minimumStake (conservative: not checked by that method but set by some totes)."""
    mn = _num(pool.get("minBetAmt"))
    if mn is None:
        return None, "pool has no minBetAmt"
    inc = _num(pool.get("incBetAmt")) or 0.0
    mx_sel, mx_cost = _num(pool.get("maxBetAmt")), _num(pool.get("maxBetCost"))
    min_cost = max([v for v in (_num(pool.get("minBetCost")), _num(pool.get("minimumStake"))) if v] or [0.0])
    need = max(mn, want or 0.0)
    k0 = 0 if inc <= 0 or need <= mn else math.ceil(round((need - mn) / inc, 6))
    for k in range(k0, k0 + 400 if inc > 0 else k0 + 1):
        per = round(mn + k * inc, 2)
        total = round(per * combos, 2)
        if mx_sel and per > mx_sel + 1e-9:
            return None, f"stake {per} > maxBetAmt {mx_sel}"
        if mx_cost and total > mx_cost + 1e-9:
            return None, f"cost {total} > maxBetCost {mx_cost}"
        if total + 1e-9 < min_cost or not _on_grid(total, mn, inc):
            continue
        return per, None
    return None, "no stake on the pool grid"


REVERSE_POOLS = {"QUINELLA", "SWINGER", "OMNI", "QUINELLA_PLACE"}


def count_combinations(pool_type, selections, legs_n):
    """Mirror of GTX CombinationUtils.combinationWithoutBetOption."""
    sets = [list(dict.fromkeys(pos)) for pos in selections]
    if pool_type in COMPONENTS:
        return sum(len(s) for s in sets) * COMPONENTS[pool_type]
    if legs_n > 1:
        return math.prod(len(s) for s in sets)
    seen = set()

    def walk(i, cur):
        if i == len(sets):
            if pool_type == "TRIO":
                seen.add("*".join(sorted(cur)))
            elif pool_type in REVERSE_POOLS:
                f, b = "*".join(cur), "*".join(reversed(cur))
                seen.add(min(f, b))
            else:
                seen.add("*".join(cur))
            return
        for r in sets[i]:
            if r not in cur:
                walk(i + 1, cur + [r])
    walk(0, [])
    return len(seen)


def _closed_code(code):
    return bool(code) and "CLOSED" in str(code)


class Engine:
    def __init__(self, api, store, strategy, sse, loader=None):
        """sse: anything with .ready (Event) and .frame_age_s() (the ingest service's stream health).
        loader: betting-service mode, reads race data from the ingest snapshot instead of the data API."""
        self.api, self.store, self.strategy, self.sse, self.loader = api, store, strategy, sse, loader
        self.pg = store.pg
        self.st = store.state
        self.sem = asyncio.Semaphore(config.CONCURRENCY)
        self.halted = None
        self.paused = "starting"      # cleared by guard_loop once stream data is fresh (self-recovering)
        self.process_start = now_ms()
        self.inflight = set()          # bet ids submitted and not yet CONFIRMED/terminal
        self.bet_races = set()
        self.probation = {}            # pool_type -> (state, hits, updated_ms)
        self.probation_busy = set()
        self.http_ms = deque(maxlen=50)
        self.outcomes = deque(maxlen=40)   # (ok, code) final outcomes (HTTP FAILED or SSE CONFIRMED/FAILED)
        self.prefetching = set()
        self.loading = set()
        self.prefetch_try = {}
        self.run_id = "live-" + time.strftime("%Y%m%d")

    async def load(self):
        for r in await self.pg.fetch("SELECT pool_type, state, hits, extract(epoch from updated_at)*1000 u FROM pool_probation"):
            self.probation[r["pool_type"]] = (r["state"], r["hits"] or 0, float(r["u"]))
        for r in await self.pg.fetch("SELECT race_key FROM race_claims WHERE claimed_at > now() - interval '3 days' "
                                     "UNION SELECT DISTINCT race_key FROM bets WHERE created_at > now() - interval '2 days'"):
            self.bet_races.add(r["race_key"])
        # crash recovery: anything not known to be accepted or final gets resolved through query/tote
        rows = await self.pg.fetch("SELECT bet_id FROM bets WHERE state IN ('NEW','SUBMITTING','UNKNOWN','ACKED_PENDING') "
                                   "AND created_at > now() - interval '2 days'")
        for r in rows:
            await self.pg.execute("UPDATE bets SET state='UNKNOWN' WHERE bet_id=$1 AND state IN ('NEW','SUBMITTING')", r["bet_id"])
            self.inflight.add(r["bet_id"])
            asyncio.create_task(self.resolve_unknown(r["bet_id"], first_wait=1))
        if rows:
            log.info("recovering %d open bets from a previous run", len(rows))

    # ------------------------------------------------------------- breakers
    async def halt(self, reason):
        if not self.halted:
            self.halted = reason
            log.error("BETTING HALTED: %s", reason)
            await self.pg.execute("INSERT INTO control(k,v) VALUES('halt',$1) ON CONFLICT (k) DO UPDATE SET v=$1, updated_at=now()", reason)

    async def guard_loop(self):
        while True:
            await asyncio.sleep(3)
            try:
                if config.KILL_FILE.exists():
                    await self.halt("kill file")
                v = await self.pg.fetchval("SELECT v FROM control WHERE k='halt'")
                if v and not self.halted:
                    self.halted = v
                    log.error("BETTING HALTED (db flag): %s", v)
                if not v and self.halted and not config.KILL_FILE.exists():
                    log.warning("halt cleared, betting resumes")
                    self.halted = None
                    self.http_ms.clear()
                    self.outcomes.clear()
                age = self.sse.frame_age_s() if self.sse.ready.is_set() else 1e9
                paused = f"stream data {age:.0f}s old" if age > config.BRK_SSE_DOWN_S else None
                if paused != self.paused:
                    log.warning("betting %s", f"PAUSED: {paused}" if paused else "unpaused: stream data fresh")
                    self.paused = paused
                now = now_ms()
                stale = await self.pg.fetchval(
                    "SELECT count(*) FROM bets WHERE state IN ('ACKED_PENDING','UNKNOWN') AND submit_ms BETWEEN $1 AND $2 "
                    "AND submit_ms > $3", now - 1_800_000, now - config.BRK_PENDING_S * 1000, self.process_start)
                if stale:
                    await self.halt(f"{stale} bets pending > {config.BRK_PENDING_S}s")
                if len(self.http_ms) >= 20:
                    p95 = sorted(list(self.http_ms)[-20:])[18]
                    if p95 > config.BRK_HTTP_P95_S * 1000:
                        await self.halt(f"placement p95 {p95:.0f}ms")
            except Exception:
                log.exception("guard tick failed")

    async def record_outcome(self, pool_type, ok, code):
        """Final outcome of a bet (tote accepted or rejected). Drives probation + failure breakers."""
        if code and _closed_code(code):
            return  # race/pool closed at the host: timing, not a fault
        self.outcomes.append((ok, code))
        await self._probation(pool_type, ok, code)
        if not ok and code in config.STOP_CODES:
            await self.halt(f"stop code {code}")
        recent = list(self.outcomes)[-20:]
        if len(recent) >= 10 and sum(1 for o, _ in recent if not o) / len(recent) > 0.5:
            codes = {}
            for o, c in recent:
                if not o:
                    codes[c] = codes.get(c, 0) + 1
            await self.halt(f"tote failure ratio {sum(codes.values())}/{len(recent)} {codes}")

    def can_bet(self):
        if config.BETTING != "on" or self.halted or self.paused:
            return False
        if config.ENV == "prod" and not config.PROD_BETS:
            return False
        return True

    async def budget_ok(self, amount):
        if config.BUDGET == "unlimited":
            return True
        spent = await self.pg.fetchval(
            "SELECT coalesce(sum(total_cost),0) FROM bets WHERE state<>'FAILED' AND "
            "(created_at AT TIME ZONE $1)::date = (now() AT TIME ZONE $1)::date", config.TZ)
        return float(spent) + amount <= float(config.BUDGET)

    # ------------------------------------------------------------- data prefetch
    async def prefetch(self, rk, prio=P_BET):
        """Detail + runners + pools by REST. Marks the race fetched only when all three succeed."""
        if self.loader is not None:
            try:
                return await self.loader.load(rk)
            except Exception as e:
                log.warning("snapshot load %s failed: %r", rk, e)
                return False
        if rk in self.prefetching:
            return False
        self.prefetching.add(rk)
        try:
            ok = True
            for kind, fn in (("detail", self.api.race_detail), ("runners", self.api.runners), ("pools", self.api.pools)):
                sent = now_ms()
                try:
                    j = await fn(rk, prio=prio)
                except Exception as e:
                    log.warning("prefetch %s %s failed: %r", kind, rk, e)
                    j = None
                if j is None:
                    ok = False
                    continue
                m = {"recv_ms": now_ms(), "source": "rest", "gtx_ts": None, "sse_id_ms": None, "seq": None, "session": None}
                items = j if isinstance(j, list) else (j.get("data") if isinstance(j, dict) and isinstance(j.get("data"), list) else [j])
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
            if ok:
                self.st.fetched[rk] = now_ms()
            return ok
        finally:
            self.prefetching.discard(rk)

    def active_runners(self, rk):
        rr = self.st.runners.get(rk) or {}
        # GTX counts a runner active only when scratchType is null or NONE
        act = {no for no, d in rr.items() if not d.get("scrached") and d.get("scratchType") in (None, "NONE")}
        if act:
            return act
        for pk in self.st.race_pools.get(rk, ()):
            if "|WIN|" in pk and pk in self.st.odds:
                return set(self.st.odds[pk][1])
        return set()

    def win_history(self, rk):
        """[(time_id, {runner: odds})] for the race's biggest WIN pool (any currency), oldest..newest."""
        win = [pk for pk in self.st.race_pools.get(rk, ()) if "|WIN|" in pk and self.st.odds_hist.get(pk)]
        if not win:
            return []
        pk = sorted(win, key=lambda p: -((self.st.odds.get(p) or (0, 0, 0))[2] or 0))[0]
        return list(self.st.odds_hist[pk])

    def race_probs(self, rk):
        act = self.active_runners(rk)
        probs, feats = self.strategy.model.probabilities(self.win_history(rk), act)
        if not probs and act:   # no odds yet: flat prior, program-number order breaks ties
            probs = {r: 1.0 / len(act) for r in act}
        return probs, feats

    @staticmethod
    def pool_ccy(pk):
        p = pk.split("|")
        return p[3] if len(p) > 3 else None

    def probation_state(self, pt):
        st, hits, upd = self.probation.get(pt, (None, 0, 0))
        if st == "REJECTED" and now_ms() - upd > 86_400_000:
            return None  # rejection expires after a day
        return st

    # ------------------------------------------------------------- fan-out
    def eligible_pools(self, rk):
        pools, skipped = [], []
        # one pool per pool type: the wallet-currency pool if the race has one, else any currency
        by_type = {}
        for pk in sorted(self.st.race_pools.get(rk, ())):
            if not self._ccy_ok(pk):
                continue
            parts = pk.split("|")
            if len(parts) < 4 or parts[1] != "TO":
                continue
            cur = by_type.get(parts[2])
            if cur is None or (self.pool_ccy(pk) == config.WALLET_CCY and self.pool_ccy(cur) != config.WALLET_CCY):
                by_type[parts[2]] = pk
        for pk in sorted(by_type.values()):
            p = self.st.pools.get(pk)
            if not p:
                skipped.append((pk, "no poolDetails"))
                continue
            pt = p.get("poolType")
            pst = self.probation_state(pt)
            why = None
            if p.get("oddsType") != "TO" or p.get("exchangePool"):
                why = "not tote"
            elif p.get("cancelled") or p.get("enabled") is False:
                why = "cancelled/disabled"
            elif p.get("status") != "OPEN":
                why = f"status {p.get('status')}"
            elif pt in config.POOL_EXCLUDE or pt in UNSUPPORTED:
                why = "excluded"
            elif pst == "REJECTED":
                why = "rejected type"
            elif pst != "OK" and pt in self.probation_busy:
                why = "probation busy"
            if why:
                skipped.append((pk, why))
            else:
                pools.append(dict(p, poolKey=pk))
        return pools, skipped

    def build_bets(self, rk):
        """Strategy decides selections + per-selection stake; the engine validates them exactly as GTX would."""
        pools, skipped = self.eligible_pools(rk)
        if not pools:
            return [], skipped
        probs, feats = self.race_probs(rk)
        act = self.active_runners(rk)
        ctx = RaceContext(rk, self.st.races.get(rk, {}), act, pools, probs, {}, feats)
        for p in pools:
            if int(p.get("noOfLegs") or 1) > 1:
                for lk in ctx.legs(p):
                    if lk != rk and lk not in ctx.leg_probs:
                        ctx.leg_probs[lk] = self.race_probs(lk)[0]
        by_key = {p["poolKey"]: p for p in pools}
        out = []
        try:
            intents = self.strategy.decide(ctx)
        except Exception:
            log.exception("strategy.decide failed for %s", rk)
            return [], skipped + [("*", "strategy error")]
        for it in intents:
            p = by_key.get(it.pool_key)
            if p is None:
                skipped.append((it.pool_key, "intent for ineligible pool"))
                continue
            pt = p.get("poolType")
            legs_n = int(p.get("noOfLegs") or 1)
            sel = [[str(x) for x in pos] for pos in it.selections]
            want = legs_n if legs_n > 1 else int(p.get("noOfSels") or 1)
            if len(sel) != want:
                skipped.append((it.pool_key, f"selections need {want} lists"))
                continue
            if any(not pos for pos in sel):
                skipped.append((it.pool_key, "empty position/leg"))
                continue
            mxs = int(p.get("maxNoOfSels") or 0)
            if mxs and any(len(set(pos)) > mxs for pos in sel):
                skipped.append((it.pool_key, f"> maxNoOfSels {mxs}"))
                continue
            if legs_n == 1:
                if any(r not in act for pos in sel for r in pos):
                    skipped.append((it.pool_key, "scratched/unknown runner"))
                    continue
            else:
                bad = None
                for lk, pos in zip(ctx.legs(p), sel):
                    lr = self.st.races.get(lk) or {}
                    if lr.get("status") != "OPEN" or lr.get("cancelled"):
                        bad = f"leg {lk[-2:]} {lr.get('status') or 'unknown'}"
                        break
                    if any(r not in self.active_runners(lk) for r in pos):
                        bad = f"leg {lk[-2:]} scratched/unknown runner"
                        break
                if bad:
                    skipped.append((it.pool_key, bad))
                    continue
            combos = count_combinations(pt, sel, legs_n)
            if combos <= 0:
                skipped.append((it.pool_key, "0 combinations"))
                continue
            if p.get("minCombs") and combos < int(p["minCombs"]) or p.get("maxCombs") and combos > int(p["maxCombs"]):
                skipped.append((it.pool_key, f"{combos} combos outside pool limits"))
                continue
            amt, why = stake(p, combos, it.per_sel_amt)
            if amt is None:
                skipped.append((it.pool_key, why))
                continue
            total = round(amt * combos, 2)
            out.append({"pool_key": it.pool_key, "pool_type": pt, "currency": config.WALLET_CCY, "selections": sel,
                        "amt": amt, "combinations": combos, "total": total, "model": self.strategy.name,
                        "features": {"probs": {r: round(v, 4) for r, v in sorted(probs.items(), key=lambda kv: -kv[1])[:8]},
                                     "note": it.note, "pool_currency": p.get("currency")}})
        return out, skipped

    # ------------------------------------------------------------- loops
    async def strategy_loop(self):
        while True:
            await asyncio.sleep(2)
            try:
                await self._strategy_tick()
            except Exception:
                log.exception("strategy tick failed")

    def _has_ccy(self, rk):
        return any(self._ccy_ok(p) for p in self.st.race_pools.get(rk, ()))

    @classmethod
    def _ccy_ok(cls, pk):
        return "*" in config.BET_CURRENCIES or cls.pool_ccy(pk) in config.BET_CURRENCIES

    async def _strategy_tick(self):
        now = now_ms()
        for rk, race in list(self.st.races.items()):
            if race.get("status") not in (None, "OPEN") or race.get("cancelled") or not self._has_ccy(rk):
                continue
            j = jump_ms(race)
            if j is None:
                continue
            ttj = (j - now) / 1000
            if not (0 < ttj <= config.PREFETCH_S):
                continue
            if self.loader is None and rk not in self.st.fetched and now - self.prefetch_try.get(rk, 0) > 30_000:
                self.prefetch_try[rk] = now
                asyncio.create_task(self._prefetch_with_legs(rk))
            if rk in self.bet_races or not self.can_bet():
                continue
            trig = self.st.triggers.get(rk)
            by_trigger = bool(trig and trig[0] in BET_TRIGGERS)
            if trig and trig[0] in LATE_TRIGGERS:
                continue   # loading finished / off: too late
            if by_trigger or config.BET_CUTOFF_S < ttj <= config.BET_AT_S:
                await self.try_fanout(rk, race, ttj, j, trig if by_trigger else None)

    async def on_trigger(self, d, m):
        """Called directly from the stream handler so a trigger fans out without waiting for the 2 s tick."""
        rk, tg = d.get("raceKey"), d.get("trigger")
        if now_ms() - m["recv_ms"] > 20_000:
            return   # replayed from the bootstrap buffer: the strategy tick handles it with the stored trigger
        if tg not in BET_TRIGGERS or not rk or rk in self.bet_races:
            return
        race = self.st.races.get(rk) or {}
        why = None
        if not self.can_bet():
            why = f"betting halted ({self.halted})" if self.halted else "betting off"
        elif race.get("cancelled"):
            why = "race cancelled"
        elif race.get("status") not in (None, "OPEN"):
            why = f"race {race.get('status')}"
        elif not self._has_ccy(rk):
            why = "no pools"
        if why:
            log.info("trigger %s %s: no bets, %s", tg, rk, why)
            return
        j = jump_ms(race)
        ttj = ((j - now_ms()) / 1000) if j else 999
        await self.try_fanout(rk, race, ttj, j, (d.get("trigger"), d.get("timestamp"), m["recv_ms"]))

    async def try_fanout(self, rk, race, ttj, j, trig):
        now = now_ms()
        if rk in self.bet_races or rk in self.loading:
            return
        if race.get("status") != "OPEN" or race.get("cancelled"):
            if self.loader is None and race.get("status") is None and now - self.prefetch_try.get(rk, 0) > 10_000:
                self.prefetch_try[rk] = now
                asyncio.create_task(self._prefetch_with_legs(rk))
            return
        # deadline first: a trigger means ~30 s left, the clock means jump - cut-off
        deadline = (j - config.BET_CUTOFF_S * 1000) if j else None
        if trig:
            td = trig[2] + TRIGGER_WINDOW_S.get(trig[0], 30) * 1000
            deadline = td if deadline is None or deadline < now else min(td, max(deadline, now + 10_000))
        if deadline is None or now >= deadline:
            return
        if self.loader is not None:
            if now - self.prefetch_try.get(rk, 0) < 5_000:
                return            # loaded <5 s ago and nothing to bet: back off
            self.prefetch_try[rk] = now
            self.loading.add(rk)
            try:
                await self._prefetch_with_legs(rk, fresh=True)
            finally:
                self.loading.discard(rk)
            race = self.st.races.get(rk, race)
            if race.get("status") != "OPEN" or race.get("cancelled"):
                log.info("%s: no bets, race %s after reload", rk, race.get("status"))
                self.bet_races.add(rk)
                return
            now = now_ms()
            if now >= deadline:
                log.info("%s: no bets, deadline passed while loading", rk)
                return
        elif rk not in self.st.fetched:
            if now - self.prefetch_try.get(rk, 0) > 10_000:
                self.prefetch_try[rk] = now
                asyncio.create_task(self._prefetch_with_legs(rk))
            return
        bets, skipped = self.build_bets(rk)
        missing = any(w == "no poolDetails" for _, w in skipped)
        if not bets and missing and deadline - now > 10_000:
            if self.loader is None and now - self.prefetch_try.get(rk, 0) > 10_000:
                self.prefetch_try[rk] = now
                asyncio.create_task(self._prefetch_with_legs(rk))
            return   # retried on a later tick until the deadline
        self.bet_races.add(rk)
        asyncio.create_task(self.fanout(rk, ttj, bets, skipped, deadline, trig))

    async def _prefetch_with_legs(self, rk, fresh=False):
        await self.prefetch(rk)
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
            if lrk != rk and (fresh or lrk not in self.st.fetched):
                await self.prefetch(lrk)

    async def fanout(self, rk, ttj, bets, skipped, deadline, trig=None):
        why = f"trigger {trig[0]}" if trig else "clock"
        log.info("fan-out %s T-%.0fs by %s: %d bets, skipped %s", rk, ttj, why, len(bets),
                 ", ".join(f"{pk.split('|')[2]}:{w}" for pk, w in skipped) or "-")
        if not bets:
            return
        for b in bets:
            b["features"]["fired_by"] = trig[0] if trig else "clock"
            if trig:
                b["features"]["trigger_ts"] = trig[1]
        await self.insert_and_place(rk, bets, "strategy", self.run_id, deadline, claim=True)

    async def insert_and_place(self, rk, bets, mode, run_id, deadline_ms, claim=False):
        for b in bets:
            b["bet_id"] = new_bet_id()
            b["deadline_ms"] = deadline_ms
            if self.probation_state(b["pool_type"]) != "OK":
                self.probation_busy.add(b["pool_type"])
        async with self.pg.acquire() as c, c.transaction():
            if claim and not await c.fetchval("INSERT INTO race_claims(race_key, run_id) VALUES($1,$2) "
                                              "ON CONFLICT DO NOTHING RETURNING 1", rk, run_id):
                log.warning("%s already claimed by another fan-out; not betting", rk)
                return
            for b in bets:
                await c.execute("INSERT INTO bets(bet_id,run_id,mode,race_key,pool_key,pool_type,currency,selections,"
                                "per_sel_amt,combinations,total_cost,model,features,state,deadline_ms,process_start) "
                                "VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,'NEW',$14,$15)",
                                b["bet_id"], run_id, mode, rk, b["pool_key"], b["pool_type"], b["currency"],
                                jdump(b["selections"]), Decimal(str(b["amt"])), b["combinations"],
                                Decimal(str(b["total"])), b["model"], jdump(b["features"]), deadline_ms,
                                self.process_start)
        res = await asyncio.gather(*(self.place_one(rk, b) for b in bets), return_exceptions=True)
        for r in res:
            if isinstance(r, Exception):
                log.error("place_one crashed: %r", r)

    async def place_one(self, rk, b):
        bid, pt = b["bet_id"], b["pool_type"]
        try:
            if not self.can_bet() or not await self.budget_ok(b["total"]):
                await self._transition(bid, "FAILED", "local", extra={"error_code": "LOCAL_" + ("HALT" if self.halted else "BUDGET")})
                return
            t_wait = time.monotonic()
            while len(self.inflight) >= config.MAX_UNCONFIRMED:
                if time.monotonic() - t_wait > 30:
                    await self._transition(bid, "FAILED", "local", extra={"error_code": "LOCAL_BACKPRESSURE"})
                    return
                await asyncio.sleep(0.2)
            async with self.sem:
                # re-check after waiting: halt / kill / cut-off may have happened meanwhile
                if not self.can_bet():
                    await self._transition(bid, "FAILED", "local", extra={"error_code": "LOCAL_HALT"})
                    return
                if now_ms() > b["deadline_ms"]:
                    await self._transition(bid, "FAILED", "local", extra={"error_code": "LOCAL_LATE"})
                    return
                body = {"betId": bid, "tenantId": config.TENANT, "raceKey": rk, "poolType": pt,
                        "currency": b["currency"], "selections": b["selections"], "perSelAmt": b["amt"],
                        "combinations": b["combinations"], "totalCost": b["total"], "metadata": {"source": "gtxpunter"}}
                await self._transition(bid, "SUBMITTING", "local")
                self.inflight.add(bid)
                sent = now_ms()
                try:
                    status, j, sent, resp = await self.api.place(body)
                except EdgeBlocked as e:
                    if e.not_created:
                        self.inflight.discard(bid)
                        await self._transition(bid, "FAILED", "http", detail={"edge": str(e)},
                                               extra={"submit_ms": sent, "error_code": "EDGE_429"})
                    else:
                        await self._transition(bid, "UNKNOWN", "http", detail={"edge": str(e)}, extra={"submit_ms": sent})
                        asyncio.create_task(self.resolve_unknown(bid))
                    await self.halt("edge block: " + str(e))
                    return
                except Exception as e:   # timeout, transport, login backoff, anything: outcome unknown
                    await self._transition(bid, "UNKNOWN", "http", detail={"error": repr(e)[:300]}, extra={"submit_ms": sent})
                    asyncio.create_task(self.resolve_unknown(bid))
                    return
            self.http_ms.append(resp - sent)
            d = j if isinstance(j, dict) else {}
            bs = str(d.get("betStatus") or "")
            wk = d.get("wagerKey")
            code = d.get("errorCode")
            extra = {"submit_ms": sent, "resp_ms": resp, "http_status": status, "resp_body": jdump(j),
                     "ack_status": bs or None, "wager_key": wk, "gtx_status": bs or None, "error_code": code,
                     "error_args": jdump(d.get("errorArgs")) if d.get("errorArgs") else None}
            if status == 200 and bs == "PENDING":
                await self._transition(bid, "ACKED_PENDING", "http", extra=extra)
            elif status == 200 and bs == "CONFIRMED":
                if await self._transition(bid, "CONFIRMED", "http", extra=extra):
                    await self.pg.execute("UPDATE bets SET confirmed_seen_ms=coalesce(confirmed_seen_ms,$2), "
                                          "confirm_source=coalesce(confirm_source,'http') WHERE bet_id=$1", bid, resp)
            elif (400 <= status < 500 and code) or (status == 200 and bs in ("REJECTED", "FAILED", "DECLINED", "CANCELLED")):
                # GTX explicitly rejected it (validation / business rule): it definitively did not place.
                await self._transition(bid, "FAILED", "http", extra=extra)
                log.warning("bet %s %s %s rejected: http=%s code=%s %s", bid, rk, pt, status, code, jdump(j)[:300])
            else:
                # 5xx, or a reply with no usable betStatus: the bet may be live at the tote. Never guess FAILED
                # (that would drop a live bet from exposure and settlement) — go to UNKNOWN and ask query/tote.
                await self._transition(bid, "UNKNOWN", "http", extra=extra)
                asyncio.create_task(self.resolve_unknown(bid))
                log.warning("bet %s %s %s ambiguous reply (http=%s code=%s) -> UNKNOWN, querying tote",
                            bid, rk, pt, status, code)
            # probation + failure breakers are driven from bet_events by outcome_loop (http, sse, query alike)
        finally:
            if self.probation_state(pt) != "OK":
                # free the probe slot once the outcome is known (or the bet never went out)
                row = await self.pg.fetchval("SELECT state FROM bets WHERE bet_id=$1", bid)
                if row in TERMINAL or row in ("CONFIRMED", "NEW"):
                    self.probation_busy.discard(pt)

    async def _probation(self, pt, ok, code):
        st, hits, _ = self.probation.get(pt, (None, 0, 0))
        if ok:
            new, hits = "OK", 0
        elif code in SHAPE_CODES and st != "OK":
            hits += 1
            new = "REJECTED" if hits >= 2 else "PROBATION"
        else:
            self.probation_busy.discard(pt)
            return
        self.probation_busy.discard(pt)
        if (new, hits) == (st, self.probation.get(pt, (None, 0, 0))[1]):
            return
        self.probation[pt] = (new, hits, now_ms())
        await self.pg.execute("INSERT INTO pool_probation(pool_type,state,last_error,hits) VALUES($1,$2,$3,$4) "
                              "ON CONFLICT (pool_type) DO UPDATE SET state=$2,last_error=$3,hits=$4,updated_at=now()",
                              pt, new, code, hits)
        log.info("pool type %s -> %s (%s, hits=%d)", pt, new, code, hits)

    async def _transition(self, bid, to, source, detail=None, extra=None, gtx_ts=None, recv_ms=None):
        moved = await ledger.transition(self.pg, bid, to, source, detail, extra, gtx_ts, recv_ms)
        if to in TERMINAL or to == "CONFIRMED":
            self.inflight.discard(bid)
        return moved

    async def apply(self, bid, d, source, m):
        moved, to = await ledger.apply(self.pg, bid, d, source, m)
        if to and to != "ACKED_PENDING":
            self.inflight.discard(bid)
        return moved, to

    async def outcome_loop(self):
        """Tote outcomes are recorded by whoever saw them (ingest: SSE/backfill; us: http/query). Follow
        bet_events by id so probation and the failure breakers see every final outcome exactly once."""
        cur = await self.pg.fetchval("SELECT coalesce(max(id),0) FROM bet_events")
        while True:
            await asyncio.sleep(1)
            try:
                rows = await self.pg.fetch(
                    "SELECT e.id, e.bet_id, e.to_state, coalesce(e.error_code,b.error_code) code, b.pool_type "
                    "FROM bet_events e JOIN bets b USING (bet_id) WHERE e.id > $1 AND e.moved "
                    "AND e.to_state IN ('CONFIRMED','FAILED','RESULTED_UNPAID','SETTLED','REFUNDED','CANCELLED') "
                    "ORDER BY e.id LIMIT 500", cur)
                for r in rows:
                    cur = r["id"]
                    if r["to_state"] != "ACKED_PENDING":
                        self.inflight.discard(r["bet_id"])
                    if r["to_state"] in ("CONFIRMED", "FAILED") and r["code"] not in LOCAL_CODES:
                        await self.record_outcome(r["pool_type"], r["to_state"] == "CONFIRMED", r["code"])
            except Exception:
                log.exception("outcome loop failed")

    async def query_one(self, bid):
        """POST query/tote for one bet. Returns 'found' | 'not_found' | 'error'."""
        row = await self.pg.fetchrow("SELECT race_key, wager_key FROM bets WHERE bet_id=$1", bid)
        if row is None:
            return "error"
        key = row["wager_key"] or wager_key_b64(row["race_key"], bid)
        try:
            code, j = await self.api.query_bet(key)
        except Exception as e:
            log.warning("query %s failed: %r", bid, e)
            return "error"
        if code == 200 and isinstance(j, dict) and j.get("betStatus"):
            await self.pg.execute("UPDATE bets SET wager_key=coalesce(wager_key,$2) WHERE bet_id=$1", bid, key)
            await self.apply(bid, j, "query", {"recv_ms": now_ms(), "gtx_ts": None})
            return "found"
        ec = (j or {}).get("errorCode") if isinstance(j, dict) else None
        if code in (400, 404) and ec in ("WAGER_NOT_FOUND", "NOT_FOUND", "DATA_UNAVAILABLE"):
            return "not_found"
        log.warning("query %s -> %s %s", bid, code, ec)
        return "error"

    async def resolve_unknown(self, bid, first_wait=10):
        """Outcome unknown (timeout/transport/crash): never resend blind. Ask query/tote by betId.
        Mark NOT_CREATED only after two clean WAGER_NOT_FOUND answers."""
        await asyncio.sleep(first_wait)
        not_found = 0
        for attempt in range(6):
            st = await self.pg.fetchval("SELECT state FROM bets WHERE bet_id=$1", bid)
            if st not in ("UNKNOWN", "NEW", "SUBMITTING"):
                return
            r = await self.query_one(bid)
            if r == "found":
                return
            if r == "not_found":
                not_found += 1
                if not_found >= 2:
                    self.inflight.discard(bid)
                    await self._transition(bid, "FAILED", "query", detail={"reason": "not_created"},
                                           extra={"error_code": "NOT_CREATED"})
                    return
            await asyncio.sleep(20)
        log.warning("bet %s still UNKNOWN after retries; reconcile keeps trying", bid)

    async def reconcile_loop(self):
        """Per-bet query/tote for overdue bets (cheap point reads), at most 30 per minute."""
        while True:
            await asyncio.sleep(60)
            try:
                now = now_ms()
                rows = await self.pg.fetch(
                    "SELECT bet_id, state, race_key FROM bets WHERE created_at > now() - interval '3 days' AND ("
                    " (state IN ('ACKED_PENDING','UNKNOWN') AND submit_ms < $1)"
                    " OR (state='CONFIRMED' AND submit_ms < $2)"
                    " OR (state='RESULTED_UNPAID' AND updated_at < now() - interval '5 minutes')"
                    " OR (state IN ('SETTLED','REFUNDED') AND gtx_resulted_at IS NULL AND settled_at < now() - interval '1 minute'))"
                    " ORDER BY submit_ms LIMIT 30", now - 60_000, now - 1_200_000)
                for r in rows:
                    if r["state"] == "CONFIRMED":
                        race = self.st.races.get(r["race_key"], {})
                        j = jump_ms(race)
                        if j and now < j + 900_000:
                            continue   # not expected to be resulted yet
                    await self.query_one(r["bet_id"])
            except Exception:
                log.exception("reconcile failed")
