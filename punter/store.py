"""Persistence: GTX race data -> Postgres schema `gtx` (typed columns, GTX keys, see tables.py and
schema/gtx_data.sql), plus the in-memory race/pool/runner/odds state the strategy reads."""
import asyncio, json, logging
from collections import defaultdict

import asyncpg

from . import config
from .tables import TABLES
from .util import parse_iso_ms

log = logging.getLogger("store")

# Transient connection failures (DB restart, network): keep the data and retry. Not data errors.
CONN_ERRORS = (asyncpg.PostgresConnectionError, asyncpg.InterfaceError, ConnectionError, OSError, asyncio.TimeoutError)

# SSE event name -> table
EVENT_TABLE = {"activeRaces": "active_races", "raceDetails": "race_details", "raceTrip": "race_trip_details",
               "poolDetails": "pool_details", "bookDetails": "book_details", "timedPool": "timed_tote_details",
               "willPays": "will_pay_details", "trigger": "race_trigger", "raceDayChanges": "race_changes",
               "wager": "wager_details", "transaction": "transactions"}


def rkey(race_key, d=None):
    """GTX RaceKey (localDate, pzoneCode, raceNo) from payload meet fields, else from the raceKey string."""
    meet = (d or {}).get("meet") or {}
    parts = (race_key or "").split("~")
    ld = meet.get("meetDate") or (parts[0] if parts and parts[0].isdigit() else None)
    pz = meet.get("pzoneCode") or (parts[1] if len(parts) > 2 else None)
    rn = (d or {}).get("raceNo") or (parts[2] if len(parts) > 2 and parts[2].isdigit() else None)
    return (int(ld) if ld is not None else None, pz, int(rn) if rn is not None else None)


def ptk(pool_key):
    """poolTypeKey: the part after the race key, e.g. ext|TO|WIN|GBP."""
    return pool_key.split("~", 3)[3] if pool_key and pool_key.count("~") >= 3 else pool_key


def _coerce(v, typ):
    if v is None:
        return None
    try:
        if typ == "text":
            return v if isinstance(v, str) else str(v)
        if typ == "double":
            return float(v)
        if typ in ("int", "bigint"):
            return int(v)
        if typ == "boolean":
            return v if isinstance(v, bool) else str(v).lower() == "true"
        if typ == "list<text>":
            return [str(x) for x in v]
        if typ == "list<double>":
            return [float(x) for x in v if x is not None]
        if typ == "list<int>":
            return [int(x) for x in v if x is not None]
        if typ == "set<text>":
            return sorted({str(x) for x in v})
        if typ == "map<text,double>":
            mp = {str(k): float(x) for k, x in v.items() if x is not None}
            return json.dumps(mp) if mp else None
        if typ == "map<text,boolean>":
            return json.dumps({str(k): bool((x or {}).get("enabled") if isinstance(x, dict) else x) for k, x in v.items()})
        if typ.startswith("list<frozen<map"):
            return json.dumps([{str(k): float(x) for k, x in (mm or {}).items() if x is not None} for mm in v])
    except Exception:
        return None
    return v


class State:
    """Latest view of every race/pool/runner/odds, fed by REST bootstrap + SSE."""
    def __init__(self):
        self.races = {}
        self.pools = {}
        self.race_pools = defaultdict(set)
        self.runners = defaultdict(dict)
        self.odds = {}
        self.odds_hist = defaultdict(list)
        self.fetched = {}          # race_key -> ms of last REST pull (runners/pools/detail)
        self.race_snap_ms = {}     # race_key -> ms the REST race snapshot was requested
        self.runner_snap_ms = {}   # race_key -> ms the REST runner snapshot was requested
        self.active = {}           # race_key -> latest activeRaces entry (60 s snapshot; detector only)
        self.active_ms = 0
        self.triggers = {}         # race_key -> (trigger, gtx timestamp ms, recv_ms) latest pre-race trigger
        self.mismatch = {}         # race_key -> ms a snapshot/state mismatch was first seen
        self.last_event_ms = 0


class Store:
    """persist=True (ingest service): writes the gtx.* tables and publishes to the bus.
    persist=False (betting service): only keeps the in-memory State current; writes nothing."""
    FLUSH_S = 0.25

    def __init__(self, persist=True):
        self.persist = persist
        self.publisher = None
        self.state = State()
        self.pg = None
        self._rows = defaultdict(list)   # table name (or name_history) -> rows waiting to be written
        self.pending = 0                 # rows queued, not yet written
        self.cx_failed = 0               # rows given up after retries (logged)
        self._sql = {}

    async def open(self):
        self.pg = await asyncpg.create_pool(config.PG_DSN, min_size=2, max_size=12)
        async with self.pg.acquire() as c, c.transaction():
            await c.execute("SELECT pg_advisory_xact_lock(727099)")   # serialize first-boot DDL across services
            await c.execute((config.HOME / "schema" / "postgres.sql").read_text())
            await c.execute((config.HOME / "schema" / "gtx_data.sql").read_text())
        if not self.persist:
            log.info("store open (state only, no writes)")
            return
        for t, spec in TABLES.items():
            names = [c[1] for c in spec["cols"]]
            cols = ",".join(f'"{n}"' for n in names)
            key = ",".join(f'"{k}"' for k in spec["key"])
            upd = ",".join(f'"{n}"=EXCLUDED."{n}"' for n in names if n not in spec["key"])
            self._sql[t] = (f"INSERT INTO gtx.{t} ({cols}) VALUES ({','.join(f'${i + 1}' for i in range(len(names)))}) "
                            f"ON CONFLICT ({key}) DO " + (f"UPDATE SET {upd}" if upd else "NOTHING"),
                            [names.index(k) for k in spec["key"]])
            if spec["history"]:
                self._sql[t + "_history"] = names + ["seq"]
        log.info("store open (%d gtx tables)", len(TABLES))

    # ------------------------------------------------------------------ generic typed writer
    def write(self, table, d, m, latest=True):
        """Write payload d to gtx.<table> (latest state, unless latest=False) and gtx.<table>_history."""
        if not self.persist:
            return
        spec = TABLES[table]
        rk = d.get("raceKey") or d.get("rk")
        pk = d.get("poolKey")
        ld, pz, rn = rkey(rk or pk, d)
        vals = []
        for src, col, typ in spec["cols"]:
            if src.startswith("$"):
                v = {"$gtx_ts": m.get("gtx_ts"), "$sse_id_ms": m.get("sse_id_ms"), "$recv_ms": m["recv_ms"],
                     "$source": m.get("source"), "$ptk": ptk(pk), "$seq": m.get("seq") or 0,
                     "$iso_ms": parse_iso_ms(d.get("isoTime")) or m["recv_ms"]}[src]
            elif "." in src:
                a, b = src.split(".", 1)
                v = (d.get(a) or {}).get(b)
            else:
                v = d.get(src)
            if v is None:
                v = {"local_date": ld, "pzone_code": pz, "race_no": rn}.get(col)
            if v is None and col in spec["key"]:
                v = "" if typ == "text" else 0
            vals.append(_coerce(v, typ))
        if latest:
            self._q(table, tuple(vals))
        if spec["history"]:
            self._q(table + "_history", tuple(vals) + (m.get("seq") or 0,))

    def _q(self, name, row):
        self._rows[name].append(row)
        self.pending += 1

    async def writer_loop(self):
        """Every FLUSH_S: upsert latest-state rows (last one per key wins) and COPY history rows.
        A failed batch is retried (3 tries, backoff), then row by row so one bad row never loses the rest."""
        while True:
            await asyncio.sleep(self.FLUSH_S)
            if not self._rows:
                continue
            batch, self._rows = self._rows, defaultdict(list)
            for name, rows in batch.items():
                await self._flush(name, rows)
                self.pending -= len(rows)

    async def _flush(self, name, rows):
        spec = self._sql[name]
        if isinstance(spec, tuple):
            sql, key_idx = spec
            last = {}
            for r in rows:                                     # one statement may not touch a key twice
                last[tuple(r[i] for i in key_idx)] = r
            rows = list(last.values())

            async def go(rs):
                async with self.pg.acquire() as c:
                    await c.executemany(sql, rs)
        else:
            async def go(rs):
                async with self.pg.acquire() as c:
                    await c.copy_records_to_table(name, schema_name="gtx", columns=spec, records=rs)
        # A connection failure (DB restart) keeps the whole batch and retries until the DB is back —
        # data is never dropped. A data error can't be fixed by retrying, so fall through to row-by-row
        # and isolate the one bad row instead of stalling every batch behind it.
        delay = 0.5
        while True:
            try:
                await go(rows)
                return
            except CONN_ERRORS as e:
                log.warning("gtx.%s write deferred (%s); keeping %d rows, retrying", name, type(e).__name__, len(rows))
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)
            except Exception:
                break
        for r in rows:
            delay = 0.5
            while True:
                try:
                    await go([r])
                    break
                except CONN_ERRORS:
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, 30)
                except Exception as e:
                    self.cx_failed += 1
                    log.warning("gtx.%s row dropped (data error): %r", name, e)
                    break

    # ------------------------------------------------------------------ event handling
    def handle(self, et, d, m):
        """et = SSE event name (or REST kind), d = data payload, m = meta {session, seq, gtx_ts, sse_id_ms, recv_ms, source}"""
        self.state.last_event_ms = m["recv_ms"]
        h = getattr(self, "_h_" + et, None)
        if h is None:
            log.info("unhandled event type %s", et)
            return
        try:
            h(d, m)
        except Exception:
            log.exception("handler %s failed", et)
        if self.publisher is not None and m.get("source") in ("sse", "rest_backfill"):
            self.publisher.publish(et, d, m)

    def _stale(self, rk, m, snap):
        """An SSE event received before this race's REST snapshot is older than what we hold:
        keep it in history, but don't let it overwrite the latest state."""
        return m.get("source") == "sse" and m["recv_ms"] < snap.get(rk, 0)

    def _h_activeRaces(self, d, m):
        """60 s snapshot, possibly 60-70 s old: never overwrites race state. Used only to discover new
        races/pools and as a silent-miss detector (see recovery.py)."""
        st = self.state
        st.active = dict(d or {})
        st.active_ms = m["recv_ms"]
        for rk, v in (d or {}).items():
            if rk not in st.races:
                st.races[rk] = {"raceKey": rk, "status": v.get("s"), "postTime": v.get("pt"),
                                "predictedJumpTime": v.get("predJ"), "predictedFinishTime": v.get("predF"),
                                "_from_snapshot": True}
            for pk in v.get("poolKeys") or []:
                st.race_pools[rk].add(pk)
            self.write("active_races", v, m)

    def _h_raceDetails(self, d, m):
        rk = d["raceKey"]
        st = self.state
        stale = self._stale(rk, m, st.race_snap_ms)
        prev = st.races.get(rk, {})
        if not stale:
            r = dict(prev)
            r.pop("_from_snapshot", None)
            r.update(d)
            st.races[rk] = r
        for pk in d.get("poolKeys") or []:
            st.race_pools[rk].add(pk)
        self.write("race_details", d, m, latest=not stale)

    def _h_raceTrip(self, d, m):
        rk, no = d.get("raceKey"), str(d.get("programNo"))
        stale = self._stale(rk, m, self.state.runner_snap_ms)
        if not stale:
            self.state.runners[rk][no] = d
        self.write("race_trip_details", d, m, latest=not stale)

    def _h_poolDetails(self, d, m):
        pk, rk = d["poolKey"], d.get("raceKey")
        self.state.pools[pk] = d
        if rk:
            self.state.race_pools[rk].add(pk)
        self.write("pool_details", d, m)

    def _h_bookDetails(self, d, m):
        self.write("book_details", d, m)

    def _h_timedPool(self, d, m):
        pk, rk = d["poolKey"], d.get("raceKey")
        tid = d.get("timeId")
        odds = {str(k): float(v) for k, v in (d.get("odds") or {}).items() if v is not None}
        self.state.odds[pk] = (tid, odds, d.get("pt"))
        if d.get("poolType") == "WIN" and odds:
            h = self.state.odds_hist[pk]
            h.append((tid or m["recv_ms"], odds))
            if len(h) > 400:
                del h[:200]
        if tid is None:
            d = dict(d, timeId=m["recv_ms"])
        self.write("timed_tote_details", d, m)

    def _h_willPays(self, d, m):
        self.write("will_pay_details", d, m)

    def _h_trigger(self, d, m):
        self.write("race_trigger", d, m)
        if d.get("raceKey") and m.get("source") == "sse":
            self.state.triggers[d["raceKey"]] = (d.get("trigger"), d.get("timestamp"), m["recv_ms"])

    def _h_raceDayChanges(self, d, m):
        rk = d.get("raceKey")
        self.write("race_changes", d, m)
        if str(d.get("fieldUpdated", "")).upper() in ("SCRATCHED", "SCRACHED") and d.get("selId"):
            rr = self.state.runners[rk].get(str(d["selId"]))
            if rr is not None:
                rr["scrached"] = str(d.get("updatedValue")).lower() == "true"

    def _h_wager(self, d, m):
        self.write("wager_details", d, m)

    def _h_transaction(self, d, m):
        self.write("transactions", d, m)
