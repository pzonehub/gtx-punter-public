"""Startup load by pull API: races for the race days in play, then runners.
The stream is already connected and buffering; it is replayed only after this finishes."""
import datetime as dt, logging, time

from .util import IST, now_ms, parse_iso_ms

log = logging.getLogger("bootstrap")
# GTX race/pool status is BettingStatus: INIT, OPEN, CLOSED, RESULTED; cancellation is the separate `cancelled` flag.
DONE_STATUSES = {"RESULTED"}
NOW_WINDOW_MS = 30 * 60_000


def _items(j):
    if isinstance(j, list):
        return j
    if isinstance(j, dict):
        for k in ("data", "races", "runners", "items"):
            if isinstance(j.get(k), list):
                return j[k]
    return []


async def load(api, store, sse=None):
    t0 = time.time()
    today = dt.datetime.now(IST).date()
    days = [(today + dt.timedelta(days=o)).strftime("%Y%m%d") for o in (-1, 0, 1)]
    races = []
    for day in days:
        sent = now_ms()
        j = await api.races(day)
        got = _items(j)
        m = {"recv_ms": now_ms(), "source": "rest", "gtx_ts": None, "sse_id_ms": None, "seq": None, "session": None}
        for d in got:
            if not isinstance(d, dict) or not d.get("raceKey"):
                continue
            store.state.race_snap_ms[d["raceKey"]] = sent
            store.handle("raceDetails", d, m)
            races.append(d)
        log.info("races %s: %d", day, len(got))
    # runners: upcoming races first (by jump time), then the rest
    now = now_ms()

    def key(d):
        j = parse_iso_ms(d.get("predictedJumpTime")) or parse_iso_ms(d.get("postTime")) or 0
        done = d.get("status") in DONE_STATUSES or d.get("cancelled")
        return (1 if done or j < now - 600_000 else 0, j if j >= now else -j)
    races.sort(key=key)
    # go live fast: runners now only for races jumping within NOW_WINDOW; the rest load in the background
    soon = [d for d in races if key(d)[0] == 0 and (parse_iso_ms(d.get("predictedJumpTime")) or parse_iso_ms(d.get("postTime")) or 0) < now + NOW_WINDOW_MS]
    later = [d["raceKey"] for d in races if key(d)[0] == 0 and d not in soon]
    done = [d["raceKey"] for d in races if key(d)[0] == 1]
    log.info("loading runners for %d races jumping within %d min (later upcoming %d, finished %d in background)",
             len(soon), NOW_WINDOW_MS // 60000, len(later), len(done))
    n = 0
    for d in soon:
        n += await _runners(api, store, d["raceKey"], live=True)
    log.info("bootstrap done in %.0fs: %d races, %d runners (next %d min)", time.time() - t0, len(races), n, NOW_WINDOW_MS // 60000)
    return later + done


async def _runners(api, store, rk, live):
    sent = now_ms()
    j = await api.runners(rk)
    if j is None:
        return 0
    m = {"recv_ms": now_ms(), "source": "rest", "gtx_ts": None, "sse_id_ms": None, "seq": None, "session": None}
    st = store.state
    if live:
        if st.runner_snap_ms.get(rk, 0) > sent:
            return 0        # prefetch already pulled a newer snapshot
        st.runner_snap_ms[rk] = sent
    n = 0
    for r in _items(j):
        if isinstance(r, dict):
            if live:
                store.handle("raceTrip", r, m)
            else:
                store.write("race_trip_details", r, m, latest=True)
            n += 1
    return n


async def load_rest(api, store, race_keys):
    """After going live: runners for later upcoming races (into state), then finished races (stored only)."""
    n = 0
    now = now_ms()
    for rk in race_keys:
        race = store.state.races.get(rk, {})
        j = parse_iso_ms(race.get("predictedJumpTime")) or parse_iso_ms(race.get("postTime")) or 0
        live = race.get("status") not in DONE_STATUSES and not race.get("cancelled") and j > now - 600_000
        n += await _runners(api, store, rk, live)
    log.info("background runner load done: %d runners for %d races", n, len(race_keys))
