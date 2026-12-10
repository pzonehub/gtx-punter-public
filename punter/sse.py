"""SSE consumer: one live stream, overlap rotation, outage-window tracking, dedupe.

GTX assigns `seq` per session at write time and closes the session (`resync`) instead of skipping,
so seq gaps are logged but are not the trigger. Missed data is detected as OUTAGE WINDOWS:
from the last frame before a disconnect / resync / unoverlapped rotation to the first frame after."""
import asyncio, hashlib, json, logging
from collections import OrderedDict

import httpx

from . import config
from .util import now_ms

log = logging.getLogger("sse")


class Consumer:
    def __init__(self, api, store, on_event):
        self.api, self.store, self.on_event = api, store, on_event
        self.q = asyncio.Queue()
        self.seen = OrderedDict()
        self.live_sessions = set()
        self.last_frame_ms = 0
        self.ready = asyncio.Event()       # set once the REST bootstrap has loaded races + runners
        self.windows = asyncio.Queue()     # (start_ms, end_ms, kind) outage windows for backfill
        self._gap_open = None              # (start_ms, kind) while no stream is delivering

    def frame_age_s(self):
        if not self.last_frame_ms:
            return 0.0
        return (now_ms() - self.last_frame_ms) / 1000

    def _open_gap(self, kind):
        if self._gap_open is None and self.last_frame_ms:
            self._gap_open = (self.last_frame_ms, kind)

    async def _close_gap(self, first_frame_ms):
        if self._gap_open is None:
            return
        start, kind = self._gap_open
        self._gap_open = None
        await self.store.pg.execute("INSERT INTO stream_gaps(session_id,window_start_ms,window_end_ms,kind) "
                                    "VALUES(NULL,$1,$2,$3)", start, first_frame_ms, kind)
        log.warning("stream outage window %s: %.1fs (%s)", kind, (first_frame_ms - start) / 1000, kind)
        self.windows.put_nowait((start, first_frame_ms, kind))

    async def run(self):
        asyncio.create_task(self._process())
        backoff = 1
        while True:
            try:
                await self._session_chain()
                self._open_gap("server_close")
                backoff = 1
            except Exception as e:
                self._open_gap("error")
                log.warning("stream error: %r; reconnect in %ss", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(30, backoff * 2)

    async def _session_chain(self):
        """Run a session; before the server's 3500 s close, start the next and cancel the old one only
        after the new one has delivered its first frame."""
        cur = asyncio.create_task(self._session())
        nxt = None
        try:
            while True:
                done, _ = await asyncio.wait({cur}, timeout=config.STREAM_ROTATE_S)
                if done:
                    cur.result()
                    return
                first = asyncio.Event()
                nxt = asyncio.create_task(self._session(first))
                waiter = asyncio.create_task(first.wait())
                done, _ = await asyncio.wait({nxt, waiter, cur}, timeout=120, return_when=asyncio.FIRST_COMPLETED)
                waiter.cancel()
                if first.is_set():
                    cur.cancel()
                    cur, nxt = nxt, None
                    continue
                # next session failed to come up: keep the current one until it closes, then reconnect normally
                log.warning("rotation: new session did not deliver a frame; keeping current")
                if nxt.done():
                    try:
                        nxt.result()
                    except Exception as e:
                        log.warning("rotation session failed: %r", e)
                else:
                    nxt.cancel()
                nxt = None
                await cur
                return
        finally:
            for t in (cur, nxt):
                if t is not None and not t.done():
                    t.cancel()

    async def _session(self, first_frame=None):
        token = await self.api.ensure_token()
        pg = self.store.pg
        sid = await pg.fetchval("INSERT INTO stream_sessions(types) VALUES($1) RETURNING id", config.STREAM_TYPES)
        params = {"types": config.STREAM_TYPES, "tenants": config.TENANT}
        hdr = {"Authorization": "Bearer " + token, "Accept": "text/event-stream"}
        last_seq, n, reason, status = None, 0, "error", None
        got_first = False
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(10, read=config.STREAM_IDLE_S)) as c:
                async with c.stream("GET", config.DATA + "/api-mgr/v1/stream", params=params, headers=hdr) as r:
                    status = r.status_code
                    if r.status_code != 200:
                        body = (await r.aread())[:300]
                        raise RuntimeError(f"stream http {r.status_code} {body!r}")
                    log.info("stream session %s connected", sid)
                    self.live_sessions.add(sid)
                    ev = {"data": []}
                    async for line in r.aiter_lines():
                        recv = now_ms()
                        self.last_frame_ms = recv
                        if not got_first:
                            got_first = True
                            await self._close_gap(recv)
                            if first_frame is not None:
                                first_frame.set()
                        if line == "":
                            if ev["data"] or ev.get("event"):
                                name = ev.get("event", "message")
                                seq, id_ms = None, None
                                if ev.get("id") and ":" in ev["id"]:
                                    a, b = ev["id"].split(":", 1)
                                    seq, id_ms = int(a), int(b)
                                if seq is not None and last_seq is not None and seq != last_seq + 1:
                                    await pg.execute("INSERT INTO stream_gaps(session_id,expected_seq,got_seq,kind) "
                                                     "VALUES($1,$2,$3,'seq')", sid, last_seq + 1, seq)
                                    log.warning("seq gap in session %s: expected %s got %s", sid, last_seq + 1, seq)
                                last_seq = seq if seq is not None else last_seq
                                n += 1
                                if name == "revoked":
                                    reason = "revoked"
                                    self.api.on_revoked(token)
                                    raise RuntimeError("stream revoked")
                                if name == "resync":
                                    reason = "resync"
                                    self._open_gap("resync")
                                    raise RuntimeError("server resync (queue overflow)")
                                self.q.put_nowait((name, "\n".join(ev["data"]), sid, seq, id_ms, recv))
                            ev = {"data": []}
                            continue
                        if line.startswith(":"):
                            continue
                        k, _, v = line.partition(":")
                        v = v[1:] if v.startswith(" ") else v
                        if k == "data":
                            ev["data"].append(v)
                        else:
                            ev[k] = v
                    reason = "server_close"
        except asyncio.CancelledError:
            reason = "rotate"
            raise
        finally:
            self.live_sessions.discard(sid)
            try:
                await pg.execute("UPDATE stream_sessions SET closed_at=now(), close_reason=$2, last_seq=$3, events=$4, "
                                 "http_status=$5 WHERE id=$1", sid, reason, last_seq, n, status)
            except Exception:
                pass
            log.info("stream session %s closed: %s after %s events", sid, reason, n)

    async def _process(self):
        await self.ready.wait()
        log.info("bootstrap done; replaying %d buffered stream events", self.q.qsize())
        k = 0
        while True:
            name, raw, sid, seq, id_ms, recv = await self.q.get()
            k += 1
            if k % 200 == 0:
                await asyncio.sleep(0)   # let the socket readers run during a large replay
            if name == "heartbeat":
                continue
            try:
                env = json.loads(raw)
            except Exception:
                log.warning("bad json for %s: %s", name, raw[:200])
                continue
            data = env.get("data") if isinstance(env, dict) and "data" in env else env
            if name != "activeRaces":
                # envelope ts differs per pod; dedupe overlapping sessions on the payload only
                h = hashlib.blake2b((name + json.dumps(data, sort_keys=True)).encode(), digest_size=12).digest()
                if h in self.seen:
                    continue
                self.seen[h] = 1
                if len(self.seen) > 50000:
                    self.seen.popitem(last=False)
            meta = {"session": sid, "seq": seq, "sse_id_ms": id_ms, "recv_ms": recv,
                    "gtx_ts": env.get("ts") if isinstance(env, dict) else None, "source": "sse"}
            try:
                await self.on_event(name, data, meta)
            except Exception:
                log.exception("on_event %s failed", name)
