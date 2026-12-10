"""Partner API client: login/token refresh, priority rate-limited data pulls, wager calls."""
import os, asyncio, base64, heapq, itertools, json, logging, time

import httpx

from . import config
from .util import now_ms

log = logging.getLogger("api")

# pull priorities (lower = sooner)
P_BET, P_BACKFILL, P_BACKGROUND = 0, 1, 2


class EdgeBlocked(Exception):
    def __init__(self, msg, not_created):
        super().__init__(msg)
        self.not_created = not_created  # 429 = rejected before reaching GTX


class LoginBackoff(Exception):
    pass


class PriorityLimiter:
    """Token bucket (per minute) where waiting callers are served by priority, then FIFO.
    Also enforces one api-mgr pull in flight (server PullConcurrencyGuard)."""
    def __init__(self, per_min):
        self.rate = per_min / 60.0
        self.cap = max(1.0, per_min / 12.0)
        self.tokens = self.cap
        self.t = time.monotonic()
        self.heap = []
        self.seq = itertools.count()
        self.cv = asyncio.Condition()
        self.busy = False

    async def acquire(self, prio):
        me = (prio, next(self.seq))
        async with self.cv:
            heapq.heappush(self.heap, me)
            while True:
                now = time.monotonic()
                self.tokens = min(self.cap, self.tokens + (now - self.t) * self.rate)
                self.t = now
                if self.heap[0] == me and not self.busy and self.tokens >= 1:
                    heapq.heappop(self.heap)
                    self.tokens -= 1
                    self.busy = True
                    return
                wait = 0.05 if self.tokens >= 1 else (1 - self.tokens) / self.rate
                try:
                    await asyncio.wait_for(self.cv.wait(), timeout=wait)
                except asyncio.TimeoutError:
                    pass

    async def release(self):
        async with self.cv:
            self.busy = False
            self.cv.notify_all()


class Api:
    def __init__(self, pg=None):
        self.pg = pg
        self.token = None
        self.exp_ms = 0
        self.lifetime_ms = 43_200_000
        self.claims = {}
        self._login_lock = asyncio.Lock()
        self._next_login_ms = 0      # wall-clock gate; persisted so it survives a restart
        self._fails = 0              # consecutive login failures; drives the backoff
        self._gate_loaded = False
        self.auth_fatal = False      # last failure was a 401/403 (bad/forbidden credential)
        self.limiter = PriorityLimiter(config.REST_PER_MIN)
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(30, connect=5, pool=10),
                                        limits=httpx.Limits(max_connections=8, max_keepalive_connections=8))
        self.wager_client = httpx.AsyncClient(
            timeout=httpx.Timeout(20, connect=5, pool=5),
            limits=httpx.Limits(max_connections=config.CONN_POOL, max_keepalive_connections=config.CONN_POOL))

    # ---------- auth ----------
    def _fresh(self):
        return self.token and now_ms() < self.exp_ms - 0.2 * self.lifetime_ms

    async def _load_gate(self):
        """Restore the login gate written by a previous process, so a restart does not reset the backoff
        and hammer login (the edge bans at 10/min and locks the client after 5 straight failures)."""
        if self._gate_loaded or self.pg is None:
            return
        self._gate_loaded = True
        try:
            v = await self.pg.fetchval("SELECT v FROM control WHERE k='login_gate'")
            if v:
                self._next_login_ms, self._fails = (int(x) for x in v.split(":"))
        except Exception:
            pass

    async def _set_gate(self, fatal=False):
        self._fails += 1
        delay = 900 if fatal else min(900, 30 * 2 ** min(self._fails - 1, 5))   # 30,60,120,240,480,900
        self._next_login_ms = now_ms() + delay * 1000
        if self.pg is not None:
            try:
                await self.pg.execute(
                    "INSERT INTO control(k,v) VALUES('login_gate',$1) ON CONFLICT (k) DO UPDATE SET v=$1, updated_at=now()",
                    f"{self._next_login_ms}:{self._fails}")
            except Exception:
                pass
        return delay

    async def ensure_token(self):
        if self._fresh():
            return self.token
        async with self._login_lock:
            if self._fresh():
                return self.token
            await self._load_gate()
            if now_ms() < self._next_login_ms:
                if self.token and now_ms() < self.exp_ms:
                    return self.token          # still valid, refresh later
                raise LoginBackoff(f"login backoff {(self._next_login_ms - now_ms()) // 1000}s "
                                   f"({'credential rejected' if self.auth_fatal else 'retrying'})")
            c = config.CRED
            try:
                r = await self.client.post(config.AUTH_URL, json={"grant_type": "client_credentials",
                                                                  "client_id": c["clientId"],
                                                                  "client_secret": c["clientSecret"]})
            except Exception as e:
                d = await self._set_gate()
                raise LoginBackoff(f"login transport error {e!r} (next try {d}s)")
            if r.status_code != 200:
                fatal = r.status_code in (401, 403)
                self.auth_fatal = fatal
                d = await self._set_gate(fatal)
                raise LoginBackoff(f"login failed {r.status_code} {r.text[:200]} (next try {d}s)")
            j = r.json()
            self.token = j["access_token"]
            self.lifetime_ms = int(j.get("expires_in", 43_200_000))
            self.exp_ms = now_ms() + self.lifetime_ms
            self.auth_fatal = False
            self._fails = 0
            self._next_login_ms = now_ms() + 60_000
            if self.pg is not None:
                try:
                    await self.pg.execute("DELETE FROM control WHERE k='login_gate'")
                except Exception:
                    pass
            p = self.token.split(".")[1]
            self.claims = json.loads(base64.urlsafe_b64decode(p + "=" * (-len(p) % 4)))
            if self.claims.get("tenantId") and not os.environ.get("GTX_TENANT_ID"):
                config.TENANT = self.claims["tenantId"]
            log.info("login ok clientKind=%s agent=%s operator=%s exp_in=%ss", self.claims.get("clientKind"),
                     self.claims.get("agentId"), self.claims.get("operatorId"), self.lifetime_ms // 1000)
            return self.token

    async def login_blocking(self, logger):
        """Log in, waiting out the backoff instead of crashing the process. A wrong secret therefore idles
        and retries slowly (never a restart loop that would lock the credential) until it is corrected."""
        while True:
            try:
                return await self.ensure_token()
            except LoginBackoff as e:
                wait = max(5.0, (self._next_login_ms - now_ms()) / 1000)
                if self.auth_fatal:
                    logger.error("GTX credential REJECTED (%s) -- check GTX_CLIENT_ID / GTX_CLIENT_SECRET in .env. "
                                 "Not starting until the credential is corrected.", e)
                else:
                    logger.warning("login not ready: %s; waiting %.0fs", e, min(wait, 300))
                await asyncio.sleep(min(wait, 300))

    def on_revoked(self, session_token):
        """Server sends `revoked` when the session's token expires or the credential is revoked.
        Drop our token only if that session used the token we still hold."""
        if session_token == self.token:
            self.exp_ms = 0

    def hdr(self, tenant=False):
        h = {"Authorization": "Bearer " + (self.token or "")}
        if tenant:
            h["X-TENANT-ID"] = config.TENANT
        return h

    async def _record(self, op, method, path, t0, ms, status, date=None, err=None):
        if self.pg is None:
            return
        try:
            await self.pg.execute("INSERT INTO rest_calls(op,method,path,sent_at,ms,status,server_date,error) "
                                  "VALUES($1,$2,$3,to_timestamp($4),$5,$6,$7,$8)", op, method, path, t0, ms, status,
                                  date, err)
        except Exception:
            pass

    # ---------- data pulls (api-mgr) ----------
    async def pull(self, op, path, params=None, prio=P_BACKGROUND, retries=2):
        """GET an api-mgr resource. Returns parsed JSON, or None on a non-retryable failure."""
        for attempt in range(retries + 1):
            await self.ensure_token()
            await self.limiter.acquire(prio)
            t0 = time.time()
            try:
                r = await self.client.get(config.DATA + path, params=params, headers=self.hdr())
            except Exception as e:
                await self._record(op, "GET", path, t0, (time.time() - t0) * 1000, None, err=repr(e)[:200])
                await self.limiter.release()
                await asyncio.sleep(2 * (attempt + 1))
                continue
            await self.limiter.release()
            await self._record(op, "GET", path, t0, (time.time() - t0) * 1000, r.status_code, r.headers.get("date"))
            if r.status_code == 200:
                return r.json()
            if r.status_code in (429, 409) or r.status_code >= 500:
                ra = float(r.headers.get("Retry-After", 2 * (attempt + 1)))
                log.warning("%s %s -> %s; retry in %ss", op, params, r.status_code, ra)
                await asyncio.sleep(min(ra, 60))
                continue
            if r.status_code == 401:
                self.exp_ms = 0
                continue
            log.warning("%s %s -> %s %s", op, params, r.status_code, r.text[:200])
            return None
        return None

    async def ping(self):
        return await self.pull("ping", "/api-mgr/v1/ping", prio=P_BET)

    async def races(self, yyyymmdd, prio=P_BACKGROUND):
        return await self.pull("races", "/api-mgr/v1/races", {"date": yyyymmdd, "tenantId": config.TENANT}, prio)

    async def race_detail(self, rk, prio=P_BET):
        return await self.pull("raceDetail", "/api-mgr/v1/races/detail", {"raceKey": rk, "tenantId": config.TENANT}, prio)

    async def runners(self, rk, prio=P_BET):
        return await self.pull("runners", "/api-mgr/v1/races/runners", {"raceKey": rk, "tenantId": config.TENANT}, prio)

    async def pools(self, rk, prio=P_BET):
        return await self.pull("pools", "/api-mgr/v1/races/pools", {"raceKey": rk, "tenantId": config.TENANT}, prio)

    async def wagers(self, yyyymmdd, page_state=None, prio=P_BACKFILL):
        p = {"startDate": yyyymmdd, "endDate": yyyymmdd, "limit": 1000, "tenantId": config.TENANT}
        if page_state:
            p["pageState"] = page_state
        return await self.pull("wagers", "/api-mgr/v1/wagers", p, prio)

    async def transactions(self, start_iso, end_iso, prio=P_BACKFILL):
        return await self.pull("transactions", "/api-mgr/v1/transactions",
                               {"startTime": start_iso, "endTime": end_iso, "limit": 1000, "tenantId": config.TENANT}, prio)

    # ---------- wager ----------
    async def place(self, body):
        """Returns (status, json, sent_ms, resp_ms). Raises EdgeBlocked on 429 / HTML."""
        await self.ensure_token()
        sent = now_ms()
        r = await self.wager_client.post(config.WAGER + "/racing/agent/tote", json=body, headers=self.hdr(True))
        resp = now_ms()
        ct = r.headers.get("content-type", "")
        if r.status_code == 429:
            raise EdgeBlocked(f"429 retry-after={r.headers.get('Retry-After')}", not_created=True)
        if "html" in ct:
            raise EdgeBlocked(f"{r.status_code} html body", not_created=False)
        try:
            j = r.json()
        except Exception:
            j = {"_text": r.text[:500]}
        return r.status_code, j, sent, resp

    async def query_bet(self, wager_key_b64):
        """POST racing/agent/query/tote. Returns (http_status, json|None)."""
        await self.ensure_token()
        r = await self.wager_client.post(config.WAGER + "/racing/agent/query/tote", json={"wagerKey": wager_key_b64},
                                         headers=self.hdr(True))
        return r.status_code, (r.json() if "json" in r.headers.get("content-type", "") else None)

    async def balance(self):
        await self.ensure_token()
        r = await self.client.get(config.WALLET + "/agent/wallet/balance", headers=self.hdr(True))
        return r.json() if r.status_code == 200 else None


def wager_key_b64(race_key, bet_id):
    """GTX wagerKey = yyyyMMdd#tenantId#betId (race local date), Base64 on the wager API."""
    return base64.b64encode(f"{race_key[:8]}#{config.TENANT}#{bet_id}".encode()).decode()


def bet_id_from_wager_key(raw):
    """SSE / api-mgr wagers carry the raw key yyyyMMdd#tenant#betId."""
    if raw and "#" in raw:
        return raw.rsplit("#", 1)[1]
    try:
        dec = base64.b64decode(raw + "=" * (-len(raw) % 4)).decode()
        return dec.rsplit("#", 1)[1] if "#" in dec else None
    except Exception:
        return None
