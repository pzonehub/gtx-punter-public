"""Settings. Everything is overridable by environment variable (PUNTER_*)."""
import json, os
from pathlib import Path

HOME = Path(os.environ.get("PUNTER_HOME", Path(__file__).resolve().parent.parent))
SECRETS = HOME / "secrets"


def _env(name, default, cast=str):
    v = os.environ.get("PUNTER_" + name)
    return default if v is None else cast(v)


def _cred():
    """GTX partner credentials: GTX_CLIENT_ID / GTX_CLIENT_SECRET from the environment (.env in Docker).
    Falls back to secrets/cred.json ({"clientId": ..., "clientSecret": ...}) for a non-Docker run."""
    cid, sec = os.environ.get("GTX_CLIENT_ID", "").strip(), os.environ.get("GTX_CLIENT_SECRET", "").strip()
    if cid and sec:
        return {"clientId": cid, "clientSecret": sec}
    f = SECRETS / "cred.json"
    if f.exists():
        return json.loads(f.read_text())
    raise SystemExit("Set GTX_CLIENT_ID and GTX_CLIENT_SECRET (see .env.example)")


def _pg_dsn():
    if os.environ.get("PUNTER_PG_DSN"):
        return os.environ["PUNTER_PG_DSN"]
    f = SECRETS / "pg.env"
    pw = next((l.split("=", 1)[1].strip() for l in f.read_text().splitlines() if l.startswith("PGPASSWORD=")), "") \
        if f.exists() else os.environ.get("POSTGRES_PASSWORD", "")
    if not pw:
        raise SystemExit("Set POSTGRES_PASSWORD in .env (no default password is used)")
    return f"postgresql://punter:{pw}@127.0.0.1:5433/punter"


ENV = os.environ.get("GTX_ENV") or _env("ENV", "uat")
# Fixed table of public partner hosts. Nothing internal is ever allowed.
BASES = {"uat": "https://uat-api.globaltote.bet", "prod": "https://api.globaltote.bet"}
if ENV not in BASES:
    raise SystemExit(f"GTX_ENV must be one of {list(BASES)}")
if ENV == "prod" and os.environ.get("PUNTER_ALLOW_PROD") != "I-HAVE-APPROVAL":
    raise SystemExit("prod refused: set PUNTER_ALLOW_PROD=I-HAVE-APPROVAL")
PROD_BETS = os.environ.get("PUNTER_PROD_BETS") == "1"

BASE = BASES[ENV]
AUTH_URL = BASE + "/public/auth/v1/login"
DATA = BASE + "/admin/integration/v1"
WAGER = BASE + "/public/wager/v1"
WALLET = BASE + "/public/wallet/v1"

CRED = _cred()
# Tenant comes from the login token (claim tenantId); GTX_TENANT_ID only overrides it.
TENANT = os.environ.get("GTX_TENANT_ID") or CRED.get("tenantId")

PG_DSN = _pg_dsn()
# Ingest serves its live race snapshot to the betting service over HTTP (inside the Docker network).
SNAPSHOT_BIND = _env("SNAPSHOT_BIND", "127.0.0.1")
SNAPSHOT_PORT = _env("SNAPSHOT_PORT", 8096, int)
INGEST_URL = _env("INGEST_URL", f"http://127.0.0.1:{SNAPSHOT_PORT}")
RETAIN_DAYS = _env("RETAIN_DAYS", 14, int)   # gtx.*_history, odds and API call log older than this are deleted

STREAM_TYPES = "ACTIVE_RACES,RACES,RUNNERS,POOLS,BOOKS,TIMED,WILLPAYS,TRIGGERS,RACE_DAY_CHANGES,WAGERS,TRANSACTIONS"
REQUIRED_PUSH = set(STREAM_TYPES.split(","))
STREAM_ROTATE_S = _env("STREAM_ROTATE_S", 3300, int)
STREAM_IDLE_S = _env("STREAM_IDLE_S", 45, int)
REST_PER_MIN = _env("REST_PER_MIN", 100, int)

# Betting
BETTING = _env("BETTING", "off")  # off (default) | on  -- betting is opt-in
# Bets are always placed in the wallet currency; GTX maps it onto the race's pool in any currency
# (e.g. a GBP bet on an AU pool priced in USD is placed with poolCurrency USD).
WALLET_CCY = _env("WALLET_CCY", "GBP")
# Console clock + daily-budget day boundary: IANA zone + the short label shown next to every time.
TZ = os.environ.get("TZ_NAME") or _env("TZ", "UTC")
try:
    from zoneinfo import ZoneInfo
    ZoneInfo(TZ)
except Exception:
    import sys as _sys
    print(f"PUNTER_TZ '{TZ}' is not a valid IANA time zone; falling back to UTC", file=_sys.stderr)
    TZ = "UTC"
TZ_LABEL = _env("TZ_LABEL", "UTC")
BET_CURRENCIES = set(_env("BET_CURRENCIES", "*").split(","))   # pool currencies to consider; * = all
BET_AT_S = _env("BET_AT_S", 90, int)       # place the fan-out this many seconds before jump
BET_CUTOFF_S = _env("BET_CUTOFF_S", 20, int)  # never place inside this many seconds
PREFETCH_S = _env("PREFETCH_S", 600, int)   # fetch runners/pools this long before jump
CONCURRENCY = _env("CONCURRENCY", 8, int)
CONN_POOL = _env("CONN_POOL", 32, int)
MAX_UNCONFIRMED = _env("MAX_UNCONFIRMED", 50, int)
BUDGET = _env("BUDGET", "unlimited")  # or a number: daily stake cap
POOL_EXCLUDE = set(x for x in _env("POOL_EXCLUDE", "").split(",") if x)

# Breakers
BRK_CONSEC_FAIL = _env("BRK_CONSEC_FAIL", 10, int)
BRK_PENDING_S = _env("BRK_PENDING_S", 120, int)
BRK_HTTP_P95_S = _env("BRK_HTTP_P95_S", 5.0, float)
BRK_SSE_DOWN_S = _env("BRK_SSE_DOWN_S", 30, int)
STOP_CODES = {"OPERATOR_BALANCE_EXHAUSTED", "FAILED_TO_SAVE", "TIMEOUT_EXCEPTION", "WAGER_SETTLING"}

KILL_FILE = HOME / "KILL"
REPORT_DIR = HOME / "reports"
LOG_DIR = HOME / "logs"
