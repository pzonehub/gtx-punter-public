import datetime as dt, json, logging, re, secrets, string, sys, time
from logging.handlers import RotatingFileHandler

from . import config

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
_REDACT = re.compile(r'("?(?:client_secret|access_token|Authorization|clientSecret)"?\s*[:=]\s*"?)(Bearer\s+)?[^",\s}]+', re.I)


class _Redact(logging.Filter):
    def filter(self, rec):
        rec.msg = _REDACT.sub(r"\1***", str(rec.msg))
        if rec.args:
            rec.args = tuple(_REDACT.sub(r"\1***", a) if isinstance(a, str) else a for a in rec.args)
        return True


def setup_logging(name="punter"):
    config.LOG_DIR.mkdir(exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    for h in (RotatingFileHandler(config.LOG_DIR / f"{name}.log", maxBytes=50_000_000, backupCount=10),
              logging.StreamHandler(sys.stdout)):
        h.setFormatter(fmt)
        h.addFilter(_Redact())
        root.addHandler(h)
    logging.getLogger("httpx").setLevel(logging.WARNING)


def now_ms():
    return time.time_ns() // 1_000_000


_ALPHA = string.ascii_letters + string.digits


def new_bet_id():
    """A random 21-character bet id (letters and digits)."""
    return "".join(secrets.choice(_ALPHA) for _ in range(21))


def parse_iso_ms(s):
    """ISO string with its own offset -> epoch ms. Accepts +0530 / +05:30 / Z."""
    if not s:
        return None
    try:
        s2 = s.replace("Z", "+00:00")
        s2 = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", s2)
        return int(dt.datetime.fromisoformat(s2).timestamp() * 1000)
    except Exception:
        return None


def ist(ms):
    if ms is None:
        return ""
    return dt.datetime.fromtimestamp(ms / 1000, IST).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def ist_today():
    return dt.datetime.now(IST).strftime("%Y%m%d")


def day_of(race_key):
    try:
        return int(race_key[:8])
    except Exception:
        return int(ist_today())


def jdump(o):
    return json.dumps(o, separators=(",", ":"), default=str)


# ---- clock: plain SNTP query, offset = server - local (ms) ----
