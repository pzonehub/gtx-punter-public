"""gtx-punter CLI. Two services, run separately:
  ingest     data service: pull API + SSE stream into Postgres, recovery, bet lifecycle,
             event feed + race snapshot for the betting service. Always running.
  bet        betting service: strategy, fan-out, placement, safety breakers. Restart freely.
  kill       halt betting;  resume  clear the halt;  status  one-line state
"""
import asyncio, logging, sys

from . import config
from .util import setup_logging

log = logging.getLogger("main")


async def supervise(name, coro_fn):
    """Keep a background loop alive: log and restart instead of killing the process."""
    while True:
        try:
            await coro_fn()
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("task %s crashed; restarting in 5s", name)
            await asyncio.sleep(5)


async def amain(cmd, args):
    if cmd == "ingest":
        from .ingest import Ingest
        tasks = await Ingest().start()
        await asyncio.gather(*(supervise(n, f) for n, f in tasks))
    elif cmd == "bet":
        from .bettor import start
        *_, tasks = await start()
        await asyncio.gather(*(supervise(n, f) for n, f in tasks))
    elif cmd in ("kill", "resume", "status"):
        import asyncpg
        pg = await asyncpg.connect(config.PG_DSN)
        if cmd == "kill":
            await pg.execute("INSERT INTO control(k,v) VALUES('halt',$1) ON CONFLICT (k) DO UPDATE SET v=$1, updated_at=now()",
                             "manual kill " + " ".join(args))
            print("halt set")
        elif cmd == "resume":
            await pg.execute("DELETE FROM control WHERE k='halt'")
            if config.KILL_FILE.exists():
                config.KILL_FILE.unlink()
            print("halt cleared")
        else:
            print(dict(await pg.fetchrow(
                "SELECT (SELECT v FROM control WHERE k='halt') halt, "
                "(SELECT round(extract(epoch from now()-updated_at)) FROM ingest_heartbeat WHERE id=1) ingest_hb_age_s, "
                "count(*) bets, count(*) FILTER (WHERE state='FAILED') failed FROM bets")))
        await pg.close()
    else:
        print(__doc__)


def cli():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    setup_logging(cmd if cmd in ("ingest", "bet") else "cli")
    asyncio.run(amain(cmd, sys.argv[2:]))


if __name__ == "__main__":
    cli()
