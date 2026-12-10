"""gtxPunter console: read-only JSON API + static single-page UI (GTX admin design system).
    python -m punter.web   ->  http://<host>:8095/
Reads only the punter's own Postgres. Never calls GTX."""
import asyncio, json, os
from pathlib import Path

import asyncpg
from aiohttp import web

from . import config

HOST = os.environ.get("PUNTER_WEB_HOST", "0.0.0.0")
PORT = int(os.environ.get("PUNTER_WEB_PORT", "8095"))
STATIC = Path(__file__).parent / "static"
OPEN_STATES = ("NEW", "SUBMITTING", "UNKNOWN", "ACKED_PENDING")
STATES = ("NEW", "SUBMITTING", "UNKNOWN", "ACKED_PENDING", "CONFIRMED", "RESULTED_UNPAID", "SETTLED", "REFUNDED",
          "FAILED", "CANCELLED")


def _hours(req, default=24):
    try:
        return max(1, min(24 * 14, int(req.query.get("hours", default))))
    except ValueError:
        return default


def _j(data):
    return web.Response(text=json.dumps(data, default=str), content_type="application/json")


def _f(x):
    return None if x is None else float(x)


async def summary(req):
    pg, h = req.app["pg"], _hours(req)
    k = await pg.fetchrow(f"""
      SELECT count(*) bets, count(DISTINCT race_key) races,
        count(*) FILTER (WHERE state IN {OPEN_STATES}) open,
        count(*) FILTER (WHERE state='CONFIRMED') confirmed,
        count(*) FILTER (WHERE state IN ('RESULTED_UNPAID','SETTLED','REFUNDED')) resulted,
        count(*) FILTER (WHERE state='FAILED') failed,
        count(*) FILTER (WHERE state IN ('SETTLED','RESULTED_UNPAID') AND coalesce(total_winnings,0) > 0) winners,
        coalesce(sum(total_cost) FILTER (WHERE state NOT IN ('FAILED','CANCELLED')),0) staked,
        coalesce(sum(total_cost) FILTER (WHERE state IN ('RESULTED_UNPAID','SETTLED','REFUNDED')),0) staked_resulted,
        coalesce(sum(coalesce(total_winnings,0)+coalesce(total_refunds,0)) FILTER (WHERE state IN ('RESULTED_UNPAID','SETTLED','REFUNDED')),0) returned,
        coalesce(sum(total_cost) FILTER (WHERE state IN ('CONFIRMED','ACKED_PENDING','UNKNOWN','SUBMITTING')),0) exposure,
        count(*) FILTER (WHERE state='REFUNDED') refunded,
        coalesce(max(coalesce(total_winnings,0)) FILTER (WHERE state IN ('RESULTED_UNPAID','SETTLED')),0) best_return,
        count(*) FILTER (WHERE features->>'fired_by' IS NOT NULL AND features->>'fired_by' <> 'clock') by_trigger
      FROM bets WHERE created_at > now() - make_interval(hours => $1)""", h)
    pools = await pg.fetch(f"""
      SELECT pool_type, count(*) n, count(*) FILTER (WHERE state='FAILED') failed,
        count(*) FILTER (WHERE state IN ('RESULTED_UNPAID','SETTLED','REFUNDED')) resulted,
        coalesce(sum(total_cost) FILTER (WHERE state NOT IN ('FAILED','CANCELLED')),0) staked,
        coalesce(sum(coalesce(total_winnings,0)+coalesce(total_refunds,0)) FILTER (WHERE state IN ('RESULTED_UNPAID','SETTLED','REFUNDED')),0) returned,
        coalesce(sum(total_cost) FILTER (WHERE state IN ('RESULTED_UNPAID','SETTLED','REFUNDED')),0) staked_resulted
      FROM bets WHERE created_at > now() - make_interval(hours => $1) GROUP BY 1 ORDER BY 2 DESC""", h)
    bucket = 900 if h <= 12 else 3600
    trend = await pg.fetch(f"""
      SELECT (floor(extract(epoch from created_at)/{bucket})*{bucket})::bigint*1000 t,
        count(*) FILTER (WHERE state NOT IN ('FAILED','CANCELLED')) ok, count(*) FILTER (WHERE state='FAILED') failed
      FROM bets WHERE created_at > now() - make_interval(hours => $1) GROUP BY 1 ORDER BY 1""", h)
    attention = await _attention(pg)
    return _j({"hours": h, "bucket_s": bucket, "kpi": {k_: _f(v) if not isinstance(v, int) else v for k_, v in k.items()},
               "pools": [{k_: (_f(v) if k_ in ("staked", "returned", "staked_resulted") else v) for k_, v in r.items()} for r in pools], "trend": [dict(r) for r in trend], "attention": attention})


async def _attention(pg):
    out = []
    halt = await pg.fetchval("SELECT v FROM control WHERE k='halt'")
    if halt:
        out.append({"tone": "danger", "title": "Betting halted", "detail": halt, "link": "#/services"})
    hb = await pg.fetchrow("SELECT v, extract(epoch from now()-updated_at) age FROM control WHERE k='bettor_hb'")
    if hb:
        v = json.loads(hb["v"])
        if hb["age"] > 40:
            out.append({"tone": "danger", "title": "Betting service not reporting",
                        "detail": f"Last heartbeat {int(hb['age'])}s ago", "link": "#/services"})
        elif v.get("paused"):
            out.append({"tone": "warning", "title": "Betting paused", "detail": v["paused"], "link": "#/services"})
    ing = await pg.fetchrow("SELECT extract(epoch from now()-updated_at) age, last_frame_ms, "
                            "(extract(epoch from now())*1000)::bigint now_ms FROM ingest_heartbeat WHERE id=1")
    if ing is None or ing["age"] > 15:
        out.append({"tone": "danger", "title": "Ingest service not reporting",
                    "detail": "No heartbeat" if ing is None else f"Last heartbeat {int(ing['age'])}s ago", "link": "#/services"})
    elif ing["last_frame_ms"] and ing["now_ms"] - ing["last_frame_ms"] > 30_000:
        out.append({"tone": "danger", "title": "Stream silent",
                    "detail": f"No stream frame for {int((ing['now_ms']-ing['last_frame_ms'])/1000)}s", "link": "#/services"})
    stuck = await pg.fetchval(f"SELECT count(*) FROM bets WHERE state IN {OPEN_STATES} AND created_at < now() - interval '2 minutes'")
    if stuck:
        out.append({"tone": "warning", "title": f"{stuck} bets without a tote outcome",
                    "detail": "Pending or unknown for more than 2 minutes", "link": "#/bets?state=open"})
    unpaid = await pg.fetchval("SELECT count(*) FROM bets WHERE state='RESULTED_UNPAID' AND updated_at < now() - interval '15 minutes'")
    if unpaid:
        out.append({"tone": "warning", "title": f"{unpaid} winning bets not paid",
                    "detail": "Resulted more than 15 minutes ago, payout status not final", "link": "#/bets?state=RESULTED_UNPAID"})
    failed = await pg.fetch("SELECT coalesce(error_code,'UNKNOWN') c, count(*) n FROM bets WHERE state='FAILED' "
                            "AND created_at > now() - interval '1 hour' GROUP BY 1 ORDER BY 2 DESC")
    if failed:
        out.append({"tone": "danger", "title": f"{sum(r['n'] for r in failed)} failed bets in the last hour",
                    "detail": ", ".join(f"{r['c']} {r['n']}" for r in failed), "link": "#/bets?state=FAILED"})
    late = await pg.fetchval("SELECT count(*) FROM bets WHERE state='CONFIRMED' AND created_at < now() - interval '45 minutes'")
    if late:
        out.append({"tone": "info", "title": f"{late} confirmed bets awaiting result for 45+ minutes",
                    "detail": "The 5-minute sweep re-pulls their pools", "link": "#/bets?state=CONFIRMED"})
    return out


async def bets(req):
    pg, h = req.app["pg"], _hours(req)
    where, args = ["created_at > now() - make_interval(hours => $1)"], [h]
    st = req.query.get("state", "")
    if st == "open":
        where.append(f"state IN {OPEN_STATES}")
    elif st == "resulted":
        where.append("state IN ('RESULTED_UNPAID','SETTLED','REFUNDED')")
    elif st in STATES:
        args.append(st)
        where.append(f"state=${len(args)}")
    if req.query.get("pool"):
        args.append(req.query["pool"])
        where.append(f"pool_type=${len(args)}")
    if req.query.get("race"):
        args.append(f"%{req.query['race']}%")
        where.append(f"race_key ILIKE ${len(args)}")
    if req.query.get("q"):
        args.append(req.query["q"].strip())
        where.append(f"(bet_id=${len(args)} OR tsn=${len(args)})")
    w = " AND ".join(where)
    page = max(1, int(req.query.get("page", 1)))
    size = min(100, int(req.query.get("size", 25)))
    total = await pg.fetchval(f"SELECT count(*) FROM bets WHERE {w}", *args)
    rows = await pg.fetch(f"""
      SELECT bet_id, (extract(epoch from created_at)*1000)::bigint created_ms, race_key, pool_type,
        features->>'pool_currency' pool_ccy, currency, selections, per_sel_amt, combinations, total_cost, state, gtx_status,
        payout_status, error_code,
        total_winnings, total_refunds, features->>'fired_by' fired_by, tsn
      FROM bets WHERE {w} ORDER BY created_at DESC, bet_id LIMIT {size} OFFSET {(page - 1) * size}""", *args)
    facets = await pg.fetch("SELECT DISTINCT pool_type FROM bets WHERE created_at > now() - make_interval(hours => $1) ORDER BY 1", h)
    out = []
    for r in rows:
        d = dict(r)
        d["selections"] = json.loads(d["selections"]) if isinstance(d["selections"], str) else d["selections"]
        for x in ("per_sel_amt", "total_cost", "total_winnings", "total_refunds"):
            d[x] = _f(d[x])
        out.append(d)
    return _j({"total": total, "page": page, "size": size, "rows": out, "pool_types": [r["pool_type"] for r in facets]})


async def bet(req):
    pg = req.app["pg"]
    bid = req.match_info["id"]
    b = await pg.fetchrow("SELECT *, (extract(epoch from created_at)*1000)::bigint created_ms FROM bets WHERE bet_id=$1", bid)
    if not b:
        return web.json_response({"error": "not found"}, status=404)
    ev = await pg.fetch("SELECT id, (extract(epoch from at)*1000)::bigint at_ms, source, from_state, to_state, gtx_status, "
                        "payout_status, recv_ms, gtx_ts, moved, error_code, detail FROM bet_events WHERE bet_id=$1 ORDER BY id", bid)
    d = dict(b)
    for k, v in list(d.items()):
        if hasattr(v, "is_finite"):
            d[k] = float(v)
    for k in ("selections", "features", "resp_body", "error_args"):
        if isinstance(d.get(k), str):
            try:
                d[k] = json.loads(d[k])
            except Exception:
                pass
    return _j({"bet": d, "events": [dict(e) for e in ev]})


async def races(req):
    pg, h = req.app["pg"], _hours(req)
    rows = await pg.fetch("""
      SELECT race_key, (extract(epoch from min(created_at))*1000)::bigint first_ms, max(features->>'fired_by') fired_by,
        count(*) bets, count(*) FILTER (WHERE state='CONFIRMED') confirmed,
        count(*) FILTER (WHERE state IN ('RESULTED_UNPAID','SETTLED','REFUNDED')) resulted,
        count(*) FILTER (WHERE state='FAILED') failed,
        count(*) FILTER (WHERE state IN ('NEW','SUBMITTING','UNKNOWN','ACKED_PENDING')) open,
        coalesce(sum(total_cost) FILTER (WHERE state NOT IN ('FAILED','CANCELLED')),0) staked,
        coalesce(sum(coalesce(total_winnings,0)+coalesce(total_refunds,0)) FILTER (WHERE state IN ('RESULTED_UNPAID','SETTLED','REFUNDED')),0) returned,
        coalesce(sum(total_cost) FILTER (WHERE state IN ('RESULTED_UNPAID','SETTLED','REFUNDED')),0) staked_resulted,
        max(features->>'pool_currency') pool_ccy, string_agg(DISTINCT error_code, ', ') errors
      FROM bets WHERE created_at > now() - make_interval(hours => $1) GROUP BY race_key ORDER BY min(created_at) DESC LIMIT 500""", h)
    return _j({"rows": [{k: (_f(v) if k in ("staked", "returned", "staked_resulted") else v) for k, v in r.items()} for r in rows]})


async def system(req):
    pg = req.app["pg"]
    ing = await pg.fetchrow("SELECT last_frame_ms, live_sessions, ready, pid, (extract(epoch from updated_at)*1000)::bigint at_ms "
                            "FROM ingest_heartbeat WHERE id=1")
    bhb = await pg.fetchrow("SELECT v, (extract(epoch from updated_at)*1000)::bigint at_ms FROM control WHERE k='bettor_hb'")
    halt = await pg.fetchrow("SELECT v, (extract(epoch from updated_at)*1000)::bigint at_ms FROM control WHERE k='halt'")
    sessions = await pg.fetch("SELECT id, (extract(epoch from connected_at)*1000)::bigint opened_ms, "
                              "(extract(epoch from closed_at)*1000)::bigint closed_ms, close_reason, events, http_status "
                              "FROM stream_sessions ORDER BY id DESC LIMIT 15")
    gaps = await pg.fetch("SELECT kind, window_start_ms, window_end_ms, (extract(epoch from backfilled_at)*1000)::bigint backfilled_ms "
                          "FROM stream_gaps WHERE window_start_ms IS NOT NULL ORDER BY id DESC LIMIT 15")
    misses = await pg.fetch("SELECT (extract(epoch from at)*1000)::bigint at_ms, race_key, kind, detail FROM silent_misses ORDER BY id DESC LIMIT 15")
    calls = await pg.fetchrow("SELECT count(*) n, count(*) FILTER (WHERE status IS DISTINCT FROM 200) errors, "
                              "count(*) FILTER (WHERE status=429) limited FROM rest_calls WHERE sent_at > now() - interval '15 minutes'")
    data = await pg.fetchrow("SELECT (SELECT count(*) FROM gtx.race_details WHERE local_date >= to_char(now() - interval '1 day','YYYYMMDD')::int) races, "
                             "(SELECT count(*) FROM gtx.pool_details WHERE local_date >= to_char(now() - interval '1 day','YYYYMMDD')::int) pools, "
                             "(SELECT count(*) FROM gtx.race_trip_details WHERE local_date >= to_char(now() - interval '1 day','YYYYMMDD')::int) runners")
    return _j({"ingest": dict(ing) if ing else None,
               "bettor": {"at_ms": bhb["at_ms"], **json.loads(bhb["v"])} if bhb else None,
               "halt": dict(halt) if halt else None,
               "sessions": [dict(r) for r in sessions], "gaps": [dict(r) for r in gaps], "misses": [dict(r) for r in misses],
               "calls": dict(calls), "data": dict(data),
               "env": config.ENV})


async def index(req):
    ccy = config.WALLET_CCY
    try:
        v = await req.app["pg"].fetchval("SELECT v FROM control WHERE k='wallet_ccy'")
        if v:
            ccy = v
    except Exception:
        pass
    cfg = {"tz": config.TZ, "tzl": config.TZ_LABEL, "ccy": ccy, "env": config.ENV}
    html = (STATIC / "index.html").read_text().replace("/*CFG*/", "window.CFG = " + json.dumps(cfg) + ";")
    return web.Response(text=html, content_type="text/html")


async def main():
    app = web.Application()
    app["pg"] = await asyncpg.create_pool(config.PG_DSN, min_size=1, max_size=4)
    app.add_routes([web.get("/", index), web.get("/api/summary", summary), web.get("/api/bets", bets),
                    web.get("/api/bet/{id}", bet), web.get("/api/races", races), web.get("/api/system", system),
                    web.static("/static", STATIC)])
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, HOST, PORT).start()
    print(f"punter console on http://{HOST}:{PORT}/", flush=True)
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
