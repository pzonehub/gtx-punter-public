"""Bet state in Postgres: forward-only transitions and GTX wager -> bet state mapping.

Shared by both services. The INGEST service applies every SSE / backfilled `wager` event here (so the
lifecycle is recorded even while the betting service restarts). The BETTING service writes placement
states and query/tote answers here. Breakers in the betting service read outcomes back from bet_events."""
import json, logging

from .api import bet_id_from_wager_key
from .util import jdump

log = logging.getLogger("ledger")

TERMINAL = {"SETTLED", "FAILED", "CANCELLED", "REFUNDED"}
RANK = {"NEW": 0, "SUBMITTING": 1, "UNKNOWN": 2, "ACKED_PENDING": 3, "CONFIRMED": 4, "RESULTED_UNPAID": 5}
FILL_ONLY = {"wager_key", "tsn", "gtx_created_at", "gtx_confirmed_at", "gtx_resulted_at", "gtx_paid_at", "submit_ms",
             "resp_ms", "http_status", "resp_body", "ack_status"}


async def transition(pg, bid, to, source, detail=None, extra=None, gtx_ts=None, recv_ms=None):
    """Atomic forward-only move. Extra columns are written when the state moves; otherwise only
    fill-if-empty columns are filled (a late/older observation never overwrites newer values)."""
    extra = {k: v for k, v in (extra or {}).items() if v is not None}
    async with pg.acquire() as c, c.transaction():
        frm = await c.fetchval("SELECT state FROM bets WHERE bet_id=$1 FOR UPDATE", bid)
        if frm is None:
            return False
        moved = frm not in TERMINAL and RANK.get(to, 9) > RANK.get(frm, 0)
        sets, vals = [], [bid]
        if moved:
            sets.append(f"state=${len(vals) + 1}")
            vals.append(to)
        for k, v in extra.items():
            if moved:
                sets.append(f"{k}=${len(vals) + 1}")
            elif k in FILL_ONLY:
                sets.append(f"{k}=coalesce({k}, ${len(vals) + 1})")
            else:
                continue
            vals.append(v)
        if sets:
            await c.execute(f"UPDATE bets SET {', '.join(sets)}, updated_at=now() WHERE bet_id=$1", *vals)
        await c.execute("INSERT INTO bet_events(bet_id,source,from_state,to_state,gtx_status,payout_status,gtx_ts,"
                        "recv_ms,detail,moved,error_code) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)", bid, source, frm,
                        to, extra.get("gtx_status"), extra.get("payout_status"), gtx_ts, recv_ms,
                        jdump(detail) if detail else None, moved, extra.get("error_code"))
        return moved


def target_state(d):
    bs = str(d.get("betStatus") or "")
    ps = d.get("payoutStatus")
    ps = None if ps in (None, "None", "") else str(ps)
    if bs == "CONFIRMED":
        return "CONFIRMED"
    if bs == "PENDING":
        return "ACKED_PENDING"
    if bs == "FAILED":
        return "FAILED"
    if bs == "CANCELLED":
        return "CANCELLED"
    if bs == "RESULTED":
        # GTX PayoutStatus: HOLD, PAID, REVERTED, PAYABLE, REDEEMED, EXPIRED; null = nothing to pay
        wins = float(d.get("totalWinnings") or 0)
        refunded = bool(d.get("refundTxId")) or float(d.get("paidRefunds") or 0) > 0
        if wins == 0 and refunded:
            return "REFUNDED"
        if ps in ("PAID", "REDEEMED", "EXPIRED", "REVERTED") or (ps is None and wins == 0):
            return "SETTLED"
        return "RESULTED_UNPAID"
    return None


async def apply(pg, bid, d, source, m):
    """Apply a GTX wager view (SSE event, api-mgr wager row or query/tote answer). Returns (moved, to)."""
    to = target_state(d)
    if to is None:
        return False, None
    ps = d.get("payoutStatus")
    extra = {"gtx_status": str(d.get("betStatus")), "payout_status": None if ps in (None, "None") else str(ps),
             "error_code": d.get("errorCode"), "total_winnings": d.get("totalWinnings"),
             "total_refunds": d.get("totalRefunds"), "pnl": d.get("pnl"), "gtx_created_at": d.get("createdAt"),
             "gtx_confirmed_at": d.get("confirmedAt"), "gtx_resulted_at": d.get("resultedAt"),
             "gtx_paid_at": d.get("paidAt")}
    if d.get("errorArgs"):
        extra["error_args"] = jdump(d.get("errorArgs"))
    tsn = None
    tpg = d.get("totePoolGroups")
    if isinstance(tpg, str):
        try:
            tpg = json.loads(tpg)
        except Exception:
            tpg = None
    for g in (tpg if isinstance(tpg, list) else (tpg or {}).values() if isinstance(tpg, dict) else []):
        if isinstance(g, dict):
            tsn = tsn or g.get("toteTsn")
    extra["tsn"] = tsn
    moved = await transition(pg, bid, to, source, extra=extra, gtx_ts=m.get("gtx_ts"), recv_ms=m.get("recv_ms"),
                             detail={"betStatus": d.get("betStatus"), "payoutStatus": ps})
    if moved and (to == "CONFIRMED" or to in ("RESULTED_UNPAID", "SETTLED", "REFUNDED")):
        # first time we see it accepted: true receive time + where we saw it (sse | backfill | query)
        await pg.execute("UPDATE bets SET confirmed_seen_ms=coalesce(confirmed_seen_ms,$2), "
                         "confirmed_gtx_ts=coalesce(confirmed_gtx_ts,$3), confirm_source=coalesce(confirm_source,$4) "
                         "WHERE bet_id=$1", bid, m.get("recv_ms"), m.get("gtx_ts"), source)
    if to in ("RESULTED_UNPAID", "SETTLED", "REFUNDED"):
        await pg.execute("UPDATE bets SET resulted_seen_ms=coalesce(resulted_seen_ms,$2), "
                         "settled_at=CASE WHEN $3 THEN coalesce(settled_at,now()) ELSE settled_at END "
                         "WHERE bet_id=$1", bid, m.get("recv_ms"), to in ("SETTLED", "REFUNDED"))
    return moved, to


async def on_wager(pg, d, m):
    """SSE `wager` or api-mgr wager row (raw wagerKey localDate#tenant#betId). Ingest service calls this."""
    bid = bet_id_from_wager_key(d.get("wagerKey")) or bet_id_from_wager_key(d.get("encodedWagerKey") or "")
    if not bid or len(bid) != 21:
        return
    if not await pg.fetchval("SELECT 1 FROM bets WHERE bet_id=$1", bid):
        log.info("wager event for unknown bet %s (%s)", bid, d.get("betStatus"))
        return
    if d.get("encodedWagerKey"):
        await pg.execute("UPDATE bets SET wager_key=coalesce(wager_key,$2) WHERE bet_id=$1", bid, d["encodedWagerKey"])
    src = {"sse": "sse", "rest_backfill": "backfill"}.get(m.get("source"), m.get("source") or "sse")
    await apply(pg, bid, d, src, m)
