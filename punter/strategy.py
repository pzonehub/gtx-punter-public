"""THE PART A PUNTER CHANGES: how runners are picked and how much is invested.

Everything else (data ingest, pool eligibility, combination counting, stake-grid validation,
placement, settlement) is the platform's job and lives in bets.py.

Contract
--------
    decide(ctx: RaceContext) -> list[BetIntent]

ctx gives the race, its active runners, its eligible pools (already filtered to open tote pools in
our currency), win-probabilities for this race and for the other legs of multi-leg pools, and the
pool minimums. Return one BetIntent per bet you want: pool_key, selections (one list per position
for single-leg pools, one list per leg for multi-leg pools) and per_sel_amt (None = pool minimum).
The engine counts combinations exactly as GTX does, rounds the stake onto the pool grid and rejects
intents that break pool limits.

The default strategy below: a coefficient model of win probability (config: strategy/model.json),
then "top 3" everywhere at the pool minimum.
"""
import json, math, re
from dataclasses import dataclass, field
from typing import Optional
from pathlib import Path

from . import config


# ---------------------------------------------------------------- data handed to the strategy
@dataclass
class BetIntent:
    pool_key: str
    selections: list
    per_sel_amt: Optional[float] = None
    note: str = ""


@dataclass
class RaceContext:
    race_key: str
    race: dict
    active: set                                   # active (non-scratched) program numbers
    pools: list                                   # eligible PoolDetails dicts
    probs: dict                                   # runner -> win probability (this race)
    leg_probs: dict = field(default_factory=dict)  # leg race_key -> {runner: p}
    features: dict = field(default_factory=dict)   # runner -> feature values (for the audit trail)

    def legs(self, pool):
        """Race keys of the legs of a pool, in the order GTX expects (this race first)."""
        n = int(pool.get("noOfLegs") or 1)
        meet, rno = self.race_key.rsplit("~", 1)
        rno = int(rno)
        other = []
        for x in pool.get("otherLegs") or []:
            try:
                if int(x) != rno:
                    other.append(int(x))
            except ValueError:
                pass
        return [f"{meet}~{x:02d}" for x in ([rno] + other)[:n]]


def ranked(probs):
    return [r for r, _ in sorted(probs.items(), key=lambda kv: (-kv[1], len(kv[0]), kv[0]))]


# ---------------------------------------------------------------- coefficient model
class Expr:
    """Tiny evaluator for model functions like  #SQR(#LOG($PROB_WIN@0)).
    Functions: LOG, SQR, SQRT, EXP, ABS, NEG. Variables: $NAME@k (k = snapshot index back in time)."""
    FN = {"LOG": lambda x: math.log(max(x, 1e-9)), "SQR": lambda x: x * x, "SQRT": lambda x: math.sqrt(max(x, 0)),
          "EXP": math.exp, "ABS": abs, "NEG": lambda x: -x}
    TOK = re.compile(r"\s*(#[A-Z]+\(|\$[A-Z_]+@\d+|\)|-?\d+(?:\.\d+)?)")

    def __init__(self, text):
        self.text = text
        self.toks = [t.strip() for t in self.TOK.findall(text)]
        self.pos = 0
        self.tree = self._parse()
        self.vars = set(re.findall(r"\$([A-Z_]+)@(\d+)", text))

    def _parse(self):
        t = self.toks[self.pos]
        self.pos += 1
        if t.startswith("#"):
            fn = t[1:-1]
            if fn not in self.FN:
                raise ValueError(f"unknown function {fn} in {self.text}")
            arg = self._parse()
            if self.toks[self.pos] != ")":
                raise ValueError(f"expected ) in {self.text}")
            self.pos += 1
            return ("fn", fn, arg)
        if t.startswith("$"):
            name, k = t[1:].split("@")
            return ("var", name, int(k))
        return ("num", float(t))

    def eval(self, env):
        def ev(n):
            if n[0] == "fn":
                return self.FN[n[1]](ev(n[2]))
            if n[0] == "var":
                return env[(n[1], n[2])]
            return n[1]
        return ev(self.tree)


class CoefficientModel:
    """score_i = sum_f coef_f * f(runner i);  p_i = exp(score_i) / sum_j exp(score_j).
    $PROB_WIN@k = normalised implied win probability (1/odds, scaled to sum 1 over the field) from the
    WIN odds snapshot k steps back in time (@0 = latest; step = snapshot_step_s)."""
    def __init__(self, path):
        cfg = json.loads(Path(path).read_text())
        self.name = cfg.get("name", "coef_model")
        self.step_ms = int(cfg.get("snapshot_step_s", 60)) * 1000
        self.coef = cfg["probCoefficients"]
        self.fns = {k: Expr(v) for k, v in cfg["probFunctions"].items()}
        missing = set(self.coef) - set(self.fns)
        if missing:
            raise ValueError(f"coefficients without functions: {missing}")
        self.max_k = max((int(k) for e in self.fns.values() for _, k in e.vars), default=0)
        self.top_n = int(cfg.get("top_n", 3))
        self.max_combos = int(cfg.get("max_combinations_per_bet", 81))

    def snapshots(self, hist):
        """hist = [(time_id_ms, {runner: odds})] oldest..newest -> [snap@0, snap@1, ...]"""
        if not hist:
            return []
        t0 = hist[-1][0]
        out = []
        for k in range(self.max_k + 1):
            target = t0 - k * self.step_ms
            snap = None
            for t, odds in reversed(hist):
                if t <= target:
                    snap = odds
                    break
            out.append(snap if snap is not None else hist[0][1])   # not enough history: oldest we have
        return out

    @staticmethod
    def implied(odds, active):
        inv = {r: 1.0 / o for r, o in odds.items() if r in active and o and o > 1.0}
        s = sum(inv.values())
        return {r: v / s for r, v in inv.items()} if s > 0 else {}

    def probabilities(self, hist, active):
        snaps = self.snapshots(hist)
        if not snaps:
            return {}, {}
        imp = [self.implied(s, active) for s in snaps]
        runners = [r for r in imp[0] if all(r in x for x in imp)] or list(imp[0])
        if not runners:
            return {}, {}
        scores, feats = {}, {}
        floor = 1e-4
        for r in runners:
            env = {("PROB_WIN", k): max(imp[k].get(r, imp[0][r]), floor) for k in range(len(imp))}
            f = {name: e.eval(env) for name, e in self.fns.items()}
            feats[r] = {k: round(v, 5) for k, v in f.items()}
            scores[r] = sum(self.coef[name] * f[name] for name in self.coef)
        m = max(scores.values())
        ex = {r: math.exp(s - m) for r, s in scores.items()}
        z = sum(ex.values())
        return {r: v / z for r, v in ex.items()}, feats


# ---------------------------------------------------------------- the default strategy
class TopNStrategy:
    """Top-N (default 3) by model probability, at the pool minimum, on every eligible pool:
      * single-leg, n positions <= N : box the top N in every position (WIN [[a,b,c]], EXACTA box ...)
      * single-leg, n positions  > N : box the top N in the first N positions, then the next-best runner
                                       in each remaining position (FIRST_FOUR / SUPERFECTA)
      * multi-leg                     : top N in each leg, narrowed (N-1, ..., 1) if combinations
                                       would exceed max_combinations_per_bet
    """
    def __init__(self, model):
        self.model = model
        self.name = f"{model.name}_top{model.top_n}"

    def decide(self, ctx: RaceContext):
        N = self.model.top_n
        order = ranked(ctx.probs)
        out = []
        for p in ctx.pools:
            legs_n, sels_n = int(p.get("noOfLegs") or 1), int(p.get("noOfSels") or 1)
            if legs_n > 1:
                legs = ctx.legs(p)
                lorders = [order if lk == ctx.race_key else ranked(ctx.leg_probs.get(lk) or {}) for lk in legs]
                if any(not lo for lo in lorders):
                    continue
                n = N
                while n > 1 and math.prod(min(n, len(lo)) for lo in lorders) > self.model.max_combos:
                    n -= 1
                out.append(BetIntent(p["poolKey"], [lo[:n] for lo in lorders], None, f"top{n} per leg"))
            else:
                if len(order) < sels_n:
                    continue
                top = order[:N]
                if sels_n <= N:
                    sel = [list(top) for _ in range(sels_n)]
                else:
                    rest = order[N:]
                    if len(rest) < sels_n - N:
                        continue
                    sel = [list(top) for _ in range(N)] + [[r] for r in rest[:sels_n - N]]
                out.append(BetIntent(p["poolKey"], sel, None, f"top{N}"))
        return out


def load_strategy():
    path = Path(config.HOME) / "strategy" / "model.json"
    return TopNStrategy(CoefficientModel(path))
