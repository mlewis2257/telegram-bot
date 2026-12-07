"""
brain_watch.py — the measuring side of the self-correcting brain plan (Phases 1 and 3).

WHY (2026-12-03). The live rule "buy swt low_score coins v7 scores 6+" was picked from Nov 10-23 and
left alone while v7 drifted: its BUY rate went from ~13% to 30-75% and the 6s turned from +7.6% to
-16.2% on qsim. Nothing was watching, so the bot traded the 6s for four more days. This module
holds every number the watcher, the governor (brain_governor.py) and the rank cutoff use, as PURE
functions over rows loaded once, so the hourly run, the November replay and the tests all run the
same code.

Rules this module keeps (from the plan):
  * qsim decides, live is only checked against it. Outcomes are qsim positions (real quotes).
  * Rolling windows over entry time (72 h, 7 d), never calendar days.
  * Only closed positions count, closed BEFORE the evaluation time (no look-ahead in replays).
  * 'stale_' exits are excluded (decided on a stale quote: not a real result).
  * One coin counts once per channel: the first call wins (KARENBENCH, GROKTIMUS were called twice).
  * Only verdicts of the current brain (prompt version + model) count; a new model starts fresh.
  * Every threshold is a constant here. Changing one is a commit, backed by a replay.

Read-only: no API calls, no trading access.
"""

from __future__ import annotations

import bisect
import math
import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import db

# ── fixed thresholds (the plan's numbers; change only with a replay) ────────────
H = timedelta(hours=1)
WIN = 72 * H                     # the judging window
WEEK = timedelta(days=7)
BASELINE = timedelta(days=14)    # alarm baseline: the 14 days BEFORE the 72 h window

BUY_MIN = 6                      # what counts as a v7 BUY for drift alarms (and the rank floor)
ALARM_MIN_JUDGED = 20            # BUY-rate / p_2x alarms need this many verdicts in 72 h
ALARM_MIN_BASE = 40              # ...and this many in the baseline
BUY_RATE_MULT = 2.0              # fire above 2x the baseline share...
BUY_RATE_SE = 2.0                # ...or more than 2 standard errors above it
P2X_DRIFT_PTS = 4.0
CALIB_GAP_PTS = 8.0              # v7's mean p_2x minus the real qsim bank rate on its BUYs, 7 days
CALIB_MIN_N = 25
LANE_MIN_N = 15                  # lane-result alarm and governor 72 h minimum
GAP_PTS = 15.0                   # live trailing qsim on paired trades, 7 days
GAP_MIN_N = 10
PREMIUM = 0.10                   # a live fill this far above qsim's entry
PREMIUM_SANE = (1 / 3, 3.0)      # ratios outside this are a units/data error, not a premium
HEARTBEAT = 12 * H
HEARTBEAT_MIN_BUYS = 3
QSIM_COVER_REL = 0.90            # qsim positions per call, 72 h vs its own baseline
BRAIN_COVER = 0.90               # share of qsim coins with a v7 verdict, RELATIVE to its own baseline: the brain
                                 # skips dev-bundled 40%+ coins and stops at TRADER_BRAIN_MAX_PER_DAY by design
BRAIN_COVER_LAG = timedelta(minutes=15)   # a coin this new may still be waiting for its verdict
STALE_SHARE = 0.20               # share of closed qsim exits decided on a stale quote
COVER_MIN_N = 20

# Rank cutoff (Phase 3)
RANK_K = 12.0                    # buy v7's top K% ...
RANK_REF_MAX = 500               # ... against its last 500 verdicts on the lane ...
RANK_REF_SPAN = WEEK             # ... from the last 7 days ...
RANK_REF_MIN = 150               # ... and with fewer than 150, fall back to a fixed score
RANK_FALLBACK_SCORE = 7          # the fixed score used then (the stricter, proven tier)
RANK_BUCKET = timedelta(minutes=10)   # the reference refreshes every 10 min, not per coin (bursts)

# lanes the governor and alarms judge: (channel, qsim lane label, short name)
LANES = [("solwhaletrending", "low_score", "swt low_score"),
         ("solwhaletrending", "none", "swt none"),
         ("solearlytrending", "shadow_only", "solearly")]
CHANNELS = sorted({ch for ch, _l, _n in LANES})
BANDS = ["6+", "7+", "rank"]     # governor units are lane x tier; tiers are cumulative, like live's min score
TIER_MIN = {"6+": 6, "7+": 7}


def utc(dt: datetime) -> datetime:
    """Always UTC. psycopg returns timestamptz in the session's zone (the VPS may be Pacific), and day
    checks like 'has the governor run today' compare .date() values."""
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


# ── data ────────────────────────────────────────────────────────────────────────

@dataclass
class Data:
    pos: list[dict]                       # qsim positions, deduped, sorted by entry_time
    calls: dict[str, list[datetime]]      # channel -> call times, sorted
    live: list[dict]                      # live positions, sorted by entry_time
    model: str | None                     # the current brain model for `version`
    version: int
    _pos_t: list[datetime] = field(default_factory=list)
    _ref: dict = field(default_factory=dict)   # lane key -> (judged_at list, key list)

    def __post_init__(self):
        self.pos.sort(key=lambda r: r["entry_time"])
        self._pos_t = [r["entry_time"] for r in self.pos]
        for ch in self.calls:
            self.calls[ch].sort()
        self.live.sort(key=lambda r: r["entry_time"])
        for ch, lane, _n in LANES:
            v = sorted((r for r in self.pos if r["channel"] == ch and r["lane"] == lane and r["score"] is not None),
                       key=lambda r: r["judged_at"])
            self._ref[(ch, lane)] = ([r["judged_at"] for r in v], [rank_key(r) for r in v])

    def entered(self, t0: datetime, t1: datetime) -> list[dict]:
        """Positions entered in [t0, t1)."""
        return self.pos[bisect.bisect_left(self._pos_t, t0):bisect.bisect_left(self._pos_t, t1)]


def load(t_from: datetime, t_to: datetime, version: int, model: str | None = None) -> Data:
    """Everything entered in [t_from, t_to). `model` None = the newest model that judged `version`."""
    db.safe_rollback()
    conn = db.get_conn()
    with conn.cursor() as cur:
        if model is None:
            cur.execute("""SELECT model FROM trader_brain_entry WHERE prompt_v = %s AND model IS NOT NULL
                           ORDER BY judged_at DESC LIMIT 1""", (version,))
            r = cur.fetchone()
            model = r[0] if r else None
        cur.execute("""
            SELECT qp.call_id, qp.token_id, qp.channel_handle, coalesce(qp.lane, 'none'), qp.entry_time,
                   qp.exit_time, qp.status, qp.sol_in, qp.sol_out, qp.exit_reason, qp.entry_price,
                   e.vs_typical, e.p_2x, e.p_rug, e.judged_at, e.model
            FROM qsim_positions qp
            LEFT JOIN trader_brain_entry e ON e.call_id = qp.call_id AND e.prompt_v = %s
            WHERE qp.entry_time >= %s AND qp.entry_time < %s AND qp.channel_handle = ANY(%s)
              AND qp.sol_in > 0
            ORDER BY qp.entry_time, qp.call_id""", (version, t_from, t_to, CHANNELS))
        prow = cur.fetchall()
        cur.execute("""
            SELECT ltrim(ch.handle, '@'), c.created_at FROM calls c JOIN channels ch ON ch.id = c.channel_id
            WHERE c.created_at >= %s AND c.created_at < %s AND ltrim(ch.handle, '@') = ANY(%s)""",
                    (t_from, t_to, CHANNELS))
        crow = cur.fetchall()
        cur.execute("SELECT to_regclass('live_brain_positions') IS NOT NULL")
        has_lb = cur.fetchone()[0]
        cur.execute(f"""
            SELECT tp.call_id, tp.entry_time, tp.exit_time, tp.status, tp.sol_in, tp.sol_out,
                   tp.entry_price_fill, tp.exit_reason, {'lb.call_id IS NOT NULL' if has_lb else 'false'}
            FROM trading_positions tp
            {'LEFT JOIN live_brain_positions lb ON lb.call_id = tp.call_id' if has_lb else ''}
            WHERE tp.is_simulation = false AND tp.entry_time >= %s AND tp.entry_time < %s""", (t_from, t_to))
        lrow = cur.fetchall()
    db.safe_rollback()
    return build(prow, crow, lrow, version, model)


def build(prow, crow, lrow, version: int, model: str | None) -> Data:
    """Rows -> Data. Split from load() so tests can feed rows without a database."""
    pos, seen = [], set()
    for (cid, tok, ch, lane, et, xt, st, s_in, s_out, why, e_px, sc, p2, pr, jt, mdl) in prow:
        if (ch, tok) in seen:          # first call per coin per channel wins
            continue
        seen.add((ch, tok))
        current = sc is not None and (model is None or mdl == model)
        pos.append({"call_id": cid, "token_id": tok, "channel": ch, "lane": lane or "none",
                    "entry_time": utc(et), "exit_time": utc(xt) if xt else None, "status": st,
                    "sol_in": float(s_in), "sol_out": None if s_out is None else float(s_out),
                    "exit_reason": why or "", "entry_price": None if e_px is None else float(e_px),
                    "score": int(sc) if current else None,
                    "p_2x": (None if p2 is None else int(p2)) if current else None,
                    "p_rug": (None if pr is None else int(pr)) if current else None,
                    "judged_at": utc(jt) if current and jt else None})
    calls: dict[str, list[datetime]] = {}
    for ch, at in crow:
        calls.setdefault(ch, []).append(utc(at))
    live = [{"call_id": cid, "entry_time": utc(et), "exit_time": utc(xt) if xt else None, "status": st,
             "sol_in": float(s_in or 0), "sol_out": None if s_out is None else float(s_out),
             "entry_price_fill": None if fill is None else float(fill), "exit_reason": why or "",
             "brain": bool(brain)}
            for (cid, et, xt, st, s_in, s_out, fill, why, brain) in lrow if et is not None]
    d = Data(pos=pos, calls=calls, live=live, model=model, version=version)
    for r in d.pos:                    # the rank decision as it would have been made, once per coin
        r["rank"] = rank_decision(d, r["channel"], r["lane"], r) if r["score"] is not None else None
    return d


# ── outcomes ────────────────────────────────────────────────────────────────────

def is_stale(r: dict) -> bool:
    return r["exit_reason"].startswith("stale_")


def closed_by(r: dict, t: datetime) -> bool:
    return r["status"] == "closed" and r["exit_time"] is not None and r["exit_time"] <= t and r["sol_out"] is not None


def perf(rows: list[dict]) -> dict:
    """n / P&L % of SOL in / banks / rugs over closed rows. Rugs count in full; they are real losses."""
    n = len(rows)
    if not n:
        return {"n": 0, "pct": None, "banks": 0, "rugs": 0, "sol": 0.0, "se": None}
    s_in = sum(r["sol_in"] for r in rows)
    pnl = sum(r["sol_out"] - r["sol_in"] for r in rows)
    each = [(r["sol_out"] - r["sol_in"]) / r["sol_in"] * 100 for r in rows if r["sol_in"]]
    m = sum(each) / len(each) if each else 0.0
    se = (math.sqrt(sum((x - m) ** 2 for x in each) / (len(each) - 1)) / math.sqrt(len(each))
          if len(each) > 1 else None)
    return {"n": n, "pct": pnl / s_in * 100 if s_in else None, "sol": pnl, "se": se,
            "banks": sum("bank" in r["exit_reason"] for r in rows),
            "rugs": sum(r["sol_out"] / r["sol_in"] < 0.30 for r in rows if r["sol_in"])}


LOSE_SE = 1.0                    # "clearly losing": average + 1 SE below 0
LOSE_7D_N = 25


def clearly_below(x: dict, level: float, k: float = LOSE_SE) -> bool:
    return x["se"] is not None and x["pct"] + k * x["se"] < level


def clearly_losing(ev: dict, min_n: int = 15, n7d: int = LOSE_7D_N, k: float = LOSE_SE) -> str | None:
    """The governor's bench test, shared with the lane alarm so the two can never disagree:
    72 h BUYs clearly below 0 and behind the passes, or 7 d BUYs clearly below 0."""
    b, p, w = ev["b72"], ev["p72"], ev["b7d"]
    passes = _f(p["pct"]) if p["n"] else "— (none)"
    if b["n"] >= min_n and clearly_below(b, 0, k) and (not p["n"] or b["pct"] < p["pct"]):
        return f"72 h BUYs {b['pct']:+.1f}% ± {b['se']:.1f} on {b['n']} coins (clearly below 0), passes {passes}"
    if w["n"] >= n7d and clearly_below(w, 0, k):
        return f"7 d BUYs {w['pct']:+.1f}% ± {w['se']:.1f} on {w['n']} coins (clearly below 0)"
    return None


def band_of(score: int | None) -> str | None:
    if score is None:
        return None
    return "7+" if score >= 7 else "6" if score == 6 else "pass"


def in_unit(r: dict, band: str) -> bool:
    if r["score"] is None:
        return False
    if band == "rank":
        return bool(r.get("rank") and r["rank"]["buy"])
    if band in TIER_MIN:
        return r["score"] >= TIER_MIN[band]
    return band_of(r["score"]) == band


def unit_eval(d: Data, ch: str, lane: str, band: str, t: datetime) -> dict:
    """The governor's view of one unit at t: its BUYs and the lane's PASSes, 72 h and 7 d."""
    def side(span, pred):
        rows = [r for r in d.entered(t - span, t) if r["channel"] == ch and r["lane"] == lane and pred(r)]
        done = [r for r in rows if closed_by(r, t)]
        return perf([r for r in done if not is_stale(r)]), len(rows) - len(done), sum(is_stale(r) for r in done)
    b72, open72, stale72 = side(WIN, lambda r: in_unit(r, band))
    p72, _o, _s = side(WIN, lambda r: r["score"] is not None and r["score"] < BUY_MIN)
    b7d, _o, _s = side(WEEK, lambda r: in_unit(r, band))
    return {"b72": b72, "p72": p72, "b7d": b7d, "open72": open72, "stale72": stale72}


# ── instrument health ───────────────────────────────────────────────────────────

def _count(ts: list[datetime], t0: datetime, t1: datetime) -> int:
    return bisect.bisect_left(ts, t1) - bisect.bisect_left(ts, t0)


def health(d: Data, ch: str, lane: str, t: datetime) -> dict:
    """Is the ruler working on this lane? qsim coverage (vs its own baseline, because qsim skips some calls
    by design: mcap ceiling, one open position per coin), brain coverage, and the stale-exit share."""
    calls = d.calls.get(ch, [])
    n72, nb = _count(calls, t - WIN, t), _count(calls, t - WIN - BASELINE, t - WIN)
    q72 = sum(1 for r in d.entered(t - WIN, t) if r["channel"] == ch)
    qb = sum(1 for r in d.entered(t - WIN - BASELINE, t - WIN) if r["channel"] == ch)
    cov72 = q72 / n72 if n72 else None
    covb = qb / nb if nb else None
    lane_rows = [r for r in d.entered(t - WIN, t - BRAIN_COVER_LAG) if r["channel"] == ch and r["lane"] == lane]
    judged = sum(1 for r in lane_rows if r["score"] is not None and r["judged_at"] <= t)
    base_rows = [r for r in d.entered(t - WIN - BASELINE, t - WIN) if r["channel"] == ch and r["lane"] == lane]
    bj = sum(1 for r in base_rows if r["score"] is not None)
    bcov = bj / len(base_rows) if base_rows else None
    jcov = judged / len(lane_rows) if lane_rows else None
    closed = [r for r in d.entered(t - WIN, t) if r["channel"] == ch and r["lane"] == lane and closed_by(r, t)]
    stale = sum(is_stale(r) for r in closed)
    problems = []
    se = math.sqrt(covb * (1 - covb) / n72) if covb and n72 else 0.0
    if n72 >= COVER_MIN_N and cov72 is not None and covb and cov72 < QSIM_COVER_REL * covb and cov72 < covb - 2 * se:
        problems.append(f"qsim covered {cov72:.0%} of {ch} calls vs {covb:.0%} normally")
    bse = math.sqrt(bcov * (1 - bcov) / len(lane_rows)) if bcov and lane_rows else 0.0
    if (len(lane_rows) >= COVER_MIN_N and bcov and jcov < BRAIN_COVER * bcov and jcov < bcov - 2 * bse):
        problems.append(f"brain judged {judged}/{len(lane_rows)} coins ({jcov:.0%}) vs {bcov:.0%} normally")
    if len(closed) >= 10 and stale / len(closed) > STALE_SHARE:
        problems.append(f"{stale}/{len(closed)} exits stale (quote outage)")
    return {"ok": not problems, "problems": problems, "qsim_cov": cov72, "qsim_cov_base": covb,
            "brain_cov": jcov, "brain_cov_base": bcov, "stale": stale, "closed": len(closed)}


# ── rank cutoff (Phase 3) ───────────────────────────────────────────────────────

def rank_key(r: dict) -> tuple:
    """Score first, then p_2x, then LOWER p_rug. Missing probabilities rank worst."""
    return (r["score"], r["p_2x"] if r["p_2x"] is not None else -1,
            -(r["p_rug"] if r["p_rug"] is not None else 101))


def _bucket(t: datetime) -> datetime:
    s = RANK_BUCKET.total_seconds()
    return datetime.fromtimestamp(math.floor(t.timestamp() / s) * s, tz=timezone.utc)


def rank_against(ref_keys: list[tuple], coin: dict, k: float = RANK_K, floor: int = BUY_MIN,
                 fallback: int = RANK_FALLBACK_SCORE) -> dict:
    """The decision for one coin against a reference list of keys. Pure."""
    if len(ref_keys) < RANK_REF_MIN:
        return {"buy": coin["score"] >= fallback, "fallback": True, "ref_n": len(ref_keys),
                "share_above": None, "k": k}
    key = rank_key(coin)
    above = sum(1 for x in ref_keys if x > key) / len(ref_keys)
    return {"buy": coin["score"] >= floor and above < k / 100, "fallback": False, "ref_n": len(ref_keys),
            "share_above": above, "k": k}


def rank_decision(d: Data, ch: str, lane: str, coin: dict, k: float = RANK_K) -> dict:
    """As of the coin's own verdict time (bucketed to 10 min): only verdicts judged BEFORE it count."""
    ts, keys = d._ref.get((ch, lane), ([], []))
    t = _bucket(coin["judged_at"])
    hi = bisect.bisect_left(ts, t)
    lo = max(bisect.bisect_left(ts, t - RANK_REF_SPAN), hi - RANK_REF_MAX)
    return rank_against(keys[lo:hi], coin, k)


_live_ref: dict = {}


def live_rank(call_id: int, ch: str, lane: str, version: int, k: float = RANK_K,
              fallback: int = RANK_FALLBACK_SCORE) -> dict:
    """The live buy-time decision: this coin's stored verdict against the lane's last verdicts, the
    reference refreshed every 10 min (cached per lane). Raises on DB errors — the caller fails closed."""
    now = now_utc()
    b = _bucket(now)
    db.safe_rollback()
    conn = db.get_conn()
    with conn.cursor() as cur:
        cur.execute("""SELECT vs_typical, p_2x, p_rug, model FROM trader_brain_entry
                       WHERE call_id = %s AND prompt_v = %s""", (call_id, version))
        r = cur.fetchone()
        if not r or r[0] is None:
            raise LookupError(f"no v{version} verdict stored for call {call_id}")
        coin = {"score": int(r[0]), "p_2x": r[1], "p_rug": r[2]}
        model = r[3]
        ck = (ch, lane, version, model)
        if _live_ref.get(ck, (None,))[0] != b:
            cur.execute("""
                SELECT e.vs_typical, e.p_2x, e.p_rug FROM trader_brain_entry e
                JOIN qsim_positions qp ON qp.call_id = e.call_id
                WHERE e.prompt_v = %s AND e.model = %s AND e.vs_typical IS NOT NULL
                  AND qp.channel_handle = %s AND coalesce(qp.lane, 'none') = %s
                  AND e.judged_at >= %s AND e.judged_at < %s
                ORDER BY e.judged_at DESC LIMIT %s""",
                        (version, model, ch, lane, b - RANK_REF_SPAN, b, RANK_REF_MAX))
            _live_ref[ck] = (b, [rank_key({"score": int(a), "p_2x": p, "p_rug": q}) for a, p, q in cur.fetchall()])
    db.safe_rollback()
    return rank_against(_live_ref[ck][1], coin, k, fallback=fallback)


# ── alarms (Phase 1) ────────────────────────────────────────────────────────────

@dataclass
class Reading:
    key: str            # stable id, e.g. "buy_rate:swt low_score"
    kind: str           # "drift" (needs 2 hourly readings in a row) or "instant"
    cond: bool          # is the condition true now
    value: str          # the measured value, for the report
    threshold: str      # the rule, for the report
    text: str = ""      # the alert text when it fires
    repeat: timedelta = 24 * H   # a condition that stays on re-announces at most this often
    new: bool = False   # set by step_alarms: True when this fire starts a new episode


def live_config() -> dict:
    """The live brain lane's settings, read from the same env vars live_trader reads."""
    return {"trading": os.getenv("LIVE_TRADING_ENABLED", "false") == "true",
            "lane_on": os.getenv("LIVE_BRAIN_LANE", "off").strip().lower() == "on",
            "channels": {c.strip().lstrip("@") for c in
                         os.getenv("LIVE_BRAIN_CHANNELS", "solwhaletrending").split(",") if c.strip()},
            "cats": {c.strip() for c in os.getenv("LIVE_BRAIN_CATEGORIES", "none,low_score").split(",") if c.strip()},
            "days": {x.strip()[:3].title() for x in
                     os.getenv("LIVE_BRAIN_DAYS", "Mon,Tue,Wed,Thu,Fri,Sun").split(",") if x.strip()},
            "min_score": int(float(os.getenv("LIVE_BRAIN_MIN_SCORE", "6") or 6)),
            "size": float(os.getenv("LIVE_BRAIN_SIZE_SOL", "0.05") or 0.05),
            "version": int(float(os.getenv("LIVE_BRAIN_VERSION", "7") or 7)),
            "rule": os.getenv("LIVE_BRAIN_RULE", "score").strip().lower()}


_DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def live_tiers(cfg: dict) -> list[str]:
    """The tiers live may buy under the current settings. Each is a subset of what .env approved, so the
    governor benching the wider one (6+) can leave the narrower one (7+) trading — never the reverse."""
    if cfg["rule"] == "rank":
        return ["rank"]
    return ["6+", "7+"] if cfg["min_score"] <= 6 else ["7+"]


def coin_tiers(score: int | None, cfg: dict) -> list[str]:
    """The live tiers this coin belongs to: live buys it if ANY of them is not benched."""
    if score is None:
        return []
    if cfg["rule"] == "rank":
        return ["rank"]
    return [t for t in live_tiers(cfg) if score >= TIER_MIN[t]]


def live_units(cfg: dict) -> list[tuple[str, str, str]]:
    """(channel, lane, tier) units that live can buy under the current settings."""
    return [(ch, lane, t) for ch, lane, _n in LANES if ch in cfg["channels"] and lane in cfg["cats"]
            for t in live_tiers(cfg)]


def lane_name(ch: str, lane: str) -> str:
    return next((n for c, l, n in LANES if c == ch and l == lane), f"{ch} {lane}")


def unit_name(ch: str, lane: str, band: str) -> str:
    return f"{lane_name(ch, lane)} {band}"


def _f(v, fmt="{:+.1f}%"):
    return "—" if v is None else fmt.format(v)


def readings(d: Data, t: datetime, cfg: dict, blockers: list[str] | None = None) -> list[Reading]:
    """Every alarm's reading at time t. Pure over `d` (blockers = live-only context for the heartbeat)."""
    out: list[Reading] = []
    for ch, lane, name in LANES:
        def judged(t0, t1):
            return [r for r in d.entered(t0, t1) if r["channel"] == ch and r["lane"] == lane
                    and r["score"] is not None and r["judged_at"] <= t]
        now_, base = judged(t - WIN, t), judged(t - WIN - BASELINE, t - WIN)
        # 1. BUY-rate drift
        if len(now_) >= ALARM_MIN_JUDGED and len(base) >= ALARM_MIN_BASE:
            p, pb = (sum(r["score"] >= BUY_MIN for r in now_) / len(now_),
                     sum(r["score"] >= BUY_MIN for r in base) / len(base))
            se = math.sqrt(max(pb, 0.02) * (1 - max(pb, 0.02)) / len(now_))
            cond = p > BUY_RATE_MULT * pb or p > pb + BUY_RATE_SE * se
            out.append(Reading(f"buy_rate:{name}", "drift", cond, f"{p:.0%} of {len(now_)}",
                               f"> {BUY_RATE_MULT:g}x or +{BUY_RATE_SE:g} SE over baseline {pb:.0%}",
                               f"{name}: v{d.version} BUY rate (6+) {p:.0%} of {len(now_)} coins in 72 h vs "
                               f"{pb:.0%} in the 14 days before. The brain is getting generous — the 6+ rule "
                               f"means less than it did."))
            # 2. p_2x drift
            a = [r["p_2x"] for r in now_ if r["p_2x"] is not None]
            b = [r["p_2x"] for r in base if r["p_2x"] is not None]
            if a and b:
                m, mb = sum(a) / len(a), sum(b) / len(b)
                out.append(Reading(f"p2x:{name}", "drift", abs(m - mb) > P2X_DRIFT_PTS,
                                   f"{m:.1f} vs {mb:.1f}", f"moves > {P2X_DRIFT_PTS:g} pts",
                                   f"{name}: v{d.version} average p_2x {m:.1f} in 72 h vs {mb:.1f} before "
                                   f"({m - mb:+.1f} pts)."))
        # 3. calibration gap vs its OWN normal: v7 always overpromises, so the alarm is the gap growing
        def gap(t0, t1):
            rows = [r for r in d.entered(t0, t1) if r["channel"] == ch and r["lane"] == lane
                    and r["score"] is not None and r["score"] >= BUY_MIN and r["p_2x"] is not None
                    and closed_by(r, t) and not is_stale(r)]
            if not rows:
                return None, None, 0
            pred = sum(r["p_2x"] for r in rows) / len(rows)
            act = sum("bank" in r["exit_reason"] for r in rows) / len(rows) * 100
            return pred, act, len(rows)
        pred, act, n = gap(t - WEEK, t)
        bpred, bact, bn = gap(t - WEEK - BASELINE, t - WEEK)
        if n >= CALIB_MIN_N and bn >= CALIB_MIN_N:
            g, bg = pred - act, bpred - bact
            out.append(Reading(f"calib:{name}", "drift", g - bg > CALIB_GAP_PTS,
                               f"gap {g:+.0f} pts (says {pred:.0f}%, banked {act:.0f}%, n={n}) vs normal {bg:+.0f}",
                               f"gap grows > {CALIB_GAP_PTS:g} pts over its 14 d normal",
                               f"{name}: v{d.version} BUYs promised a {pred:.0f}% 2x chance over 7 days and "
                               f"{act:.0f}% banked (n={n}) — a {g:.0f}-pt overpromise vs its normal {bg:.0f}. "
                               f"The brain is more wrong than usual."))
        # 8. instrument health (fires at once)
        h = health(d, ch, lane, t)
        out.append(Reading(f"instrument:{name}", "instant", not h["ok"], "; ".join(h["problems"]) or "ok",
                           "qsim coverage, brain coverage, stale exits",
                           f"{name}: the measuring tools are failing — {'; '.join(h['problems'])}. "
                           f"The governor holds this lane's state until it recovers."))
    # 4. lane result, live units only
    for ch, lane, band in live_units(cfg):
        ev = unit_eval(d, ch, lane, band, t)
        b, p = ev["b72"], ev["p72"]
        if b["n"] >= LANE_MIN_N or ev["b7d"]["n"] >= LOSE_7D_N:
            why = clearly_losing(ev, LANE_MIN_N)
            se = f" ± {b['se']:.1f}" if b["se"] is not None else ""
            out.append(Reading(f"lane:{unit_name(ch, lane, band)}", "drift", why is not None,
                               f"BUY {_f(b['pct'])}{se} (n={b['n']}) vs pass {_f(p['pct'])}",
                               "clearly losing (the governor's bench test)",
                               f"{unit_name(ch, lane, band)} (LIVE): {why}. The governor will bench it at the "
                               f"next daily check if this holds."))
    # 5. live vs qsim on paired trades (7 days; Saturday entries left out)
    byc = {r["call_id"]: r for r in d.pos}
    pairs = [(lv, byc[lv["call_id"]]) for lv in d.live
             if lv["brain"] and lv["call_id"] in byc and lv["exit_time"] and t - WEEK <= lv["exit_time"] <= t
             and lv["sol_out"] is not None and lv["sol_in"] and closed_by(byc[lv["call_id"]], t)
             and not is_stale(byc[lv["call_id"]]) and _DAYS[lv["entry_time"].weekday()] != "Sat"]
    if len(pairs) >= GAP_MIN_N:
        lp = sum((a["sol_out"] - a["sol_in"]) / a["sol_in"] for a, _q in pairs) / len(pairs) * 100
        qp = sum((q["sol_out"] - q["sol_in"]) / q["sol_in"] for _a, q in pairs) / len(pairs) * 100
        out.append(Reading("live_gap", "drift", lp - qp < -GAP_PTS, f"live {lp:+.1f}% vs qsim {qp:+.1f}% "
                           f"(n={len(pairs)})", f"live trails by > {GAP_PTS:g} pts",
                           f"Live trails qsim by {qp - lp:.1f} pts on {len(pairs)} paired trades over 7 days "
                           f"(live {lp:+.1f}%, qsim {qp:+.1f}%). Execution, not selection."))
    # 6. entry premium, per trade (fires once per call)
    for lv in d.live:
        q = byc.get(lv["call_id"])
        if not (q and lv["brain"] and t - 2 * H < lv["entry_time"] <= t and lv["entry_price_fill"]
                and q["entry_price"]):
            continue
        ratio = lv["entry_price_fill"] / q["entry_price"]
        if PREMIUM_SANE[0] < ratio < PREMIUM_SANE[1]:
            out.append(Reading(f"premium:{lv['call_id']}", "instant", ratio - 1 > PREMIUM,
                               f"{ratio - 1:+.1%}", f"> +{PREMIUM:.0%} over qsim's entry",
                               f"Live filled call {lv['call_id']} {ratio - 1:+.1%} above qsim's entry price "
                               f"(the SEXCOIN / JENSEN pattern).", repeat=timedelta(days=30)))
    # 7. heartbeat: qsim saw eligible BUYs, live bought nothing
    if cfg["trading"] and cfg["lane_on"]:
        benched = cfg.get("benched") or set()      # units the governor is blocking on purpose (mode on)
        elig = [r for r in d.entered(t - HEARTBEAT, t)
                if r["channel"] in cfg["channels"] and r["lane"] in cfg["cats"]
                and _DAYS[r["entry_time"].weekday()] in cfg["days"] and r["score"] is not None
                and r["judged_at"] <= t
                and (r["rank"]["buy"] if cfg["rule"] == "rank" and r.get("rank") else r["score"] >= cfg["min_score"])
                and any(unit_name(r["channel"], r["lane"], x) not in benched for x in coin_tiers(r["score"], cfg))]
        took = sum(1 for lv in d.live if t - HEARTBEAT <= lv["entry_time"] <= t)
        cond = took == 0 and len(elig) >= HEARTBEAT_MIN_BUYS
        out.append(Reading("heartbeat", "instant", cond, f"live {took} buys, qsim {len(elig)} eligible BUYs in 12 h",
                           f"0 live buys while qsim has {HEARTBEAT_MIN_BUYS}+",
                           f"Live made no buys in 12 h while qsim recorded {len(elig)} eligible v{d.version} BUYs."
                           + (" Possible blockers: " + "; ".join(blockers) if blockers else
                              " No known blocker — check pm2 logs sol-listener.")))
    return out


@dataclass
class AlarmState:
    streak: int = 0
    last_fired: datetime | None = None


REARM = 6 * H    # a new episode fires at once, unless the last fire was this recent (flicker guard)


def step_alarms(states: dict[str, AlarmState], rs: list[Reading], t: datetime) -> list[Reading]:
    """Noise control. Drift alarms need 2 readings in a row. A NEW episode (the condition had cleared)
    fires at once, unless the alarm fired within REARM; a condition that stays on re-announces at most
    once per its repeat window (daily; the nightly report shows it anyway). Mutates `states`; returns the
    readings that fire now, each with .new set."""
    fired = []
    for r in rs:
        s = states.setdefault(r.key, AlarmState())
        s.streak = s.streak + 1 if r.cond else 0
        need = 2 if r.kind == "drift" else 1
        if s.streak < need:
            continue
        since = None if s.last_fired is None else t - s.last_fired
        start = s.streak == need
        if since is None or (start and since >= min(REARM, r.repeat)) or since >= r.repeat:
            r.new = start or since is None
            s.last_fired = t
            fired.append(r)
    return fired
