"""
brain_lessons.py — learning loop Phase 1: the stable-lesson miner and gate test 1.

Design doc: https://claude.ai/artifact/HSNcn687NFcC91rXZAKj7k (2026-12-07).

WHY. v8's nightly playbook learned from ONE week of v7's record and lost: the patterns flipped the next
week. The miner keeps only patterns that held across several weeks, and gate test 1 asks the question
everything else depends on, for free: do patterns that held for 4 weeks still hold the week after?
If not, learning from v7's record cannot help, and no money is spent on Phases 2-3.

THE MINER (pure code; no model writes or edits a number). For one lane and a Monday M (Pacific):
  coins   = first call per (channel, coin), v7 verdict, entered in [M - window, M) and CLOSED before M
            (no hindsight), stale_ exits left out, dev-bundled skip applied as the brain does.
  groups  = every feature bucket the brain saw at the call (trader_brain._features, recorder-gap masked),
            split by v7's side: BUY (score >= 6) and PASS.
  gap     = the group's average per-trade % minus its side's average (same window / same slice).
  lesson  = a group with n >= MIN_N, the gap at least SE_K standard errors from 0, and the same sign in
            at least AGREE of the SLICES weekly slices. Only actionable directions are kept:
              avoid  BUY-side group that does worse than the other BUYs   -> v9 would skip it
              lean   PASS-side group that does better than the other PASSes AND makes money -> v9 would buy it

GATE TEST 1. For every Monday M with a full window before it and a complete week after it: mine on the
window, then grade the lessons on [M, M + 7 d):
  held   = share of lessons (with >= TEST_MIN coins that week) whose gap kept its sign
  acting = the SOL change from following them: - P&L of skipped BUYs + P&L of added PASSes
Pass bar (doc, set before any result): held >= 65% AND acting > 0 over the whole period on swt low_score,
decided only once there are MIN_WEEKS (4) test weeks. v7 history starts Nov 1 (replay) / Nov 7 (live), so
with the 28 d window the first test week is Nov 30 and the 4th completes Dec 27.

Sources: live v7 verdicts (trader_brain_entry) and, for coins live v7 never judged (Nov 1-6), the replay's
v7 answers (brain_replay_verdict arm 'v7'; calibration 97% agreement). --no-replay leaves them out.

Run (VPS, free — database only):
  python3 brain_lessons.py gate                  # gate test 1 on all history, every lane
  python3 brain_lessons.py lessons               # the lessons the miner would hand v9 for next Monday
  Options: --window 28 --slices 4 --agree 3 --min-n 30 --se 2 --test-min 3 --no-replay --lane NAME
           (defaults = the design doc's; changing them after seeing results is tuning on the data judged)
"""

from __future__ import annotations

import math
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, time as dtime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))

PT = ZoneInfo("America/Los_Angeles")
DAY = timedelta(days=1)
WEEK = timedelta(days=7)

WINDOW_DAYS = 28
SLICES = 4
AGREE = 3
MIN_N = 30
SE_K = 2.0
TEST_MIN = 3          # a lesson is graded on a test week only with at least this many matching coins
HELD_BAR = 0.65
MIN_WEEKS = 4         # the gate decides only with this many test weeks (proposal, set before any result)
BUY_MIN = 6
VERSION = 7
LANES = [("solwhaletrending", "low_score", "swt low_score"),
         ("solwhaletrending", "none", "swt none"),
         ("solearlytrending", "shadow_only", "solearly")]
GATE_LANE = "swt low_score"


@dataclass
class Params:
    window: int = WINDOW_DAYS
    slices: int = SLICES
    agree: int = AGREE
    min_n: int = MIN_N
    se_k: float = SE_K
    test_min: int = TEST_MIN


@dataclass
class Lesson:
    lane: str
    side: str            # BUY | PASS
    action: str          # avoid | lean
    feature: str
    bucket: str
    n: int
    mean: float          # group average per-trade %
    gap: float           # group minus side average, per-trade %
    se: float
    slice_gaps: list = field(default_factory=list)

    def matches(self, c: dict) -> bool:
        return c["buy"] == (self.side == "BUY") and c["f"].get(self.feature) == self.bucket

    def text(self) -> str:
        sl = " ".join("—" if g is None else f"{g:+.0f}" for g in self.slice_gaps)
        who = "BUYs" if self.side == "BUY" else "PASSes"
        return (f"{self.action:<5} {who} with {self.feature} = {self.bucket}: n={self.n}, avg {self.mean:+.1f}%, "
                f"gap {self.gap:+.1f} ± {self.se:.1f} vs other {who}; weekly gaps [{sl}]")


# ── features ────────────────────────────────────────────────────────────────────
# The v8 playbook's features (trader_brain._features) plus the token stats the brain saw in its stored
# view but the playbook never grouped by. Cuts are fixed in advance, from earlier findings (liq < 16K,
# age >= 10 min, hodlers > 700, snipers 15 / 30), never fitted to the data being graded.

def _b(v, cuts, labels):
    if v is None:
        return None
    try:
        v = float(v)
    except (TypeError, ValueError):
        return None
    if v < 0:                                   # -1 = "unknown" sentinel in several token columns
        return None
    return next((lab for c, lab in zip(cuts, labels) if v < c), labels[-1])


def extra_features(ctx: dict, verdict: dict) -> dict:
    tok, dev = ctx.get("token") or {}, ctx.get("dev") or {}
    return {
        "liquidity": _b(tok.get("liq_at_detection"), [16_000, 30_000, 60_000], ["under 16k", "16-30k", "30-60k", "60k+"]),
        "hodlers": _b(tok.get("hodl_count"), [300, 700], ["under 300", "300-700", "700+"]),
        "holders": _b(tok.get("holder_count"), [200, 700], ["under 200", "200-700", "700+"]),
        "top10 holders %": _b(tok.get("top_10_holder_pct"), [10, 20, 30], ["under 10", "10-20", "20-30", "30+"]),
        "snipers": _b(tok.get("sniper_count"), [15, 30], ["under 15", "15-29", "30+"]),
        "fake volume %": _b(tok.get("fake_vol_pct"), [5, 15], ["under 5", "5-15", "15+"]),
        "dev bundle sold %": _b(tok.get("bundled_sold_pct"), [50, 99.5], ["under 50", "50-99", "all"]),
        "token age min": _b(dev.get("created_min_before_call"), [10, 60], ["under 10", "10-60", "60+"]),
        "your p_2x": _b(verdict.get("p_2x"), [15, 25], ["under 15", "15-24", "25+"]),
        "your p_rug": _b(verdict.get("p_rug"), [10, 25], ["under 10", "10-24", "25+"]),
    }


# ── pure core ───────────────────────────────────────────────────────────────────

def _mean(xs: list[float]) -> float | None:
    return sum(xs) / len(xs) if xs else None


def _se(xs: list[float]) -> float | None:
    if len(xs) < 2:
        return None
    m = sum(xs) / len(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1)) / math.sqrt(len(xs))


def known_at(c: dict, t: datetime) -> bool:
    """Entered and closed before t: what the miner may see at t."""
    return c["entry"] < t and c["exit"] is not None and c["exit"] < t


def mine(coins: list[dict], made_for: datetime, lane: str, p: Params = Params()) -> list[Lesson]:
    """The lessons for one lane's coins as of `made_for`. Pure."""
    t0 = made_for - timedelta(days=p.window)
    win = [c for c in coins if c["entry"] >= t0 and known_at(c, made_for)]
    step = timedelta(days=p.window) / p.slices
    bounds = [(t0 + i * step, t0 + (i + 1) * step) for i in range(p.slices)]
    out = []
    for side in ("BUY", "PASS"):
        sc = [c for c in win if c["buy"] == (side == "BUY")]
        if not sc:
            continue
        side_mean = _mean([c["r"] for c in sc])
        side_slice = [_mean([c["r"] for c in sc if a <= c["entry"] < b]) for a, b in bounds]
        feats = sorted({k for c in sc for k in c["f"]})
        for feat in feats:
            for bucket in sorted({c["f"][feat] for c in sc if c["f"].get(feat) is not None}, key=str):
                g = [c for c in sc if c["f"].get(feat) == bucket]
                if len(g) < p.min_n or len(g) == len(sc):
                    continue
                rs = [c["r"] for c in g]
                m, se = _mean(rs), _se(rs)
                gap = m - side_mean
                if se is None or se == 0 or abs(gap) < p.se_k * se:
                    continue
                action = ("avoid" if side == "BUY" and gap < 0 else
                          "lean" if side == "PASS" and gap > 0 and m > 0 else None)
                if action is None:
                    continue
                sg = []
                for (a, b), sm in zip(bounds, side_slice):
                    gm = _mean([c["r"] for c in g if a <= c["entry"] < b])
                    sg.append(None if gm is None or sm is None else gm - sm)
                agree = sum(1 for x in sg if x is not None and (x < 0 if gap < 0 else x > 0))
                if agree < p.agree:
                    continue
                out.append(Lesson(lane, side, action, feat, str(bucket), len(g), m, gap, se, sg))
    return out


def grade(lessons: list[Lesson], test: list[dict], p: Params = Params()) -> dict:
    """How a lesson set did on the following week's coins. Pure."""
    held = tested = 0
    per = []
    for les in lessons:
        side = [c for c in test if c["buy"] == (les.side == "BUY")]
        g = [c for c in side if les.matches(c)]
        if len(g) < p.test_min or len(g) == len(side):
            per.append((les, None, len(g)))
            continue
        gap = _mean([c["r"] for c in g]) - _mean([c["r"] for c in side])
        ok = gap < 0 if les.gap < 0 else gap > 0
        tested += 1
        held += ok
        per.append((les, gap, len(g)))
    avoid = [x for x in lessons if x.action == "avoid"]
    lean = [x for x in lessons if x.action == "lean"]
    skipped = [c for c in test if c["buy"] and any(x.matches(c) for x in avoid)]
    added = [c for c in test if not c["buy"] and any(x.matches(c) for x in lean)]
    acting = -sum(c["pnl"] for c in skipped) + sum(c["pnl"] for c in added)
    buys = [c for c in test if c["buy"]]
    v9 = [c for c in buys if c not in skipped] + added
    return {"lessons": len(lessons), "tested": tested, "held": held, "per": per,
            "skipped": len(skipped), "added": len(added), "acting_sol": acting,
            "v7_n": len(buys), "v7_sol": sum(c["pnl"] for c in buys),
            "v9_n": len(v9), "v9_sol": sum(c["pnl"] for c in v9)}


def pacific_mondays(first: datetime, last: datetime) -> list[datetime]:
    """Every Monday 00:00 Pacific (as UTC) in [first, last]."""
    d = first.astimezone(PT).date()
    d += timedelta(days=(7 - d.weekday()) % 7)
    out = []
    while True:
        t = datetime.combine(d, dtime(0, 0), PT).astimezone(timezone.utc)
        if t > last:
            return out
        if t >= first:
            out.append(t)
        d += timedelta(days=7)


def gate(coins_by_lane: dict[str, list[dict]], now: datetime, p: Params = Params()) -> dict:
    """Gate test 1 over all history. Pure. Returns per-lane weekly results and the verdict."""
    res = {}
    for lane, coins in coins_by_lane.items():
        if not coins:
            res[lane] = {"weeks": []}
            continue
        first = min(c["entry"] for c in coins) + timedelta(days=p.window)
        weeks = []
        for m in pacific_mondays(first, now - WEEK):
            lessons = mine(coins, m, lane, p)
            test = [c for c in coins if m <= c["entry"] < m + WEEK and c["exit"] is not None]
            weeks.append((m, grade(lessons, test, p)))
        res[lane] = {"weeks": weeks}
    return res


def verdict(lane_res: dict) -> tuple[str, str]:
    ws = [g for _m, g in lane_res.get("weeks", [])]
    tested = sum(g["tested"] for g in ws)
    held = sum(g["held"] for g in ws)
    acting = sum(g["acting_sol"] for g in ws)
    if not ws:
        return "NO DATA", "no Monday has a full window behind it and a complete week after it yet"
    rate = held / tested if tested else None
    if not tested:
        return "NO LESSONS", f"{len(ws)} test week(s): no lesson qualified, so nothing to grade"
    ok = rate >= HELD_BAR and acting > 0
    if len(ws) < MIN_WEEKS:
        return ("TOO EARLY", f"{len(ws)} of {MIN_WEEKS} test weeks so far (interim: {held}/{tested} held, "
                f"{rate:.0%}; acting {acting:+.3f} SOL — not a decision)")
    return ("PASS" if ok else "FAIL",
            f"{len(ws)} test week(s), {held}/{tested} lessons held ({rate:.0%}, bar {HELD_BAR:.0%}), "
            f"acting on them {acting:+.3f} SOL (bar > 0)")


# ── database ────────────────────────────────────────────────────────────────────

def _utc(dt):
    if dt is None:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def load(with_replay: bool = True) -> tuple[dict[str, list[dict]], dict]:
    import db
    import trader_brain as tb
    db.safe_rollback()
    conn = db.get_conn()
    chans = sorted({ch for ch, _l, _n in LANES})
    with conn.cursor() as cur:
        cur.execute("""SELECT model FROM trader_brain_entry WHERE prompt_v = %s AND model IS NOT NULL
                       ORDER BY judged_at DESC LIMIT 1""", (VERSION,))
        r = cur.fetchone()
        model = r[0] if r else None
        cur.execute("""
            SELECT qp.call_id, qp.token_id, qp.channel_handle, coalesce(qp.lane, 'none'), qp.entry_time,
                   qp.exit_time, qp.status, qp.sol_in, qp.sol_out, coalesce(qp.exit_reason, ''), t.mint_address
            FROM qsim_positions qp JOIN tokens t ON t.id = qp.token_id
            WHERE qp.channel_handle = ANY(%s) AND qp.sol_in > 0
            ORDER BY qp.entry_time, qp.call_id""", (chans,))
        pos = cur.fetchall()
        cur.execute("""SELECT call_id, vs_typical, verdict, context FROM trader_brain_entry
                       WHERE prompt_v = %s AND model = %s AND vs_typical IS NOT NULL""", (VERSION, model))
        live = {cid: (vt, v, ctx, "live") for cid, vt, v, ctx in cur.fetchall()}
        rep = {}
        if with_replay:
            cur.execute("SELECT to_regclass('brain_replay_verdict') IS NOT NULL")
            if cur.fetchone()[0]:
                cur.execute("""SELECT DISTINCT ON (call_id) call_id, vs_typical, verdict, context
                               FROM brain_replay_verdict WHERE arm = 'v7' AND vs_typical IS NOT NULL
                               ORDER BY call_id, created_at DESC""")
                rep = {cid: (vt, v, ctx, "replay") for cid, vt, v, ctx in cur.fetchall()}
    db.safe_rollback()
    gaps = tb.recorder_gaps()
    seen, by_lane, src = set(), defaultdict(list), defaultdict(int)
    names = {(c, l): n for c, l, n in LANES}
    for cid, tok, ch, lane, et, xt, st, s_in, s_out, why, mint in pos:
        if (ch, tok) in seen:
            continue
        seen.add((ch, tok))
        name = names.get((ch, lane))
        j = live.get(cid) or rep.get(cid)
        if not name or not j or st != "closed" or s_out is None or why.startswith("stale_"):
            continue
        vt, v, ctx, how = j
        ctx, v = ctx or {}, v or {}
        if not tb.judged_now(ctx):
            continue
        et = _utc(et)
        f = tb._mask_unrecorded(tb._features(ctx, {**v, "vs_typical": vt}, mint), ctx, et, gaps)
        f.update(extra_features(ctx, v))
        s_in, s_out = float(s_in), float(s_out)
        by_lane[name].append({"call_id": cid, "entry": et, "exit": _utc(xt), "buy": int(vt) >= BUY_MIN,
                              "score": int(vt), "r": (s_out - s_in) / s_in * 100, "pnl": s_out - s_in,
                              "f": {k: x for k, x in f.items() if x is not None}})
        src[how] += 1
    return dict(by_lane), {"model": model, **src}


# ── CLI ─────────────────────────────────────────────────────────────────────────

def _args(argv: list[str]) -> tuple[str, Params, bool, str | None]:
    cmd = argv[1] if len(argv) > 1 else "gate"
    p, replay, lane = Params(), True, None
    i = 2
    while i < len(argv):
        a = argv[i]
        if a == "--no-replay":
            replay = False
        elif a == "--lane":
            lane = argv[i + 1]; i += 1
        elif a in ("--window", "--slices", "--agree", "--min-n", "--test-min"):
            setattr(p, a[2:].replace("-", "_"), int(argv[i + 1])); i += 1
        elif a == "--se":
            p.se_k = float(argv[i + 1]); i += 1
        else:
            raise SystemExit(f"unknown option {a}\n{__doc__}")
        i += 1
    return cmd, p, replay, lane


def main(argv: list[str]) -> None:
    cmd, p, replay, only = _args(argv)
    if cmd not in ("gate", "lessons"):
        raise SystemExit(__doc__)
    coins, src = load(replay)
    if only:
        coins = {k: v for k, v in coins.items() if k == only}
    now = datetime.now(timezone.utc)
    custom = p != Params()
    print(f"v{VERSION} ({src.get('model')}): {src.get('live', 0)} live verdicts + {src.get('replay', 0)} replay "
          f"verdicts on closed, deduped, non-stale coins")
    print(f"miner: {p.window} d window in {p.slices} slices, lesson = n>={p.min_n}, gap >= {p.se_k:g} SE, "
          f"same sign in >= {p.agree}/{p.slices} slices" + ("   ** NOT the design doc's settings **" if custom else ""))
    for lane, cs in coins.items():
        print(f"  {lane:<14} {len(cs):>5} coins  {min(c['entry'] for c in cs).astimezone(PT):%Y-%m-%d} .. "
              f"{max(c['entry'] for c in cs).astimezone(PT):%Y-%m-%d} (Pacific)  BUYs {sum(c['buy'] for c in cs)}")
    if cmd == "lessons":
        nxt = pacific_mondays(now, now + WEEK)[0]
        print(f"\nLessons the miner would hand v9 for Monday {nxt.astimezone(PT):%Y-%m-%d}:")
        for lane, cs in coins.items():
            ls = mine(cs, nxt, lane, p)
            print(f"\n  {lane}: {len(ls)} lesson(s)")
            for les in ls:
                print("    " + les.text())
        return
    res = gate(coins, now, p)
    print(f"\nGate test 1 — mine each Monday on the {p.window} days before, grade on the week after")
    for lane, r in res.items():
        print(f"\n  {lane}")
        if r["weeks"]:
            print(f"    {'Monday (PT)':<12}{'lessons':>8}{'graded':>7}{'held':>6}{'skip':>6}{'add':>5}"
                  f"{'acting SOL':>12}{'v7 BUYs SOL':>17}{'v9 SOL':>14}")
        for m, g in r["weeks"]:
            print(f"    {m.astimezone(PT):%Y-%m-%d}  {g['lessons']:>8}{g['tested']:>7}{g['held']:>6}{g['skipped']:>6}"
                  f"{g['added']:>5}{g['acting_sol']:>+12.3f}{g['v7_sol']:>+11.3f} n={g['v7_n']:<3}"
                  f"{g['v9_sol']:>+8.3f} n={g['v9_n']}")
            for les, gap, n in g["per"]:
                res_txt = "untested" if gap is None else f"next week {gap:+.1f} on {n} -> " + (
                    "held" if (gap < 0) == (les.gap < 0) else "FLIPPED")
                print(f"        {les.action:<5} {les.side:<4} {les.feature} = {les.bucket} "
                      f"(gap {les.gap:+.1f}, n={les.n}): {res_txt}")
        v, why = verdict(r)
        print(f"    => {v}: {why}")
    v, why = verdict(res.get(GATE_LANE, {}))
    print(f"\nGATE 1 (decided on {GATE_LANE}): {v} — {why}")
    if len(res.get(GATE_LANE, {}).get("weeks", [])) < MIN_WEEKS:
        print(f"  Fewer than {MIN_WEEKS} test weeks: not a decision yet. Each Monday adds one; re-run weekly.")


if __name__ == "__main__":
    main(sys.argv)
