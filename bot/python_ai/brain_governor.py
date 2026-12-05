"""
brain_governor.py — the brake side of the self-correcting brain plan (Phases 1-3).

WHY (2026-12-03). A fixed live rule decayed for four days with nothing watching (see brain_watch.py).
This process watches and, when switched on, stops live by itself:

  * ALARMS (hourly, Phase 1): the eight readings in brain_watch.readings(), with noise control, sent
    to Telegram through the alert bot.
  * LANE GOVERNOR (daily 00:15 UTC, Phase 2): each unit (lane x score band: '6', '7+', and 'rank')
    is Active, Benched or Probation, judged on qsim results:
        Active    -> Benched    72 h: n >= 15 BUYs, average < 0 and behind the PASSes,
                                or 7 d: n >= 25 and average < -5%
        Benched   -> Probation  benched 48 h+, then 72 h: n >= 15, average >= +5% and 5+ pts ahead of
                                the PASSes, 7 d average >= 0 — on 2 daily checks in a row
        Probation -> Active     3 days with no bench trigger
        Probation -> Benched    any bench trigger (the 48 h clock restarts)
    A lane whose instruments fail (brain_watch.health) can still be benched but never returned.
  * DRAWDOWN BRAKE (hourly, Phase 2): no new live entries for 24 h when realized live P&L over 72 h is
    below -2x LIVE_BRAIN_SIZE_SOL, or two live trades closed at -90% or worse within 24 h. Released
    after 24 h only if every live unit is passing the governor; otherwise re-checked daily. Losses
    from before a release can't trip it again.
  * RANK SHADOW (hourly, Phase 3): records what the rank cutoff would buy for every judged coin.

The governor can only STOP trading or return a unit to a setup you already approved in .env. It never
adds lanes, raises size or loosens a rule. State lives in the database (survives restarts).

Switch (read by live_trader):  LIVE_GOVERNOR=off | observe | on        (default off)
  observe = live logs what it WOULD block and buys anyway; on = live obeys. Fail closed when on: an
  unreadable state, or a state older than 26 h, means no new brain-lane entries.
Manual override (always wins):  LIVE_GOVERNOR_FORCE="swt low_score 7+=on,brake=off"
  =on lets that unit trade whatever the governor says; =off blocks it; brake=off ignores the brake.

Run:      pm2 start brain_governor.py --name brain-governor --interpreter <venv python> -- --loop
Once:     python3 brain_governor.py --once [--dry]        (one hourly pass; --dry = no writes, no Telegram)
Replays (the plan's pass bars, read-only, no API spend):
          python3 brain_governor.py --replay-governor 2026-11-01 2026-12-03
          python3 brain_governor.py --replay-alarms   2026-11-01 2026-12-03
          python3 brain_governor.py --replay-rank     2026-11-01 2026-12-03
          python3 brain_governor.py --replay-brake    2026-11-01 2026-12-03
"""

from __future__ import annotations

import json
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).with_name(".env"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import db  # noqa: E402
import brain_watch as bw  # noqa: E402

H = timedelta(hours=1)
DAY = timedelta(days=1)

# ── fixed thresholds (the plan's numbers) ───────────────────────────────────────
BENCH_MIN_N = 15
BENCH_7D_N = 25
BENCH_7D_PCT = -5.0              # the plan's original 7 d bar (rule "plain", kept for the replay comparison)
# 2026-12-04 replay: the plan's "average below 0 with n >= 15" benched swt 6+ on a 0.4-pt gap (Nov 10) and 7+
# through its best stretch (Nov 13). One meme trade swings ~±50 pts, so 15 trades only pin the average to ~±13.
# Rule "se" (default) benches only when the lane is CLEARLY losing: average + BENCH_SE standard errors < 0.
BENCH_RULE = "se"
BENCH_SE = 1.0
RETURN_MIN_BENCHED = 48 * H
RETURN_PCT = 5.0
RETURN_LEAD = 5.0
RETURN_STREAK = 2
PROBATION = 3 * DAY
GOV_AT = (0, 15)                  # daily governor run, UTC
STATE_MAX_AGE = 26 * H            # older than this = fail closed
BRAKE_LOSS_MULT = 2.0             # x LIVE_BRAIN_SIZE_SOL over 72 h
BRAKE_RUG_PCT = -90.0
BRAKE_RUG_N = 2
BRAKE_PAUSE = 24 * H
LOAD_SPAN = timedelta(days=24)    # 14 d baseline + 72 h + 7 d rank reference, with slack
GATE_CACHE_S = 60.0

ACTIVE, BENCHED, PROBATION_S = "active", "benched", "probation"
CIRCUIT_FLAG = Path(__file__).resolve().parent / ".last_run" / "circuit_breaker.flag"


def mode() -> str:
    m = os.getenv("LIVE_GOVERNOR", "off").strip().lower()
    return m if m in ("off", "observe", "on") else "off"


def forced() -> dict[str, str]:
    out = {}
    for part in os.getenv("LIVE_GOVERNOR_FORCE", "").split(","):
        if "=" in part:
            k, v = part.rsplit("=", 1)
            if v.strip().lower() in ("on", "off"):
                out[" ".join(k.split()).lower()] = v.strip().lower()
    return out


# ── pure state machines ─────────────────────────────────────────────────────────

def _clearly_below(x: dict, level: float) -> bool:
    return x["se"] is not None and x["pct"] + BENCH_SE * x["se"] < level


def bench_trigger(ev: dict, rule: str = BENCH_RULE) -> str | None:
    b, p, w = ev["b72"], ev["p72"], ev["b7d"]
    if rule == "se":
        passes = bw._f(p["pct"]) if p["n"] else "— (none)"
        if b["n"] >= BENCH_MIN_N and _clearly_below(b, 0) and (not p["n"] or b["pct"] < p["pct"]):
            return (f"72 h BUYs {b['pct']:+.1f}% ± {b['se']:.1f} on {b['n']} coins (clearly below 0), "
                    f"passes {passes}")
        if w["n"] >= BENCH_7D_N and _clearly_below(w, 0):
            return f"7 d BUYs {w['pct']:+.1f}% ± {w['se']:.1f} on {w['n']} coins (clearly below 0)"
        return None
    if b["n"] >= BENCH_MIN_N and b["pct"] < 0 and (not p["n"] or b["pct"] < p["pct"]):
        passes = bw._f(p["pct"]) if p["n"] else "— (none)"
        return f"72 h BUYs {b['pct']:+.1f}% on {b['n']} coins, passes {passes}"
    if w["n"] >= BENCH_7D_N and w["pct"] < BENCH_7D_PCT:
        return f"7 d BUYs {w['pct']:+.1f}% on {w['n']} coins (bench below {BENCH_7D_PCT:g}%)"
    return None


def return_ok(ev: dict) -> bool:
    b, p, w = ev["b72"], ev["p72"], ev["b7d"]
    return (b["n"] >= BENCH_MIN_N and b["pct"] >= RETURN_PCT
            and (not p["n"] or b["pct"] - p["pct"] >= RETURN_LEAD)
            and w["n"] > 0 and w["pct"] >= 0)


def gov_step(s: dict, ev: dict, healthy: bool, t: datetime, rule: str = BENCH_RULE) -> tuple[dict, str | None]:
    """One daily check of one unit. s = {"state", "since", "streak"}; returns (new state, why it moved)."""
    s = dict(s)
    trig = bench_trigger(ev, rule)
    if not healthy:
        # Instruments degraded: quick to cut, slow to add. Benching stays allowed (stale exits are already
        # left out of the stats); returning is blocked. 2026-12-04 replay: a full freeze kept swt 6+ active
        # through Nov 26-28, when the brain's daily cap thinned its verdicts exactly as the 6s turned.
        if trig and s["state"] in (ACTIVE, PROBATION_S):
            return {"state": BENCHED, "since": t, "streak": 0}, trig + " [instruments degraded]"
        s["streak"] = 0
        return s, None
    if s["state"] == ACTIVE:
        if trig:
            return {"state": BENCHED, "since": t, "streak": 0}, trig
    elif s["state"] == BENCHED:
        if trig or t - s["since"] < RETURN_MIN_BENCHED or not return_ok(ev):
            s["streak"] = 0
            return s, None
        s["streak"] += 1
        if s["streak"] >= RETURN_STREAK:
            b = ev["b72"]
            return ({"state": PROBATION_S, "since": t, "streak": 0},
                    f"recovered: 72 h BUYs {b['pct']:+.1f}% on {b['n']} coins, {s['streak']} checks in a row")
    elif s["state"] == PROBATION_S:
        if trig:
            return {"state": BENCHED, "since": t, "streak": 0}, "probation failed: " + trig
        if t - s["since"] >= PROBATION:
            return {"state": ACTIVE, "since": t, "streak": 0}, "probation passed (3 days, no bench trigger)"
    return s, None


def brake_step(s: dict, live: list[dict], t: datetime, size: float, units_ok: bool) -> tuple[dict, str | None]:
    """s = {"paused_until": dt|None, "released_at": dt|None}. Losses closed before the last release
    don't count again. Returns (new state, event text)."""
    s = dict(s)
    floor = s.get("released_at") or datetime.min.replace(tzinfo=timezone.utc)
    if s.get("paused_until"):
        if t < s["paused_until"]:
            return s, None
        if units_ok:
            return {"paused_until": None, "released_at": t}, "brake released: 24 h passed and the live units pass"
        s["paused_until"] = t + BRAKE_PAUSE
        return s, "brake held another 24 h: a live unit is not passing the governor"
    done = [r for r in live if r["exit_time"] and r["sol_out"] is not None and r["sol_in"]
            and r["exit_time"] <= t and r["exit_time"] > floor]
    pnl72 = sum(r["sol_out"] - r["sol_in"] for r in done if r["exit_time"] > t - bw.WIN)
    rugs = [r for r in done if r["exit_time"] > t - DAY
            and (r["sol_out"] - r["sol_in"]) / r["sol_in"] * 100 <= BRAKE_RUG_PCT]
    why = None
    if pnl72 < -BRAKE_LOSS_MULT * size:
        why = f"live lost {pnl72:+.3f} SOL in 72 h (brake at {-BRAKE_LOSS_MULT * size:+.3f})"
    elif len(rugs) >= BRAKE_RUG_N:
        why = f"{len(rugs)} live trades at {BRAKE_RUG_PCT:g}% or worse in 24 h"
    if why:
        return {"paused_until": t + BRAKE_PAUSE, "released_at": s.get("released_at")}, "BRAKE ON: " + why
    return s, None


def _benched(states: dict) -> set[str]:
    """Units live is deliberately not buying (only when the governor is on)."""
    return {u for u, s in states.items() if s["state"] == BENCHED} if mode() == "on" else set()


def all_units() -> list[tuple[str, str, str]]:
    return [(ch, lane, band) for ch, lane, _n in bw.LANES for band in bw.BANDS]


def units_passing(states: dict[str, dict], cfg: dict) -> bool:
    """The brake may release when live has something left to trade: any live unit not benched."""
    return any(states.get(bw.unit_name(*u), {}).get("state", ACTIVE) != BENCHED for u in bw.live_units(cfg))


# ── database ────────────────────────────────────────────────────────────────────

def ensure_tables() -> None:
    db.safe_rollback()
    conn = db.get_conn()
    with conn.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS brain_governor_state (
                           unit         text PRIMARY KEY,
                           state        text NOT NULL,
                           since        timestamptz NOT NULL,
                           streak       integer NOT NULL DEFAULT 0,
                           paused_until timestamptz,
                           released_at  timestamptz,
                           detail       jsonb,
                           computed_at  timestamptz NOT NULL DEFAULT now())""")
        cur.execute("""CREATE TABLE IF NOT EXISTS brain_governor_events (
                           id      bigserial PRIMARY KEY,
                           at      timestamptz NOT NULL DEFAULT now(),
                           kind    text NOT NULL,          -- governor | brake | alarm
                           unit    text,
                           from_s  text,
                           to_s    text,
                           mode    text,
                           detail  jsonb)""")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_bge_at ON brain_governor_events (at)")
        cur.execute("""CREATE TABLE IF NOT EXISTS brain_alarm_state (
                           key        text PRIMARY KEY,
                           streak     integer NOT NULL DEFAULT 0,
                           last_fired timestamptz,
                           value      text,
                           threshold  text,
                           cond       boolean,
                           updated_at timestamptz NOT NULL DEFAULT now())""")
        cur.execute("""CREATE TABLE IF NOT EXISTS brain_rank_shadow (
                           call_id     integer NOT NULL,
                           prompt_v    integer NOT NULL,
                           channel     text,
                           lane        text,
                           score       integer,
                           p_2x        integer,
                           p_rug       integer,
                           k           numeric,
                           ref_n       integer,
                           share_above numeric,
                           fallback    boolean,
                           would_buy   boolean,
                           judged_at   timestamptz,
                           recorded_at timestamptz NOT NULL DEFAULT now(),
                           PRIMARY KEY (call_id, prompt_v))""")
    conn.commit()


def read_states() -> dict[str, dict]:
    db.safe_rollback()
    with db.get_conn().cursor() as cur:
        cur.execute("""SELECT unit, state, since, streak, paused_until, released_at, detail, computed_at
                       FROM brain_governor_state""")
        rows = cur.fetchall()
    db.safe_rollback()
    return {u: {"state": s, "since": bw.utc(si), "streak": k,
                "paused_until": bw.utc(pu) if pu else None, "released_at": bw.utc(ra) if ra else None,
                "detail": de, "computed_at": bw.utc(ca)}
            for u, s, si, k, pu, ra, de, ca in rows}


def write_state(unit: str, s: dict, detail: dict | None, touch: bool = True) -> None:
    with db.get_conn().cursor() as cur:
        cur.execute("""INSERT INTO brain_governor_state (unit, state, since, streak, paused_until, released_at,
                                                         detail, computed_at)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, now())
                       ON CONFLICT (unit) DO UPDATE SET state = EXCLUDED.state, since = EXCLUDED.since,
                           streak = EXCLUDED.streak, paused_until = EXCLUDED.paused_until,
                           released_at = EXCLUDED.released_at, detail = EXCLUDED.detail,
                           computed_at = CASE WHEN %s THEN now() ELSE brain_governor_state.computed_at END""",
                    (unit, s["state"], s["since"], s.get("streak", 0), s.get("paused_until"),
                     s.get("released_at"), json.dumps(detail, default=str) if detail else None, touch))


def log_event(kind: str, unit: str | None, frm: str | None, to: str | None, detail: dict) -> None:
    with db.get_conn().cursor() as cur:
        cur.execute("""INSERT INTO brain_governor_events (kind, unit, from_s, to_s, mode, detail)
                       VALUES (%s, %s, %s, %s, %s, %s)""",
                    (kind, unit, frm, to, mode(), json.dumps(detail, default=str)))


def _alert(key: str, text: str) -> None:
    import api_alerts
    api_alerts.send(key, text)


def _tag() -> str:
    return {"on": "", "observe": " [observe mode: live NOT affected]", "off": " [governor off: report only]"}[mode()]


# ── the hourly pass ─────────────────────────────────────────────────────────────

def blockers(cfg: dict) -> list[str]:
    """What could be stopping live right now (for the heartbeat alarm and the report)."""
    out = []
    if CIRCUIT_FLAG.exists():
        out.append(f"circuit breaker flag file exists ({CIRCUIT_FLAG}) — live stays off until it is deleted "
                   f"and sol-listener restarted")
    try:
        day_loss = db.get_today_live_losses()
        lim = float(os.getenv("MAX_DAILY_LOSS_SOL", "1.0") or 0)
        if lim > 0 and day_loss > lim:
            out.append(f"daily loss {day_loss:.3f} > MAX_DAILY_LOSS_SOL {lim:g}")
        tot_lim = float(os.getenv("MAX_TOTAL_LOSS_SOL", "0") or 0)
        if tot_lim > 0:
            tot = db.get_live_net_loss_since(os.getenv("LIVE_PNL_SINCE", "").strip() or "1970-01-01")
            if tot > tot_lim * 0.8:
                out.append(f"net loss since LIVE_PNL_SINCE {tot:.3f} vs MAX_TOTAL_LOSS_SOL {tot_lim:g}")
    except Exception as e:
        db.safe_rollback()
        out.append(f"loss-cap check failed ({type(e).__name__})")
    try:
        st = read_states()
        b = st.get("brake")
        if b and b.get("paused_until") and b["paused_until"] > bw.now_utc():
            out.append(f"drawdown brake until {b['paused_until']:%m-%d %H:%M} UTC")
        benched = [u for u in st if st[u]["state"] == BENCHED and u != "brake"]
        if benched and mode() == "on":
            out.append("benched units: " + ", ".join(sorted(benched)))
    except Exception:
        db.safe_rollback()
    return out


def run_hourly(t: datetime | None = None, dry: bool = False) -> dict:
    """Alarms + brake every hour; the governor once a day after 00:15 UTC (or at once with no fresh state)."""
    t = t or bw.now_utc()
    cfg = bw.live_config()
    ensure_tables()
    d = bw.load(t - LOAD_SPAN, t + H, cfg["version"])
    states = read_states()
    cfg["benched"] = _benched(states)
    out = {"t": t, "fired": [], "moves": [], "brake": None}

    # alarms
    rs = bw.readings(d, t, cfg, blockers(cfg))
    db.safe_rollback()
    with db.get_conn().cursor() as cur:
        cur.execute("SELECT key, streak, last_fired FROM brain_alarm_state")
        ast = {k: bw.AlarmState(s, bw.utc(lf) if lf else None) for k, s, lf in cur.fetchall()}
    fired = bw.step_alarms(ast, rs, t)
    out["fired"] = fired
    if not dry:
        with db.get_conn().cursor() as cur:
            for r in rs:
                s = ast[r.key]
                cur.execute("""INSERT INTO brain_alarm_state (key, streak, last_fired, value, threshold, cond, updated_at)
                               VALUES (%s, %s, %s, %s, %s, %s, now())
                               ON CONFLICT (key) DO UPDATE SET streak = EXCLUDED.streak,
                                   last_fired = EXCLUDED.last_fired, value = EXCLUDED.value,
                                   threshold = EXCLUDED.threshold, cond = EXCLUDED.cond, updated_at = now()""",
                            (r.key, s.streak, s.last_fired, r.value, r.threshold, r.cond))
            # readings that are no longer produced (e.g. too few coins) reset their streak
            cur.execute("UPDATE brain_alarm_state SET streak = 0, cond = NULL, updated_at = now() "
                        "WHERE NOT (key = ANY(%s)) AND streak <> 0", ([r.key for r in rs],))
        for r in fired:
            log_event("alarm", r.key, None, None, {"value": r.value, "threshold": r.threshold, "text": r.text})
        db.get_conn().commit()
        for r in fired:
            _alert(f"brain_alarm:{r.key}", f"⚠️ Brain alarm — {r.text}\n({r.value}; rule: {r.threshold})")

    # governor, once a day
    newest = max((s["computed_at"] for u, s in states.items() if u != "brake"), default=None)
    due = newest is None or (newest.date() < t.date() and (t.hour, t.minute) >= GOV_AT)
    if due:
        for ch, lane, band in all_units():
            name = bw.unit_name(ch, lane, band)
            prev = states.get(name) or warm_start(d, ch, lane, band, t)
            ev = bw.unit_eval(d, ch, lane, band, t)
            h = bw.health(d, ch, lane, t)
            new, why = gov_step(prev, ev, h["ok"], t)
            detail = {"b72": ev["b72"], "p72": ev["p72"], "b7d": ev["b7d"], "open72": ev["open72"],
                      "stale72": ev["stale72"], "health": h["problems"], "frozen": not h["ok"]}
            if name not in states and not why and new["state"] != ACTIVE:
                why = f"first run: starts {new['state']} (the last {WARM_DAYS} days of daily checks)"
                prev = {**prev, "state": ACTIVE}
            out["moves"].append((name, prev["state"], new["state"], why))
            if dry:
                continue
            write_state(name, new, detail)
            if why:
                log_event("governor", name, prev["state"], new["state"], {"why": why, **detail})
        if not dry:
            db.get_conn().commit()
            live_names = {bw.unit_name(*u) for u in bw.live_units(cfg)}
            for name, a, b, why in out["moves"]:
                if why:
                    live = " (LIVE unit)" if name in live_names else ""
                    _alert(f"brain_gov:{name}:{b}", f"🧭 Governor: {name}{live} {a.upper()} → {b.upper()} — "
                                                    f"{why}{_tag()}")
        states = read_states() if not dry else states

    # brake, every hour
    b_prev = states.get("brake") or {"state": "clear", "since": t, "paused_until": None, "released_at": None}
    b_new, why = brake_step(b_prev, d.live, t, cfg["size"], units_passing(states, cfg))
    out["brake"] = (b_new, why)
    if not dry:
        b_row = {"state": "paused" if b_new.get("paused_until") else "clear",
                 "since": t if why else b_prev.get("since", t), "streak": 0,
                 "paused_until": b_new.get("paused_until"), "released_at": b_new.get("released_at")}
        write_state("brake", b_row, {"why": why} if why else (b_prev.get("detail") or None))
        if why:
            log_event("brake", "brake", b_prev.get("state"), b_row["state"], {"why": why})
        db.get_conn().commit()
        if why:
            _alert(f"brain_brake:{why[:30]}", f"🛑 {why}{_tag()}")

    # rank shadow
    if not dry:
        record_rank_shadow(d, t)
    return out


WARM_DAYS = 14


def warm_start(d: bw.Data, ch: str, lane: str, band: str, t: datetime) -> dict:
    """A unit seen for the first time starts where the last WARM_DAYS of daily checks would have left it,
    not 'active' by default (on deploy, swt 6+ had just had a losing week)."""
    s = {"state": ACTIVE, "since": t - WARM_DAYS * DAY, "streak": 0}
    tt = (t - WARM_DAYS * DAY).replace(hour=GOV_AT[0], minute=GOV_AT[1], second=0, microsecond=0)
    while tt.date() < t.date():
        s, _why = gov_step(s, bw.unit_eval(d, ch, lane, band, tt), bw.health(d, ch, lane, tt)["ok"], tt)
        tt += DAY
    return s


def record_rank_shadow(d: bw.Data, t: datetime) -> int:
    rows = [r for r in d.entered(t - 3 * DAY, t + H) if r.get("rank") and r["judged_at"] <= t]
    with db.get_conn().cursor() as cur:
        for r in rows:
            k = r["rank"]
            cur.execute("""INSERT INTO brain_rank_shadow (call_id, prompt_v, channel, lane, score, p_2x, p_rug, k,
                                                          ref_n, share_above, fallback, would_buy, judged_at)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                        (r["call_id"], d.version, r["channel"], r["lane"], r["score"], r["p_2x"], r["p_rug"],
                         k["k"], k["ref_n"], k["share_above"], k["fallback"], k["buy"], r["judged_at"]))
    db.get_conn().commit()
    return len(rows)


def loop() -> None:
    print(f"[governor] hourly alarms + brake, daily governor at {GOV_AT[0]:02d}:{GOV_AT[1]:02d} UTC; "
          f"LIVE_GOVERNOR={mode()}", flush=True)
    last = None
    while True:
        now = bw.now_utc()
        slot = now.replace(minute=0, second=0, microsecond=0)
        if (slot != last and now.minute >= GOV_AT[1]) or last is None:
            try:
                r = run_hourly(now)
                print(f"[governor] {now:%m-%d %H:%M} fired {[x.key for x in r['fired']]} "
                      f"moves {[m for m in r['moves'] if m[3]]} brake {r['brake'][1]}", flush=True)
            except Exception as e:
                db.safe_rollback()
                print(f"[governor] pass failed: {type(e).__name__}: {e}", flush=True)
                try:
                    _alert("brain_gov_crash", f"Governor pass failed: {type(e).__name__}: {str(e)[:200]}. "
                                              f"Live fails closed after 26 h without a fresh state.")
                except Exception:
                    pass
            last = slot
        time.sleep(30)


# ── live's view (imported by live_trader; never raises) ─────────────────────────

_cache: dict = {"at": 0.0, "states": None, "err": None}


def _states_cached() -> tuple[dict | None, str | None]:
    if time.monotonic() - _cache["at"] > GATE_CACHE_S:
        try:
            _cache["states"], _cache["err"] = read_states(), None
        except Exception as e:
            db.safe_rollback()
            _cache["states"], _cache["err"] = None, f"{type(e).__name__}: {str(e)[:100]}"
        _cache["at"] = time.monotonic()
    return _cache["states"], _cache["err"]


def _verdict(block: str | None) -> tuple[bool, str | None]:
    """(allowed, why). In observe mode the buy is allowed and `why` says what WOULD have blocked it."""
    if not block:
        return True, None
    if mode() == "observe":
        return True, "observe: would block — " + block
    return False, block


def _safe(fn):
    """The gates run inside live's buy path: an unexpected error must never raise there. It fails closed
    (no buy) when the governor is on, and is only logged in observe mode."""
    def wrap(*a, **k):
        try:
            return fn(*a, **k)
        except Exception as e:
            try:
                db.safe_rollback()
            except Exception:
                pass
            return _verdict(f"governor error {type(e).__name__}: {str(e)[:100]} — fail closed")
    wrap.__name__, wrap.__doc__ = fn.__name__, fn.__doc__
    return wrap


@_safe
def brake_gate() -> tuple[bool, str | None]:
    """Before any new live entry."""
    if mode() == "off" or forced().get("brake") == "off":
        return True, None
    st, err = _states_cached()
    if st is None:
        return _verdict(f"governor state unreadable ({err}) — fail closed")
    b = st.get("brake")
    if b and b.get("paused_until") and b["paused_until"] > bw.now_utc():
        return _verdict(f"drawdown brake until {b['paused_until']:%m-%d %H:%M} UTC "
                        f"({(b.get('detail') or {}).get('why') or 'see governor events'})")
    return True, None


def _unit_block(st: dict | None, err: str | None, name: str) -> str | None:
    """Why this one unit may not buy now, or None."""
    f = forced().get(name.lower())
    if f == "on":
        return None
    if f == "off":
        return f"{name} forced off in LIVE_GOVERNOR_FORCE"
    if st is None:
        return f"governor state unreadable ({err}) — fail closed"
    s = st.get(name)
    if s is None:
        return f"no governor state for {name} — fail closed"
    age = bw.now_utc() - s["computed_at"]
    if age > STATE_MAX_AGE:
        return f"governor state for {name} is {age.total_seconds() / 3600:.0f} h old — fail closed"
    if s["state"] == BENCHED:
        return f"{name} benched by the governor since {s['since']:%m-%d %H:%M} UTC"
    return None


@_safe
def unit_gate(channel: str, lane: str | None, tiers: list[str]) -> tuple[bool, str | None]:
    """Before a brain-lane buy. `tiers` = brain_watch.coin_tiers(score, cfg): the live tiers this coin is in
    (a 7 is in both 6+ and 7+). It may buy if ANY of them is open; no tier at all = no buy."""
    if mode() == "off":
        return True, None
    if not tiers:
        return _verdict("the coin is in no live tier — fail closed")
    st, err = _states_cached()
    why = []
    for t in tiers:
        w = _unit_block(st, err, bw.unit_name((channel or "").lstrip("@"), lane or "none", t))
        if w is None:
            return True, None
        why.append(w)
    return _verdict("; ".join(why))


# ── replays (the plan's pass bars) ──────────────────────────────────────────────

def _d(s: str) -> datetime:
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)


def _load_for(t0: datetime, t1: datetime) -> bw.Data:
    cfg = bw.live_config()
    return bw.load(t0 - LOAD_SPAN, t1 + 2 * DAY, cfg["version"])


def _bars(moves: dict) -> list[tuple[str, bool]]:
    sw6, sw7 = moves["swt low_score 6+"], moves["swt low_score 7+"]
    b6 = next((tt for tt, _a, b, _w in sw6 if b == BENCHED), None)
    return [("swt low_score 6+ benched no later than Nov 30", b6 is not None and b6 < _d("2026-12-01")),
            ("swt low_score 7+ never benched Nov 10-23",
             not any(b == BENCHED and _d("2026-11-10") <= tt < _d("2026-11-24") for tt, _a, b, _w in sw7)),
            ("at most 4 state changes per unit in the month", all(len(v) <= 4 for v in moves.values()))]


def replay_governor(t0: datetime, t1: datetime, d: bw.Data | None = None, quiet: bool = False,
                    rule: str = BENCH_RULE) -> dict:
    d = d or _load_for(t0, t1)
    states = {bw.unit_name(*u): {"state": ACTIVE, "since": t0, "streak": 0} for u in all_units()}
    moves: dict[str, list] = {n: [] for n in states}
    frozen: dict[str, list] = {}
    t = t0.replace(hour=GOV_AT[0], minute=GOV_AT[1])
    while t < t1:
        for ch, lane, band in all_units():
            n = bw.unit_name(ch, lane, band)
            ev = bw.unit_eval(d, ch, lane, band, t)
            h = bw.health(d, ch, lane, t)
            new, why = gov_step(states[n], ev, h["ok"], t, rule)
            if why:
                moves[n].append((t, states[n]["state"], new["state"], why))
            if not h["ok"] and band == "6+":
                frozen.setdefault(bw.lane_name(ch, lane), []).append(f"{t:%m-%d}")
            states[n] = new
        t += DAY
    if not quiet:
        print(f"\nGovernor replay {t0:%Y-%m-%d} .. {t1:%Y-%m-%d} (daily at {GOV_AT[0]:02d}:{GOV_AT[1]:02d} UTC, "
              f"brain v{d.version}, model {d.model}, bench rule '{rule}')")
        for lane_n, days in frozen.items():
            print(f"  degraded {lane_n} (bench only, no return): {len(days)} days ({', '.join(days)})")
        for n, mv in moves.items():
            if mv:
                print(f"  {n}:")
                for tt, a, b, why in mv:
                    print(f"    {tt:%m-%d}  {a} -> {b}  ({why})")
            else:
                print(f"  {n}: no change")
        print("\nPass bars:")
        for lab, ok in _bars(moves):
            print(f"  [{'PASS' if ok else 'FAIL'}] {lab}")
        other = "plain" if rule == "se" else "se"
        om = replay_governor(t0, t1, d, quiet=True, rule=other)
        print(f"\nFor comparison, rule '{other}' bars: "
              + " · ".join("PASS" if ok else "FAIL" for _lab, ok in _bars(om)) + " (same order as above)")
        for n in ("swt low_score 6+", "swt low_score 7+"):
            print(f"  {n}: " + (", ".join(f"{tt:%m-%d} {b}" for tt, _a, b, _w in om[n]) or "no change"))
        noise_check(d, t0, t1)
    return moves


def noise_check(d: bw.Data, t0: datetime, t1: datetime, sims: int = 4000) -> None:
    """How often the 72 h bench rule would fire BY CHANCE on a unit whose results never changed: draw 15
    coins at random from the unit's own whole-period results, the passes likewise, and apply the rule."""
    import random
    rng = random.Random(1)
    end = min(t1 + 2 * DAY, bw.now_utc())
    print("\nNoise check — share of daily checks a steady unit is benched by luck (72 h rule, n = 15):")
    for ch, lane, name in bw.LANES:
        rows = [r for r in d.entered(t0, t1) if r["channel"] == ch and r["lane"] == lane
                and r["score"] is not None and closed_by_end(r, end)]
        pas = [r for r in rows if r["score"] < bw.BUY_MIN]
        for tier in ("6+", "7+"):
            buys = [r for r in rows if bw.in_unit(r, tier)]
            if len(buys) < 30 or len(pas) < 30:
                continue
            hits = {"plain": 0, "se": 0}
            z = {"n": 0, "pct": None, "se": None}
            for _ in range(sims):
                b = bw.perf(rng.choices(buys, k=BENCH_MIN_N))
                p = bw.perf(rng.choices(pas, k=3 * BENCH_MIN_N))
                ev = {"b72": b, "p72": p, "b7d": z}
                for r in hits:
                    hits[r] += bench_trigger(ev, r) is not None
            print(f"  {name} {tier}: period average {bw.perf(buys)['pct']:+.1f}% (n={len(buys)}) — benched by "
                  f"chance on {hits['se'] / sims:.0%} of checks (rule se), {hits['plain'] / sims:.0%} (plain)")


def replay_alarms(t0: datetime, t1: datetime, d: bw.Data | None = None, verbose: bool = False) -> list:
    d = d or _load_for(t0, t1)
    cfg = bw.live_config()
    st: dict = {}
    fires = []
    t = t0
    while t < t1:
        for r in bw.step_alarms(st, bw.readings(d, t, cfg), t):
            fires.append((t, r))
        t += H
    print(f"\nAlarm replay {t0:%Y-%m-%d} .. {t1:%Y-%m-%d} (hourly, brain v{d.version}; live settings as in "
          f"today's .env: {sorted(cfg['channels'])} {sorted(cfg['cats'])} min score {cfg['min_score']})")
    if verbose:
        for t, r in fires:
            print(f"  {t:%m-%d %H:%M}  {r.key:<34} {r.value}  [{r.threshold}]")
    else:                                   # one line per alarm (premium trades folded into one line)
        groups: dict[str, list] = {}
        for t, r in fires:
            groups.setdefault("premium (per trade)" if r.key.startswith("premium:") else r.key, []).append((t, r))
        print(f"  {'alarm':<34}{'fires':>6}  first        last         first reading")
        for k, g in sorted(groups.items(), key=lambda kv: kv[1][0][0]):
            print(f"  {k:<34}{len(g):>6}  {g[0][0]:%m-%d %H:%M}  {g[-1][0]:%m-%d %H:%M}  {g[0][1].value[:40]}")
        print("  (--verbose lists every fire)")
    first_br = next((t for t, r in fires if r.key == "buy_rate:swt low_score"), None)
    drift_good = [r for t, r in fires if r.kind == "drift" and _d("2026-11-10") <= t < _d("2026-11-24")
                  and (r.key.endswith("swt low_score") or "swt low_score " in r.key or r.key == "live_gap")]
    print("\nPass bars:")
    print(f"  [{'PASS' if first_br and first_br < _d('2026-11-29') else 'FAIL'}] BUY-rate alarm (swt low_score) "
          f"fires by Nov 28 — first: {first_br:%m-%d %H:%M}" if first_br else
          "  [FAIL] BUY-rate alarm (swt low_score) never fired")
    print(f"  [{'PASS' if len(drift_good) <= 3 else 'FAIL'}] at most 3 drift alarms on the live lane in "
          f"Nov 10-23 — {len(drift_good)}")
    return fires


def replay_rank(t0: datetime, t1: datetime, d: bw.Data | None = None) -> None:
    d = d or _load_for(t0, t1)
    mid = t0 + (t1 - t0) / 2
    end = min(t1 + 2 * DAY, bw.now_utc())
    print(f"\nRank-cutoff replay {t0:%Y-%m-%d} .. {t1:%Y-%m-%d} (halves split {mid:%m-%d %H:%M}), "
          f"qsim results, no look-ahead in the reference")
    for ch, lane, name in bw.LANES:
        print(f"\n  {name}")
        print(f"    {'rule':<12}{'1st half':>22}{'2nd half':>22}{'all':>22}")
        rows = [r for r in d.entered(t0, t1) if r["channel"] == ch and r["lane"] == lane
                and r["score"] is not None and closed_by_end(r, end)]

        def line(lab, pred):
            cells = [bw.perf([r for r in rows if a <= r["entry_time"] < b and pred(r)])
                     for a, b in ((t0, mid), (mid, t1), (t0, t1))]
            txt = ["{} n={} b={}".format(bw._f(p["pct"]), p["n"], p["banks"]) for p in cells]
            print(f"    {lab:<12}" + "".join(f"{x:>22}" for x in txt))
            return cells
        f6 = line("fixed 6+", lambda r: r["score"] >= 6)
        f7 = line("fixed 7+", lambda r: r["score"] >= 7)
        res = {}
        for k in (8, 10, 12, 15, 20):
            dec = {r["call_id"]: bw.rank_decision(d, ch, lane, r, k) for r in rows}
            res[k] = line(f"top {k}%", lambda r, dec=dec: dec[r["call_id"]]["buy"])
        fb = sum(1 for r in rows if r["rank"] and r["rank"]["fallback"])
        r12 = res[12]
        beats = all(r12[i]["pct"] is not None and all(x[i]["pct"] is None or r12[i]["pct"] > x[i]["pct"]
                                                     for x in (f6, f7)) for i in (0, 1))
        spread = [res[k][2]["pct"] for k in (10, 12, 15) if res[k][2]["pct"] is not None]
        print(f"    reference fell back to fixed {bw.RANK_FALLBACK_SCORE}+ on {fb}/{len(rows)} coins")
        print(f"    [{'PASS' if beats else 'FAIL'}] top {bw.RANK_K:g}% beats fixed 6+ and 7+ in BOTH halves")
        if spread:
            print(f"    K 10-15 spread {max(spread) - min(spread):.1f} pts "
                  f"({'stable' if max(spread) - min(spread) <= 10 else 'FRAGILE: result swings with K'})")


def closed_by_end(r: dict, end: datetime) -> bool:
    return bw.closed_by(r, end) and not bw.is_stale(r)


def replay_brake(t0: datetime, t1: datetime, d: bw.Data | None = None) -> None:
    d = d or _load_for(t0, t1)
    cfg = bw.live_config()
    s = {"paused_until": None, "released_at": None}
    t = t0
    print(f"\nBrake replay {t0:%Y-%m-%d} .. {t1:%Y-%m-%d} (hourly, size {cfg['size']:g} SOL; release assumes "
          f"the governor passes)")
    while t < t1:
        s, why = brake_step(s, d.live, t, cfg["size"], True)
        if why:
            print(f"  {t:%m-%d %H:%M}  {why}")
        t += H


# ── report (for daily_digest) ───────────────────────────────────────────────────

def report(t_end: datetime) -> dict:
    """Governor section of the nightly digest: alarm readings at t_end, unit states, the day's events,
    live P&L, and the rank shadow so far."""
    cfg = bw.live_config()
    ensure_tables()
    d = bw.load(t_end - LOAD_SPAN, t_end + H, cfg["version"])
    states = read_states()
    cfg["benched"] = _benched(states)
    rs = bw.readings(d, t_end, cfg, blockers(cfg))
    db.safe_rollback()
    with db.get_conn().cursor() as cur:
        cur.execute("""SELECT at, kind, unit, from_s, to_s, mode, detail FROM brain_governor_events
                       WHERE at > %s AND at <= %s ORDER BY at""", (t_end - DAY, t_end))
        events = cur.fetchall()
        cur.execute("""SELECT coalesce(sum(sol_out - sol_in) FILTER (WHERE exit_time > %s), 0),
                              count(*) FILTER (WHERE exit_time > %s),
                              coalesce(sum(sol_out - sol_in), 0), count(*)
                       FROM trading_positions WHERE is_simulation = false AND status = 'closed'
                         AND exit_time > %s AND exit_time <= %s""",
                    (t_end - DAY, t_end - DAY, t_end - 3 * DAY, t_end))
        l1, n1, l3, n3 = cur.fetchone()
        cur.execute("SELECT min(recorded_at) FROM brain_rank_shadow WHERE prompt_v = %s", (cfg["version"],))
        rank_since = cur.fetchone()[0]
    db.safe_rollback()
    live_names = {bw.unit_name(*u) for u in bw.live_units(cfg)}
    units = []
    for ch, lane, band in all_units():
        n = bw.unit_name(ch, lane, band)
        s = states.get(n)
        units.append({"unit": n, "live": n in live_names, "state": s["state"] if s else "not judged yet",
                      "since": s["since"] if s else None, "detail": (s or {}).get("detail") or {},
                      "age_h": (t_end - s["computed_at"]).total_seconds() / 3600 if s else None})
    rank = None
    if rank_since:
        t0 = bw.utc(rank_since)
        rank = {"since": t0, "lanes": {}}
        for ch, lane, name in bw.LANES:
            rows = [r for r in d.entered(t0, t_end) if r["channel"] == ch and r["lane"] == lane
                    and r["score"] is not None and closed_by_end(r, t_end)]
            rank["lanes"][name] = {"rank": bw.perf([r for r in rows if r["rank"] and r["rank"]["buy"]]),
                                   "7+": bw.perf([r for r in rows if r["score"] >= 7]),
                                   "6+": bw.perf([r for r in rows if r["score"] >= 6])}
    return {"mode": mode(), "forced": forced(), "readings": rs, "units": units, "events": events,
            "brake": states.get("brake"), "live": {"day": (float(l1), n1), "3d": (float(l3), n3)},
            "rank": rank, "rule": cfg["rule"], "blockers": blockers(cfg)}


if __name__ == "__main__":
    a = sys.argv
    if "--loop" in a:
        loop()
    elif "--once" in a:
        r = run_hourly(dry="--dry" in a)
        for x in r["fired"]:
            print(f"FIRE {x.key}: {x.text}")
        for m in r["moves"]:
            print(f"UNIT {m[0]}: {m[1]} -> {m[2]} {m[3] or ''}")
        print(f"BRAKE {r['brake']}")
    else:
        for flag, fn in (("--replay-governor", replay_governor), ("--replay-alarms", replay_alarms),
                         ("--replay-rank", replay_rank), ("--replay-brake", replay_brake)):
            if flag in a:
                i = a.index(flag)
                if fn is replay_alarms:
                    fn(_d(a[i + 1]), _d(a[i + 2]), verbose="--verbose" in a)
                else:
                    fn(_d(a[i + 1]), _d(a[i + 2]))
                break
        else:
            print(__doc__)
