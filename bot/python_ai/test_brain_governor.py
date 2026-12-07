"""
test_brain_governor.py — the plan's edge cases as tests (no database needed).

Run:  python3 test_brain_governor.py        (exits 1 on any failure)
"""

from __future__ import annotations

import os
import sys
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import brain_watch as bw  # noqa: E402
import brain_governor as bg  # noqa: E402

T = datetime(2026, 11, 20, 0, 15, tzinfo=timezone.utc)
H = timedelta(hours=1)
M10 = timedelta(minutes=10)
SWT, LS = "solwhaletrending", "low_score"
MODEL = "m1"
_id = [0]


def pos(entry, pnl_pct=None, score=7, lane=LS, ch=SWT, exit_after=H, why=None, tok=None, p2=15, prug=10,
        model=MODEL, status="closed", e_px=100_000.0, judged_after=timedelta(seconds=20)):
    """One qsim row as load() returns it. pnl_pct None = still open."""
    _id[0] += 1
    cid = _id[0]
    closed = pnl_pct is not None and status == "closed"
    s_out = 0.05 * (1 + pnl_pct / 100) if closed else None
    reason = why or ("bank_2x" if closed and pnl_pct >= 90 else "hard_stop" if closed else None)
    return (cid, tok or cid, ch, lane, entry, entry + exit_after if closed else None,
            "closed" if closed else "open", 0.05, s_out, reason, e_px, score, p2, prug,
            entry + judged_after if score is not None else None, model if score is not None else None)


def data(prows, calls=None, live=None, model=MODEL):
    return bw.build(prows, calls or [], live or [], 7, model)


def ev_of(b72, p72=None, b7d=None):
    z = {"n": 0, "pct": None, "se": None}
    return {"b72": b72, "p72": p72 or z, "b7d": b7d or b72}


def P(n, pct, se=1.0):
    return {"n": n, "pct": pct, "se": se}


# ── governor state machine ──────────────────────────────────────────────────────

def test_min_sample_no_bench_on_14():
    s = {"state": bg.ACTIVE, "since": T, "streak": 0}
    new, why = bg.gov_step(s, ev_of(P(14, -40.0), P(30, 5.0), P(14, -40.0)), True, T)
    assert new["state"] == bg.ACTIVE and why is None


def test_bench_at_15_behind_passes():
    s = {"state": bg.ACTIVE, "since": T, "streak": 0}
    new, why = bg.gov_step(s, ev_of(P(15, -3.0), P(30, 2.0), P(20, -3.0)), True, T)
    assert new["state"] == bg.BENCHED and "72 h" in why


def test_no_bench_when_ahead_of_passes():
    # BUYs negative but the whole lane is worse: v7 is still adding value -> stay (72 h rule)
    s = {"state": bg.ACTIVE, "since": T, "streak": 0}
    new, _ = bg.gov_step(s, ev_of(P(20, -3.0), P(40, -12.0), P(20, -3.0)), True, T)
    assert new["state"] == bg.ACTIVE


def test_noisy_small_loss_not_benched():
    # Nov 10 replay: 6+ at -2.1% on 19 coins (±11) behind passes by 0.4 pts — noise, not a losing lane
    s = {"state": bg.ACTIVE, "since": T, "streak": 0}
    ev = ev_of(P(19, -2.1, 11.0), P(40, -1.7, 7.0), P(30, 1.0, 9.0))
    assert bg.gov_step(s, ev, True, T)[0]["state"] == bg.ACTIVE
    assert bg.gov_step(s, ev, True, T, rule="plain")[0]["state"] == bg.BENCHED      # the plan's rule did


def test_clear_loss_benched():
    # Dec 1 replay: -14.9% on 36 coins (±7) — clearly below zero
    s = {"state": bg.ACTIVE, "since": T, "streak": 0}
    new, why = bg.gov_step(s, ev_of(P(36, -14.9, 7.0), P(60, -6.4, 6.0), P(50, -8.0, 6.0)), True, T)
    assert new["state"] == bg.BENCHED and "clearly below 0" in why


def test_7d_rule_needs_clear_loss():
    s = {"state": bg.ACTIVE, "since": T, "streak": 0}
    assert bg.gov_step(s, ev_of(P(10, 4.0), P(10, 1.0), P(26, -8.7, 10.0)), True, T)[0]["state"] == bg.ACTIVE


def test_perf_standard_error():
    rows = [{"sol_in": 0.05, "sol_out": 0.05 * (1 + x / 100), "exit_reason": ""} for x in (-20, 0, 20)]
    p = bw.perf(rows)
    assert abs(p["pct"]) < 1e-9 and abs(p["se"] - 20 / 3 ** 0.5) < 1e-6
    assert bw.perf(rows[:1])["se"] is None


def test_bench_on_7d_rule():
    s = {"state": bg.ACTIVE, "since": T, "streak": 0}
    new, why = bg.gov_step(s, ev_of(P(10, 4.0), P(10, 1.0), P(25, -6.0)), True, T)
    assert new["state"] == bg.BENCHED and "7 d" in why


def test_degraded_instruments_bench_but_never_return():
    s = {"state": bg.ACTIVE, "since": T, "streak": 0}
    new, why = bg.gov_step(s, ev_of(P(30, -30.0), P(30, 5.0)), False, T)
    assert new["state"] == bg.BENCHED and "degraded" in why
    calm = ev_of(P(30, 3.0), P(30, 1.0))
    assert bg.gov_step(s, calm, False, T) == (s, None)
    good = ev_of(P(20, 12.0), P(30, 1.0), P(30, 3.0))
    b = {"state": bg.BENCHED, "since": T, "streak": 1}
    new, why = bg.gov_step(b, good, False, T + 96 * H)
    assert new["state"] == bg.BENCHED and new["streak"] == 0 and why is None
    p = {"state": bg.PROBATION_S, "since": T, "streak": 0}
    assert bg.gov_step(p, calm, False, T + 96 * H)[0]["state"] == bg.PROBATION_S   # no promotion while degraded


def test_return_needs_48h_and_two_checks():
    good = ev_of(P(20, 12.0), P(30, 1.0), P(30, 3.0))
    s = {"state": bg.BENCHED, "since": T, "streak": 0}
    s1, w1 = bg.gov_step(s, good, True, T + 24 * H)          # too soon
    assert s1["state"] == bg.BENCHED and s1["streak"] == 0
    s2, _ = bg.gov_step(s1, good, True, T + 48 * H)          # first good check
    assert s2["state"] == bg.BENCHED and s2["streak"] == 1
    s3, w3 = bg.gov_step(s2, good, True, T + 72 * H)         # second in a row
    assert s3["state"] == bg.PROBATION_S and "recovered" in w3


def test_return_streak_resets_flapping():
    good = ev_of(P(20, 12.0), P(30, 1.0), P(30, 3.0))
    meh = ev_of(P(20, 3.0), P(30, 1.0), P(30, 3.0))           # positive but below the +5 return bar
    s = {"state": bg.BENCHED, "since": T, "streak": 0}
    s, _ = bg.gov_step(s, good, True, T + 48 * H)
    s, _ = bg.gov_step(s, meh, True, T + 72 * H)
    assert s["streak"] == 0 and s["state"] == bg.BENCHED
    s, _ = bg.gov_step(s, good, True, T + 96 * H)
    assert s["state"] == bg.BENCHED                          # needs two in a row again


def test_return_needs_lead_over_passes():
    s = {"state": bg.BENCHED, "since": T, "streak": 1}
    new, _ = bg.gov_step(s, ev_of(P(20, 8.0), P(30, 6.0), P(30, 3.0)), True, T + 72 * H)
    assert new["state"] == bg.BENCHED and new["streak"] == 0


def test_probation_to_active_and_back_to_bench():
    s = {"state": bg.PROBATION_S, "since": T, "streak": 0}
    ok = ev_of(P(20, 4.0), P(30, 1.0), P(30, 3.0))
    s1, _ = bg.gov_step(s, ok, True, T + 2 * 24 * H)
    assert s1["state"] == bg.PROBATION_S
    s2, why = bg.gov_step(s1, ok, True, T + 3 * 24 * H)
    assert s2["state"] == bg.ACTIVE and "probation passed" in why
    s3, why = bg.gov_step(s, ev_of(P(16, -5.0), P(30, 1.0), P(20, -5.0)), True, T + 24 * H)
    assert s3["state"] == bg.BENCHED and s3["since"] == T + 24 * H and "probation failed" in why


# ── what counts as a result ─────────────────────────────────────────────────────

def test_unit_eval_counts_only_closed_by_t_and_not_stale():
    rows = [pos(T - 10 * H, -50.0),                                   # counts
            pos(T - 10 * H, -50.0, why="stale_hard_stop"),           # stale: excluded
            pos(T - 10 * H, None),                                    # open: excluded, counted as open
            pos(T - 2 * H, 100.0, exit_after=3 * H)]                  # closes AFTER t: excluded (look-ahead)
    ev = bw.unit_eval(data(rows), SWT, LS, "7+", T)
    assert ev["b72"]["n"] == 1 and ev["stale72"] == 1 and ev["open72"] == 2


def test_dedupe_first_call_per_coin():
    rows = [pos(T - 10 * H, 100.0, tok=777), pos(T - 9 * H, -80.0, tok=777)]
    ev = bw.unit_eval(data(rows), SWT, LS, "7+", T)
    assert ev["b72"]["n"] == 1 and ev["b72"]["pct"] > 0


def test_other_model_verdicts_ignored():
    rows = [pos(T - 10 * H, -50.0, model="old"), pos(T - 10 * H, -50.0)]
    d = data(rows)
    assert sum(r["score"] is not None for r in d.pos) == 1


def test_bands_and_passes():
    rows = [pos(T - 5 * H, 10.0, score=6), pos(T - 5 * H, 10.0, score=8), pos(T - 5 * H, -10.0, score=3)]
    d = data(rows)
    assert bw.unit_eval(d, SWT, LS, "6+", T)["b72"]["n"] == 2       # tiers are cumulative
    assert bw.unit_eval(d, SWT, LS, "7+", T)["b72"]["n"] == 1
    assert bw.unit_eval(d, SWT, LS, "7+", T)["p72"]["n"] == 1


def test_rug_counted_in_full():
    p = bw.perf([{"sol_in": 0.05, "sol_out": 0.0005, "exit_reason": "rug"}])
    assert p["rugs"] == 1 and p["pct"] < -98


# ── rank cutoff ─────────────────────────────────────────────────────────────────

def test_rank_fallback_below_150():
    rows = [pos(T - 30 * H + i * M10, 0.0, score=6) for i in range(100)]
    d = data(rows)
    last = d.pos[-1]
    assert last["rank"]["fallback"] and last["rank"]["buy"] is False      # 6 < fallback 7


def test_rank_top_k_and_floor():
    base = T - 5 * 24 * H
    rows = [pos(base + i * M10, 0.0, score=5, p2=10) for i in range(300)]
    rows.append(pos(base + 301 * M10, 0.0, score=7, p2=20))  # clearly top
    rows.append(pos(base + 302 * M10, 0.0, score=5, p2=99))  # top-ranked 5: floor says no
    d = data(rows)
    top7, top5 = d.pos[-2], d.pos[-1]
    assert not top7["rank"]["fallback"] and top7["rank"]["buy"]
    assert top5["rank"]["share_above"] < 0.12 and not top5["rank"]["buy"]


def test_rank_tiebreak_p2x_then_prug():
    ref = [bw.rank_key({"score": 7, "p_2x": 20, "p_rug": 10})] * 200
    better = bw.rank_against(ref, {"score": 7, "p_2x": 20, "p_rug": 5})
    worse = bw.rank_against(ref, {"score": 7, "p_2x": 19, "p_rug": 0})
    assert better["share_above"] == 0.0 and worse["share_above"] == 1.0


def test_rank_no_lookahead():
    base = T - 5 * 24 * H
    rows = [pos(base + i * M10, 0.0, score=6, p2=10) for i in range(200)]
    probe = pos(base + 201 * M10, 0.0, score=6, p2=11)
    later = [pos(base + (300 + i) * M10, 0.0, score=9, p2=90) for i in range(200)]
    a = [r for r in data(rows + [probe]).pos if r["call_id"] == probe[0]][0]["rank"]
    b = [r for r in data(rows + [probe] + later).pos if r["call_id"] == probe[0]][0]["rank"]
    assert a == b and a["buy"]


# ── alarms and noise control ────────────────────────────────────────────────────

def test_drift_needs_two_readings_and_repeat_limit():
    st = {}
    r = bw.Reading("x", "drift", True, "v", "t")
    assert bw.step_alarms(st, [r], T) == []
    assert bw.step_alarms(st, [r], T + H) == [r] and r.new
    assert bw.step_alarms(st, [r], T + 7 * H) == []               # still on: daily, not every 6 h
    assert bw.step_alarms(st, [r], T + 25 * H) == [r] and not r.new
    i = bw.Reading("y", "instant", True, "v", "t")
    assert bw.step_alarms(st, [i], T) == [i]


def test_new_episode_fires_at_once_with_flicker_guard():
    st = {}
    on, off = bw.Reading("x", "instant", True, "v", "t"), bw.Reading("x", "instant", False, "v", "t")
    assert bw.step_alarms(st, [on], T) == [on]
    bw.step_alarms(st, [off], T + H)
    assert bw.step_alarms(st, [on], T + 2 * H) == []              # flicker inside 6 h
    bw.step_alarms(st, [off], T + 3 * H)
    assert bw.step_alarms(st, [on], T + 8 * H) == [on] and on.new  # a new episode, 8 h later: at once


def test_drift_streak_resets():
    st = {}
    on, off = bw.Reading("x", "drift", True, "v", "t"), bw.Reading("x", "drift", False, "v", "t")
    bw.step_alarms(st, [on], T)
    bw.step_alarms(st, [off], T + H)
    assert bw.step_alarms(st, [on], T + 2 * H) == []


def _cfg(**kw):
    c = {"trading": True, "lane_on": True, "channels": {SWT}, "cats": {LS, "none"},
         "days": {"Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"}, "min_score": 6, "size": 0.05,
         "version": 7, "rule": "score"}
    c.update(kw)
    return c


def test_buy_rate_alarm_fires_on_doubling():
    base = [pos(T - 72 * H - i * 3 * H, 0.0, score=6 if i % 10 == 0 else 4) for i in range(100)]   # 10%
    now_ = [pos(T - i * H - H, 0.0, score=6 if i % 3 == 0 else 4) for i in range(30)]               # 33%
    rs = {r.key: r for r in bw.readings(data(base + now_), T, _cfg())}
    assert rs["buy_rate:swt low_score"].cond


def test_buy_rate_alarm_quiet_when_flat():
    base = [pos(T - 72 * H - i * 3 * H, 0.0, score=6 if i % 8 == 0 else 4) for i in range(100)]
    now_ = [pos(T - i * H - H, 0.0, score=6 if i % 8 == 0 else 4) for i in range(30)]
    rs = {r.key: r for r in bw.readings(data(base + now_), T, _cfg())}
    assert not rs["buy_rate:swt low_score"].cond


def test_lane_alarm_uses_the_governor_test():
    passes = [pos(T - i * H - 2 * H, 5.0, score=4) for i in range(10)]
    noisy = [pos(T - i * H - 2 * H, (-60.0 if i % 2 else 56.0), score=7) for i in range(20)]     # -2%, big SE
    rs = {r.key: r for r in bw.readings(data(passes + noisy), T, _cfg(min_score=7))}
    assert not rs["lane:swt low_score 7+"].cond
    steady = [pos(T - i * H - 2 * H, -20.0 - (i % 3), score=7) for i in range(20)]               # clearly below
    rs = {r.key: r for r in bw.readings(data(passes + steady), T, _cfg(min_score=7))}
    assert rs["lane:swt low_score 7+"].cond and "clearly below 0" in rs["lane:swt low_score 7+"].text


def _calib_rows(t0, t1, n, banks, p2=30):
    step = (t1 - t0) / (n + 1)
    return [pos(t0 + step * (i + 1), 100.0 if i < banks else -30.0, score=7, p2=p2) for i in range(n)]


def test_calib_alarm_is_relative_to_its_normal():
    base = _calib_rows(T - bw.WEEK - bw.BASELINE, T - bw.WEEK, 40, 6)          # says 30, banks 15%: gap 15
    same = _calib_rows(T - bw.WEEK, T - 2 * H, 30, 5)                           # gap ~13: v7's normal
    rs = {r.key: r for r in bw.readings(data(base + same), T, _cfg())}
    assert not rs["calib:swt low_score"].cond
    worse = _calib_rows(T - bw.WEEK, T - 2 * H, 30, 0)                          # gap 30: +15 over normal
    rs = {r.key: r for r in bw.readings(data(base + worse), T, _cfg())}
    assert rs["calib:swt low_score"].cond


def _live(call_id, entry, pnl_pct=None, fill=None):
    out = None if pnl_pct is None else 0.05 * (1 + pnl_pct / 100)
    return (call_id, entry, entry + H if out is not None else None, "closed" if out is not None else "open",
            0.05, out, fill, "x", True)


def test_heartbeat_fires_and_respects_switch():
    rows = [pos(T - i * H - H, None, score=7) for i in range(4)]
    rs = {r.key: r for r in bw.readings(data(rows), T, _cfg(), ["circuit breaker flag file exists"])}
    assert rs["heartbeat"].cond and "circuit breaker" in rs["heartbeat"].text
    rs = {r.key: r for r in bw.readings(data(rows), T, _cfg(trading=False))}
    assert "heartbeat" not in rs
    d = bw.build([pos(T - 2 * H, None, score=7) for _ in range(4)], [], [_live(1, T - H)], 7, MODEL)
    assert not {r.key: r for r in bw.readings(d, T, _cfg())}["heartbeat"].cond


def test_premium_alarm_and_units_sanity():
    q = pos(T - H, None, e_px=100_000.0)
    d = bw.build([q], [], [_live(q[0], T - H + timedelta(seconds=5), fill=115_000.0)], 7, MODEL)
    rs = [r for r in bw.readings(d, T, _cfg()) if r.key.startswith("premium:")]
    assert rs and rs[0].cond
    d = bw.build([q], [], [_live(q[0], T - H + timedelta(seconds=5), fill=500_000.0)], 7, MODEL)
    assert not [r for r in bw.readings(d, T, _cfg()) if r.key.startswith("premium:")]


def test_instrument_brain_coverage():
    base = [pos(T - 72 * H - i * H - H, 0.0, score=5 if i % 5 else None) for i in range(100)]   # 80% normally
    out = [pos(T - i * H - H, 0.0, score=None) for i in range(25)]                              # brain down
    rs = {r.key: r for r in bw.readings(data(base + out), T, _cfg())}
    assert rs["instrument:swt low_score"].cond and "brain judged" in rs["instrument:swt low_score"].value
    normal = [pos(T - i * H - H, 0.0, score=5 if i % 5 else None) for i in range(25)]           # 80% now too
    rs = {r.key: r for r in bw.readings(data(base + normal), T, _cfg())}
    assert not rs["instrument:swt low_score"].cond                    # skips by design are not a failure


def test_instrument_qsim_coverage_relative():
    cs = [(SWT, T - 72 * H - i * H) for i in range(200)] + [(SWT, T - i * H - H) for i in range(60)]
    base = [pos(T - 72 * H - i * H - 0.5 * H, 0.0) for i in range(100)]    # 50% normally
    now_ = [pos(T - i * H - 0.5 * H, 0.0) for i in range(12)]               # 20% now
    d = bw.build(base + now_, cs, [], 7, MODEL)
    h = bw.health(d, SWT, LS, T)
    assert not h["ok"] and "qsim covered" in h["problems"][0]


# ── brake ───────────────────────────────────────────────────────────────────────

def L(exit_t, pnl_pct):
    return {"exit_time": exit_t, "sol_in": 0.05, "sol_out": 0.05 * (1 + pnl_pct / 100)}


def test_brake_on_72h_loss_and_release():
    live = [L(T - 10 * H, -50.0), L(T - 5 * H, -50.0), L(T - 2 * H, -20.0)]          # -0.06 SOL... + -0.01
    s, why = bg.brake_step({"paused_until": None, "released_at": None}, live, T, 0.05, True)
    assert s["paused_until"] is None                                                 # -0.06 > -0.10
    live.append(L(T - H, -90.0))                                                     # -0.105
    s, why = bg.brake_step({"paused_until": None, "released_at": None}, live, T, 0.05, True)
    assert s["paused_until"] == T + 24 * H and why.startswith("BRAKE ON")
    s2, why = bg.brake_step(s, live, T + 23 * H, 0.05, True)
    assert s2 == s and why is None
    s3, why = bg.brake_step(s, live, T + 24 * H, 0.05, False)                         # unit not passing
    assert s3["paused_until"] == T + 48 * H and "held" in why
    s4, why = bg.brake_step(s3, live, T + 48 * H, 0.05, True)
    assert s4["paused_until"] is None and "released" in why
    s5, why = bg.brake_step(s4, live, T + 49 * H, 0.05, True)                         # old losses don't re-trip
    assert s5["paused_until"] is None and why is None


def test_brake_two_rugs():
    live = [L(T - 20 * H, -95.0), L(T - 2 * H, -99.0), L(T - 1 * H, 150.0), L(T - H, 150.0)]
    s, why = bg.brake_step({"paused_until": None, "released_at": None}, live, T, 0.05, True)
    assert s["paused_until"] and "-90" in why
    live = [L(T - 30 * H, -95.0), L(T - 2 * H, -99.0)]                                # 28 h apart
    s, why = bg.brake_step({"paused_until": None, "released_at": None}, live, T, 0.05, True)
    assert s["paused_until"] is None


# ── live gate ───────────────────────────────────────────────────────────────────

def _gate(states, env, fn, *a):
    old = {k: os.environ.get(k) for k in ("LIVE_GOVERNOR", "LIVE_GOVERNOR_FORCE")}
    os.environ.update(env)
    real = bg.read_states
    bg.read_states = (lambda: states) if not isinstance(states, Exception) else (lambda: (_ for _ in ()).throw(states))
    bg._cache["at"] = 0.0
    try:
        return fn(*a)
    finally:
        bg.read_states = real
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def _st(state, age_h=1.0, **kw):
    now = bw.now_utc()
    return {"state": state, "since": now - 50 * H, "streak": 0, "computed_at": now - age_h * H,
            "paused_until": kw.get("paused_until"), "released_at": None, "detail": {"why": "x"}}


def test_gate_modes():
    U = "swt low_score 7+"
    benched = {U: _st(bg.BENCHED)}
    assert _gate(benched, {"LIVE_GOVERNOR": "off"}, bg.unit_gate, SWT, LS, ["7+"]) == (True, None)
    ok, why = _gate(benched, {"LIVE_GOVERNOR": "observe"}, bg.unit_gate, SWT, LS, ["7+"])
    assert ok and why.startswith("observe: would block")
    ok, why = _gate(benched, {"LIVE_GOVERNOR": "on"}, bg.unit_gate, SWT, LS, ["7+"])
    assert not ok and "benched" in why
    assert _gate({U: _st(bg.ACTIVE)}, {"LIVE_GOVERNOR": "on"}, bg.unit_gate, SWT, LS, ["7+"]) == (True, None)
    assert _gate({U: _st(bg.PROBATION_S)}, {"LIVE_GOVERNOR": "on"}, bg.unit_gate, SWT, LS, ["7+"]) == (True, None)


def test_gate_fail_closed():
    U = "swt low_score 7+"
    ok, why = _gate({U: _st(bg.ACTIVE, age_h=27)}, {"LIVE_GOVERNOR": "on"}, bg.unit_gate, SWT, LS, ["7+"])
    assert not ok and "fail closed" in why
    ok, why = _gate(RuntimeError("db down"), {"LIVE_GOVERNOR": "on"}, bg.unit_gate, SWT, LS, ["7+"])
    assert not ok and "unreadable" in why
    ok, why = _gate({}, {"LIVE_GOVERNOR": "on"}, bg.unit_gate, SWT, LS, ["7+"])
    assert not ok and "no governor state" in why
    ok, why = _gate({U: _st(bg.ACTIVE)}, {"LIVE_GOVERNOR": "on"}, bg.unit_gate, SWT, LS, [])
    assert not ok                                           # a coin in no live tier: never bought


def test_gate_manual_override_wins():
    U = "swt low_score 7+"
    env = {"LIVE_GOVERNOR": "on", "LIVE_GOVERNOR_FORCE": "swt low_score 7+=on"}
    assert _gate({U: _st(bg.BENCHED)}, env, bg.unit_gate, SWT, LS, ["7+"]) == (True, None)
    env = {"LIVE_GOVERNOR": "on", "LIVE_GOVERNOR_FORCE": "swt low_score 7+=off"}
    ok, why = _gate({U: _st(bg.ACTIVE)}, env, bg.unit_gate, SWT, LS, ["7+"])
    assert not ok and "forced off" in why


def test_brake_gate():
    later = bw.now_utc() + 5 * H
    st = {"brake": _st("paused", paused_until=later)}
    ok, why = _gate(st, {"LIVE_GOVERNOR": "on"}, bg.brake_gate)
    assert not ok and "drawdown brake" in why
    assert _gate(st, {"LIVE_GOVERNOR": "on", "LIVE_GOVERNOR_FORCE": "brake=off"}, bg.brake_gate) == (True, None)
    assert _gate({}, {"LIVE_GOVERNOR": "on"}, bg.brake_gate) == (True, None)        # never braked = clear
    ok, why = _gate(st, {"LIVE_GOVERNOR": "observe"}, bg.brake_gate)
    assert ok and "would block" in why


def test_gate_unexpected_error_fails_closed():
    bad = {"swt low_score 7+": {"state": "active"}}                 # malformed row: no computed_at
    ok, why = _gate(bad, {"LIVE_GOVERNOR": "on"}, bg.unit_gate, SWT, LS, ["7+"])
    assert not ok and "governor error" in why
    ok, why = _gate(bad, {"LIVE_GOVERNOR": "observe"}, bg.unit_gate, SWT, LS, ["7+"])
    assert ok and "would block" in why


def test_live_units_follow_settings():
    assert bw.live_units(_cfg(cats={LS}, min_score=7)) == [(SWT, LS, "7+")]
    assert bw.live_units(_cfg(cats={LS}, min_score=6)) == [(SWT, LS, "6+"), (SWT, LS, "7+")]
    assert bw.coin_tiers(7, _cfg(min_score=6)) == ["6+", "7+"] and bw.coin_tiers(6, _cfg(min_score=6)) == ["6+"]
    assert bw.coin_tiers(6, _cfg(min_score=7)) == [] and bw.coin_tiers(9, _cfg(min_score=7)) == ["7+"]
    assert bw.coin_tiers(5, _cfg(min_score=6)) == []


def test_gate_narrows_to_7_when_6plus_benched():
    st = {"swt low_score 6+": _st(bg.BENCHED), "swt low_score 7+": _st(bg.ACTIVE)}
    env = {"LIVE_GOVERNOR": "on"}
    cfg = _cfg(min_score=6)
    assert _gate(st, env, bg.unit_gate, SWT, LS, bw.coin_tiers(7, cfg)) == (True, None)
    ok, why = _gate(st, env, bg.unit_gate, SWT, LS, bw.coin_tiers(6, cfg))
    assert not ok and "6+ benched" in why
    st["swt low_score 7+"] = _st(bg.BENCHED)
    ok, _ = _gate(st, env, bg.unit_gate, SWT, LS, bw.coin_tiers(7, cfg))
    assert not ok


def test_heartbeat_ignores_coins_blocked_on_purpose():
    rows = [pos(T - i * H - H, None, score=6) for i in range(4)]
    rs = {r.key: r for r in bw.readings(data(rows), T, _cfg(benched={"swt low_score 6+"}))}
    assert not rs["heartbeat"].cond
    assert bw.live_units(_cfg(cats={LS}, rule="rank")) == [(SWT, LS, "rank")]


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    bad = 0
    for n, f in tests:
        try:
            f()
            print(f"ok   {n}")
        except Exception:
            bad += 1
            print(f"FAIL {n}")
            traceback.print_exc()
    print(f"\n{len(tests) - bad}/{len(tests)} passed")
    sys.exit(1 if bad else 0)
