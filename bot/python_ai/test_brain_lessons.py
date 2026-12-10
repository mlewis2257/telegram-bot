"""DB-free tests for brain_lessons.py. Run: python3 test_brain_lessons.py"""

from datetime import datetime, timedelta, timezone

import brain_lessons as bl

M = datetime(2026, 12, 7, 8, 0, tzinfo=timezone.utc)      # Monday 00:00 Pacific
H = timedelta(hours=1)
_id = [0]


def coin(entry, r, buy=True, f=None, exit_after=H):
    _id[0] += 1
    return {"call_id": _id[0], "entry": entry, "exit": entry + exit_after, "buy": buy, "score": 7 if buy else 4,
            "r": float(r), "pnl": 0.05 * r / 100, "f": dict(f or {})}


def weeks_of(per_week, start=M - timedelta(days=28)):
    """per_week(i, k) -> coin for week i (0..3), k-th coin of 40."""
    return [per_week(i, k, start + timedelta(days=7 * i) + k * 4 * H) for i in range(4) for k in range(40)]


def test_steady_bad_buy_group_becomes_avoid():
    def mk(i, k, t):
        bad = k % 4 == 0
        return coin(t, -40 + (k % 3) if bad else 10 + (k % 5), f={"liq": "low" if bad else "high"})
    ls = bl.mine(weeks_of(mk), M, "x")
    av = [x for x in ls if x.feature == "liq" and x.bucket == "low"]
    assert av and av[0].action == "avoid" and av[0].side == "BUY"


def test_one_week_pattern_is_not_a_lesson():
    def mk(i, k, t):
        bad = k % 4 == 0
        r = (-40 if i == 0 else 16) if bad else 10 + (k % 5)          # bad only in week 0, better after
        return coin(t, r + (k % 3), f={"liq": "low" if bad else "high"})
    ls = bl.mine(weeks_of(mk), M, "x")
    assert not [x for x in ls if x.bucket == "low"]


def test_lean_needs_pass_group_to_make_money():
    def mk(i, k, t):
        good = k % 4 == 0
        return coin(t, (-5 if good else -40) + (k % 3), buy=False, f={"age": "old" if good else "new"})
    ls = bl.mine(weeks_of(mk), M, "x")
    assert not [x for x in ls if x.action == "lean"]                 # better than other passes, still loses

    def mk2(i, k, t):
        good = k % 4 == 0
        return coin(t, (30 if good else -20) + (k % 3), buy=False, f={"age": "old" if good else "new"})
    ls = bl.mine(weeks_of(mk2), M, "x")
    assert [x for x in ls if x.action == "lean" and x.bucket == "old"]


def test_no_hindsight_coins_closing_after_monday_excluded():
    def mk(i, k, t):
        bad = k % 4 == 0
        return coin(t, -40 + (k % 3) if bad else 10 + (k % 5), f={"liq": "low" if bad else "high"},
                    exit_after=timedelta(days=60))                   # nothing closed by M
    assert bl.mine(weeks_of(mk), M, "x") == []


def test_min_n():
    def mk(i, k, t):
        bad = k == 0                                                 # 4 coins in 28 days
        return coin(t, -40 if bad else 10 + (k % 5), f={"liq": "low" if bad else "high"})
    assert not [x for x in bl.mine(weeks_of(mk), M, "x") if x.bucket == "low"]


def test_grade_held_and_acting():
    les = bl.Lesson("x", "BUY", "avoid", "liq", "low", 40, -30.0, -35.0, 3.0, [-30, -30, -30, -30])
    test = ([coin(M + k * H, -50, f={"liq": "low"}) for k in range(4)]
            + [coin(M + k * H, 20, f={"liq": "high"}) for k in range(6)])
    g = bl.grade([les], test)
    assert g["tested"] == 1 and g["held"] == 1 and g["skipped"] == 4
    assert abs(g["acting_sol"] - 4 * 0.05 * 0.5) < 1e-9               # skipping four -50% trades saves 0.1 SOL
    flipped = [coin(M + k * H, 60, f={"liq": "low"}) for k in range(4)] + test[4:]
    g = bl.grade([les], flipped)
    assert g["held"] == 0 and g["acting_sol"] < 0


def test_grade_untested_below_test_min():
    les = bl.Lesson("x", "BUY", "avoid", "liq", "low", 40, -30.0, -35.0, 3.0, [])
    test = [coin(M, -50, f={"liq": "low"})] + [coin(M + k * H, 20, f={"liq": "high"}) for k in range(6)]
    g = bl.grade([les], test)
    assert g["tested"] == 0 and g["per"][0][1] is None


def test_pacific_mondays():
    ms = bl.pacific_mondays(datetime(2026, 11, 1, tzinfo=timezone.utc), datetime(2026, 11, 20, tzinfo=timezone.utc))
    assert [m.astimezone(bl.PT).strftime("%a %H:%M") for m in ms] == ["Mon 00:00"] * len(ms)
    assert ms[0].astimezone(bl.PT).day == 2 and ms[0].hour == 8      # PST from Nov 1: midnight = 08:00 UTC
    assert ms[-1].astimezone(bl.PT).day == 16


def test_gate_needs_full_window():
    cs = [coin(M - timedelta(days=10) + k * H, 5) for k in range(50)]
    r = bl.gate({"swt low_score": cs}, M + timedelta(days=20))
    assert r["swt low_score"]["weeks"] == []
    assert bl.verdict(r["swt low_score"])[0] == "NO DATA"


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_")]
    bad = 0
    for n, f in tests:
        try:
            f()
            print("ok  ", n)
        except Exception as e:          # noqa: BLE001
            bad += 1
            print("FAIL", n, type(e).__name__, e)
    print(f"\n{len(tests) - bad}/{len(tests)} passed")
    raise SystemExit(1 if bad else 0)
