#!/usr/bin/env python3
"""
Regression test suite for UTC month rollover in R2 usage ledger (Item 5).
Tests:
  1. MSK box (UTC+3) at 2026-12-31 21:30 UTC (= 2027-01-01 00:30 MSK) MUST still be in 2026-12.
  2. Cycle straddling 2026-12-31 23:59:55 UTC -> 2027-01-01 00:00:05 UTC in MSK:
     - 700k warning / 950k hard_limit apply in 2026-12
     - Budget resets to 'ok' in 2027-01 at 00:00:00 UTC
     - 2026-12 totals preserved without loss or bleed
  3. Watchdog otrace pending buffer straddling midnight UTC attributes each op to its UTC month.
  4. Process restart after rollover preserves both months with no loss and no double counting.
  5. Cross-timezone consistency (UTC-8 America/Los_Angeles at 2027-01-01 02:00 UTC == 2027-01).
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import calendar
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from unittest import mock

WORKTREE = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
LIB_DIR = os.path.join(WORKTREE, "lib")
BIN_DIR = os.path.join(WORKTREE, "bin")
sys.path.insert(0, LIB_DIR)

import r2_usage


def _utc_ts(y: int, m: int, d: int, hh: int, mm: int, ss: int) -> float:
    return float(calendar.timegm((y, m, d, hh, mm, ss, 0, 0, 0)))


def _set_tz(tz: str) -> None:
    os.environ["TZ"] = tz
    if hasattr(time, "tzset"):
        time.tzset()


def _load_bot_ws_module():
    # bot-ws has no .py extension; use SourceFileLoader explicitly
    from importlib.machinery import SourceFileLoader
    loader = SourceFileLoader("bot_ws_mod", os.path.join(BIN_DIR, "bot-ws"))
    spec = importlib.util.spec_from_loader("bot_ws_mod", loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def test_1_msk_pre_midnight_utc():
    """At 2026-12-31 21:30:00 UTC (= 2027-01-01 00:30:00 MSK), UTC month MUST be 2026-12."""
    _set_tz("Europe/Moscow")
    ts = _utc_ts(2026, 12, 31, 21, 30, 0)
    with mock.patch.object(time, "time", return_value=ts):
        # Also verify when time.strftime is called without explicit struct_time on current code,
        # we freeze localtime via wall-clock if needed — so test via real localtime(ts) too.
        got = r2_usage.current_month() if "now" not in r2_usage.current_month.__code__.co_varnames else r2_usage.current_month(now=ts)
        # If current_month() doesn't take 'now', simulate time.localtime returning ts in MSK!
        if "now" not in r2_usage.current_month.__code__.co_varnames:
            orig_strftime = time.strftime
            def _fake_strftime(fmt, t=None):
                return orig_strftime(fmt, time.localtime(ts) if t is None else t)
            with mock.patch.object(time, "strftime", side_effect=_fake_strftime):
                got = r2_usage.current_month()
    assert got == "2026-12", f"Expected UTC month '2026-12' at 2026-12-31T21:30:00Z in MSK, got {got!r}"


def test_2_cycle_straddling_midnight_utc_in_msk():
    """Cycle straddling 2026-12-31T23:59:55Z -> 2027-01-01T00:00:05Z with TZ=Europe/Moscow."""
    _set_tz("Europe/Moscow")
    td = _proc.mkdtemp(prefix="test-m8-rollover-")
    try:
        t_before = _utc_ts(2026, 12, 31, 23, 59, 55)  # 2027-01-01 02:59:55 MSK!
        t_after = _utc_ts(2027, 1, 1, 0, 0, 5)        # 2027-01-01 03:00:05 MSK!

        def _run_at(ts_val, fn):
            orig_strftime = time.strftime
            def _fake_strftime(fmt, t=None):
                return orig_strftime(fmt, time.localtime(ts_val) if t is None else t)
            with mock.patch.object(time, "time", return_value=ts_val), mock.patch.object(time, "strftime", side_effect=_fake_strftime):
                return fn()

        # Before midnight UTC: push into warning (700k) and then hard_limit (950k)
        _run_at(t_before, lambda: r2_usage.record_ops(td, "ds-alpha", {"class_a": 700_005, "put": 700_005, "class_b": 100}))
        u_warn = _run_at(t_before, lambda: r2_usage.get_month_usage(td, dataset="ds-alpha"))
        assert u_warn["month"] == "2026-12", f"Pre-midnight month wrong: {u_warn['month']}"
        assert u_warn["budget_state"] == "warning", f"Expected warning at 700005, got {u_warn['budget_state']}"

        _run_at(t_before, lambda: r2_usage.record_ops(td, "ds-alpha", {"class_a": 250_000, "put": 250_000, "class_b": 50}))
        u_hard = _run_at(t_before, lambda: r2_usage.get_month_usage(td, dataset="ds-alpha"))
        assert u_hard["month"] == "2026-12"
        assert u_hard["total"]["class_a"] == 950_005
        assert u_hard["budget_state"] == "hard_limit", f"Expected hard_limit at 950005, got {u_hard['budget_state']}"

        # Cross midnight UTC: second half of sync cycle lands in 2027-01
        _run_at(t_after, lambda: r2_usage.record_ops(td, "ds-alpha", {"class_a": 12, "put": 10, "list": 2, "class_b": 20}))
        u_jan = _run_at(t_after, lambda: r2_usage.get_month_usage(td, dataset="ds-alpha"))
        assert u_jan["month"] == "2027-01", f"Post-midnight month wrong: {u_jan['month']}"
        assert u_jan["total"]["class_a"] == 12, f"Expected 12 in 2027-01, got {u_jan['total']['class_a']}"
        assert u_jan["total"]["class_b"] == 20
        assert u_jan["budget_state"] == "ok", f"Budget must reset to ok after UTC rollover, got {u_jan['budget_state']}"

        # December totals must remain intact (no loss, no bleed)
        u_dec = r2_usage.get_month_usage(td, dataset="ds-alpha", month="2026-12")
        assert u_dec["total"]["class_a"] == 950_005, f"2026-12 corrupted: {u_dec['total']}"
        assert u_dec["total"]["class_b"] == 150
    finally:
        shutil.rmtree(td, ignore_errors=True)


def test_3_otrace_buffer_straddling_midnight_utc():
    """Watchdog pending buffer receiving ops on both sides of 00:00:00Z must split into 2026-12 and 2027-01."""
    _set_tz("Europe/Moscow")
    bot_ws = _load_bot_ws_module()
    assert hasattr(bot_ws, "_record_pending_otrace_op"), "bot-ws missing month-aware _record_pending_otrace_op helper"
    assert hasattr(bot_ws, "_flush_pending_otrace_ops"), "bot-ws missing month-aware _flush_pending_otrace_ops helper"

    td = _proc.mkdtemp(prefix="test-m8-otrace-")
    try:
        lock = threading.Lock()
        pending = {}
        t_dec = _utc_ts(2026, 12, 31, 23, 59, 59)
        t_jan = _utc_ts(2027, 1, 1, 0, 0, 1)
        t_flush = _utc_ts(2027, 1, 1, 0, 0, 2)

        with mock.patch.object(time, "time", return_value=t_dec):
            bot_ws._record_pending_otrace_op(lock, pending, "class_a", "put", 1)
            bot_ws._record_pending_otrace_op(lock, pending, "class_a", "list", 1)
            bot_ws._record_pending_otrace_op(lock, pending, "class_a", "put", 1)
            bot_ws._record_pending_otrace_op(lock, pending, "class_b", "get", 1)

        with mock.patch.object(time, "time", return_value=t_jan):
            bot_ws._record_pending_otrace_op(lock, pending, "class_a", "multipart", 3)
            bot_ws._record_pending_otrace_op(lock, pending, "class_a", "put", 1)
            bot_ws._record_pending_otrace_op(lock, pending, "class_a", "put", 1)

        # Single flush AFTER midnight UTC
        with mock.patch.object(time, "time", return_value=t_flush):
            flushed = bot_ws._flush_pending_otrace_ops(td, "ds-beta", lock, pending)
            assert pending == {}, f"Pending buffer not cleared: {pending}"
            assert flushed["class_a"] == 8

        u_dec = r2_usage.get_month_usage(td, dataset="ds-beta", month="2026-12")
        u_jan = r2_usage.get_month_usage(td, dataset="ds-beta", month="2027-01")
        assert u_dec["total"]["class_a"] == 3, f"Expected 3 in 2026-12, got {u_dec['total']}"
        assert u_dec["total"]["class_b"] == 1
        assert u_jan["total"]["class_a"] == 5, f"Expected 5 in 2027-01, got {u_jan['total']}"
        assert u_jan["total"]["multipart"] == 3
    finally:
        shutil.rmtree(td, ignore_errors=True)


def test_4_restart_after_rollover_no_loss_no_double_count():
    """Fresh subprocess after UTC rollover preserves both months and adds cleanly without double counting."""
    _set_tz("Europe/Moscow")
    td = _proc.mkdtemp(prefix="test-m8-restart-")
    try:
        t_dec = _utc_ts(2026, 12, 31, 23, 59, 58)
        t_jan1 = _utc_ts(2027, 1, 1, 0, 0, 3)
        t_jan2 = _utc_ts(2027, 1, 1, 0, 1, 0)

        with mock.patch.object(time, "time", return_value=t_dec):
            r2_usage.record_ops(td, "ds-gamma", {"class_a": 40, "put": 35, "list": 5, "class_b": 100})
        with mock.patch.object(time, "time", return_value=t_jan1):
            r2_usage.record_ops(td, "ds-gamma", {"class_a": 7, "put": 6, "list": 1, "class_b": 15})

        # Simulate daemon/host restart in a brand-new Python process with TZ=Europe/Moscow
        sub_code = f"""
import sys, time
from unittest import mock
sys.path.insert(0, {LIB_DIR!r})
import r2_usage
with mock.patch.object(time, "time", return_value={t_jan2!r}):
    u_pre = r2_usage.get_month_usage({td!r}, dataset="ds-gamma")
    assert u_pre["month"] == "2027-01", u_pre
    assert u_pre["total"]["class_a"] == 7, u_pre
    r2_usage.record_ops({td!r}, "ds-gamma", {{"class_a": 9, "put": 9, "class_b": 11}})
    u_post = r2_usage.get_month_usage({td!r}, dataset="ds-gamma")
    u_dec = r2_usage.get_month_usage({td!r}, dataset="ds-gamma", month="2026-12")
    print(u_dec["total"]["class_a"], u_post["total"]["class_a"], u_post["total"]["class_b"])
"""
        env = os.environ.copy()
        env["TZ"] = "Europe/Moscow"
        r = subprocess.run([sys.executable, "-c", sub_code], env=env, capture_output=True, text=True, timeout=15)
        assert r.returncode == 0, f"Subprocess failed: {r.stderr}"
        dec_a, jan_a, jan_b = [int(x) for x in r.stdout.strip().split()]
        assert dec_a == 40, f"2026-12 lost/changed on restart: {dec_a}"
        assert jan_a == 16, f"2027-01 expected 7+9=16, got {jan_a}"
        assert jan_b == 26, f"2027-01 class_b expected 15+11=26, got {jan_b}"

        # Inspect on-disk JSON directly
        with open(os.path.join(td, "r2_usage.json"), "r", encoding="utf-8") as f:
            raw = json.load(f)
        assert raw["months"]["2026-12"]["total"]["class_a"] == 40
        assert raw["months"]["2027-01"]["total"]["class_a"] == 16
        assert raw.get("updated_at", "").endswith("Z"), f"updated_at must be UTC Z-suffixed: {raw.get('updated_at')}"
    finally:
        shutil.rmtree(td, ignore_errors=True)


def test_5_cross_timezone_pst_consistency():
    """Host in America/Los_Angeles (UTC-8) at 2027-01-01 02:00 UTC (= 2026-12-31 18:00 PST) MUST see 2027-01."""
    _set_tz("America/Los_Angeles")
    ts = _utc_ts(2027, 1, 1, 2, 0, 0)
    with mock.patch.object(time, "time", return_value=ts):
        got = r2_usage.current_month()
    assert got == "2027-01", f"Expected '2027-01' in UTC-8 at 2027-01-01T02:00:00Z, got {got!r}"



def test_6_otrace_flush_retry_no_loss_no_double_count():
    """If flushing month 2 fails after month 1 succeeds, month 1 is NOT re-queued (no double count) and month 2 IS preserved."""
    _set_tz("Europe/Moscow")
    bot_ws = _load_bot_ws_module()
    td = _proc.mkdtemp(prefix="test-m8-retry-")
    try:
        lock = threading.Lock()
        pending = {}
        bot_ws._record_pending_otrace_op(lock, pending, "class_a", "put", 2, month="2026-12")
        bot_ws._record_pending_otrace_op(lock, pending, "class_a", "put", 5, month="2027-01")

        orig_record = r2_usage.record_ops
        calls = {"n": 0}
        def _flaky_record(sdir, ws, deltas, month=None, now=None):
            calls["n"] += 1
            if month == "2027-01" and calls["n"] == 2:
                raise OSError("simulated transient write error")
            return orig_record(sdir, ws, deltas, month=month, now=now)

        with mock.patch.object(r2_usage, "record_ops", side_effect=_flaky_record):
            try:
                bot_ws._flush_pending_otrace_ops(td, "ds-retry", lock, pending)
                assert False, "Expected OSError on second month"
            except OSError:
                pass
            # 2026-12 was already persisted; only 2027-01 should remain pending
            assert "2026-12" not in pending, f"2026-12 would double count: {pending}"
            assert pending.get("2027-01", {}).get("class_a") == 5, f"2027-01 lost: {pending}"
            # Retry succeeds
            bot_ws._flush_pending_otrace_ops(td, "ds-retry", lock, pending)
            assert pending == {}

        assert r2_usage.get_month_usage(td, dataset="ds-retry", month="2026-12")["total"]["class_a"] == 2
        assert r2_usage.get_month_usage(td, dataset="ds-retry", month="2027-01")["total"]["class_a"] == 5
    finally:
        shutil.rmtree(td, ignore_errors=True)


def test_7_grailctl_usage_cli_utc_month():
    """grailctl usage CLI reports UTC month and timezone='UTC' under TZ=Europe/Moscow."""
    td = _proc.mkdtemp(prefix="test-m8-cli-")
    try:
        cfg_path = os.path.join(td, "cfg.json")
        reg_dir = os.path.join(td, "reg")
        run_dir = os.path.join(td, "run")
        os.makedirs(reg_dir, exist_ok=True)
        os.makedirs(run_dir, exist_ok=True)
        with open(cfg_path, "w", encoding="utf-8") as f:
            json.dump({
                "host_id": "test-msk-host",
                "s3_endpoint": "http://127.0.0.1:1",
                "bucket": "test",
                "region": "auto",
                "allow_http": "true",
                "registry_dir": reg_dir,
                "runtime_dir": run_dir,
                "mount_root": os.path.join(td, "mnt"),
            }, f)
        env = os.environ.copy()
        env["TZ"] = "Europe/Moscow"
        m_before = time.strftime("%Y-%m", time.gmtime())
        r = subprocess.run(
            [os.path.join(BIN_DIR, "grailctl"), "usage", "--config", cfg_path, "--r2-config", cfg_path, "--json"],
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        m_after = time.strftime("%Y-%m", time.gmtime())
        assert r.returncode == 0, f"grailctl usage failed: {r.stdout} {r.stderr}"
        out = json.loads(r.stdout)
        assert out["ok"] is True
        assert out["local"]["timezone"] == "UTC", out
        assert out["local"]["month"] in (m_before, m_after), (out, m_before, m_after)
    finally:
        shutil.rmtree(td, ignore_errors=True)


def main() -> int:
    tests = [
        ("T1_msk_pre_midnight_utc", test_1_msk_pre_midnight_utc),
        ("T2_cycle_straddling_midnight_utc_in_msk", test_2_cycle_straddling_midnight_utc_in_msk),
        ("T3_otrace_buffer_straddling_midnight_utc", test_3_otrace_buffer_straddling_midnight_utc),
        ("T4_restart_after_rollover_no_loss_no_double_count", test_4_restart_after_rollover_no_loss_no_double_count),
        ("T5_cross_timezone_pst_consistency", test_5_cross_timezone_pst_consistency),
        ("T6_otrace_flush_retry_no_loss_no_double_count", test_6_otrace_flush_retry_no_loss_no_double_count),
        ("T7_grailctl_usage_cli_utc_month", test_7_grailctl_usage_cli_utc_month),
    ]
    failed = 0
    results = {}
    for name, fn in tests:
        try:
            fn()
            results[name] = "PASS"
            print(f"[PASS] {name}")
        except Exception as e:
            failed += 1
            results[name] = f"FAIL: {e}"
            print(f"[FAIL] {name}: {e}")
    print(json.dumps({"ok": failed == 0, "passed": len(tests) - failed, "failed": failed, "results": results}, indent=2))
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())
