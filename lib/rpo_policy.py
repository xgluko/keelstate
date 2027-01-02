#!/usr/bin/env python3
"""
RPO sync-cadence policy and graduated R2 admission/budget guard for Keelstate (Grail).

Grounded in live Cloudflare R2 measurements on <CANARY_BUCKET> (milestone-8-rpo):
  - Warm priority sync cycle (patched ZeroFS --cost-tuning, mirror profile):
      direct mean = 4.13 Class A/cycle, amortized with post-burst L0->L1 compaction = 4.80 Class A/cycle
      Class B = 5.87/cycle; steady-state idle = ~0 Class A/min, 17.2 Class B/min.
  - Default priority-lane sync interval: 30 s (cut from 90 s -> 3x lower RPO) while keeping
    >=2x headroom under Cloudflare R2's 1M Class A / 10M Class B free tier for realistic fleets
    (3 active bots x 8h/day or 5 bots x 4h/day across 35 volumes total).
  - Admission/budget guard automatically lengthens the effective interval as monthly usage
    or projected UTC-month burn rate approaches the target budget, rather than failing closed
    prematurely; hard-limit pause engages only at >=95% of the free tier.
"""
import math
import datetime
import os
from typing import Any, Dict, Optional

DEFAULT_PRIORITY_INTERVAL_SECS = 30
DEFAULT_PRIORITY_DEBOUNCE_SECS = 10
DEFAULT_PRIORITY_MAX_DIRTY_AGE_SECS = 30
DEFAULT_NORMAL_INTERVAL_SECS = 300
DEFAULT_MIN_INTERVAL_SECS = 10
DEFAULT_MAX_INTERVAL_SECS = 3600

DEFAULT_CLASS_A_FREE_TIER = 1_000_000
DEFAULT_CLASS_B_FREE_TIER = 10_000_000
DEFAULT_HEADROOM_FACTOR = 2.0
DEFAULT_CLASS_A_HARD_LIMIT = 950_000
DEFAULT_CLASS_B_HARD_LIMIT = 9_500_000

DEFAULT_EST_CLASS_A_PER_SYNC = 4.8
DEFAULT_EST_CLASS_B_PER_SYNC = 5.9
DEFAULT_ACTIVE_PRIORITY_VOLUMES = 3
DEFAULT_ACTIVE_HOURS_PER_DAY = 8.0
DEFAULT_BACKGROUND_CLASS_A_PER_MONTH = 27_000


def _int_opt(val: Any, default: int) -> int:
    if val is None or val == "":
        return default
    return int(val)


def _float_opt(val: Any, default: float) -> float:
    if val is None or val == "":
        return default
    return float(val)


def resolve_rpo_config(
    raw_cfg: Optional[Dict[str, Any]] = None,
    ds_cfg: Optional[Dict[str, Any]] = None,
    overrides: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Resolve RPO cadence and budget-guard configuration from config, dataset, env, and overrides."""
    raw = raw_cfg or {}
    ds = ds_cfg or {}
    ov = overrides or {}
    rpo_raw = raw.get("rpo") if isinstance(raw.get("rpo"), dict) else {}
    rpo_ds = ds.get("rpo") if isinstance(ds.get("rpo"), dict) else {}
    bud = raw.get("budget") if isinstance(raw.get("budget"), dict) else {}

    def pick(key: str, env_name: str, default: Any) -> Any:
        if key in ov and ov[key] is not None:
            return ov[key]
        ev = os.environ.get(env_name)
        if ev is not None and ev != "":
            return ev
        if key in rpo_ds and rpo_ds[key] is not None:
            return rpo_ds[key]
        if key in rpo_raw and rpo_raw[key] is not None:
            return rpo_raw[key]
        return default

    min_int = max(1, _int_opt(pick("min_interval_secs", "GRAIL_RPO_MIN_INTERVAL_SECS", DEFAULT_MIN_INTERVAL_SECS), DEFAULT_MIN_INTERVAL_SECS))
    max_int = max(min_int, _int_opt(pick("max_interval_secs", "GRAIL_RPO_MAX_INTERVAL_SECS", DEFAULT_MAX_INTERVAL_SECS), DEFAULT_MAX_INTERVAL_SECS))
    prio_int = _int_opt(pick("priority_interval_secs", "GRAIL_PRIORITY_INTERVAL_SECS", DEFAULT_PRIORITY_INTERVAL_SECS), DEFAULT_PRIORITY_INTERVAL_SECS)
    prio_int = max(min_int, min(max_int, prio_int))
    prio_deb = _int_opt(pick("priority_debounce_secs", "GRAIL_PRIORITY_DEBOUNCE_SECS", min(DEFAULT_PRIORITY_DEBOUNCE_SECS, prio_int)), DEFAULT_PRIORITY_DEBOUNCE_SECS)
    prio_deb = max(1, min(prio_int, prio_deb))
    prio_dirty = _int_opt(pick("priority_max_dirty_age_secs", "GRAIL_PRIORITY_MAX_DIRTY_AGE_SECS", prio_int), prio_int)
    prio_dirty = max(prio_int, min(max_int, prio_dirty))
    norm_int = _int_opt(pick("default_interval_secs", "GRAIL_DEFAULT_INTERVAL_SECS", DEFAULT_NORMAL_INTERVAL_SECS), DEFAULT_NORMAL_INTERVAL_SECS)
    norm_int = max(prio_int, min(max_int, norm_int))

    headroom = max(1.0, _float_opt(pick("headroom_factor", "GRAIL_RPO_HEADROOM_FACTOR", DEFAULT_HEADROOM_FACTOR), DEFAULT_HEADROOM_FACTOR))
    free_a = max(1000, _int_opt(pick("class_a_free_tier", "GRAIL_R2_CLASS_A_FREE_TIER", DEFAULT_CLASS_A_FREE_TIER), DEFAULT_CLASS_A_FREE_TIER))
    free_b = max(1000, _int_opt(pick("class_b_free_tier", "GRAIL_R2_CLASS_B_FREE_TIER", DEFAULT_CLASS_B_FREE_TIER), DEFAULT_CLASS_B_FREE_TIER))
    default_hard_a = int(free_a * 0.95)
    default_hard_b = int(free_b * 0.95)
    hard_a = _int_opt(pick("class_a_hard_limit", "GRAIL_R2_CLASS_A_HARD_LIMIT", bud.get("class_a_hard_limit", default_hard_a)), default_hard_a)
    hard_b = _int_opt(pick("class_b_hard_limit", "GRAIL_R2_CLASS_B_HARD_LIMIT", bud.get("class_b_hard_limit", default_hard_b)), default_hard_b)

    est_a = max(0.5, _float_opt(pick("est_class_a_per_sync", "GRAIL_RPO_EST_CLASS_A_PER_SYNC", DEFAULT_EST_CLASS_A_PER_SYNC), DEFAULT_EST_CLASS_A_PER_SYNC))
    est_b = max(0.5, _float_opt(pick("est_class_b_per_sync", "GRAIL_RPO_EST_CLASS_B_PER_SYNC", DEFAULT_EST_CLASS_B_PER_SYNC), DEFAULT_EST_CLASS_B_PER_SYNC))
    active_vols = max(1, _int_opt(pick("active_priority_volumes", "GRAIL_RPO_ACTIVE_PRIORITY_VOLUMES", DEFAULT_ACTIVE_PRIORITY_VOLUMES), DEFAULT_ACTIVE_PRIORITY_VOLUMES))
    active_hrs = max(0.5, _float_opt(pick("active_hours_per_day", "GRAIL_RPO_ACTIVE_HOURS_PER_DAY", DEFAULT_ACTIVE_HOURS_PER_DAY), DEFAULT_ACTIVE_HOURS_PER_DAY))
    bg_a = max(0, _int_opt(pick("background_class_a_per_month", "GRAIL_RPO_BG_CLASS_A_MONTH", DEFAULT_BACKGROUND_CLASS_A_PER_MONTH), DEFAULT_BACKGROUND_CLASS_A_PER_MONTH))

    return {
        "priority_interval_secs": prio_int,
        "priority_debounce_secs": prio_deb,
        "priority_max_dirty_age_secs": prio_dirty,
        "default_interval_secs": norm_int,
        "min_interval_secs": min_int,
        "max_interval_secs": max_int,
        "headroom_factor": headroom,
        "class_a_free_tier": free_a,
        "class_b_free_tier": free_b,
        "class_a_target": max(1, min(int(free_a / headroom), int(hard_a * 0.80))),
        "class_b_target": max(1, min(int(free_b / headroom), int(hard_b * 0.80))),
        "class_a_hard_limit": hard_a,
        "class_b_hard_limit": hard_b,
        "est_class_a_per_sync": est_a,
        "est_class_b_per_sync": est_b,
        "active_priority_volumes": active_vols,
        "active_hours_per_day": active_hrs,
        "background_class_a_per_month": bg_a,
    }


def compute_effective_cadence(
    used_class_a: int,
    used_class_b: int,
    policy: Dict[str, Any],
    *,
    is_priority: bool = True,
    now_utc: Optional[datetime.datetime] = None,
    active_priority_volumes: Optional[int] = None,
) -> Dict[str, Any]:
    """Compute effective sync interval & admission decision with graduated backoff and burn-rate pacing.

    Never fails closed while headroom remains; automatically lengthens the sync interval when
    approaching the target budget or hard limit, and pauses only at >= hard_limit.
    """
    now = now_utc or datetime.datetime.now(datetime.timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=datetime.timezone.utc)
    else:
        now = now.astimezone(datetime.timezone.utc)

    free_a = int(policy["class_a_free_tier"])
    free_b = int(policy["class_b_free_tier"])
    target_a = int(policy["class_a_target"])
    target_b = int(policy["class_b_target"])
    hard_a = int(policy["class_a_hard_limit"])
    hard_b = int(policy["class_b_hard_limit"])

    base_int = int(policy["priority_interval_secs"] if is_priority else policy["default_interval_secs"])
    norm_int = int(policy["default_interval_secs"])
    min_int = int(policy["min_interval_secs"])
    max_int = int(policy["max_interval_secs"])

    # Negative counters mean a corrupt or invalid usage reading. Treating them
    # as zero would admit syncs on unknown usage, so pause instead.
    invalid_usage = int(used_class_a) < 0 or int(used_class_b) < 0
    used_a = max(0, int(used_class_a))
    used_b = max(0, int(used_class_b))

    import calendar
    days_in_month = calendar.monthrange(now.year, now.month)[1]
    month_start = datetime.datetime(now.year, now.month, 1, tzinfo=datetime.timezone.utc)
    elapsed_secs = max(1.0, (now - month_start).total_seconds())
    total_month_secs = float(days_in_month * 86400)
    elapsed_days = elapsed_secs / 86400.0
    remaining_days = max(0.04, float(days_in_month) - elapsed_days)

    # Projected monthly usage (avoid noisy spikes during the first 6 hours of a UTC month unless already significant)
    projected_a: Optional[int] = None
    projected_b: Optional[int] = None
    if elapsed_secs >= 6 * 3600 or used_a >= int(target_a * 0.15):
        frac = min(1.0, elapsed_secs / total_month_secs)
        projected_a = int(used_a / frac)
    if elapsed_secs >= 6 * 3600 or used_b >= int(target_b * 0.15):
        frac = min(1.0, elapsed_secs / total_month_secs)
        projected_b = int(used_b / frac)

    # 1. Hard-limit gate (pause only at true hard limit)
    if invalid_usage or used_a >= hard_a or used_b >= hard_b:
        return {
            "admitted": False,
            "tier": "paused_hard_limit",
            "reason": (f"invalid_negative_usage(a={int(used_class_a)},b={int(used_class_b)})" if invalid_usage
                       else f"hard_limit_reached(a={used_a}/{hard_a},b={used_b}/{hard_b})"),
            "lane": "priority" if is_priority else "normal",
            "configured_interval_secs": base_int,
            "effective_interval_secs": None,
            "effective_debounce_secs": None,
            "effective_max_dirty_age_secs": None,
            "tier_interval_secs": None,
            "pacing_interval_secs": None,
            "used_class_a": used_a,
            "used_class_b": used_b,
            "class_a_target": target_a,
            "class_b_target": target_b,
            "class_a_hard_limit": hard_a,
            "class_b_hard_limit": hard_b,
            "projected_month_class_a": projected_a,
            "projected_month_class_b": projected_b,
            "utc_month": now.strftime("%Y-%m"),
            "days_remaining": round(remaining_days, 2),
        }

    # 2. Graduated tiers, evaluated separately for Class A and Class B.
    # Default boundaries: 50%, 70%, 85%, 90% of the free tier; pause at 95%.
    def tier_index(used: int, free: int, target: int, hard: int) -> int:
        t = float(target) / float(free)
        h = max(t + 1e-9, float(hard) / float(free))
        # Preserve familiar default thresholds where they fit between target and hard limit.
        b2, b3, b4 = 0.70, 0.85, 0.90
        if not (t < b2 < b3 < b4 < h) or abs(h - 0.95) > 1e-9:
            span = h - t
            b2 = t + span * (0.20 / 0.45)
            b3 = t + span * (0.35 / 0.45)
            b4 = t + span * (0.40 / 0.45)
        r = float(used) / float(free)
        if r < t:
            return 0
        if r < b2:
            return 1
        if r < b3:
            return 2
        if r < b4:
            return 3
        return 4

    ratio_a = used_a / float(free_a)
    ratio_b = used_b / float(free_b)
    ratio = max(ratio_a, ratio_b)
    idx = max(tier_index(used_a, free_a, target_a, hard_a),
              tier_index(used_b, free_b, target_b, hard_b))
    if idx == 0:
        tier = "normal"
        tier_int = base_int
        reason = "within_headroom_target"
    elif idx == 1:
        tier = "guarded"
        doubled = max(base_int * 2, 60)
        tier_int = min(norm_int, doubled) if is_priority and base_int < norm_int else doubled
        reason = f"above_headroom_target({ratio:.1%})"
    elif idx == 2:
        tier = "throttled"
        tier_int = max(base_int * 4, norm_int)
        reason = f"high_monthly_usage({ratio:.1%})"
    elif idx == 3:
        tier = "conserve"
        tier_int = max(1800, norm_int * 6, base_int * 2)
        reason = f"near_hard_limit({ratio:.1%})"
    else:
        tier = "conserve_strict"
        tier_int = max_int
        reason = f"critical_near_hard_limit({ratio:.1%})"
    tier_int = max(min_int, min(max_int, tier_int))

    # 3. Burn-rate pacing using both the configured fleet model and observed usage.
    pacing_int = base_int
    vols = max(1, int(active_priority_volumes if active_priority_volumes is not None else policy["active_priority_volumes"]))
    active_hrs = float(policy["active_hours_per_day"])
    est_a = float(policy["est_class_a_per_sync"])
    est_b = float(policy["est_class_b_per_sync"])
    bg_a_remaining = float(policy["background_class_a_per_month"]) * (remaining_days / float(days_in_month))
    rem_active_secs = float(vols) * active_hrs * 3600.0 * remaining_days
    pacing_drivers = []

    def pace(label: str, used: int, projected: Optional[int], target: int, hard: int,
             est: float, bg_remaining: float) -> int:
        if not ((projected is not None and projected > target) or used >= int(target * 0.80)):
            return base_int
        target_f = float(max(1, target))
        hard_f = float(hard)
        safety = max(target_f, hard_f * 0.90)
        if safety <= target_f:
            safety = target_f + max(1.0, (hard_f - target_f) * 0.5)

        static_demand = rem_active_secs * est / float(base_int)
        observed_demand = 0.0
        if projected is not None:
            observed_demand = max(0.0, float(projected) - float(used))
        demand = max(static_demand, observed_demand)

        # Soft pacing scales with the forecast for the whole month.
        # Remaining-budget pacing uses one fixed safety ceiling below the hard limit.
        # All components are non-decreasing in usage, so crossing a threshold cannot
        # accelerate synchronization.
        safety_remaining = max(1.0, safety - float(used) - bg_remaining)
        forecast = float(used) + static_demand + bg_remaining
        if projected is not None:
            forecast = max(forecast, float(projected))
        factor = forecast / target_f
        factor = max(factor, demand / safety_remaining)

        needed = int(math.ceil(float(base_int) * factor - 1e-9))
        return max(base_int, min(max_int, needed))

    pace_a = pace("a", used_a, projected_a, target_a, hard_a, est_a, bg_a_remaining)
    pace_b = pace("b", used_b, projected_b, target_b, hard_b, est_b, 0.0)
    pacing_int = max(base_int, pace_a, pace_b)
    if pace_a > base_int:
        pacing_drivers.append(f"a:proj={projected_a},target={target_a}")
    if pace_b > base_int:
        pacing_drivers.append(f"b:proj={projected_b},target={target_b}")

    eff_int = max(min_int, min(max_int, max(tier_int, pacing_int)))
    if pacing_int > tier_int and tier == "normal":
        tier = "paced"
        reason = "burn_rate_pacing(" + ",".join(pacing_drivers) + ")"

    if is_priority and tier == "normal":
        eff_deb = min(eff_int, int(policy["priority_debounce_secs"]))
        eff_dirty = max(eff_int, int(policy["priority_max_dirty_age_secs"]))
    elif is_priority:
        eff_deb = min(eff_int, max(int(policy["priority_debounce_secs"]), 10, eff_int // 3))
        eff_dirty = max(eff_int, int(policy["priority_max_dirty_age_secs"]))
    else:
        eff_deb = min(eff_int, max(10, eff_int // 3))
        eff_dirty = eff_int

    return {
        "admitted": True,
        "tier": tier,
        "reason": reason,
        "lane": "priority" if is_priority else "normal",
        "configured_interval_secs": base_int,
        "effective_interval_secs": eff_int,
        "effective_debounce_secs": eff_deb,
        "effective_max_dirty_age_secs": eff_dirty,
        "tier_interval_secs": tier_int,
        "pacing_interval_secs": pacing_int,
        "used_class_a": used_a,
        "used_class_b": used_b,
        "class_a_target": target_a,
        "class_b_target": target_b,
        "class_a_hard_limit": hard_a,
        "class_b_hard_limit": hard_b,
        "projected_month_class_a": projected_a,
        "projected_month_class_b": projected_b,
        "utc_month": now.strftime("%Y-%m"),
        "days_remaining": round(remaining_days, 2),
    }


def minimum_safe_interval_secs(
    active_bots: int,
    active_hours_per_day: float,
    class_a_per_sync: float,
    background_class_a_per_month: float,
    *,
    class_a_free_tier: int = DEFAULT_CLASS_A_FREE_TIER,
    headroom_factor: float = DEFAULT_HEADROOM_FACTOR,
    dirty_duty_cycle: float = 1.0,
    days_per_month: int = 30,
) -> int:
    """Compute the minimum safe sync interval (seconds) that keeps total monthly Class A <= free_tier / headroom."""
    target_a = float(class_a_free_tier) / float(headroom_factor)
    avail_a = target_a - float(background_class_a_per_month)
    if avail_a <= 0:
        return DEFAULT_MAX_INTERVAL_SECS
    active_secs = float(active_bots) * float(active_hours_per_day) * 3600.0 * float(days_per_month) * float(dirty_duty_cycle)
    return max(1, int(-(-(active_secs * float(class_a_per_sync)) // avail_a)))
