"""体检用的阈值与命名常量，集中一处，避免散在检查函数之间。

这不是可热更新的配置层：改阈值仍要改代码、跑测试。把值收在这里是为了让
“哪些数字算告警线”有一个唯一入口，而不是在 2,000 行里逐个找。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta

ALERT_NAME = "ALERT.txt"


@dataclass(frozen=True)
class Thresholds:
    """一组不可变阈值；字段名与旧模块级常量一一对应。"""

    collect_max_age: timedelta = timedelta(hours=36)
    reconcile_max_age: timedelta = timedelta(hours=48)
    gap_window_days: int = 14
    raw_volume_floor: float = 0.9
    raw_volume_window_days: int = 7
    tmp_stale_after: timedelta = timedelta(hours=1)
    staging_stale_after: timedelta = timedelta(days=2)
    enrich_lag_days: int = 3
    enrich_lag_floor: int = 2_000
    raw_max_bytes: int = 5 * 1024**3
    raw_max_files: int = 20_000
    probe_fail_share: float = 0.2
    failure_window: timedelta = timedelta(days=7)
    staleness_alert_days: int = 7
    artifact_max_age_days: int = 7
    field_sweep_share: float = 0.90
    table_max_age_days: dict[str, int] = field(default_factory=lambda: {"files": 10})
    active_days: int = 3
    card_behind_alert_share: float = 20.0
    readme_max_age_days: int = 14
    lock_alert_after_minutes: int = 120


THRESHOLDS = Thresholds()

# 兼容旧名：检查函数与测试仍按模块级常量引用；值只有上面一份。
COLLECT_MAX_AGE = THRESHOLDS.collect_max_age
RECONCILE_MAX_AGE = THRESHOLDS.reconcile_max_age
GAP_WINDOW_DAYS = THRESHOLDS.gap_window_days
RAW_VOLUME_FLOOR = THRESHOLDS.raw_volume_floor
RAW_VOLUME_WINDOW_DAYS = THRESHOLDS.raw_volume_window_days
TMP_STALE_AFTER = THRESHOLDS.tmp_stale_after
STAGING_STALE_AFTER = THRESHOLDS.staging_stale_after
ENRICH_LAG_DAYS = THRESHOLDS.enrich_lag_days
ENRICH_LAG_FLOOR = THRESHOLDS.enrich_lag_floor
RAW_MAX_BYTES = THRESHOLDS.raw_max_bytes
RAW_MAX_FILES = THRESHOLDS.raw_max_files
PROBE_FAIL_SHARE = THRESHOLDS.probe_fail_share
FAILURE_WINDOW = THRESHOLDS.failure_window
STALENESS_ALERT_DAYS = THRESHOLDS.staleness_alert_days
ARTIFACT_MAX_AGE_DAYS = THRESHOLDS.artifact_max_age_days
FIELD_SWEEP_SHARE = THRESHOLDS.field_sweep_share
TABLE_MAX_AGE_DAYS = THRESHOLDS.table_max_age_days
ACTIVE_DAYS = THRESHOLDS.active_days
CARD_BEHIND_ALERT_SHARE = THRESHOLDS.card_behind_alert_share
README_MAX_AGE_DAYS = THRESHOLDS.readme_max_age_days
LOCK_ALERT_AFTER_MINUTES = THRESHOLDS.lock_alert_after_minutes
