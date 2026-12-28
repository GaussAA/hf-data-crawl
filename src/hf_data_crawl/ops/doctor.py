"""数据目录体检：采集与对账是否按时、Raw 有没有断日、有没有残留的临时文件。

只读：不改任何表。写入只有两处，都在命令层——`ALERT.txt`（有问题时写、恢复后删，
让人不必特意运行命令也能在目录里看到告警）与体检流水 `state/health-history.jsonl`
（`cli._doctor` 每次追加一行，回答「哪天开始不对劲」）。

检查函数按域拆在 `ops/checks/`；本模块只保留上下文、注册表与入口。
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path

from ..platform.atomic import write_text
from ..platform.store import DatasetStore
from .check_context import RunContext, build_context
from .check_thresholds import (
    ACTIVE_DAYS,
    ALERT_NAME,
    ARTIFACT_MAX_AGE_DAYS,
    CARD_BEHIND_ALERT_SHARE,
    COLLECT_MAX_AGE,
    ENRICH_LAG_DAYS,
    ENRICH_LAG_FLOOR,
    FAILURE_WINDOW,
    FIELD_SWEEP_SHARE,
    GAP_WINDOW_DAYS,
    LOCK_ALERT_AFTER_MINUTES,
    PROBE_FAIL_SHARE,
    RAW_MAX_BYTES,
    RAW_MAX_FILES,
    RAW_VOLUME_FLOOR,
    RAW_VOLUME_WINDOW_DAYS,
    README_MAX_AGE_DAYS,
    RECONCILE_MAX_AGE,
    STAGING_STALE_AFTER,
    STALENESS_ALERT_DAYS,
    TABLE_MAX_AGE_DAYS,
    TMP_STALE_AFTER,
)
from .checks.common import last_sweep_date
from .checks.delivery import (
    contract_coverage,
    delivery_anchors,
    delivery_index,
    delivery_products,
    request_self_contained,
    spec_version_consistency,
)
from .checks.docs import doc_drift
from .checks.freshness import (
    artifact_freshness,
    card_provenance,
    catalog_staleness,
    collect_freshness,
    enrich_lag,
    field_freshness,
    files_partial,
    labeled_export_freshness,
    readme_freshness,
    reconcile_freshness,
)
from .checks.lineage import (
    KNOWN_RAW_GAPS,
    derive_state,
    layer_reconcile,
    raw_gaps,
    raw_volume,
)
from .checks.volume import (
    archive_backlog,
    backup_backlog,
    cold_backlog,
    lock_state,
    observation_shrink,
    probe_degraded,
    probe_quality,
    raw_growth,
    recent_failures,
    staging_backlog,
    stale_temp_files,
    status_snapshot,
    storage,
)
from .finding import Finding
from .health import red_days

# 兼容旧导入：测试与少量调用方仍按 doctor 的私有名取用；实现已搬到检查域。
_context = build_context
_doc_drift = doc_drift
_last_sweep_date = last_sweep_date
_lock_state = lock_state
_raw_volume = raw_volume
_recent_failures = recent_failures

__all__ = [
    "ACTIVE_DAYS",
    "ALERT_NAME",
    "ARTIFACT_MAX_AGE_DAYS",
    "CARD_BEHIND_ALERT_SHARE",
    "CHECKS",
    "COLLECT_MAX_AGE",
    "Check",
    "ENRICH_LAG_DAYS",
    "ENRICH_LAG_FLOOR",
    "FAILURE_WINDOW",
    "FIELD_SWEEP_SHARE",
    "GAP_WINDOW_DAYS",
    "KNOWN_RAW_GAPS",
    "LOCK_ALERT_AFTER_MINUTES",
    "LOCK_STATE",
    "PROBE_FAIL_SHARE",
    "RAW_MAX_BYTES",
    "RAW_MAX_FILES",
    "RAW_VOLUME_FLOOR",
    "RAW_VOLUME_WINDOW_DAYS",
    "README_MAX_AGE_DAYS",
    "RECONCILE_MAX_AGE",
    "RunContext",
    "STAGING_STALE_AFTER",
    "STALENESS_ALERT_DAYS",
    "TABLE_MAX_AGE_DAYS",
    "TMP_STALE_AFTER",
    "build_context",
    "doc_drift",
    "last_sweep_date",
    "lock_state",
    "raw_volume",
    "recent_failures",
    "_snapshot_dependent",
    "diagnose",
    "sync_alert",
]


@dataclass(frozen=True)
class Check:
    """一条体检项：码、判定，以及「这次读数算不算数」。"""

    code: str
    run: Callable[[RunContext], Finding]
    #: 跨表读数：非快照模式下降级为「本次不算数」，`problem` 保持原值。
    snapshot_dependent: bool = False


def _snapshot_dependent(finding: Finding) -> Finding:
    """把一条跨表检查的结论标记为「只有一致快照上才有意义」。"""
    return replace(finding, snapshot_dependent=True)


#: 体检项登记表。顺序就是输出顺序——人读的那份清单靠它，别按字母排。
CHECKS: tuple[Check, ...] = (
    Check("collect_freshness", collect_freshness),
    Check("reconcile_freshness", reconcile_freshness),
    Check("catalog_staleness", catalog_staleness),
    Check("layer_reconcile", layer_reconcile, snapshot_dependent=True),
    Check("raw_gaps", raw_gaps),
    Check("raw_volume", raw_volume),
    Check("derive_state", derive_state),
    Check("status_snapshot", status_snapshot),
    Check("artifact_freshness", artifact_freshness, snapshot_dependent=True),
    Check("labeled_export_freshness", labeled_export_freshness, snapshot_dependent=True),
    Check("contract_coverage", contract_coverage, snapshot_dependent=True),
    Check("field_freshness", field_freshness, snapshot_dependent=True),
    Check("card_provenance", card_provenance, snapshot_dependent=True),
    Check("readme_freshness", readme_freshness, snapshot_dependent=True),
    Check("enrich_lag", enrich_lag, snapshot_dependent=True),
    Check("files_partial", files_partial),
    Check("raw_growth", raw_growth),
    Check("cold_backlog", cold_backlog),
    Check("archive_backlog", archive_backlog),
    Check("storage", storage),
    Check("staging_backlog", staging_backlog),
    Check("backup_backlog", backup_backlog),
    Check("probe_quality", probe_quality),
    Check("probe_degraded", probe_degraded),
    # 文档口径与代码漂移：只认一份固定的弃用词表，宁可漏不可误报。
    Check("doc_drift", doc_drift),
    Check("recent_failures", recent_failures),
    Check("observation_shrink", observation_shrink),
    Check("temp_files", stale_temp_files),
    Check("request_self_contained", request_self_contained),
    Check("spec_version", spec_version_consistency),
    Check("delivery_index", delivery_index),
    Check("delivery_anchors", delivery_anchors),
    Check("delivery_products", delivery_products),
)

#: 只在非快照模式跑：快照模式下本次体检已持写锁，再抢锁会自己跟自己冲突。
LOCK_STATE = Check("lock_state", lock_state)


def diagnose(
    store: DatasetStore,
    now: datetime | None = None,
    *,
    snapshot: bool = True,
    requests_root: Path | None = None,
) -> list[Finding]:
    """跑全部体检项。

    `snapshot=False` 表示调用方没拿到写锁：跨表对比可能在写入中途读到瞬时缺行，
    这类结论标 `degraded`——保留原来的 `problem`，只是不参与退出码与告警。
    快照模式下不跑 `lock_state`：本次体检已持写锁，再抢锁会自己跟自己冲突。
    """
    now = now or datetime.now()
    ctx = build_context(store, now, requests_root)
    checks = CHECKS if snapshot else (*CHECKS, LOCK_STATE)
    findings: list[Finding] = []
    for check in checks:
        finding = check.run(ctx)
        if check.snapshot_dependent:
            finding = _snapshot_dependent(finding)
        findings.append(replace(finding, code=check.code))
    if snapshot:
        return findings
    return [
        replace(item, degraded=True, text=f"[非快照] {item.text}")
        if item.snapshot_dependent
        else item
        for item in findings
    ]


def sync_alert(
    store: DatasetStore, findings: list[Finding], now: datetime, *, snapshot: bool = True
) -> None:
    """有问题就写 `ALERT.txt`，没有就删掉，让这个文件的存在本身就是信号。"""
    path = store.root / ALERT_NAME
    problems = [item for item in findings if item.counts]
    if not problems:
        path.unlink(missing_ok=True)
        return
    lines: list[str] = []
    if not snapshot:
        lines.append("[非快照] 写锁被占用，跨表读数可能跨时点；请在写命令结束后重跑 doctor")
    lines += [f"hf-data-crawl 体检发现 {len(problems)} 个问题（{now:%Y-%m-%d %H:%M}）：", ""]
    for item in problems:
        days = red_days(store, item.code, now) if item.code else 0
        lines.append(f"- {item.text}" + (f"（已连续 {days} 天）" if days > 1 else ""))
    # 走原子写：两个 doctor 并发时 `path.write_text` 会先截断再写，读者可能
    # 看到半截告警。这里是全项目最后一个绕过 `platform.atomic` 的写点。
    write_text(path, "\n".join(lines) + "\n")
