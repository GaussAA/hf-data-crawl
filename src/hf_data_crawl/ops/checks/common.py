"""`common` 体检域。

从 doctor.py 拆出的检查域；判定逻辑与阈值保持原样。
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from ...platform.runs import FULL_SCAN, last_success, run_time
from ...platform.store import DatasetStore
from ...query.gold import share_text
from ..finding import Finding


def freshness(
    runs: list[dict[str, Any]],
    now: datetime,
    command: str,
    done_reasons: frozenset[str],
    max_age: timedelta,
    label: str,
) -> Finding:
    last = last_success(runs, command, done_reasons=done_reasons)
    if last is None:
        return Finding(True, f"{label}：从未成功完成过")
    age = (run_time(now) or now) - last
    hours = age.total_seconds() / 3600
    if age > max_age:
        return Finding(True, f"{label}：已 {hours:.0f} 小时没有成功完成（上次 {last:%m-%d %H:%M}）")
    return Finding(False, f"{label}：正常（{hours:.0f} 小时前，{last:%m-%d %H:%M}）")


def scan_frame(pattern: Path | str, columns: list[str]) -> pl.DataFrame | None:
    """只取需要的列（parquet 列裁剪），读失败返回 None。

    富化表里 `carddata` 78 万行、`size` 114 万行，而这里通常只要 id 与日期。
    裁列省的是几十毫秒（2026-11-15 实测：读全列 0.10 / 0.18 秒），不是分钟级——
    先前这里写着「读全列会让体检多花十几秒」，那是没实测的估计，已按实测改正。
    读失败不抛：体检不能因为一份产物坏掉而整体失败。

    **什么时候该用 `store.read` 而不是这里**：`store.read` 会按表契约补齐缺列，
    后加的列（如 `size.status`、`carddata.source_sha`）在旧分区里可能不存在，
    直接 `scan_parquet(...).select([...])` 会抛错——这里的「读失败返回 None」
    就会把「表是旧的」误报成「表不在了」。所以两套读法不是纪律不统一，是两种
    用途：**列一定存在**（id / snapshot_date）用这里快，**需要对齐 schema**
    用 `store.read`。C-1 审视时曾把这条记成摩擦，是误判，此处写明免得再被重提。
    """
    try:
        return pl.scan_parquet(pattern).select(columns).collect()
    except (OSError, pl.exceptions.PolarsError):
        return None


def covered_count(frame: pl.DataFrame, current_ids: set[str]) -> int:
    """表里有多少行真的落在底库内（交集口径，唯一算法）。

    分子取交集而不是表内 id 总数：富化表留着已消失的库（卡片曾跟 `lastModified`
    抓过、后来下架），直接数表内 id 会把它们也算成覆盖，覆盖率虚高。

    2026-11-15 体检里「产物新鲜度」与「字段新鲜度」对同一份 `carddata` 报出
    68% 与 68.3%：前者交集、后者只数 `n_unique`。数字不同不是精度差异，
    是同一件事算了两遍、其中一遍算错。两处现都走这里，分母统一用
    `len(current_ids)`——以后再有人加一处覆盖统计，也不会再长出第三个数字。
    """
    if frame.height == 0:
        return 0
    return len(set(frame["id"].to_list()) & current_ids)


def format_share(ratio: float) -> str:
    """覆盖率的统一写法，全体检只此一种；实现见 `query.gold.share_text`。

    留这个别名不直接改名，是因为体检里四条检查项与它们的测试都按这个名字找；
    真正的格式规则（10% 以上取整、以下一位、不足 0.1% 写 `<0.1%`）只有一处。
    """
    return share_text(ratio)


def last_sweep_date(runs: list[dict[str, Any]]) -> date | None:
    """最近一次**完整**全站对账的快照日；没跑完或没跑过则 None。

    快照日是「那轮本该覆盖到的那一天」，比 `finished_at` 稳：续跑、跨零点、
    补跑都不会让它漂。取不到就退回完成时刻的日期。

    必须同时看 `stopped_reason`：`reconcile --max-pages N` 的退出码是 0、状态是
    success，但它只扫了前 N 页。只认 `status` 会让半轮的 snapshot_date 顶替真正的
    全量轮，成为 `field_freshness` 的基准——覆盖率随之失真（假红「没扫完」，或把
    此前的全量轮挡在基准之外）。同一判据在 `freshness` 里已用 `FULL_SCAN`，
    这里原先漏了。
    """
    for item in reversed(runs):
        if item.get("command") != "reconcile" or item.get("status") != "success":
            continue
        payload = item.get("payload") or {}
        if payload.get("stopped_reason") not in FULL_SCAN:
            continue
        raw = payload.get("snapshot_date")
        if raw:
            try:
                return date.fromisoformat(str(raw))
            except ValueError:
                pass
        stamp = run_time(item.get("finished_at")) or run_time(item.get("started_at"))
        if stamp is not None:
            return stamp.date()
    return None


def readme_fields_behind(store: DatasetStore, readme: pl.DataFrame) -> int:
    """侧栏字段落后多少：`readme_fields.source_sha` 与正文当前的 `source_sha` 比。

    正文换了新版而字段没重抽，是**安静的错误**——查询照样返回 URL、BibTeX，
    只是那些值属于上一版正文。保鲜任务把两步串起来跑，就为堵这一处。
    """
    path = store.path("readme_fields")
    if not path.exists():
        return 0
    extracted = pl.read_parquet(path, columns=["id", "source_sha"]).rename(
        {"source_sha": "extracted_sha"}
    )
    ok_rows = readme.filter(pl.col("status") == "ok").select("id", "source_sha")
    if ok_rows.height == 0:
        return 0
    joined = ok_rows.join(extracted, on="id", how="left")
    return joined.filter(
        pl.col("extracted_sha").is_null() | (pl.col("extracted_sha") != pl.col("source_sha"))
    ).height
