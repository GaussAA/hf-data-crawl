"""`lineage` 体检域。

从 doctor.py 拆出的检查域；判定逻辑与阈值保持原样。
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any

import polars as pl

from ...pipeline import lineage, raw
from ...pipeline.rebuild import discover_raw_dates
from ...platform.runs import run_time
from ...platform.store import DatasetStore
from ...platform.tables import table
from ..check_context import RunContext
from ..check_thresholds import (
    GAP_WINDOW_DAYS,
    RAW_VOLUME_FLOOR,
    RAW_VOLUME_WINDOW_DAYS,
)
from ..finding import Finding


def reconcile_sessions(runs: list[dict[str, Any]]) -> list[tuple[datetime | None, int, int]]:
    """把 reconcile 台账拼成完整会话：(完成时刻, 页数, 记录数)。

    `--max-pages` 的一次跑完只是一段；续跑由下一条 `resumed=true` 接上，直到
    `stopped_reason=end` 才算一个完整会话。11-18 的 600 页与 11-19 的 536 页
    就是这么拼成 1,136 页的——只看单日会把它判成两次「只扫了一半」。
    """
    sessions: list[tuple[datetime | None, int, int]] = []
    pages = records = 0
    for item in runs:
        if item.get("command") != "reconcile" or item.get("status") != "success":
            continue
        payload = item.get("payload") or {}
        try:
            run_pages = int(payload.get("pages") or 0)
            run_records = int(payload.get("records") or 0)
        except (TypeError, ValueError):
            continue
        if run_pages <= 0 and run_records <= 0:
            continue
        if not payload.get("resumed"):
            pages = records = 0
        pages += run_pages
        records += run_records
        if payload.get("stopped_reason") != "end":
            continue
        # 时刻归一交给 `runs.run_time`：这里原先自己 parse 一遍，带时区的记录
        # 会与别处的 naive 时刻混在一起，直到有人把它们相减才炸。
        finished = run_time(item.get("finished_at")) or run_time(item.get("started_at"))
        sessions.append((finished, pages, records))
        pages = records = 0
    return sessions


def ids(store: DatasetStore, name: str) -> set[str] | None:
    """一张分区表里的全部 id；表不存在返回空集，读取失败返回 None（跳过该检查）。

    只扫 id 一列：`silver` 两百多万行、`observations` 同量级，读全列会让体检
    从秒级掉到十秒级，而这里只需要知道「某个 id 在不在」。
    """
    spec = table(name)
    if not any(store.root.glob(spec.glob())):
        return set()
    pattern = f"{store.root.as_posix()}/{spec.glob()}"
    try:
        frame = pl.scan_parquet(pattern).select("id").unique().collect()
    except (OSError, pl.exceptions.PolarsError):
        return None
    return set(frame.get_column("id").to_list())


def layer_reconcile(ctx: RunContext) -> Finding:
    """层间勾稽：同一批数据集在 current / observations / silver 里是否对得上。

    这三张表回答的是同一件事的不同面——当前态、指标史、属性史。任一侧多出
    或少了 id，都不会在查询时报错：少的那侧在 `datasets` 宽视图里表现为
    整片 null（左连接以 current 为基底），多的那侧则永远查不出来。

    最后一条比的是日期：当前态的最晚 `last_seen_at` 落后于最新 Raw 日，
    说明有 Raw 采进来了却没有任何一行进入当前态——典型成因是派生没跑，
    或跑的是别的日期。
    """
    store, current = ctx.store, ctx.current
    if current.height == 0:
        return Finding(True, "层间勾稽：current 为空，无法比对")

    current_ids = set(ctx.current_ids)
    problems: list[str] = []
    notes: list[str] = []

    observation_ids = ids(store, "observations")
    if observation_ids is None:
        notes.append("观测流水读取失败，已跳过")
    else:
        missing = current_ids - observation_ids
        orphan = observation_ids - current_ids
        if missing:
            problems.append(f"{len(missing)} 个数据集在 observations 里没有观测来源")
        if orphan:
            problems.append(f"{len(orphan)} 个数据集有观测却不在 current 里")
        notes.append(f"观测覆盖 {len(observation_ids)} 个 id")

    silver_ids = ids(store, "silver")
    if silver_ids is not None:
        no_attribute = current_ids - silver_ids
        if no_attribute:
            problems.append(f"{len(no_attribute)} 个数据集在 silver 里没有属性行（宽表这些行为空）")
        notes.append(f"属性覆盖 {len(silver_ids)} 个 id")

    latest_raw = max(discover_raw_dates(store), default=None)
    newest_seen = current["last_seen_at"].max()
    if isinstance(newest_seen, date) and latest_raw is not None and newest_seen < latest_raw:
        problems.append(
            f"当前态最新只到 {newest_seen}，而 Raw 已到 {latest_raw}（采了却没进 current）"
        )

    if problems:
        return Finding(True, "层间勾稽：" + "；".join(problems))
    detail = "，".join(notes)
    # 说清比的是什么。这条只比 **id 集合**：同名 id 在两层的 13 个标量列是否一致，
    # 它不看。原先写「与各层一致」会让人以为值也对过，而唯一的值比对在
    # `tests/query/test_gold.py` 的一个 4 行夹具里——那种保证不该由体检来暗示。
    return Finding(False, f"层间勾稽：current {len(current_ids)} 个 id 集合与各层一致（{detail}）")


def raw_gaps(ctx: RunContext) -> Finding:
    store, today = ctx.store, ctx.today
    # 冷区分区已被 compact 移出 data/raw，但那天确实采过：
    # 部分压缩后残留的早分区会把窗口拉长，已压缩的日子不登记就被误判成断日。
    dates = {day.snapshot_date for day in raw.observed_days(store)}
    if not dates:
        return Finding(True, "Raw：没有任何分区")
    start = max(min(dates), today - timedelta(days=GAP_WINDOW_DAYS - 1))
    missing = [
        start + timedelta(days=offset)
        for offset in range((today - start).days)
        if start + timedelta(days=offset) not in dates
    ]
    known = [day for day in missing if day in KNOWN_RAW_GAPS]
    unknown = [day for day in missing if day not in KNOWN_RAW_GAPS]
    if unknown:
        shown = "、".join(day.isoformat() for day in unknown[:5])
        more = f" 等 {len(unknown)} 天" if len(unknown) > 5 else ""
        return Finding(True, f"Raw 断日：{shown}{more}没有采集（那天的观测点已丢失）")
    if known:
        # 已知缺口只印不判：天天红只会训练人忽略告警，而这条已经补不回来了。
        shown = "、".join(day.isoformat() for day in known)
        reason = KNOWN_RAW_GAPS[known[0]]
        return Finding(False, f"Raw 断日：{shown} 为已知缺口，{reason}")
    return Finding(False, f"Raw：近 {GAP_WINDOW_DAYS} 天没有断日")


def raw_volume(ctx: RunContext) -> Finding:
    """最近一次**完整对账会话**覆盖了底库多少。

    原先数「当天分块数」，但分块数由三件事同时决定：采集是增量还是全扫、对账是
    扫全站还是 `--max-pages` 分批、卡片/顶部补抓跑了多少。把三者相加，判据实际
    度量的是「那天跑了哪些模式」。2026-11-21 实测：11-17/19 的全站对账分别是
    1,134 / 1,136 块（完整），但少了 1,145 块的 lean 全扫，就被判成「只采了
    26/34 块」；而 11-18 的 600 块 + 11-19 的 536 块合成一轮完整会话，单日看
    反而像两次半轮。

    改读 runs 台账：把 `resumed` 的续跑拼到 `stopped_reason=end`，拿这个会话的
    `records` 与当前 `current` 比。页数大小不再参与判断，`--max-pages` 的显式
    分批也不会误报；没有可判定的会话时不判，交给 `reconcile_freshness`。
    """
    if ctx.current.height == 0:
        return Finding(False, "Raw 分量：current 为空，无法判定")
    sessions = reconcile_sessions(ctx.runs)
    if not sessions:
        return Finding(False, "Raw 分量：没有可判定的完整对账会话，不判")
    cutoff = ctx.today - timedelta(days=RAW_VOLUME_WINDOW_DAYS)
    recent = [item for item in sessions if item[0] is None or item[0].date() >= cutoff]
    if not recent:
        return Finding(
            False,
            f"Raw 分量：近 {RAW_VOLUME_WINDOW_DAYS} 天没有完成的对账会话，不判",
        )
    finished, _pages, records = recent[-1]
    share = records / ctx.current.height
    when = finished.date().isoformat() if finished else "最近一轮"
    if share < RAW_VOLUME_FLOOR:
        return Finding(
            True,
            f"Raw 分量：{when} 的完整对账只覆盖 {records:,}/{ctx.current.height:,}"
            f"（{share:.1%}）；核对那轮是否中途退出、或续跑没接上",
        )
    return Finding(
        False,
        f"Raw 分量：{when} 的完整对账覆盖 {records:,}/{ctx.current.height:,}（{share:.1%}）",
    )


def derive_state(ctx: RunContext) -> Finding:
    """派生层有没有跟上 Raw。

    这是全项目唯一直接回答「派生表是不是旧值」的检查。此前只能靠人回忆
    「上次 build 是什么时候」，而 Raw 可以被 `archive` 重分片、被补采追加、
    被手工修数据——重写之后派生层不会自己更新，也没有任何文件时间能证明
    它落后（派生文件常常比 Raw 更晚，因为别的日子刚跑过）。

    判据取 `lineage` 的戳记：Raw 指纹变了而戳记没变，就是落后。没有戳记
    按「无凭证」报——它与落后在执行上是同一件事：都得跑一次派生才有据可查。
    """
    store = ctx.store
    statuses = lineage.compare(store, [day.snapshot_date for day in raw.replayable_days(store)])
    if not statuses:
        return Finding(False, "派生凭证：没有可重放的 Raw 日期")

    stale = [item.day for item in statuses if item.state == lineage.STALE]
    unverified = [item.day for item in statuses if item.state == lineage.UNVERIFIED]
    ok = len(statuses) - len(stale) - len(unverified)

    if stale:
        shown = "、".join(day.isoformat() for day in stale[:5])
        more = f" 等 {len(stale)} 天" if len(stale) > 5 else ""
        return Finding(
            True,
            f"派生滞后：{shown}{more} 的 Raw 已被重写，派生层仍是旧值；"
            "跑 hf-data-crawl build --stale",
        )
    if unverified:
        shown = "、".join(day.isoformat() for day in unverified[:5])
        more = f" 等 {len(unverified)} 天" if len(unverified) > 5 else ""
        return Finding(
            True,
            f"派生无凭证：{shown}{more} 没有派生戳记，无法证明跟着 Raw 走；"
            "跑 hf-data-crawl build --stale 建立基线",
        )
    return Finding(False, f"派生凭证：{ok} 天均与 Raw 一致")


KNOWN_RAW_GAPS: dict[date, str] = {
    date(2026, 11, 6): "当天未开机、未采集；补造观测点等于伪造数据，故不补",
    date(
        2026, 12, 23
    ): "当天 collect 与 reconcile 均被 SSL EOF 打断，未采到；补造观测点等于伪造数据，故不补",
}
