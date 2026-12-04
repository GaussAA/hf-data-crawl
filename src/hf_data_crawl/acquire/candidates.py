"""「这一轮该重取哪些库」的唯一判据：陈旧 ∪ 缺口，再按名额截断。

为什么要有这个模块
------------------
同一件事此前有四份写法：`fetch-sizes` 与 `fetch-readme` 各自在命令里拼一遍候选集，
`sizes.stale_ids` 与 `readme.stale_readme_ids` / `missing_readme_ids` 各一份判据，
体检里再抄一遍 join。四份里改一份，另外三份不会报错、不会变红，只会静默漂移——
漂移的形态正是 2026-11-20 那次：体检 30 项全 ok，而 readme 落后 5,416 个、
size 落后 6,731 个。判据只留这一份。

两个词
------
**陈旧**：表里有结论，但结论对应的内容已经变了（README 的 commit 换了、库在上次
抓取之后又改过）。判据由 `EnrichPolicy.evidence` 声明，不在这里按表名分支。

**缺口**：压根没有可用结论——从没抓过，或上次是 `error`（`error` 不是结论，
下次该重试）。`denied` / `unavailable` 是明确结论，不算缺口；要重试它们得显式
开开关（`--retry-denied` / `--retry-unavailable`），那是另一件事。

名额
----
`budget` 是**这一轮最多发多少个请求**，不是「最多补多少陈旧」。此前
`--changed 8000` 实际会发出最多 28,000 个请求（8000 陈旧 + 20,000 缺口）——
用户看着 8000 做容量预算，跑出来三倍半。现在陈旧先吃名额（开关叫 `--changed`，
它命名的就是陈旧），余额给缺口；`budget=None` 表示陈旧全取，缺口此时受
`gap_budget` 单独限制（防「某轮全量失败后缺口涨到几十万」）。

两个明细（`stale` / `gap`）不受名额影响：体检要的是「欠了多少」，不是「今天排了
多少」。只有 `picked` 是截断后的。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import polars as pl

from ..platform.tables import TIMESTAMP

#: 证据种类：README 按 commit 判新旧。
SHA: Final = "source_sha"

#: 证据种类：规模是内容的函数，只能按「库最后一次改动 vs 上次抓取时刻」判。
MODIFIED: Final = "last_modified"

#: 证据种类：这张表不记版本凭据，只能判缺口。
#:
#: `files` 既没有 `source_sha` 也没有抓取时刻，拿 `snapshot_date` 凑一个按日判据
#: 只会得到「同日改动永久漏判」的老问题；`preview` 虽有 `fetched_at`，但它抓的是
#: 某一刻的切片，本身就是快照。两者又都是**覆盖面任务**——名额该给「没看过」的库，
#: 不是「看过又变了」的库，否则头部天天变，长尾永远排不到。故显式声明「无凭据」。
NONE: Final = "none"

#: 缺口在一轮里的上限。与 `--top` 默认值同量级：16 并发实测约 22 req/s，
#: 两万个约 15 分钟，仍在夜链给的预算之内。设上限防的是「某轮全量失败后缺口涨到
#: 几十万」——那种情况该由周日的 `--top 0` 兜底，不该让一次日常刷新跑成几小时。
GAP_BUDGET: Final = 20_000


@dataclass(frozen=True)
class Partial:
    """「结论不完整」的标记列：该列为真的行，状态记作 `state`。

    为什么不把事实搬进 `status`：落盘的 `truncated` 列已是既定契约（宽表里也有同一
    列，交付与文档都按它说话），搬过去要改表结构与下游。这里要的只是「让判据叫得
    出这一类」——事实留在列上，状态是它在候选语言里的名字。列在旧表里可能不存在，
    那时不覆盖，照旧判。
    """

    column: str
    state: str


@dataclass(frozen=True)
class EnrichPolicy:
    """一张富化表「怎么算新鲜」的静态声明。算法在 `refresh_candidates`，不在这里。

    `evidence` 只说**比什么**，不说怎么比：`source_sha` 与 `current.sha` 逐字比对，
    `last_modified` 与抓取时刻比大小——比较方式属于算法，跟着算法走。

    `fresh_states` 是「内容对得上当前版本」的状态，`resolved_states` 是「已有结论」
    的状态（缺口看它），`retry_states` 是「明确结论但允许显式重试」的那些，
    `partial` 声明「哪一列为真时结论不完整」。
    """

    table: str
    evidence: str
    fresh_states: frozenset[str]
    resolved_states: frozenset[str]
    retry_states: frozenset[str] = frozenset()
    partial: Partial | None = None

    def __post_init__(self) -> None:
        if self.evidence not in (SHA, MODIFIED, NONE):
            raise ValueError(f"{self.table}：未知的证据种类 {self.evidence!r}")
        if self.evidence == NONE and self.fresh_states:
            raise ValueError(f"{self.table}：没有版本凭据的表不该声明新鲜状态")
        if not self.fresh_states <= self.resolved_states:
            raise ValueError(f"{self.table}：新鲜状态必须是结论的一部分")
        if not self.retry_states <= self.resolved_states:
            # 两头不落地的状态最坏：既不算缺口（被 resolved 挡住），又不在重试范围，
            # 于是永远没人管——静默漏抓。
            raise ValueError(f"{self.table}：可重试状态必须算作已有结论")
        if self.partial is not None:
            if self.partial.state not in self.resolved_states:
                raise ValueError(f"{self.table}：不完整结论也是结论，必须在 resolved 里")
            if self.partial.state in self.fresh_states:
                raise ValueError(f"{self.table}：不完整的结论不可能算新鲜")


#: README：仓库里的一个文件，属于哪个版本由 commit 决定。`absent`（作者没写）
#: 与 `denied`（门禁读不到）都是结论——前者重试仍是 404，后者带令牌实测零命中。
README_POLICY = EnrichPolicy(
    table="readme",
    evidence=SHA,
    fresh_states=frozenset({"ok", "absent"}),
    resolved_states=frozenset({"ok", "absent", "denied"}),
    retry_states=frozenset({"denied"}),
)

#: 规模：`/size` 的 `unavailable`（未做 parquet 转换、私有、不支持）是永久性缺失，
#: 逐日重烧只是白费预算；重试要显式 `--retry-unavailable`。
SIZE_POLICY = EnrichPolicy(
    table="size",
    evidence=MODIFIED,
    fresh_states=frozenset({"ok"}),
    resolved_states=frozenset({"ok", "unavailable"}),
    retry_states=frozenset({"unavailable"}),
)

#: 文件清单：只判缺口，但「清单没取完」（`truncated`）是一类独立的结论。
#:
#: 它算结论（不该每次都重抓：一页重抓只是把截断重新确认一遍），又不算完整，
#: 故单列 `ok_partial`，由 `--refresh-truncated --max-pages>1` 显式点名重取。
FILES_POLICY = EnrichPolicy(
    table="files",
    evidence=NONE,
    fresh_states=frozenset(),
    resolved_states=frozenset({"ok", "ok_partial", "unavailable"}),
    retry_states=frozenset({"ok_partial", "unavailable"}),
    partial=Partial(column="truncated", state="ok_partial"),
)

#: 预览样例：只判缺口。`ok` 与 `unavailable`（没有 viewer / 受限）都是终局。
PREVIEW_POLICY = EnrichPolicy(
    table="preview",
    evidence=NONE,
    fresh_states=frozenset(),
    resolved_states=frozenset({"ok", "unavailable"}),
    retry_states=frozenset({"unavailable"}),
)

#: 名额紧张时，缺口（从没拿到过结论的库）至少保留的份额。
#:
#: 三档候选里缺口排在最后，而缺口几乎全是新库——新库下载量为 0，混排后按下载量
#: 降序永远排尾。2026-12-04 实测：files 缺的 1,948 个 **100% 是近 7 天新增、
#: 下载量 0** 的库；那天只是因为 `--changed-all` 不设名额才全取，一旦有人用
#: `--changed N` 或让某一轮带上时限，被砍掉的必然是它们。
#:
#: 陈旧与缺口的代价不对等：陈旧是「值旧了」，缺口是「这一列根本没有值」——下游
#: 拿不到值会当成「没有」，比拿到旧值危险。故给缺口留四分之一名额。
GAP_FLOOR_SHARE = 0.25


@dataclass(frozen=True)
class Candidates:
    """一轮的候选集。四张表都是 `current` 的列，便于调用方直接取 `sha` / `downloads`。

    `picked` 已按下载量降序、已截断；`retried` / `stale` / `gap` 是未截断的明细，
    供体检与摘要报数。`deferred` 是被名额挡下的总数（三类合计）——「排了但没排完」
    必须说出来，否则下一轮看着一切正常。
    """

    picked: pl.DataFrame
    stale: pl.DataFrame
    gap: pl.DataFrame
    retried: pl.DataFrame
    deferred: int = 0


def refresh_candidates(
    current: pl.DataFrame,
    existing: pl.DataFrame,
    policy: EnrichPolicy,
    *,
    budget: int | None = None,
    gap_budget: int | None = None,
    retry: frozenset[str] = frozenset(),
) -> Candidates:
    """算出这一轮该抓谁。

    `budget` 为 None 表示陈旧全取（链上的 `--changed-all`），否则是**总数**上限；
    `gap_budget` 为 None 表示缺口不设上限（体检要真实欠账，不要排期后的数）。

    `retry` 是「这一轮显式要求重试的结论状态」——`--retry-unavailable` 传
    `{"unavailable"}`，`--refresh-truncated` 传 `{"ok_partial"}`。它们不是缺口
    （本来不会被选中），故单列一档、排在陈旧之前：用户点名的先办。
    传进来的状态会被 `resolved_states` 收窄——缺口状态不该走这条路，否则同一行
    会既算重试又算缺口，重复请求、口径也对不上。
    """
    empty = current.head(0)
    if current.height == 0:
        return Candidates(picked=empty, stale=empty, gap=empty, retried=empty)

    observed = _observations(existing, policy)
    retried = _ranked(_retried(current, observed, retry & policy.resolved_states))
    stale = _ranked(_stale(current, observed, policy))
    gap = _ranked(_gap(current, observed, policy))

    # 「名额」是总请求数：点名的重试先吃，其次陈旧，最后才是缺口。
    picked_retried = retried if budget is None else retried.head(budget)
    room = None if budget is None else max(0, budget - picked_retried.height)
    # 缺口保底：名额紧张时，内容已变的库最多吃掉 `1 - GAP_FLOOR_SHARE`。
    # 保底只约束「陈旧能吃多少」，不改变「陈旧先于缺口」的次序——`--changed N`
    # 仍然是「先补陈旧」，只是不许把缺口饿到零（理由见 `GAP_FLOOR_SHARE`）。
    floor = 0
    if room is not None and gap.height:
        # 用「剩余名额」而不是总名额：点名的重试已经先吃掉一部分，保底不该重复计算。
        floor = min(gap.height, max(1, int(room * GAP_FLOOR_SHARE)))
    stale_room = None if room is None else max(0, room - floor)
    picked_stale = stale if stale_room is None else stale.head(stale_room)
    room = None if room is None else max(0, room - picked_stale.height)
    if gap_budget is None:
        limit = room
    elif room is None:
        limit = gap_budget
    else:
        limit = min(gap_budget, room)
    picked_gap = gap if limit is None else gap.head(limit)

    parts = [frame for frame in (picked_retried, picked_stale, picked_gap) if frame.height]
    picked = _ranked(pl.concat(parts)) if parts else empty
    total = retried.height + stale.height + gap.height

    return Candidates(
        picked=picked,
        stale=stale,
        gap=gap,
        retried=retried,
        deferred=total - picked.height,
    )


def _observations(existing: pl.DataFrame, policy: EnrichPolicy) -> pl.DataFrame | None:
    """把富化表压成「id → 状态 + 证据」两列，并去掉重复 id。

    必须去重：`existing` 常是「正式表 + 残留分片」拼起来的，同一个 id 会出现两次。
    不去重的话陈旧 join 会把同一个库复制成两行、同一个请求发两次。保留最后一行——
    分片里的行更新，正是它让这个库不再陈旧。
    """
    if existing.height == 0 or "status" not in existing.columns:
        return None
    keep = existing.unique(subset=["id"], keep="last")
    columns = [pl.col("id"), pl.col("status").alias("_status")]
    if policy.evidence == SHA:
        evidence = (
            pl.col("source_sha") if "source_sha" in keep.columns else pl.lit(None, dtype=pl.Utf8)
        )
    else:
        fetched = (
            pl.col("fetched_at") if "fetched_at" in keep.columns else pl.lit(None, dtype=TIMESTAMP)
        )
        # 历史行没有 `fetched_at`：回退成快照日零点，而不是跳过——跳过会让那批行
        # 永远判不出陈旧。代价是第一轮把「最后改动日 == 抓取日」的库补抓一次。
        snapshot = (
            pl.col("snapshot_date").cast(pl.Datetime("us", "UTC"))
            if "snapshot_date" in keep.columns
            else pl.lit(None, dtype=TIMESTAMP)
        )
        evidence = pl.coalesce([fetched, snapshot])
    columns.append(evidence.alias("_evidence"))
    # 旧表没有「不完整」那一列时照旧判，不许因此把整表当成不完整。
    partial = policy.partial
    mark = partial.column if partial is not None and partial.column in keep.columns else None
    if mark is not None:
        columns.append(pl.col(mark))
    observed = keep.select(columns)
    if partial is not None and mark is not None:
        observed = observed.with_columns(
            pl.when(pl.col(mark).fill_null(False))
            .then(pl.lit(partial.state))
            .otherwise(pl.col("_status"))
            .alias("_status")
        )
    # 收窄成「id → 状态 + 证据」三列：标记列用完即弃，别让它漏进下游的 join。
    return observed.select("id", "_status", "_evidence")


def _stale(
    current: pl.DataFrame, observed: pl.DataFrame | None, policy: EnrichPolicy
) -> pl.DataFrame:
    """有结论、但结论对应的内容已经变了。"""
    empty = current.head(0)
    if observed is None or policy.evidence == NONE:
        return empty
    if policy.evidence == SHA:
        if "sha" not in current.columns:
            return empty
        # 旧行没有 `source_sha`（加列之前抓的）一律算陈旧：无从证明新鲜。
        changed = pl.col("_evidence").is_null() | (pl.col("_evidence") != pl.col("sha"))
    else:
        if "last_modified" not in current.columns:
            return empty
        # 两侧都取真时刻。只比日期会留下盲区：库在「被抓取的那一天」又改一次时，
        # 两侧日期恒相等、`>` 永不成立，而该行只有判据成立才会被重抓——永久停在旧值。
        changed = pl.col("last_modified") > pl.col("_evidence")
    fresh = pl.col("_status").is_in(sorted(policy.fresh_states))
    joined = current.join(observed, on="id", how="left")
    return joined.filter(fresh & changed).select(current.columns)


def _retried(
    current: pl.DataFrame, observed: pl.DataFrame | None, states: frozenset[str]
) -> pl.DataFrame:
    """显式点名重试的结论行：`--retry-unavailable` / `--refresh-truncated`。

    它们本来已被判成「有结论」，常规候选里不会出现；不单独挑出来，那两个开关在
    候选集化之后就变成了空转——命令照常成功，请求一个没发。
    """
    if not states or observed is None:
        return current.head(0)
    wanted = observed.filter(pl.col("_status").is_in(sorted(states))).select("id")
    if wanted.height == 0:
        return current.head(0)
    return current.join(wanted, on="id", how="semi")


def _gap(
    current: pl.DataFrame, observed: pl.DataFrame | None, policy: EnrichPolicy
) -> pl.DataFrame:
    """没有可用结论：从没抓过，或上次是 `error`。

    anti join 而非 `is_in`：`existing` 是百万行，collect 成 set 再查会慢一个量级。
    """
    if observed is None:
        return current
    resolved = observed.filter(pl.col("_status").is_in(sorted(policy.resolved_states))).select("id")
    if resolved.height == 0:
        return current
    return current.join(resolved, on="id", how="anti")


def _ranked(frame: pl.DataFrame) -> pl.DataFrame:
    """按下载量降序：中断时先把头部抓完。没有下载量列（单测的窄表）就原序。"""
    if frame.height <= 1 or "downloads" not in frame.columns:
        return frame
    return frame.sort("downloads", descending=True, nulls_last=True)
