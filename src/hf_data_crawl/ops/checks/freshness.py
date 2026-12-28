"""`freshness` 体检域。

从 doctor.py 拆出的检查域；判定逻辑与阈值保持原样。
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

import polars as pl

from ...acquire.candidates import README_POLICY, SIZE_POLICY, refresh_candidates
from ...acquire.files import partial_count
from ...delivery.fields import (
    COLUMN_TYPES,
    DEFAULT_COLUMNS,
    contract_errors,
    type_family,
)
from ...delivery.wide import export_path
from ...platform.runs import COLLECT_SETTLED_REASONS, FULL_SCAN, run_time
from ...platform.tables import table
from ..check_context import RunContext
from ..check_thresholds import (
    ACTIVE_DAYS,
    ARTIFACT_MAX_AGE_DAYS,
    CARD_BEHIND_ALERT_SHARE,
    COLLECT_MAX_AGE,
    ENRICH_LAG_DAYS,
    ENRICH_LAG_FLOOR,
    FIELD_SWEEP_SHARE,
    README_MAX_AGE_DAYS,
    RECONCILE_MAX_AGE,
    STALENESS_ALERT_DAYS,
    TABLE_MAX_AGE_DAYS,
)
from ..finding import Finding
from .common import (
    covered_count,
    format_share,
    freshness,
    last_sweep_date,
    readme_fields_behind,
    scan_frame,
)


def collect_freshness(ctx: RunContext) -> Finding:
    return freshness(
        ctx.runs, ctx.now, "collect", COLLECT_SETTLED_REASONS, COLLECT_MAX_AGE, "日增量采集"
    )


def reconcile_freshness(ctx: RunContext) -> Finding:
    return freshness(ctx.runs, ctx.now, "reconcile", FULL_SCAN, RECONCILE_MAX_AGE, "全量对账")


def catalog_staleness(ctx: RunContext) -> Finding:
    """底库有多旧：按 `last_seen_at` 算行龄。

    为什么不能只看「全量对账几天前跑成功过」：那条只说明任务跑没跑，不说明库里
    每行是哪天的值。日增量按 `lastModified` 走，实测一天只覆盖约 6%——一个两年
    没更新的库永远不会进入增量范围，它的 downloads 却每天都在变。长尾全靠全量
    对账刷新；对账连着几天没成时，运行记录仍可能是「成功」，而底库已经在拿几天
    前的值充数。这里直接量行龄，不猜。
    """
    today = ctx.today
    frame = ctx.current
    if frame.height == 0:
        return Finding(True, "底库新鲜度：current 为空")

    ages = (
        frame.select(
            (pl.lit(today) - pl.col("last_seen_at").dt.date()).dt.total_days().alias("age")
        )
        .get_column("age")
        .drop_nulls()
    )
    if ages.len() == 0:
        return Finding(True, "底库新鲜度：current 没有 last_seen_at，无法判断")

    p50 = int(ages.quantile(0.5, interpolation="nearest") or 0)
    p95 = int(ages.quantile(0.95, interpolation="nearest") or 0)
    # max() 的类型标注是宽联合（date/timedelta 都可能），先收窄再取整。
    oldest_value = ages.max()
    oldest = int(oldest_value) if isinstance(oldest_value, int | float) else 0
    text = f"底库新鲜度：中位 {p50} 天 · P95 {p95} 天 · 最旧 {oldest} 天"
    if p95 > STALENESS_ALERT_DAYS:
        return Finding(
            True,
            f"{text}（P95 超过 {STALENESS_ALERT_DAYS} 天：全量对账已多日未跑成，底库在拿旧值充数）",
        )
    return Finding(False, text)


def artifact_freshness(ctx: RunContext) -> Finding:
    """富化表与导出物有没有跟上底库。

    为什么单独查：这些文件**都不跟着派生自动更新**。导出物只在跑 `export-wide`
    时刷新——2026-11-08 实测：对账在 04:11 把底库刷到 1,123,235 行，而导出仍是
    前夜 02:33 的 1,123,090 行，差 145 行且没有任何提示；`carddata` 只在 `enrich`
    或 `build` 时重算；`size` / `files` 来自外部接口，重建时刻意保留。它们旧了
    不报错，查询照常返回，只是拿的是旧快照。

    判据分两档，因为两类东西的「应该全」不同：

    - **导出物必须与底库逐 id 一致**。它是给人做分析的宽表，缺一行就可能得出
      相反的结论，所以差集非空即告警。
    - **富化表只报覆盖与最新日期，不因覆盖不全告警**。长尾本来就没补过（按下载量
      取头部是设计），但「整张表超过 `ARTIFACT_MAX_AGE_DAYS` 没动过」是真停了。
    """
    store, today = ctx.store, ctx.today
    current = ctx.current
    if current.height == 0:
        return Finding(True, "产物新鲜度：current 为空，无法比对")
    current_ids = set(ctx.current_ids)
    problems: list[str] = []
    notes: list[str] = []

    export = export_path(store)
    if not export.exists():
        problems.append("宽表导出不存在，跑 export-wide")
    else:
        exported_frame = scan_frame(export, ["id"])
        if exported_frame is None:
            problems.append("宽表导出读取失败，跑 export-wide 重建")
        else:
            exported = set(exported_frame["id"].to_list())
            missing = len(current_ids - exported)
            surplus = len(exported - current_ids)
            if missing or surplus:
                problems.append(f"宽表导出落后：缺 {missing} 行、多 {surplus} 行（跑 export-wide）")
            else:
                notes.append(f"导出与底库一致（{len(exported)} 行）")

            # 列集勾稽：这份文件是「默认交付字段」的物化，列被手改或仍是旧版
            # 72 列时，查询交付按新契约投列、文件却按旧口径，两者就漂移了。
            schema = pl.scan_parquet(export.as_posix()).collect_schema()
            columns = tuple(schema.names())
            # 列名对了还不够：类型族变了（`tags` 从 VARCHAR 改回 LIST 那种）说明
            # 这份导出是按旧口径写的，同一个列名在两边给出不同的值语义。
            wrong_types = [
                (name, type_family(schema[name]), COLUMN_TYPES[name])
                for name in DEFAULT_COLUMNS
                if name in schema
                and COLUMN_TYPES.get(name) not in (None, type_family(schema[name]))
                and type_family(schema[name]) != "unknown"
            ]
            if columns != DEFAULT_COLUMNS:
                problems.append(
                    f"宽表导出列集与默认交付契约不一致（{len(columns)} vs "
                    f"{len(DEFAULT_COLUMNS)} 列），跑 export-wide 重建"
                )
            elif wrong_types:
                problems.append(
                    f"宽表导出列类型与默认交付契约不一致（列名、实际族、契约族）："
                    f"{wrong_types}，跑 export-wide 重建"
                )
            else:
                notes.append(f"导出列集与默认交付契约一致（{len(columns)} 列）")
        issues = contract_errors()
        if issues:
            problems.append(f"默认交付字段契约不自洽：{'；'.join(issues)}")

    for name, label in (("carddata", "卡片"), ("size", "规模"), ("files", "文件清单")):
        spec = table(name)
        if not any(store.root.glob(spec.glob())):
            notes.append(f"{label}未生成")
            continue
        frame = scan_frame(f"{store.root.as_posix()}/{spec.glob()}", ["id", "snapshot_date"])
        if frame is None or frame.height == 0:
            notes.append(f"{label}读取失败")
            continue
        covered = covered_count(frame, current_ids)
        share_note = format_share(covered / len(current_ids))
        newest = frame["snapshot_date"].max()
        # `Series.max()` 的类型标注是宽联合（date / bytes / …），先收窄再用。
        if not isinstance(newest, date):
            notes.append(f"{label}覆盖 {share_note}（日期缺失）")
            continue
        notes.append(f"{label}覆盖 {share_note}（最新 {newest}）")
        limit_days = TABLE_MAX_AGE_DAYS.get(name, ARTIFACT_MAX_AGE_DAYS)
        age_days = (today - newest).days
        if age_days > limit_days:
            problems.append(
                f"{label}表已 {age_days} 天没更新（最新 {newest}），"
                f"检查 enrich / fetch-sizes / fetch-files 是否还在跑"
            )

    if problems:
        return Finding(True, "产物新鲜度：" + "；".join(problems))
    return Finding(False, "产物新鲜度：" + "；".join(notes))


def field_freshness(ctx: RunContext) -> Finding:
    """按字段类别报「新不新」，而不是笼统说「数据新鲜」。

    三类字段的刷新机制不同，揉成一个指标必然误导：

    - **列表字段**（标识、描述、下载量、标签…）：`reconcile` 每轮按 `createdAt`
      把全站翻完并落 raw，故每个周期内全库都该被「见过」一次。判据是「最近一轮
      成功对账覆盖了多少行」——**不能拿日历上的「今天」当尺子**：链条每天 03:10
      才跑，零点到那时之间查一次，全库都还是昨天的日期，会天天误报全红（这正是
      2026-11-15 01:40 实测踩到的）。以最近一次成功对账为基准，既没有这段空窗，
      也能照样逮住「扫到一半就收工」。
    - **卡片字段**：跟着 `lastModified` 变化集抓，覆盖率天然受上游限制——
      2026-11-14 抽 30 个「无卡」库直问 HF，30 个上游同样没有 `cardData`，
      故 68% 是上游分布，不是我们的缺口。真正该盯的是「有卡库的凭证是否
      与当前 sha 一致」，那由 `card_provenance` 负责，此处只报覆盖。
    - **规模字段**：`fetch-sizes` 的跳过判据只能表达「问过没」，表达不了
      「问过之后它变了没有」。`--changed` 按 `lastModified > snapshot_date`
      重取，这里报还剩多少没跟上、最老的一批停在哪天。**「有行」与「有值」必须
      分开报**：`unavailable`（上游没做 parquet 转换）也占一行，但它的行数、
      字节全是空——2026-11-18 实测两者差 25 个百分点（99.2% vs 73.8%），
      只报前者会让读的人以为行数基本齐全，而实际四分之一是空的。
    """
    runs = ctx.runs
    current = ctx.current
    if current.height == 0:
        return Finding(True, "字段新鲜度：current 为空，无法判定")

    sweep = last_sweep_date(runs)
    if sweep is None:
        return Finding(True, "字段新鲜度：还没有成功的全量对账，无法判定列表字段")
    seen = current.filter(pl.col("last_seen_at") >= sweep).height
    share = seen / current.height

    current_ids = set(ctx.current_ids)
    total = len(current_ids)

    cards = ctx.frame("carddata")
    covered = covered_count(cards, current_ids)
    sizes = ctx.frame("size")
    covered_sizes = covered_count(sizes, current_ids)
    # 「有行」≠「有值」：`unavailable` 行也占一行，但 num_rows 与字节全是空。
    # 两者相差 25 个百分点（2026-11-18：99.2% vs 73.8%），只报前者等于虚报。
    covered_rows = covered_count(
        sizes.filter((pl.col("status") == "ok") & pl.col("num_rows").is_not_null()),
        current_ids,
    )
    # 直接调 `fetch-sizes --changed` 用的那个函数，不在这里复刻一份：复制品与原件
    # 分居两个切片，改了一边不会报错、不会变红，只会静默漂移。原先这里有一份逐字
    # 抄来的 join——「同一判据三处实现」的中间那一份，正是最容易被改坏的那一份。
    stale = refresh_candidates(current, sizes, SIZE_POLICY).stale.height
    newest_size: date | None = None
    if sizes.height:
        newest_size = sizes.select(pl.col("snapshot_date").max()).item()

    text = (
        f"字段新鲜度：列表字段最近一轮（{sweep}）覆盖 {share:.1%}（{seen}/{current.height}）"
        f" · 卡片覆盖 {format_share(covered / total)}（上游卡片本就不全）"
        f" · 规模 有行 {format_share(covered_sizes / total)}"
        f" / 有值 {format_share(covered_rows / total)}（未做 parquet 转换的不计）"
        f"、最新 {newest_size or '无'}"
        f" · 规模待重取 {stale} 个"
    )
    if share < FIELD_SWEEP_SHARE:
        return Finding(
            True,
            text + f"；最近一轮覆盖不足 {FIELD_SWEEP_SHARE:.0%}，那轮全站扫描没扫完",
        )
    return Finding(False, text)


def card_provenance(ctx: RunContext) -> Finding:
    """卡片落后于仓库多少：拿 `carddata.source_sha` 对 `current.sha`。

    为什么要有这一项：卡片是「仓库里 README 的渲染结果」，仓库一变它就旧了。
    此前没有任何列记「这张卡抓自哪一版」，于是「卡片陈旧」只能靠感觉——`snapshot_date`
    只说抓取时间，不说内容对应哪一版，一个 2025 年抓的卡和昨天抓的卡看起来一样新鲜。

    判据只看**活跃库**（最近 `ACTIVE_DAYS` 天被观测到）：长尾几百万年不动的库，
    卡片本来就该保持原样，把它们算进来会让比例永远难看。活跃库是日增量真正扫过的
    那批，也正是 `collect --cards` 该覆盖的那批；它们对不上，说明那趟没跑。

    历史行 `source_sha` 为空（加列之前抓的），单独计数、不计入落后比例：空值是
    「没记账」，不是「记错了」，混在一起会把补记和漏抓说成同一件事。
    """
    store, today = ctx.store, ctx.today
    pattern = f"{store.root.as_posix()}/{table('carddata').glob()}"
    # 旧表没有 source_sha 列（加列之前抓的），直接按两列 select 会整表读不出来，
    # 那会被误读成「没有卡片」。先看列名，缺了就补一列空值——空值是「没记账」。
    try:
        names = pl.scan_parquet(pattern).collect_schema().names()
    except (OSError, pl.exceptions.PolarsError):
        return Finding(False, "卡片凭证：尚无卡片表，无从对照")
    columns = ["id", "source_sha"] if "source_sha" in names else ["id"]
    card_frame = scan_frame(pattern, columns)
    if card_frame is None or card_frame.height == 0:
        return Finding(False, "卡片凭证：尚无卡片表，无从对照")
    if "source_sha" not in card_frame.columns:
        card_frame = card_frame.with_columns(pl.lit(None, dtype=pl.Utf8).alias("source_sha"))

    # 从上下文里取，不重读：同一份 current 在一次体检里只该读一遍。
    current = ctx.current.select("id", "sha", "last_seen_at")
    if current.height == 0:
        return Finding(True, "卡片凭证：current 读取失败，无法对照")

    active = current.filter(
        (pl.lit(today) - pl.col("last_seen_at").dt.date()).dt.total_days() <= ACTIVE_DAYS
    )
    joined = card_frame.join(active, on="id", how="inner", suffix="_now")
    if joined.height == 0:
        return Finding(False, "卡片凭证：最近没有活跃库，无从对照")

    recorded = joined.filter(pl.col("source_sha").is_not_null() & (pl.col("source_sha") != ""))
    blank = joined.height - recorded.height
    if recorded.height == 0:
        return Finding(
            True,
            f"卡片凭证：活跃库 {joined.height} 个全无 source_sha（均为加列之前抓的），"
            "跑一次 enrich 或 collect --cards 即可补记",
        )

    behind = recorded.filter(pl.col("source_sha") != pl.col("sha")).height
    share = behind / recorded.height * 100
    tail = f"，另有 {blank} 个无凭证" if blank else ""
    if share > CARD_BEHIND_ALERT_SHARE:
        return Finding(
            True,
            f"卡片凭证：活跃库中 {behind}/{recorded.height}（{share:.0f}%）的卡片落后于"
            f"仓库当前 sha{tail}；检查 collect --cards 是否在跑",
        )
    return Finding(
        False,
        f"卡片凭证：活跃库中 {recorded.height - behind}/{recorded.height}"
        f"（{(1 - behind / recorded.height) * 100:.0f}%）与当前 sha 一致{tail}",
    )


def readme_freshness(ctx: RunContext) -> Finding:
    """README 全文有没有人管：抽过侧栏字段的那份资产会悄悄变旧。

    为什么单列一项：`readme` 与 `readme_fields` 是两次人工触发的产物（全量约 21 小时、
    抽字段约 6 分钟），**不属于任何一条链**。不盯它，就会出现「体检全 ok，而 2.8 GB
    正文已经三周没动」——库里没有任何一处读数会变红，因为没有一处看它。

    判据取「最近一次刷新时刻」，两处取较大者：

    - 表里 `snapshot_date` 的最大值——真写过数据；
    - 最近一次成功的 `fetch-readme` 运行——`--changed` 若找不到陈旧会提前返回、**不写行**，
      只查数据会把它误报成「没刷新」。

    只查数据会误报，只查运行记录会漏报（跑成功但一条没抓），故两者取大。

    另外报四个计数：`陈旧`（commit 已变的库，该重取的量）、`缺口`（没抓过或上次
    `error`）、`侧栏落后`（正文已换版而字段没重抽）、`最近刷新`。它们只在两次刷新
    之间自然增长，不单独判红——判红看的是「多久没刷新」这一件事；`侧栏落后` 长期
    不降，则说明保鲜任务只跑了第一步（`fetch-readme`）而漏了第二步（`parse-readme`）。

    陈旧与缺口都调 `candidates.refresh_candidates`，不在这里另写一份：`error` 行此前
    正是两头不落地（陈旧只挑 `ok`/`absent`，无记录只数没有行的），从两个计数里都消失。

    **没有 readme 表不算故障**：它与 `carddata` 同为富化产物，日常链不生成它，
    全新安装或刻意不抓都该是绿的。缺表时只报「未抓过」，把红留给「抓过、但没人管了」。
    """
    store = ctx.store
    pattern = f"{store.root.as_posix()}/{table('readme').glob()}"
    try:
        names = pl.scan_parquet(pattern).collect_schema().names()
    except (OSError, pl.exceptions.PolarsError):
        return Finding(False, "README 全文：尚无 readme 表（未抓过，不判新旧）")
    if "snapshot_date" not in names:
        return Finding(True, "README 全文：表里没有 snapshot_date，无法判断新旧")

    frame = scan_frame(pattern, ["id", "source_sha", "status", "snapshot_date"])
    if frame is None or frame.height == 0:
        return Finding(False, "README 全文：表为空（未抓过，不判新旧）")

    last_run: datetime | None = None
    for item in ctx.runs:
        if item.get("command") != "fetch-readme" or item.get("status") != "success":
            continue
        finished = run_time(item.get("finished_at"))
        if finished is not None and (last_run is None or finished > last_run):
            last_run = finished

    written = frame["snapshot_date"].max()
    marks: list[datetime] = []
    if isinstance(written, datetime):
        marks.append(written)
    elif isinstance(written, date):
        marks.append(datetime.combine(written, time.min))
    if last_run is not None:
        marks.append(last_run)
    if not marks:
        return Finding(True, "README 全文：既无写入日期也无成功记录，无法判断新旧")

    refreshed = max(marks)
    age_days = (ctx.now - refreshed).days
    # 第三处「判据复制」也在这一项里：原先自己算陈旧、自己数「无记录」，与抓取端
    # 各写一份，于是 `error` 行既不在这里出现、也不在抓取候选里，永久隐形。
    found = refresh_candidates(ctx.current, frame, README_POLICY)
    behind = readme_fields_behind(store, frame)
    counts = (
        f"陈旧 {found.stale.height:,} · 缺口 {found.gap.height:,} · "
        f"侧栏落后 {behind:,} · 最近刷新 {refreshed:%Y-%m-%d}"
    )

    if age_days > README_MAX_AGE_DAYS:
        return Finding(
            True,
            f"README 全文：已 {age_days} 天没有刷新（{counts}）；"
            "跑 fetch-readme --changed-all，或确认 hf-refresh 的 readme 步骤有没有跑成",
        )
    return Finding(False, f"README 全文：正常（{age_days} 天前刷新，{counts}）")


def enrich_lag(ctx: RunContext) -> Finding:
    """富化资产跟上了没有：看「该刷的刷了没」，不看「最近抓过没」。

    2026-11-21 的教训。11-20 夜里那条链把 `sizes` / `readme` 判成「今天已完成」
    （依据是当天凌晨用 11-19 底库跑的那一次），实测 readme 落后 5,416 个、size
    落后 6,731 个，而体检 **30 项全 ok**：

    - `readme_freshness` 看「表里最新快照日」，凌晨刚写过 6,029 行，于是
      「几天没刷新」永远是 0；
    - `field_freshness` 报「规模有行 99.8%」，把 29 万个 `unavailable` 也算覆盖。

    两者答的都是「最近有没有抓」，不是「该抓的抓到了没有」，所以整层落后照样全绿。
    这一条补的是后者：直接用抓取端**同一个函数**（`candidates.refresh_candidates`，
    策略由 `README_POLICY` / `SIZE_POLICY` 声明）算「陈旧」与「缺口」的在架库，
    只留超过 `ENRICH_LAG_DAYS` 天的，合计过 `ENRICH_LAG_FLOOR` 才报——口径与
    `fetch-readme` / `fetch-sizes` 完全一致，体检说「该刷」的就是下一轮真会去刷的那批。

    宽限是给新库的：每天新增上千个库，它们明天才排到，今天没抓不算出问题。
    """
    current = ctx.current
    if current.height == 0:
        return Finding(True, "富化滞后：current 为空，无法判定")
    live = current.filter(pl.col("status") == "active")
    if live.height == 0:
        return Finding(False, "富化滞后：没有在架库")

    cutoff = ctx.now.date() - timedelta(days=ENRICH_LAG_DAYS)
    over = 0
    notes: list[str] = []
    for label, policy in (("README", README_POLICY), ("规模", SIZE_POLICY)):
        frame = ctx.frame(policy.table)
        if frame.height == 0:
            notes.append(f"{label} 未抓过")
            continue
        # 判据直接调抓取端那一个函数（`candidates.refresh_candidates`），不在这里
        # 复刻「什么算陈旧/缺口」：口径分叉过一次（体检全绿、抓取却在漏）。
        # 不设名额：体检要的是真实欠账，不是「今天排了多少」。
        found = refresh_candidates(live, frame, policy)
        aged = 0
        if found.stale.height:
            # 陈旧明细是 `live` 的列，抓取时刻要回到富化表里取。
            aged = (
                found.stale.select("id")
                .join(frame.select("id", "snapshot_date"), on="id", how="inner")
                .filter(pl.col("snapshot_date") < cutoff)
                .height
            )
        # 缺口按「出生已过宽限期」筛：昨天刚出现的库今天还没抓是正常的。
        missing = found.gap.filter(pl.col("created_at").dt.date() <= cutoff).height
        over += aged + missing
        notes.append(f"{label} 陈旧 {aged:,} · 缺口 {missing:,}")

    detail = " · ".join(notes)
    if over >= ENRICH_LAG_FLOOR:
        return Finding(
            True,
            f"富化滞后：{detail}；合计 {over:,} 个在架库的富化数据已过期超过 "
            f"{ENRICH_LAG_DAYS} 天。跑 fetch-sizes --changed-all 与 "
            "fetch-readme --changed-all（再 parse-readme），并确认链上这两步真的跑成了",
        )
    return Finding(
        False,
        f"富化滞后：{detail}，合计 {over:,} 个（阈值 {ENRICH_LAG_FLOOR:,}）",
    )


def files_partial(ctx: RunContext) -> Finding:
    """文件清单有多少只是下限：`truncated` 的行，四个读数字段都不是真值。

    只报数、不判红。补全曾经要逐库翻完 tree（`--refresh-truncated --max-pages>1`），
    现在默认走详情端点、一次取到 10 万条，`truncated` 只剩「撞到 10 万上限」这一种
    ——那类库重抓也是同样的结论。而 `fetch-files` 按需跑、不在链上，判红等于给一个
    没人天天跑的任务常年挂红点。这一项的价值是「别把下限当真相」：`file_count` /
    `total_bytes` / `formats` / `has_readme` 在截断行上只是那一页（或前十万条）的统计。
    """
    frame = ctx.frame("files")
    if frame.height == 0:
        return Finding(False, "文件清单：未抓过（按需命令，不判红）")
    partial = partial_count(frame)
    text = (
        f"文件清单：{frame.height:,} 个库，其中 {partial:,} 个的清单只是下限"
        "（`truncated`，四个读数都是下限）"
    )
    if partial:
        text += "；补全用 fetch-files --refresh-truncated（详情一次取到 10 万条）"
    return Finding(False, text)


def labeled_export_freshness(ctx: RunContext) -> Finding:
    """8label 伴随导出 `datasets_labeled.parquet` 有没有跟上底库与 `labels` 表。

    只在 `labels` 表存在时检查（尚未导入打标结果的环境不告警）。三条勾稽：
    列集等于 `LABELS_SCHEMA`；行集与 `datasets.parquet` 逐 id 一致；
    已打标行数不少于「labels 表 ∩ 底库 id」——少了就是 `label-new` 之后没重跑
    `export-labeled`。未打标行数只报数、不判红：补打是每日逐步做的。
    """
    from ...delivery.labeling import labeled_export_path
    from ...platform.tables import LABELS_SCHEMA

    store = ctx.store
    if not store.has("labels"):
        return Finding(False, "8label 伴随导出：尚未导入 labels 表（未启用）")
    path = labeled_export_path(store)
    if not path.exists():
        return Finding(True, "8label 伴随导出不存在，跑 export-labeled 重建")
    try:
        schema = tuple(pl.scan_parquet(path.as_posix()).collect_schema().names())
        frame = pl.read_parquet(path, columns=["id", "label_version"])
    except Exception:  # noqa: BLE001 - 读不出来本身就是告警
        return Finding(True, "8label 伴随导出读取失败，跑 export-labeled 重建")
    problems: list[str] = []
    if schema != tuple(LABELS_SCHEMA):
        problems.append("8label 伴随导出列集与 labels 表 schema 不一致，跑 export-labeled 重建")
    wide = export_path(store)
    if wide.exists():
        wide_ids = set(pl.read_parquet(wide, columns=["id"])["id"].to_list())
        out_ids = set(frame["id"].to_list())
        missing = len(wide_ids - out_ids)
        surplus = len(out_ids - wide_ids)
        if missing or surplus:
            problems.append(
                f"8label 伴随导出行集与 datasets.parquet 不一致（缺 {missing}、多 {surplus}），跑 export-labeled"
            )
    else:
        wide_ids = set()
    labeled = int(frame.filter(pl.col("label_version").is_not_null()).height)
    labels_ids = set(store.read("labels", columns=["id"])["id"].to_list())
    expected = len(labels_ids & wide_ids)
    if labeled < expected:
        problems.append(
            f"8label 伴随导出落后：labels 表已打标 {expected:,} 行、导出只有 {labeled:,} 行（跑 export-labeled）"
        )
    text = f"8label 伴随导出：已打标 {labeled:,} / {frame.height:,} 行"
    if problems:
        return Finding(True, f"{text}；" + "；".join(problems))
    return Finding(False, text)
