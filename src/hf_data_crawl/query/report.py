"""静态榜单页：把 Gold 查询渲染成单文件 HTML。

设计约定（2026-11-07 重构）：
- 本模块与 assets/ 下的 css/js 是源，`data/reports/dashboard.html` 只是产物；
  成品内联样式与脚本，不联网、不加载任何外部资源。
- 口径与展示必须对齐：累计榜是独立集合，不能把 30 天榜的行重排冒充。
- 概览给覆盖率而不是孤立大数；状态按 GLOSSARY 四值分开列，不笼统称「失效」。
- 增速榜给出观测区间；分布表给出占比；口径说明集中一处、默认折叠。
- 深色「数据编辑部」：暖灰墨底、单一数据色、细线表格、原生控件一并造境。
- 每个表头有 scope，每张表有 caption，空态按真实列数铺满，注入一律转义。
"""

from __future__ import annotations

import html
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import polars as pl

from ..platform.atomic import write_text
from ..platform.runs import read_runs
from .gold import DATASET_URL, GoldCatalog, share_text

_ASSETS = Path(__file__).parent / "assets"

# 样式与脚本放在 assets/ 下作为独立文件：改样式不必在 Python 字符串里找。
# 渲染时内联进单文件 HTML，成品页仍然不依赖任何外部资源。
_CSS = (_ASSETS / "report.css").read_text(encoding="utf-8")
_JS = (_ASSETS / "report.js").read_text(encoding="utf-8")


@dataclass(frozen=True)
class ReportSummary:
    path: Path
    bytes: int
    datasets: int


@dataclass(frozen=True)
class Column:
    """一列的定义。kind=share 时 alt 是第二度量的字段名。"""

    field: str
    title: str
    kind: str = "text"
    alt: str | None = None


_RANKING_COLUMNS = [
    Column("rank", "#", "rank"),
    Column("id", "数据集", "code"),
    Column("pretty_name", "正式名", "name"),
    Column("downloads", "30 天", "num"),
    Column("downloads_all_time", "累计", "num"),
    Column("likes", "点赞", "num"),
    Column("license_name", "许可证", "text"),
]
_GROWTH_COLUMNS = [
    Column("rank", "#", "rank"),
    Column("id", "数据集", "code"),
    Column("downloads_start", "起点", "num"),
    Column("downloads_now", "当前", "num"),
    Column("growth", "增量", "num"),
    Column("growth_daily", "日均", "num"),
    Column("from_date", "观测区间", "window"),
    Column("span_days", "跨度(天)", "num"),
]
_VOLUME_COLUMNS = [
    Column("rank", "#", "rank"),
    Column("id", "数据集", "code"),
    Column("num_rows", "行数", "compact"),
    Column("num_columns_max", "列数", "num"),
    Column("mem_gb", "内存(GB)", "num"),
]
_MODALITY_COLUMNS = [
    Column("rank", "#", "rank"),
    Column("modality", "模态", "text"),
    Column("datasets", "集数", "num"),
    Column("downloads", "下载", "num"),
    Column("datasets", "集数占比", "share", alt="downloads"),
]
_CATEGORY_COLUMNS = [
    Column("rank", "#", "rank"),
    Column("category", "任务类别", "text"),
    Column("datasets", "集数", "num"),
    Column("downloads", "下载", "num"),
    Column("datasets", "集数占比", "share", alt="downloads"),
]
_LICENSE_COLUMNS = [
    Column("rank", "#", "rank"),
    Column("license_name", "许可证", "text"),
    Column("datasets", "集数", "num"),
    Column("datasets", "占比", "share"),
]

_STATUS_TERMS = (
    ("active", "在架", "正常公开可见"),
    ("disappeared", "已删除", "对账未扫到，且单库探测返回 404"),
    ("restricted", "转私有", "库还在，探测返回 401；不是删除"),
    ("renamed", "已改名", "跟随 307 拿到新 id，观测史仍在"),
)


@dataclass(frozen=True)
class _Fill:
    """一份增补资产在补齐矩阵里的一行。

    `remainder` 决定「有」之外的那部分算什么：`absent` 是问过、确实没有（卡片、
    规模、README、文件清单都是全量请求过的），`pending` 是还没抓（预览是抽样，
    每隔一段时间才轮到一批）。
    给的键都是 `gold.FILL_SQL` 的列名，不在这里写数字。
    """

    label: str
    note: str
    have: str
    remainder: str = "pending"
    absent: str | None = None
    unknown: str | None = None
    unknown_label: str = "读不到"


#: 补齐矩阵的五份资产。前四条已按全库请求过（「没有」是真的没有），只有预览是抽样：
#: 每库最多 3 行，它的「有」不是覆盖率——分母相同、单位不同，写在同一张矩阵里是为了
#: 让读者一眼看出这一行的量级不能与上面几行相加或相减。
_FILL_ROWS = (
    _Fill("卡片", "card 视图的行数；长尾多数没写卡片", "card_have", remainder="absent"),
    _Fill(
        "规模",
        "datasets-server 转码失败的算「不可用」，不是「没测」",
        "size_have",
        remainder="absent",
        unknown="size_unknown",
        unknown_label="不可用",
    ),
    _Fill(
        "README",
        "正文与侧栏字段同源；门禁库读不到，不等于作者没写",
        "readme_have",
        absent="readme_absent",
        unknown="readme_unknown",
        unknown_label="门禁",
    ),
    _Fill(
        "文件清单",
        "单库详情一次拿全；标 truncated 的清单只是下限（大库撞条目上限）",
        "files_have",
        remainder="absent",
    ),
    _Fill("预览", "抽样：每库最多 3 行，不是覆盖率（单位不同，别与上面几行相加）", "preview_have"),
)


@dataclass(frozen=True)
class Edition:
    """这一版是什么时候、由哪一轮刷新链生成的。"""

    generated_at: str
    chain: str
    detail: str


def _edition(store: Any) -> Edition:
    """本版生成时刻 + 最近一轮完整刷新链的结论。

    榜单页在链的尾部生成（parse → export → report），所以它报的是**上一轮**整链的
    结果，而不是自己这一轮——说清这一点，比假装知道更省事。

    手工 `--only` 补跑的局部链不算「一轮」：那种记录的每一步都标着「不在 --only
    里」，报成「5/15 步」会让读者以为链退化了。找不到完整记录就直说没有。

    退出码非 0 不等于「没跑成」：`doctor` 有告警就用 1 退出，而摄入步骤被 429
    中止也是 1。报头写「成功几步」，页脚才点名哪几步返回非 0——两处各自够用。
    """
    generated = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M")
    chain = "刷新链：无完整记录"
    detail = "刷新链：尚无完整一轮的记录"
    for record in reversed(read_runs(store)):
        if record.get("command") != "refresh":
            continue
        payload = record.get("payload") or {}
        steps = payload.get("steps") or []
        if not steps or any("不在 --only" in str(step.get("note", "")) for step in steps):
            continue
        ok = sum(1 for step in steps if step.get("code") == 0)
        total = len(steps)
        seconds = float(payload.get("elapsed_seconds") or 0)
        spent = f"{seconds:.0f} 秒" if seconds < 60 else f"{round(seconds / 60)} 分"
        failed = [str(name) for name in (payload.get("failed") or [])]
        if failed:
            chain = f"上一轮链 {ok}/{total} 步成功"
            detail = (
                f"上一轮刷新链 {total} 步中 {ok} 步成功，"
                f"{'、'.join(failed)} 返回非 0（耗时 {spent}）"
            )
        else:
            chain = f"上一轮链 {total}/{total} 步 · {spent}"
            detail = f"上一轮刷新链 {total} 步全部成功，耗时 {spent}"
        break
    return Edition(generated, chain, detail)


def _esc(value: object) -> str:
    return html.escape("" if value is None else str(value), quote=True)


def _as_number(value: object) -> float:
    """把 DuckDB 可能给回的 Decimal / Int128 折成 float，只用于占比与排序键。

    展示仍走 `_num`，保留原始精度；这里只做相对大小的比较。
    """
    if isinstance(value, (int, float, Decimal)):
        return float(value)
    return 0.0


def _num(value: object) -> str:
    """数字列统一千分位。

    `sum(downloads)` 经 DuckDB → polars 常是 Decimal，早先只认 int/float，
    于是分布表里出现 `119773807` 这种裸数字——不是缺样式，是缺类型分支。
    """
    if value is None:
        return "—"
    if isinstance(value, (int, float, Decimal)):
        return f"{value:,.0f}"
    return _esc(value)


def _compact(value: object) -> str:
    """大数字压成 T/B/M，附完整值供悬停查看。"""
    if not isinstance(value, (int, float, Decimal)):
        return "—" if value is None else _esc(value)
    exact = f"{value:,.0f}"
    number = float(value)
    for unit, scale in (("T", 1e12), ("B", 1e9), ("M", 1e6), ("K", 1e3)):
        if abs(number) >= scale:
            return f'<span title="{exact}">{number / scale:.2f}{unit}</span>'
    return exact


def _pct(value: object, total: float) -> float:
    if total <= 0:
        return 0.0
    return max(0.0, min(100.0, _as_number(value) / total * 100))


def _window(record: dict[str, Any]) -> str:
    """把 SQL 已给出的 from_date / to_date 显示出来，而不是只给跨度天数。"""
    start, end = record.get("from_date"), record.get("to_date")
    if start is None or end is None:
        return "—"
    return f"{str(start)[5:]} → {str(end)[5:]}"


def _head_cell(index: int, col: Column, measurable: bool) -> str:
    if col.kind == "rank":
        return '<th scope="col" class="rank-col"><span class="sr">序号</span>#</th>'
    if col.kind == "share":
        label0 = "集数占比" if measurable else "占比"
        label1 = "下载占比" if measurable else "占比"
        return (
            f'<th scope="col" class="share-col" data-sort="num" data-col="{index}"'
            f' aria-sort="none" data-label0="{_esc(label0)}" data-label1="{_esc(label1)}">'
            f"{_esc(label0)}</th>"
        )
    numeric = col.kind in ("num", "compact")
    cls = ' class="num"' if numeric else ""
    kind = "num" if numeric else "text"
    return (
        f'<th scope="col"{cls} data-sort="{kind}" data-col="{index}" aria-sort="none">'
        f"{_esc(col.title)}</th>"
    )


def _share_cell(record: dict[str, Any], col: Column, totals: dict[str, float]) -> str:
    alt = col.alt or col.field
    v0, v1 = _as_number(record.get(col.field)), _as_number(record.get(alt))
    p0, p1 = _pct(v0, totals.get(col.field, 0.0)), _pct(v1, totals.get(alt, 0.0))
    return (
        f'<td class="share" data-v0="{v0:.0f}" data-v1="{v1:.0f}"'
        f' data-p0="{p0:.2f}" data-p1="{p1:.2f}" style="--w:{p0:.2f}%">'
        f'<i class="bar"></i><span class="share-num">{p0:.1f}%</span></td>'
    )


def _cell(record: dict[str, Any], col: Column, value: object, totals: dict[str, float]) -> str:
    raw = "" if value is None else str(value)
    if col.kind == "rank":
        return '<td class="rank"></td>'
    if col.kind == "num":
        return f'<td class="num" data-n="{_esc(raw)}">{_num(value)}</td>'
    if col.kind == "compact":
        return f'<td class="num" data-n="{_esc(raw)}">{_compact(value)}</td>'
    if col.kind == "code":
        # 榜单是拿来「找到东西」的：SQL 已带 url 列，缺失时按同一前缀兜底。
        href = record.get("url") or f"{DATASET_URL}{value}"
        return (
            f'<td class="id"><a href="{_esc(href)}" target="_blank"'
            f' rel="noopener noreferrer">{_esc(value)}</a></td>'
        )
    if col.kind == "name":
        text = _esc(value)
        return f'<td class="name">{text if text else "<span class=dim>—</span>"}</td>'
    if col.kind == "window":
        end = _esc(str(record.get("to_date") or ""))
        return f'<td class="window" data-n="{end}">{_esc(_window(record))}</td>'
    if col.kind == "share":
        return _share_cell(record, col, totals)
    return f"<td>{_esc(value)}</td>"


def _row(
    record: dict[str, Any],
    columns: list[Column],
    totals: dict[str, float],
    frozen: frozenset[str] | set[str],
) -> str:
    cells: list[str] = []
    haystack: list[str] = []
    for col in columns:
        value = record.get(col.field)
        haystack.append("" if value is None else str(value))
        if col.kind == "window":
            haystack.append(_window(record))
        cells.append(_cell(record, col, value, totals))
    search = _esc(" ".join(haystack).lower())
    # 非在架行的指标停在 `last_seen_at` 那天，读起来却和今天的读数长得一样。
    # 标记走 CSS（`tr.frozen .id::after`），不往表格结构里塞单元格。
    dataset_id = record.get("id")
    mark = (
        ' class="frozen" title="非在架：指标停在上次见到的日期，不是当前读数"'
        if isinstance(dataset_id, str) and dataset_id in frozen
        else ""
    )
    return f'<tr{mark} data-search="{search}">' + "".join(cells) + "</tr>"


def _table(
    table_id: str,
    frame: pl.DataFrame,
    columns: list[Column],
    *,
    caption: str,
    cap_alt: str | None = None,
    measurable: bool = False,
    hidden: bool = False,
    frozen: frozenset[str] | set[str] = frozenset(),
) -> str:
    """渲染一张可筛选、可排序的表；占比的两个度量在渲染时一次算好。

    `frozen` 是本次报告要标记为非在架的 id 集合（榜单里没有 status 列，故由
    调用方查一次传进来）。
    """
    records = list(frame.iter_rows(named=True))
    share_fields = {
        name for col in columns if col.kind == "share" for name in (col.field, col.alt) if name
    }
    totals = {
        name: sum(_as_number(record.get(name)) for record in records) for name in share_fields
    }
    head = "".join(_head_cell(index, col, measurable) for index, col in enumerate(columns))
    rows = "".join(_row(record, columns, totals, frozen) for record in records)
    if not rows:
        rows = (
            f'<tr data-empty><td colspan="{len(columns)}" class="dim">'
            "该榜暂无数据，等下一轮采集或重建后再看。</td></tr>"
        )
    attrs = ' data-measurable="1"' if measurable else ""
    attrs += " hidden" if hidden else ""
    cap1 = cap_alt or caption
    return (
        f'<table id="{table_id}" class="data" data-searchable="1"'
        f' data-cols="{len(columns)}" data-cap0="{_esc(caption)}" data-cap1="{_esc(cap1)}"'
        f"{attrs}><caption>{_esc(caption)}</caption>"
        f"<thead><tr>{head}</tr></thead><tbody>{rows}</tbody></table>"
    )


def _fills_html(fill: dict[str, Any]) -> str:
    """五份资产 × 四种结局的分段条。

    单值进度条只能表达「补齐了多少」，而这一层的真实结局是四种：有、确实没有、
    读不到、还没抓。压成一个百分比，等于把「门禁读不到」画成「作者没写」——
    2026-11-20 之前首屏那四条就是这么糊的：68.6%（我们有）与 99.9%（它还公开）
    并排出现在同一列里，读者只能当成同一把尺子。
    """
    total = _as_number(fill.get("total"))
    rows: list[str] = []
    for spec in _FILL_ROWS:
        have = _as_number(fill.get(spec.have))
        unknown = _as_number(fill.get(spec.unknown)) if spec.unknown else 0.0
        if spec.absent:
            absent = _as_number(fill.get(spec.absent))
        elif spec.remainder == "absent":
            absent = max(0.0, total - have - unknown)
        else:
            absent = 0.0
        pending = max(0.0, total - have - absent - unknown)
        segments = "".join(
            f'<i class="{kind}" style="--w:{_pct(value, total):.2f}%"'
            f' title="{_esc(spec.label)} · {_esc(name)} {_num(value)}"></i>'
            for kind, name, value in (
                ("have", "有", have),
                ("absent", "没有", absent),
                ("unknown", spec.unknown_label, unknown),
            )
            if value > 0
        )
        parts = [
            f"没有 {_num(absent)}" if absent > 0 else "",
            f"{spec.unknown_label} {_num(unknown)}" if unknown > 0 else "",
            f"未抓 {_num(pending)}" if pending > 0 else "",
        ]
        split = " · ".join(text for text in parts if text)
        # 条给形状、数字给事实：单看 4.4% 的细条，读者读不出「还剩多少没抓」。
        split_html = f'<span class="fill-split">{_esc(split)}</span>' if split else ""
        rows.append(
            '<div class="fill-row">'
            f'<span class="fill-label">{_esc(spec.label)}</span>'
            f'<span class="fill-value">{_num(have)} '
            f"<em>{share_text(have / total) if total else '0'}</em></span>"
            f'<div class="fill-track">{segments}</div>'
            f'<p class="fill-note">{_esc(spec.note)}{split_html}</p>'
            "</div>"
        )
    legend = (
        '<p class="fill-legend">'
        '<span class="lg"><i class="sw have"></i>有</span>'
        '<span class="lg"><i class="sw absent"></i>没有</span>'
        '<span class="lg"><i class="sw unknown"></i>读不到 / 不可用</span>'
        '<span class="lg"><i class="sw pending"></i>还没抓</span>'
        "</p>"
    )
    return legend + "".join(rows)


def _chapter_head(number: str, title: str, note: str) -> str:
    return (
        '<div class="chapter-head">'
        f'<span class="chapter-no">{number}</span>'
        f"<h2>{_esc(title)}</h2>"
        f'<p class="chapter-note">{_esc(note)}</p>'
        "</div>"
    )


class Reporter:
    def __init__(self, catalog: GoldCatalog) -> None:
        self._catalog = catalog

    def _overview(self) -> dict[str, Any]:
        return self._catalog.overview()

    @staticmethod
    def _state_html(overview: dict[str, Any], fill: dict[str, Any]) -> str:
        total = _as_number(overview["datasets"])
        splits = "".join(
            f"<div><dt>{_esc(label)}</dt><dd>{_num(overview[key])}</dd><p>{_esc(note)}</p></div>"
            for key, label, note in _STATUS_TERMS
        )
        moved = _num(overview["moved"])
        filled = _fills_html(fill)
        return (
            '<div class="state-grid">'
            '<div class="headline"><p class="eyebrow">当前态 · current</p>'
            f'<p class="headline-num">{_num(overview["datasets"])}</p>'
            '<p class="headline-note">一个数据集一行，是全库唯一基准；'
            "其余各表或是流水、或是子集，行数本就不该相等。</p>"
            f'<p class="headline-foot">最近观测日采到 <b>{moved}</b> 个数据集指标变化'
            "（不是「今天」，是最后一个有读数的自然日）。</p></div>"
            f'<div class="fills"><h3>补齐程度<span>分母 {_num(total)} 行 · current</span></h3>'
            f"{filled}</div>"
            "</div>"
            f'<dl class="status-split"><div class="split-title"><dt>状态四值</dt>'
            "<dd>「没扫到」不等于删除，四种状态各有去留</dd></div>"
            f"{splits}</dl>"
        )

    @staticmethod
    def _growth_html(
        growth: pl.DataFrame,
        overview: dict[str, Any],
        frozen: frozenset[str] | set[str] = frozenset(),
    ) -> str:
        if growth.height:
            return _table(
                "growth",
                growth,
                _GROWTH_COLUMNS,
                caption=(
                    "起点与当前取自最近两个观测点；观测区间给出具体日期，跨度以天计。"
                    "榜单按**日均**排序——头部每天都有观测、长尾每周一次，"
                    "按区间累计排会让跨度长的占便宜。"
                ),
                frozen=frozen,
            )
        return (
            '<p class="empty">暂无正增长可比：全库 <strong>'
            f"{int(overview['growth_ready']):,}"
            "</strong> 个数据集具备两次跨日读数。HF 的下载量为批量更新，"
            "同一天重扫不会产生新读数，需再等一个自然日。</p>"
        )

    def render(self, *, top: int = 25, overview: dict[str, Any] | None = None) -> str:
        catalog = self._catalog
        overview = overview or self._overview()
        fill = catalog.fill()
        edition = _edition(catalog.store)
        views = catalog.views()

        # 每张榜都取自内置榜单，和 `query --board` 同一口径：口径只在 gold.BOARDS
        # 改一处。两个下载榜是各自独立的 LIMIT，不能由同一批行重排得到。
        ranking = catalog.board("ranking", top)
        ranking_alltime = catalog.board("ranking_alltime", top)
        categories = catalog.board("categories", top)
        licenses = catalog.board("licenses", top)
        growth = catalog.board("growth", top)
        volume = catalog.board("volume", top)
        modalities = catalog.board("modalities", top)
        # 榜单 SQL 不带 status（那是 `query --board` 的列契约），故另取一次非在架
        # id：渲染时只做标记，一个数字都不改——报告是「现势」，但历史不能重算。
        frozen = catalog.frozen_ids()

        ranking_html = _table(
            "ranking",
            ranking,
            _RANKING_COLUMNS,
            caption=f"按 30 天下载排序的前 {top} 名；「累计」一列只是并列的另一口径，勿相加。",
            frozen=frozen,
        )
        alltime_html = _table(
            "ranking-alltime",
            ranking_alltime,
            _RANKING_COLUMNS,
            caption=f"按累计下载排序的前 {top} 名；与 30 天榜成员不同，是另一条 SQL。",
            hidden=True,
            frozen=frozen,
        )
        modality_html = _table(
            "modalities",
            modalities,
            _MODALITY_COLUMNS,
            caption="占比以本表集数合计为分母；一个数据集可标多个模态，各占比之和可超过 100%。",
            cap_alt="占比以本表下载合计为分母；旧式无前缀标签归入 plain_tags，不计入本表。",
            measurable=True,
        )
        category_html = _table(
            "categories",
            categories,
            _CATEGORY_COLUMNS,
            caption="占比以本表集数合计为分母；取标签 task_categories 展开后聚合。",
            cap_alt="占比以本表下载合计为分母；用于判断哪些方向正在被集中使用。",
            measurable=True,
        )
        license_html = _table(
            "licenses",
            licenses,
            _LICENSE_COLUMNS,
            caption="仅统计已补齐卡片的数据集，未补齐者不计入分母；占比以本表集数合计为分母。",
        )
        volume_html = _table(
            "volume",
            volume,
            _VOLUME_COLUMNS,
            caption="行数为 datasets-server 实测的 parquet 行数，内存为载入内存估算；"
            "与仓库字节 main_size 不是一回事。个别库只声明了一列却报出百万亿行、"
            "内存只有几百 GB——这类观测值不可信，列在这里是为了被看见，不是背书。",
            frozen=frozen,
        )
        growth_html = self._growth_html(growth, overview, frozen)
        state_html = self._state_html(overview, fill)

        as_of = _esc(overview["as_of"])
        last_seen = _esc(overview["last_seen"])
        total_downloads = _num(overview["total_downloads"])
        gone = _as_number(overview["gone"])
        # 合计是全表求和，含非在架行；它们的 downloads 停在上次见到的日期。
        # 不说一声，这个数会被当成「今天全站的读数」。
        total_note = (
            f"<small>含 {_num(gone)} 行非在架，其值停在上次见到的日期</small>" if gone else ""
        )
        sized = _num(overview["sized"])
        volume_note = (
            f"已实测 {sized} 个数据集的规模（datasets-server /size）；"
            "行数动辄万亿，用 T/B/M 压缩并保留完整值。"
        )

        return f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>HF 数据集底座 · 榜单</title><style>{_CSS}</style></head>
<body><main class="sheet">

<header class="masthead">
  <div class="masthead-main">
    <p class="eyebrow">HF DATASET BASE <span>/</span> 每日刷新</p>
    <h1>数据集底座 · 榜单</h1>
    <p class="lede">每张表都取自 Gold 视图，与 <code>query --board</code> 同一口径。
    由刷新链每天生成一版，数据只到「本版生成」那一刻；页面不联网。</p>
  </div>
  <dl class="meta">
    <div><dt>观测截至</dt><dd>{as_of}</dd></div>
    <div><dt>最后扫描</dt><dd>{last_seen}</dd></div>
    <div><dt>本版生成</dt><dd>{_esc(edition.generated_at)}<small>{_esc(edition.chain)}</small></dd></div>
    <div><dt>30 天下载合计</dt><dd>{total_downloads}{total_note}</dd></div>
  </dl>
</header>

<nav class="jump" aria-label="章节导航">
  <a href="#state"><span>01</span> 底座状态</a>
  <a href="#heat"><span>02</span> 热度与变化</a>
  <a href="#shape"><span>03</span> 结构分布</a>
  <a href="#volume"><span>04</span> 规模上限</a>
</nav>

<div class="toolbar" role="search">
  <label class="q"><span>筛选全表</span>
    <input id="q" type="search" placeholder="数据集 id / 正式名 / 标签 / 许可证" autocomplete="off">
  </label>
  <span id="q-status" class="q-status" aria-live="polite"></span>
  <p class="hint">按 <kbd>/</kbd> 聚焦筛选 · 点表头排序 · 双击页边切换明暗</p>
</div>

<section id="state" class="chapter">
  {_chapter_head("01", "底座状态", "先看这份报告能代表多少：每份附表都有各自的覆盖边界，绝对数不如补齐程度能说明问题。")}
  {state_html}
  <details class="glossary">
    <summary>口径说明 <span>六条，点开查看</span></summary>
    <dl>
      <div><dt>下载量</dt><dd><code>downloads</code> 是近 30 天，<code>downloads_all_time</code> 是历史累计；
        两者只增不减的口径不同，不能相加，也不能用累计值排「近 30 天」。</dd></div>
      <div><dt>观测与增速</dt><dd>HF 没有下载量时序接口，增速只能靠自建 observations 流水；
        同一天重扫不会产生新读数，所以增速榜一律取最近两个跨日观测点，并在表里给出具体日期与跨度。</dd></div>
      <div><dt>行数</dt><dd><code>card_num_rows</code> 是作者声明，<code>size.num_rows</code> 是
        datasets-server 实测（parquet 转换后）。两者留着就是为了让它们对不上时被看见。</dd></div>
      <div><dt>体积</dt><dd><code>main_size</code> 是仓库字节，含历史版本与 LFS 开销；
        规模榜的「内存」是载入内存估算，都不是原始文件大小。</dd></div>
      <div><dt>状态</dt><dd><code>active</code> / <code>disappeared</code> / <code>restricted</code> /
        <code>renamed</code> 四值各有去留；「对账没扫到」本身不构成删除结论。</dd></div>
      <div><dt>覆盖</dt><dd>卡片、规模、README、文件清单已按全库请求过；预览是抽样（每库最多 3 行），
        「有预览」不是覆盖率，不能与上面几行相加。文件清单里标 <code>truncated</code> 的行只是
        <b>下限</b>——大库撞了条目上限，拿它算全站文件数会偏低。
        矩阵里「没有」是问过、确实没有，「读不到」是门禁或转码挡着，「空槽」是还没抓——
        三件事不同，混成一个数就会把「读不到」当成「没有」。
        每张榜只列 Top {top}，占比以表内可见条目为分母，不代表全站占比。</dd></div>
    </dl>
  </details>
</section>

<section id="heat" class="chapter">
  {_chapter_head("02", "热度与变化", "谁在被下载，以及两个观测点之间谁在涨。")}
  <div class="board">
    <div class="board-head">
      <div><h3>下载榜</h3>
        <p class="board-note">两个口径各取 Top {top}，成员不同；切换的是整张表，不是把同一批行重排。</p></div>
      <div class="controls">
        <div class="seg" role="group" aria-label="下载榜口径">
          <button type="button" data-group="ranking" data-target="ranking" aria-pressed="true">30 天</button>
          <button type="button" data-group="ranking" data-target="ranking-alltime" aria-pressed="false">累计</button>
        </div>
        <span class="board-count" aria-live="polite"></span>
      </div>
    </div>
    {ranking_html}
    {alltime_html}
  </div>
  <div class="board">
    <div class="board-head">
      <div><h3>增速榜</h3>
        <p class="board-note">最近两个观测点的 30 天下载增量，只列正增长；
        全库 <strong>{_num(overview["growth_ready"])}</strong> 个数据集具备两次跨日读数。</p></div>
      <div class="controls"><span class="board-count" aria-live="polite"></span></div>
    </div>
    {growth_html}
  </div>
</section>

<section id="shape" class="chapter">
  {_chapter_head("03", "结构分布", "按标签维度看全站构成；占比可切换为按集数或按下载。")}
  <div class="board">
    <div class="board-head">
      <div><h3>分布度量</h3>
        <p class="board-note">许可证榜只有集数，没有下载口径，不随切换变化。</p></div>
      <div class="controls">
        <div class="seg" role="group" aria-label="分布度量">
          <button type="button" data-measure="0" aria-pressed="true">按集数</button>
          <button type="button" data-measure="1" aria-pressed="false">按下载</button>
        </div>
      </div>
    </div>
    <div class="dist-grid">
      <div class="dist-cell"><h4>模态分布</h4>{modality_html}</div>
      <div class="dist-cell"><h4>任务类别</h4>{category_html}</div>
      <div class="dist-cell wide"><h4>许可证分布</h4>{license_html}</div>
    </div>
  </div>
</section>

<section id="volume" class="chapter">
  {_chapter_head("04", "规模上限", volume_note)}
  <div class="board">
    <div class="board-head">
      <div><h3>规模榜</h3>
        <p class="board-note">按实测行数降序；列数取各 config 中的最大值。</p></div>
      <div class="controls"><span class="board-count" aria-live="polite"></span></div>
    </div>
    {volume_html}
  </div>
</section>

<footer>
  <p>由 <code>hf-data-crawl report</code> 于 {_esc(edition.generated_at)} 生成 ·
  {_esc(edition.detail)} · 单文件、离线可读 · 口径改动只需改 Gold 视图的 SQL，不重跑采集。</p>
  <p class="views">视图 {len(views)} 个：{_esc(" · ".join(views))}</p>
</footer>
</main><script>{_JS}</script></body></html>
"""

    def write(self, path: Path, *, top: int = 25) -> ReportSummary:
        overview = self._overview()
        content = self.render(top=top, overview=overview)
        path.parent.mkdir(parents=True, exist_ok=True)
        write_text(path, content)
        return ReportSummary(
            path=path,
            bytes=len(content.encode("utf-8")),
            datasets=int(overview["datasets"]),  # type: ignore[arg-type]
        )
