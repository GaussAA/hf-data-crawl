"""`delivery` 体检域。

从 doctor.py 拆出的检查域；判定逻辑与阈值保持原样。
"""

from __future__ import annotations

import hashlib

import polars as pl

from ...delivery.delivery import (
    deliveries_of,
    index_problem,
    method,
    pruned_facts,
    read_manifest,
)
from ...delivery.fields import (
    COLUMN_SOURCES,
    COLUMN_TYPES,
    DEFAULT_COLUMNS,
    THIN_COLUMN_EXEMPTIONS,
)
from ...delivery.requirement import (
    HISTORY_DIR,
    SPEC_NAME,
    SpecError,
    request_dirs,
    version_conflict,
)
from ...delivery.requirement import load as load_spec
from ...delivery.wide import export_path
from ..check_context import RunContext
from ..finding import Finding


def contract_coverage(ctx: RunContext) -> Finding:
    """默认交付面有没有「整列为空」的列。

    行数、列名、类型族都对，仍可能整列没有值：`size` 有数据而 `server_*` 全空、
    `carddata` 有行而 `pretty_name` 全空——拿导出物做分析的人会以为数据坏了，
    而体检此前全绿。2026-11-04 `private` 整列静默变空是同一个形态，发生在 bronze；
    这项把它挪到交付面上再守一次。

    判据是**整列为空**，不是覆盖率阈值：低覆盖是上游分布（`arxiv_ids` 3.7%、
    `languages` 17%），拿阈值判会天天红，红了就没人看。整列空时再按来源分两种：
    来源表本身没有数据（`size` / `carddata`，计划内还没抓）只报提示；有数据却
    全空才告警——那说明这一列没接上，而不是「上游没有」。

    空列表算空：`languages` 是空列表而不是 NULL 时，对使用者与 NULL 同样不可用。
    """
    store, current = ctx.store, ctx.current
    if current.height == 0:
        return Finding(True, "交付面取值：current 为空，无法判定")
    export = export_path(store)
    if not export.exists():
        # 缺文件由「产物新鲜度」报，这里不重复。
        return Finding(False, "交付面取值：宽表导出不存在，跳过（见产物新鲜度）")
    try:
        schema = pl.scan_parquet(export.as_posix()).collect_schema()
    except (OSError, pl.exceptions.PolarsError):
        return Finding(False, "交付面取值：宽表导出读取失败，跳过（见产物新鲜度）")
    # 列集不符契约时也由「产物新鲜度」报；这里若硬按契约列数去 select，一份少了列的
    # 旧导出会让整个体检抛错——体检不能因为一份产物坏掉而整体失败。
    missing = [column for column in DEFAULT_COLUMNS if column not in schema]
    if missing:
        return Finding(False, f"交付面取值：导出物缺 {len(missing)} 列，跳过（见产物新鲜度）")

    expressions: list[pl.Expr] = [pl.len().alias("__rows")]
    for column in DEFAULT_COLUMNS:
        empty = pl.col(column).is_null()
        if COLUMN_TYPES.get(column) == "list":
            empty = empty | (pl.col(column).list.len() == 0)
        expressions.append(empty.sum().alias(column))
    counted = pl.scan_parquet(export.as_posix()).select(expressions).collect().row(0, named=True)
    rows = int(counted.pop("__rows"))
    if rows == 0:
        return Finding(False, "交付面取值：宽表导出为空，跳过（见产物新鲜度）")

    empty_columns = [column for column in DEFAULT_COLUMNS if counted[column] == rows]
    if not empty_columns:
        worst = max(DEFAULT_COLUMNS, key=lambda column: counted[column])
        # 报**有值的行数**而不是空值百分比：`pretty_name` 常常只有个位数行有值，
        # 取整后会印成「100% 为空」，与同一句里的「N 列都有值」自相矛盾
        # ——2026-11-18 实测就这么印过一次。
        filled = rows - int(counted[worst])
        # 契约列覆盖率不足 1%：按「空值率 > 99% 就该删」这条规则，它们是**下一次
        # 契约重审的待办**，不是数据坏了。所以这里只列名字与实测行数，不给结论。
        # 已决定「留」的列登记在 `THIN_COLUMN_EXEMPTIONS`：一条天天出现的告警等于
        # 没有告警，真有一天某列掉到 0 也会被它淹没。
        thin = [
            column
            for column in DEFAULT_COLUMNS
            if (rows - int(counted[column])) / rows < 0.01 and column not in THIN_COLUMN_EXEMPTIONS
        ]
        exempt = sorted(column for column in DEFAULT_COLUMNS if column in THIN_COLUMN_EXEMPTIONS)
        # 最空的往往是豁免列本身，别再在尾注里重复一遍它的名字。
        rest = [column for column in exempt if column != worst]
        tail = f"；另有 {len(rest)} 列不足 1% 但已登记豁免：{'、'.join(rest)}" if rest else ""
        worst_note = "，已登记豁免" if worst in THIN_COLUMN_EXEMPTIONS else ""
        if thin:
            detail = "、".join(f"{column}（{rows - int(counted[column]):,} 行）" for column in thin)
            return Finding(
                False,
                f"交付面取值：{len(DEFAULT_COLUMNS)} 列都有值，但 {len(thin)} 列覆盖率不足 1%："
                f"{detail}——按契约规则该在下一次重审时决定去留{tail}",
            )
        return Finding(
            False,
            f"交付面取值：{len(DEFAULT_COLUMNS)} 列都有值"
            f"（最空的是 {worst}，{filled:,} / {rows:,} 行有值{worst_note}）{tail}",
        )

    blocked: list[str] = []
    pending: dict[str, list[str]] = {}
    for column in empty_columns:
        source = COLUMN_SOURCES.get(column)
        if source is None:
            blocked.append(column)
        elif ctx.frame(source).height == 0:
            pending.setdefault(source, []).append(column)
        else:
            blocked.append(f"{column}（{source} 有数据却全空）")

    pending_text = "；".join(
        f"{source} 未采集，{'、'.join(columns)} 整列为空" for source, columns in pending.items()
    )
    if blocked:
        text = "交付面取值：整列为空 —— " + "、".join(blocked)
        if pending_text:
            text += f"；另有 {pending_text}"
        return Finding(True, text)
    return Finding(False, f"交付面取值：{pending_text}；交付前跑对应采集命令，或注明这几列不提供")


def request_self_contained(ctx: RunContext) -> Finding:
    """已交付的需求，方法是否也留在了目录里。

    只判**交付过**的需求：还没交过的，方法正在写，天天报红只会训练人忽略告警；
    已交付却说不清做法，才是真问题——那份数据永远补不回来历。

    需求目录不在数据目录里，所以这项由调用方显式传进来；没传就如实说没查，
    不能一声不响地跳过（沉默会被当成「查过且通过」）。
    """
    requests_root = ctx.requests_root
    if requests_root is None:
        return Finding(False, "需求自包含：未指定需求目录，本次未检查")
    if not requests_root.is_dir():
        return Finding(False, f"需求自包含：{requests_root} 不存在，本次未检查")

    checked = 0
    bad: list[str] = []
    for request_dir in request_dirs(requests_root):
        if not deliveries_of(request_dir):
            continue
        checked += 1
        found = method.problems(request_dir)
        if found:
            extra = f" 等 {len(found)} 处" if len(found) > 1 else ""
            bad.append(f"{request_dir.name}：{found[0]}{extra}")

    if bad:
        return Finding(
            True,
            f"需求自包含：{len(bad)}/{checked} 份已交付需求的过程记录不合规 —— " + "；".join(bad),
        )
    return Finding(False, f"需求自包含：{checked} 份已交付需求的方法与脚本索引一致")


def delivery_index(ctx: RunContext) -> Finding:
    """交付索引是否跟得上台账。

    索引是给人看「哪条算数、哪条是重钉」的。它一旦落后于台账，比没有更坏——读者会
    拿一份过期清单当现状，而清单长得完全正常。判据用 INDEX 里的机读标记，不按
    mtime：`git checkout` 会把时间全部刷新，按时间比会在每次 clone 后误报一遍。
    """
    requests_root = ctx.requests_root
    if requests_root is None:
        return Finding(False, "交付索引：未指定需求目录，本次未检查")
    if not requests_root.is_dir():
        return Finding(False, f"交付索引：{requests_root} 不存在，本次未检查")

    checked = 0
    bad: list[str] = []
    for request_dir in request_dirs(requests_root):
        if not deliveries_of(request_dir):
            continue
        checked += 1
        problem = index_problem(request_dir)
        if problem:
            bad.append(problem)

    if bad:
        return Finding(
            True,
            f"交付索引：{len(bad)}/{checked} 份需求的 INDEX.md 缺失或过期 —— "
            + "；".join(bad)
            + "。跑 `hf-data-crawl request index` 重写。",
        )
    return Finding(False, f"交付索引：{checked} 份需求的 INDEX.md 与台账一致")


def delivery_anchors(ctx: RunContext) -> Finding:
    """交付档案钉住的两样东西还在不在：输入快照与历史版本。

    档案里写的 sha256 与 `history/vN.yaml` 是「这份数据基于什么」的自证链。链路断掉
    时**不会报错**，只会让档案显得比实际更可信：

    - 输入快照被就地改过 → 产物再也对不上那行 `fill.input.sha256`；
    - `history/vN.yaml` 被删 → `version_conflict` 从那一刻起静默失效，
      「版本号不能复用」这条规则对那一版不再成立。

    两样都按档案里记的值对账，不按「现在的 spec 应该是什么」——后者会随代码演进
    漂移，历史交付没有义务重算成今天的口径。
    """
    requests_root = ctx.requests_root
    if requests_root is None:
        return Finding(False, "交付锚点：未指定需求目录，本次未检查")
    if not requests_root.is_dir():
        return Finding(False, f"交付锚点：{requests_root} 不存在，本次未检查")

    checked = 0
    bad: list[str] = []
    for request_dir in request_dirs(requests_root):
        directories = deliveries_of(request_dir)
        if not directories:
            continue
        checked += 1
        for directory in directories:
            body = read_manifest(directory)
            if body is None:
                bad.append(f"{request_dir.name}/{directory.name}：manifest 读不出来")
                continue
            version = body.get("spec_version")
            history = request_dir / HISTORY_DIR / f"v{version}.yaml"
            if isinstance(version, int) and not history.is_file():
                bad.append(
                    f"{request_dir.name}/{directory.name}：v{version} 的历史快照不见了，"
                    "版本号闸门对这一版失效"
                )
            fill = body.get("fill") or {}
            source = fill.get("input") or {}
            relative, expected = source.get("path"), source.get("sha256")
            if not relative or not expected:
                continue
            snapshot = (request_dir / str(relative)).resolve()
            # 档案是引擎写的，但体检读的是磁盘：手改过的 manifest 不该让它去读目录外。
            if not snapshot.is_relative_to(request_dir.resolve()):
                bad.append(f"{request_dir.name}/{directory.name}：输入快照路径越出了需求目录")
                continue
            if not snapshot.is_file():
                bad.append(f"{request_dir.name}/{directory.name}：输入快照 {relative} 不见了")
            elif hashlib.sha256(snapshot.read_bytes()).hexdigest() != expected:
                bad.append(
                    f"{request_dir.name}/{directory.name}：输入快照 {relative} 与档案指纹不符"
                    "（原件被改过？它本该只读）"
                )

    if bad:
        return Finding(True, f"交付锚点：{len(bad)} 处自证链断了 —— " + "；".join(bad))
    return Finding(False, f"交付锚点：{checked} 份需求的输入快照与历史版本都与档案对得上")


def delivery_products(ctx: RunContext) -> Finding:
    """产物留存：清理记录必须「账上有、盘上无」，台账不能与自己对不上。

    产物是**可重算的副本**，不是台账本身——没留存不是错（早期交付的产物早就
    手工删过，重算即可）。真正会骗人的是账实不符：

    - 清理记录里的 sha256 与档案不一致 → 说不清清掉的是哪一份；
    - 说清理了、文件却还在 → 磁盘没回收，或上次清理中断；
    - 当前有效那条被列进清理清单 → `INDEX` 指着的「当前有效」打不开。

    没留存的产物只记个数，报在通过的那一行里——它是状态，不是故障。
    """
    requests_root = ctx.requests_root
    if requests_root is None:
        return Finding(False, "产物留存：未指定需求目录，本次未检查")
    if not requests_root.is_dir():
        return Finding(False, f"产物留存：{requests_root} 不存在，本次未检查")

    checked = 0
    absent = 0
    bad: list[str] = []
    for request_dir in request_dirs(requests_root):
        directories = deliveries_of(request_dir)
        if not directories:
            continue
        checked += 1
        facts = pruned_facts(request_dir)
        current = directories[-1]
        if current.name in facts:
            bad.append(f"{request_dir.name}：当前有效的 {current.name} 产物被清理了")
        for directory in directories:
            body = read_manifest(directory) or {}
            files = (body.get("result") or {}).get("files") or []
            entry = facts.get(directory.name)
            recorded = {
                str(item.get("name")): item.get("sha256")
                for item in (entry or {}).get("files") or []
                if isinstance(item, dict)
            }
            for item in files:
                if not isinstance(item, dict):
                    continue
                name = str(item.get("name") or "")
                present = (directory / name).is_file()
                if entry is None:
                    if not present:
                        absent += 1
                    continue
                if name not in recorded:
                    bad.append(
                        f"{request_dir.name}/{directory.name}：{name} 没记进清理清单，"
                        "清理与档案对不上"
                    )
                    continue
                if recorded[name] != item.get("sha256"):
                    bad.append(
                        f"{request_dir.name}/{directory.name}：{name} 的清理记录与档案 sha256 不一致"
                    )
                elif present:
                    bad.append(
                        f"{request_dir.name}/{directory.name}：{name} 说清理了却还在"
                        "（上次清理中断？重跑 `request prune` 即可）"
                    )

    if bad:
        return Finding(True, f"产物留存：{len(bad)} 处账实不符 —— " + "；".join(bad[:5]))
    note = f"；{absent} 个产物未留存（可重算，不影响台账）" if absent else ""
    return Finding(False, f"产物留存：{checked} 份需求的清理记录与档案一致{note}")


def spec_version_consistency(ctx: RunContext) -> Finding:
    """口径改了却没升版本：档案会指着一份「当时说过、现在已经不是」的定义。

    这类错不会报错，只会让人拿着错的前提核对三个月，所以单列一项盯着。
    只判已交付的：没交过的需求，`history/` 里还没有「用过的那一版」，无所谓复用。
    """
    requests_root = ctx.requests_root
    if requests_root is None:
        return Finding(False, "口径版本：未指定需求目录，本次未检查")
    if not requests_root.is_dir():
        return Finding(False, f"口径版本：{requests_root} 不存在，本次未检查")

    checked = 0
    bad: list[str] = []
    for request_dir in request_dirs(requests_root):
        if not deliveries_of(request_dir):
            continue
        checked += 1
        spec_path = request_dir / SPEC_NAME
        try:
            spec = load_spec(spec_path)
        except SpecError as error:
            bad.append(f"{spec_path.parent.name}：{error}")
            continue
        # 报短句：这一行会进 `ALERT.txt`，长解释留给 `request show` 与交付时的报错。
        if version_conflict(spec_path, spec.version):
            bad.append(f"{spec_path.parent.name}：v{spec.version} 的口径已被改动，版本号没跟着升")

    if bad:
        return Finding(
            True,
            f"口径版本：{len(bad)}/{checked} 份已交付需求的版本号与内容对不上 —— " + "；".join(bad),
        )
    return Finding(False, f"口径版本：{checked} 份已交付需求的版本号未被复用")
