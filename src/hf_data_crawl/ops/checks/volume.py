"""`volume` 体检域。

从 doctor.py 拆出的检查域；判定逻辑与阈值保持原样。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from ...acquire.reconcile import PROBE_DEGRADE_AFTER
from ...pipeline import raw
from ...pipeline.rebuild import snapshot_health, snapshot_path
from ...platform.lock import read_holder
from ...platform.retention import (
    ARCHIVE_AFTER_DAYS,
    BACKUP_KEEP_DAYS,
    COLD_BASELINE_GENERATIONS,
    REPLAY_WINDOW_DAYS,
)
from ...platform.runs import run_time
from ...platform.store import DatasetStore
from ...platform.tables import table
from ..check_context import RunContext
from ..check_thresholds import (
    FAILURE_WINDOW,
    LOCK_ALERT_AFTER_MINUTES,
    PROBE_FAIL_SHARE,
    RAW_MAX_BYTES,
    RAW_MAX_FILES,
    STAGING_STALE_AFTER,
    TMP_STALE_AFTER,
)
from ..finding import Finding


def latest_partition_bytes(store: DatasetStore, name: str) -> int:
    """某张分区表最新一个分区的字节数；没有分区返回 0。"""
    parts = sorted(store.root.glob(table(name).glob()))
    return parts[-1].stat().st_size if parts else 0


def storage(ctx: RunContext) -> Finding:
    """存储总账：谁在长，一眼看见。

    只报数、不判断——阈值判断交给各自那一项（备份积压、冷区积压、归档积压）。
    把四层摊开列出来，是为了让「哪天发现磁盘吃紧」时不必再逐个 du：
    raw 是热区（7 天窗口）、cold 是去重后的基线（体量恒定）、backup 是待销毁的
    副本（应当有界）、reports 是诊断产物。

    后两句回答的是「会不会只增不减」：`backup` 的稳态由「保留天数 × 每天搬进多少」
    决定，`observations` 是唯一无界增长的一层，按最近一天的速率年化。年化用的就是
    当前分区的实际字节数，已含分层采样（头部日采、长尾周采）——所以它回答的是
    「照今天这样长，一年多少」，而不是「如果不采样会长到多少」。
    """
    store = ctx.store
    from ..prune import total_size

    def tree(path: Path) -> int:
        if not path.exists():
            return 0
        return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())

    raw_bytes = tree(store.root / "raw")
    cold_bytes = tree(store.root / "cold")
    backup_bytes = total_size(store)
    report_bytes = tree(store.root / "reports")
    whole = tree(store.root)
    other = max(0, whole - raw_bytes - cold_bytes - backup_bytes - report_bytes)

    raw_days = len([path for path in (store.root / "raw").glob("dt=*") if path.is_dir()])
    steady_backup = (raw_bytes / raw_days) * BACKUP_KEEP_DAYS if raw_days else 0
    yearly_obs = latest_partition_bytes(store, "observations") * 365
    return Finding(
        False,
        f"存储：data {whole / 1e9:.2f} GB（raw {raw_bytes / 1e6:.0f} MB · "
        f"cold {cold_bytes / 1e6:.0f} MB · backup {backup_bytes / 1e6:.0f} MB · "
        f"reports {report_bytes / 1e6:.0f} MB · 其余 {other / 1e6:.0f} MB）；"
        f"按当前速率，backup 稳态约 {steady_backup / 1e9:.1f} GB"
        f"（{BACKUP_KEEP_DAYS} 天 × 每天搬入量）、观测流水每年约 {yearly_obs / 1e9:.1f} GB",
    )


def raw_growth(ctx: RunContext) -> Finding:
    """盯住 Raw 规模：compact 压跨天重复，热区仍会逐日增长，靠阈值兜底。"""
    store = ctx.store
    files = (
        [
            path
            for suffix in raw.SUFFIXES
            for path in store.raw_dir.rglob(f"*{suffix}")
            if path.is_file()
        ]
        if store.raw_dir.exists()
        else []
    )
    total = sum(path.stat().st_size for path in files)
    if len(files) > RAW_MAX_FILES or total > RAW_MAX_BYTES:
        return Finding(
            True,
            f"Raw 规模超阈值：{len(files)} 个文件 / {total / 1024**3:.1f} GB"
            f"（阈值 {RAW_MAX_FILES} 个 / {RAW_MAX_BYTES / 1024**3:.0f} GB）；"
            "检查 compact 是否在跑、backup 是否清理",
        )
    return Finding(False, f"Raw 规模：{len(files)} 个文件 / {total / 1024**2:.0f} MB（阈值内）")


def cold_backlog(ctx: RunContext) -> Finding:
    """超过重放窗口仍留在 data/raw 的分区：compact 没跟上，冷区未压缩。"""
    store, today = ctx.store, ctx.today
    cutoff = today - timedelta(days=REPLAY_WINDOW_DAYS)
    pending = [
        day.snapshot_date for day in raw.replayable_days(store) if day.snapshot_date < cutoff
    ]
    if pending:
        shown = "、".join(day.isoformat() for day in pending[:5])
        more = f" 等 {len(pending)} 天" if len(pending) > 5 else ""
        return Finding(
            True,
            f"冷区未压缩：{shown}{more} 超过 {REPLAY_WINDOW_DAYS} 天仍在 data/raw"
            "（默认 build 不再重放它们，却仍占主目录）；请跑 hf-data-crawl compact",
        )
    return Finding(False, f"Raw 冷区：{REPLAY_WINDOW_DAYS} 天前的分区均已压缩或不在主目录")


def archive_backlog(ctx: RunContext) -> Finding:
    """超过保留窗口仍是原始分块：写入序未冻结、同天重复未压缩。"""
    store, today = ctx.store, ctx.today
    cutoff = today - timedelta(days=ARCHIVE_AFTER_DAYS)
    pending = [
        day.snapshot_date
        for day in raw.replayable_days(store)
        if day.snapshot_date < cutoff and any(not raw.is_archive(path) for path in day.files)
    ]
    if pending:
        shown = "、".join(day.isoformat() for day in pending[:5])
        more = f" 等 {len(pending)} 天" if len(pending) > 5 else ""
        return Finding(
            True,
            f"Raw 归档积压：{shown}{more} 超过 {ARCHIVE_AFTER_DAYS} 天仍是原始分块"
            "（写入序未冻结进 groups、同天重复未压缩）；请跑 hf-data-crawl archive",
        )
    return Finding(False, f"Raw 归档：{ARCHIVE_AFTER_DAYS} 天前的分区均已归档")


def staging_backlog(ctx: RunContext) -> Finding:
    """抓取中间产物有没有停在半路。

    `fetch-sizes` / `fetch-readme` 是「先写分片、收尾才并表」的：进程被杀、机器
    重启、任务被停，分片就留在 `data/.staging/<表>/` 里。它们不进任何表，也不在
    `*.tmp` 的扫描范围，于是「有半成品却没人知道」——与 `.tmp` 那条检查防的是
    同一种事，只是换了个目录。

    **只报不删**：分片是断点续跑的凭据，删掉等于让几十小时的抓取从头再来。
    判断「是否还在跑」看最新分片的 mtime，不看目录本身——空目录或只剩旧分片都
    说明这一批已经停了。
    """
    store, now = ctx.store, ctx.now
    staging = store.root / ".staging"
    if not staging.is_dir():
        return Finding(False, "抓取暂存：无残留")
    stalled: list[str] = []
    for child in sorted(staging.iterdir()):
        if not child.is_dir():
            continue
        files = [path for path in child.rglob("*.parquet") if path.is_file()]
        if not files:
            continue
        try:
            newest = max(datetime.fromtimestamp(path.stat().st_mtime) for path in files)
        except OSError:
            continue
        if now - newest > STAGING_STALE_AFTER:
            stalled.append(
                f"{child.name}（{len(files)} 个分片，最近写入 {(now - newest).days} 天前）"
            )
    if stalled:
        return Finding(
            True,
            f"抓取暂存：{len(stalled)} 处停在半路 —— "
            + "、".join(stalled)
            + "；分片是断点续跑的凭据，确认不再续跑再删 `data/.staging/` 下对应目录",
        )
    return Finding(False, "抓取暂存：无停滞的分片（有批次在跑时也走这条）")


def backup_backlog(ctx: RunContext) -> Finding:
    """archive / compact 只移不删；销毁归 `prune`，这里只盯它有没有跟上。

    判据与清理共用 `prune.plan()`：若这里按 mtime、那边按目录名，两边会各说各话
    ——体检报「已清理」而实际没删，或反之。同一条规则只能有一处实现。
    两类备份的阈值不同（raw 按天、cold 按代），故文案分开说，不合成一个数字。
    """
    store, now = ctx.store, ctx.now
    from ..prune import plan as plan_prune

    targets = plan_prune(store, now=now)
    if not targets:
        return Finding(
            False,
            f"备份清理：无待清理对象（backup/raw 未超 {BACKUP_KEEP_DAYS} 天、"
            f"backup/cold 未超 {COLD_BASELINE_GENERATIONS} 代）",
        )

    shown = "、".join(item.path.name.removeprefix("dt=") for item in targets[:5])
    reclaimable = sum(item.bytes for item in targets) / 1e6
    kinds = "、".join(sorted({item.kind for item in targets}))
    return Finding(
        True,
        f"{kinds} 有 {len(targets)} 处积压未清理（{shown}），"
        f"可释放约 {reclaimable:.1f} MB；跑 hf-data-crawl prune",
    )


def latest_probe_payload(runs: list[dict[str, Any]]) -> dict[str, Any] | None:
    """最近一轮带探测计数的对账摘要；升级前的旧记录没有这些字段，不据以下结论。"""
    latest: dict[str, Any] | None = None
    for item in runs:
        if item.get("command") != "reconcile":
            continue
        payload = item.get("payload")
        if isinstance(payload, dict) and "probe_probed" in payload:
            latest = payload
    return latest


def probe_quality(ctx: RunContext) -> Finding:
    """最近一轮对账的探测质量。

    探测失败落成 `unknown`，处置是「先别动」——不报错，只是状态原地不动。配额紧
    的时候，一批早已下架的库会长期挂着 `active`，而界面上看不出任何异常。这条把
    它变成可数的结论：探了多少、失败多少、还有多少顺延。

    「顺延」只数还该复核的（在架或状态未知）。已判定的非在架库永远不在列表里，
    每轮都探等于拿配额确认旧结论，故单列为「已结案」——混进来会让积压看起来是
    实际的十倍（2026-11-22：12,041 个 missing 里 9,126 个已结案）。
    """
    runs = ctx.runs
    latest = latest_probe_payload(runs)
    if latest is None:
        return Finding(False, "探测复核：尚无带计数的对账记录（升级后首轮才有）")

    probed = int(latest.get("probe_probed") or 0)
    failed = int(latest.get("probe_failed") or 0)
    deferred = int(latest.get("probe_deferred") or 0)
    settled = int(latest.get("probe_settled") or 0)
    if probed == 0 and deferred == 0:
        return Finding(False, "探测复核：本轮没有待复核的库")

    tail = f"，顺延 {deferred:,} 个待下轮" if deferred else ""
    rest = f"（另有 {settled:,} 个已判定非在架，不占额度）" if settled else ""
    share = failed / probed if probed else 0.0
    if share > PROBE_FAIL_SHARE:
        return Finding(
            True,
            f"探测复核：本轮探 {probed:,} 个、失败 {failed:,}（{share:.0%}）{tail}{rest}；"
            "失败即「先别动」，这些库的状态会停在旧值——检查配额与重试退避",
        )
    return Finding(False, f"探测复核：本轮探 {probed:,} 个、失败 {failed:,}{tail}{rest}")


def probe_degraded(ctx: RunContext) -> Finding:
    """连续多轮判不出来的库要单独点名，不能混在单轮失败占比里被稀释。

    单轮失败可能只是限流，下轮优先再探就会好；连续 `PROBE_DEGRADE_AFTER` 轮
    仍无结论，说明该库的状态已长期停在旧值，需要人去核对上游或配额。与
    `probe_quality` 分开报，是为了让「成片失败」与「个别顽固」各自可见。
    """
    runs = ctx.runs
    latest = latest_probe_payload(runs)
    if latest is None:
        return Finding(False, "探测顽固失败：尚无带计数的对账记录")
    count = int(latest.get("probe_degraded") or 0)
    if count == 0:
        return Finding(False, "探测顽固失败：无连续失败项")
    return Finding(
        True,
        f"探测顽固失败：{count} 个库连续 {PROBE_DEGRADE_AFTER} 轮拿不到结论，"
        "状态一直停在旧值；见 reports/reconcile-*.csv 的 probe_degraded 行，"
        "核对配额/令牌与该库上游状态",
    )


def status_snapshot(ctx: RunContext) -> Finding:
    """状态留存快照：存在即异常，损坏会让非在架状态静默失去凭证。

    `doctor` 只读，不做自动修复（Q10 原议的 `--fix-snapshot`）：坏文件是重建
    被打断的唯一现场证据，删掉等于销毁证据，也修不回已经清空的 state。这里
    只把「静默回退」变成可见告警，并给出分情况的处置指引。
    """
    store = ctx.store
    health = snapshot_health(store)
    path = snapshot_path(store).as_posix()
    if health.kind == "absent":
        return Finding(False, "状态快照：无残留（重建写回后已清理）")
    if health.kind == "corrupt":
        return Finding(
            True,
            f"状态快照：{path} 读不出来（{health.error}）；retain 会静默回退读 current，"
            "若 state 已被清空则非在架状态永久丢失——先备份该文件，核对 current 与"
            "reports/reconcile-*.csv 的非在架记录后人工重建，别直接删",
        )
    invalid = f"，另有 {health.invalid_count} 个词表外的值会被丢弃" if health.invalid_count else ""
    return Finding(
        True,
        f"状态快照：{path} 残留 {health.valid_count} 个非在架状态{invalid}"
        "（重建写回成功后必须删除）；先备份并确认无 build 在跑——current 已空就跑"
        " hf-data-crawl build 完成写回，current 仍完整则人工比对后移走，别让旧快照盖掉新状态",
    )


def failure_reason(item: dict[str, Any]) -> str:
    """失败原因。旧版本只把它写在 `payload.error`，`reason` 为空，两处都要看。"""
    payload = item.get("payload")
    fallback = payload.get("error") if isinstance(payload, dict) else None
    return str(item.get("reason") or fallback or "未记录原因")


def recent_failures(ctx: RunContext) -> Finding:
    """近 7 天里**尚未被后来的成功运行覆盖**的失败。

    同一命令失败后又成功了（例如对账断网后重跑），问题已经解决，再报只会让
    告警文件长期有效而失去信号价值。
    """
    runs, now = ctx.runs, ctx.now
    reference = run_time(now) or datetime.now()
    last_success: dict[str, datetime] = {}
    for item in runs:
        if item.get("status") != "success":
            continue
        stamp = run_time(item.get("started_at"))
        if stamp is None:
            continue
        command = str(item.get("command"))
        if command not in last_success or stamp > last_success[command]:
            last_success[command] = stamp

    failed = []
    for item in runs:
        if item.get("status") != "failed":
            continue
        # 单次 `request run` 是人在键盘前主动发起的：被闸门拦下、被护栏拦下，他都当场
        # 看见了，且「今天没有新信息」也会走到这里。把它算进全局红点，等于让一次正常的
        # 拒绝报警七天——红点一旦变成噪音，真故障就没人看。
        # `request-run-due` 不在此列：那是没人盯着的定时路径，坏了必须报。
        if item.get("command") == "request-run":
            continue
        # `refresh` 是编排器：它每一步另有判据（日增量采集、全量对账、README 全文…），
        # 退出码只是「今天哪一步不成」的汇总。把汇总也记一条失败会**自锁**——
        # doctor 报一条历史告警 → refresh 因此退出 1 → 台账多一条失败 → 明天照旧，
        # 永远恢复不了。2026-11-20 就这么亮了一整天。子步骤的失败仍各自入列，
        # 少算这一条不会漏掉任何信号。
        if item.get("command") == "refresh":
            continue
        # `fetch-preview` 撞 429 是**设计内的主动停车**：`preview.py` 规定撞上就整轮
        # 中止（CloudFront 按 IP 限流，各线程各自退避只会把封禁拖长，实测吞吐掉到
        # 0.5 req/s）。下次重跑会接着抓，把「主动刹车」算成故障只会让红点变噪音。
        # 只认 reason 里的「被限流」——真的崩了照样报。
        if item.get("command") == "fetch-preview" and "被限流" in str(item.get("reason") or ""):
            continue
        started = run_time(item.get("started_at"))
        if started is None:
            continue
        if reference - started > FAILURE_WINDOW:
            continue
        success = last_success.get(str(item.get("command")))
        if success is not None and success > started:
            continue
        failed.append(item)
    if failed:
        last = failed[-1]
        return Finding(
            True,
            f"近 7 天有 {len(failed)} 次未恢复的失败运行，最近一次："
            f"{last.get('command')} {last.get('started_at')} {failure_reason(last)}",
        )
    return Finding(False, "近 7 天没有未恢复的失败运行")


def observation_shrink(ctx: RunContext) -> Finding:
    """最近一次重建里有没有「某天的观测只写回不到一半」。

    重放会先清掉该日分区再写回，所以被删掉的历史观测不留任何痕迹——除非那一轮
    自己记下来。`build` 把每次触发的 (日期, 旧行数, 新行数) 写进 `runs/` 的
    `shrinks`；这里往回找最近一条带记录的，点名让人核对当天 Raw 是否缺批。
    """
    for entry in reversed(ctx.runs):
        payload = entry.get("payload") or {}
        shrinks = payload.get("shrinks")
        if not shrinks:
            continue
        shown = "、".join(str(row[0]) for row in shrinks[:3])
        return Finding(
            True,
            f"观测骤降：{entry.get('command')} 在 {entry.get('started_at')} 这一轮有 "
            f"{len(shrinks)} 天的观测只写回不到一半（{shown}）；"
            "多半是当天 Raw 缺批，核对后重跑派生",
        )
    return Finding(False, "观测：最近的重建没有出现行数骤降")


def stale_temp_files(ctx: RunContext) -> Finding:
    store, now = ctx.store, ctx.now

    def stale(path: Path) -> bool:
        try:
            return now - datetime.fromtimestamp(path.stat().st_mtime) > TMP_STALE_AFTER
        except OSError:
            return False

    found = [path for path in store.root.rglob("*.tmp") if stale(path)]
    # 交付暂存目录用 `.tmp-` 前缀（先写目录、三件齐了再整体改名），中断时留在
    # `requests/*/deliveries/` 下。原先只扫 `data/`，那批残留永远不会被点名——
    # 而它正是「有数据没说明」的半成品，比 `data/` 下的 `.tmp` 更该被看见。
    if ctx.requests_root is not None and ctx.requests_root.is_dir():
        found += [
            path for path in ctx.requests_root.rglob(".tmp-*") if path.is_dir() and stale(path)
        ]
    if found:
        return Finding(True, f"残留临时文件 {len(found)} 个（写入中途被打断），例：{found[0]}")
    return Finding(False, "没有残留的临时文件")


def lock_state(ctx: RunContext) -> Finding:
    """写锁被占用本身不是问题，占用太久才是。

    这项只在拿不到主锁时才会被调用，原先两个分支都返回绿——于是「谁占着」永远
    进不了 `ALERT.txt`，一个挂死几小时的进程只能靠人恰好看见终端。判据取占用
    时长：正常的一轮对账约 30 分钟，超过 `LOCK_ALERT_AFTER_MINUTES` 说明它没有
    在正常推进。
    """
    holder = read_holder(ctx.store.root)
    if holder is None:
        return Finding(False, "写锁：空闲")
    held = ctx.now - holder.since
    minutes = int(max(0.0, held.total_seconds()) // 60)
    text = f"写锁：{holder.command}（pid {holder.pid}）已持有 {minutes} 分钟"
    if minutes < LOCK_ALERT_AFTER_MINUTES:
        return Finding(False, text)
    return Finding(
        True,
        text + f"，超过 {LOCK_ALERT_AFTER_MINUTES} 分钟仍未释放；"
        "该进程可能卡死——确认它在跑什么，必要时结束进程后重跑（被杀会由系统释放锁）",
    )
