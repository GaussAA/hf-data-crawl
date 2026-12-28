"""计划任务脚本的契约：日志按轮命名、有界修剪，且不许绕过公共包装。

为什么是文本断言而不是真跑一边：这些脚本只在 Windows 计划任务里执行，CI 上不
一定有 `pwsh`；而它们真正容易退化的地方恰好是**命名模板**——有人图省事改回
`$Name.log`，单文件永久追加就会悄悄回来，从外部看不出任何异常，直到某天发现
日志里混着几个月前的内容、且永远对不上 `runs/` 里那轮摘要。
"""

from __future__ import annotations

import re
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent.parent / "scripts"
COMMON = SCRIPTS / "_common.ps1"

#: 会落到文件上的写法。它们都该只出现在 `_common.ps1` 的公共包装里。
WRITE_HINTS = ("Out-File", "Add-Content", "Set-Content", "Tee-Object", "*>>", "Join-Path")

#: 只往控制台打的写法。`setup-schedule.ps1` 会 `Write-Host (Join-Path ... 'data\logs')`
#: 报一下日志目录，那是告知而非落盘，不该算绕过。
CONSOLE_HINTS = ("Write-Host", "Write-Output", "Write-Information", "Write-Verbose")


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def job_block(source: str, name: str) -> str:
    """截出 `@{ Name = "hf-<name>" ... }` 这一段。

    按花括号配平取整块，不按固定字段或 `},` 切：任务字段顺序并不统一
    （compact 把 `LogonDelay` 写在 `Triggers` 之前），而 `$jobs` 数组末尾的任务
    以单独的 `}` 收尾、没有逗号——按 `},` 切会让整块一直延伸到文件末尾，
    块内任何字样都成立，判据就恒真了。
    """
    marker = f'Name = "hf-{name}"'
    position = source.index(marker)
    start = source.rindex("@{", 0, position)
    depth = 0
    for index in range(start, len(source)):
        if source[index] == "{":
            depth += 1
        elif source[index] == "}":
            depth -= 1
            if depth == 0:
                return source[start : index + 1]
    raise AssertionError(f"没找到 hf-{name} 的任务块")


def test_日志文件名含时间戳而不是按任务名覆盖() -> None:
    source = text(COMMON)
    assert 'Get-Date -Format "yyyyMMddTHHmmss"' in source
    assert '"$stamp-$Name.log"' in source


def test_同一秒连跑两条不覆盖() -> None:
    """覆盖会让上一轮的现场记录静默消失——runs.write_run 用同一套加序号约定。"""
    source = text(COMMON)
    assert "while (Test-Path -LiteralPath $log)" in source
    assert '"$stamp-$Name-$suffix.log"' in source


def test_日志有上限且每轮修剪() -> None:
    source = text(COMMON)
    assert "$script:LogKeep = 200" in source
    assert "function Remove-StaleLogs" in source
    assert "Remove-StaleLogs -LogDir $logDir" in source
    # 上限为 0 或负数会把整个目录清空，必须挡在函数入口。
    assert "if ($Keep -le 0)" in source


def test_修剪按文件名排序而非修改时间() -> None:
    """文件名前缀就是开跑时的时间戳；mtime 会被同步盘/备份/解压整体改掉。"""
    source = text(COMMON)
    assert "Sort-Object Name" in source
    assert "Sort-Object LastWriteTime" not in source


def test_没有脚本绕过公共包装自己写日志() -> None:
    offenders = []
    for path in sorted(SCRIPTS.glob("*.ps1")):
        if path == COMMON:
            continue
        for line in text(path).splitlines():
            if "data\\logs" not in line:
                continue
            if not any(hint in line for hint in WRITE_HINTS):
                continue
            if any(hint in line for hint in CONSOLE_HINTS):
                continue
            offenders.append(f"{path.name}: {line.strip()}")
    assert offenders == [], f"这些脚本绕过了 Invoke-HfTask 的日志约定：{offenders}"


def test_数据说明写明日志按轮命名() -> None:
    from hf_data_crawl.ops.datadoc import SIDE_FILES

    entry = next(item for item in SIDE_FILES if item[0] == "logs/")
    assert "按轮命名" in entry[1]
    assert "LOG_KEEP" in entry[1]


def test_全量对账与压缩按日跑() -> None:
    """日增量按 lastModified 走只覆盖约 6%，长尾靠全量对账刷新；退回按周就会让
    底库在两次对账之间拿旧值充数。这里把频率钉死，改回 Weekly 必须有人来解释。

    2026-11-19 起调度收成一条 `hf-refresh`（ADR-0008）：对账在并行段、压缩在
    串行头，都由 `ops/refresh.py` 定义，不再散在多个计划任务里。
    """
    from hf_data_crawl.ops import refresh

    block = job_block(text(SCRIPTS / "setup-schedule.ps1"), "refresh")
    assert "-Daily" in block, "hf-refresh 应每日触发"
    assert "Weekly" not in block, "刷新链不应再按周触发"

    names = {step.name for step in (*refresh.SERIAL_HEAD, *refresh.PARALLEL)}
    assert "reconcile" in names, "链条里必须还有全量对账"
    assert "compact" in names, "压缩必须仍在链里"


def test_链条按序且前置失败会跳过() -> None:
    """顺序是这条链存在的理由：补跑时若各步并起，导出会抢在对账前完成。"""
    from hf_data_crawl.ops import refresh

    assert [step.name for step in refresh.SERIAL_HEAD] == ["compact", "collect", "build"]
    assert [step.name for step in refresh.SERIAL_TAIL] == [
        "parse",
        "export",
        "report",
        "deliver",
        "archive",
        "prune",
        "docs",
        "doctor",
        "label",
        "label-summary",
        "export-labeled",
    ]
    export = next(step for step in refresh.SERIAL_TAIL if step.name == "export")
    assert set(export.needs) == {"build", "reconcile", "sizes", "parse"}


def test_链条必须补跑其余任务不补() -> None:
    """错过就补：链不补等于**整天静默断更**（2026-11-21 实测）。

    当晚机器关着，00:30 那次没跑，开机后也不补，于是一个分片都没采、底库停在
    昨天，而 `ALERT.txt` 也没生成——唯一会写告警的 `doctor` 自己就在链里。
    补跑安全的前提是：只有一条链（`IgnoreNew` 不并发）、`refresh` 有台账与锁、
    `collect --full-scan` 拿的是扫描那一刻的全站快照而非重放昨天。
    """
    source = text(SCRIPTS / "setup-schedule.ps1")
    assert "CatchUp = $true" in job_block(source, "refresh"), "链条必须补跑"
    for block in source.split('Name = "hf-')[1:]:
        name = block.split('"')[0]
        if name == "refresh":
            continue
        assert "CatchUp = $true" not in job_block(source, name), f"hf-{name} 不该补跑"


def test_升级时清除旧的钟点任务() -> None:
    """留着旧任务，它们仍会各自补跑——正是这次要治的病。

    名单与 `setup-schedule.ps1` 的 `$legacyNames` 逐项对齐：少钉一个，升级时就
    可能漏清一个，而漏掉的那个仍会按旧钟点抢写锁。
    """
    source = text(SCRIPTS / "setup-schedule.ps1")
    legacy = (
        "hf-collect",
        "hf-reconcile",
        "hf-export",
        "hf-deliver",
        "hf-doctor",
        "hf-daily",
        "hf-sizes",
        "hf-files",
        "hf-archive",
        "hf-compact",
        "hf-readme",
    )
    for name in legacy:
        assert f'"{name}"' in source, f"缺少旧任务 {name} 的清理"
    assert "Unregister-ScheduledTask" in source


def test_规模补齐不写死全站行数() -> None:
    """`--top 1122000` 会随底库增长过期，长尾永远补不到规模且不报任何错。

    2026-11-19 起不看 ps1 的默认参数（那 11 个单命令包装已删），改看刷新链里
    `sizes` 这一步：它用 `--changed-all`（陈旧 ∪ 缺口），本来就不依赖行数常量。
    """
    from hf_data_crawl.ops import refresh

    sizes = next(step for step in refresh.PARALLEL if step.name == "sizes")

    assert "--changed-all" in sizes.args
    assert not [arg for arg in sizes.args[1:] if arg.isdigit()]


# ---------------------------------------------------------------- 墙钟上限


def test_每一步都有墙钟上限且退出码可辨() -> None:
    """卡死时不该靠人守着：进程留着不走，后面每一步都在排队等锁。

    2026-11-16 的 `fetch-sizes` 卡 1 小时 35 分、11-17 的 `reconcile` 卡 2 小时，
    症状一模一样——CPU 与读写计数零增长、`Get-NetTCPConnection` 一个连接都没有
    （卡在 DNS 解析，httpx 的超时覆盖不到 getaddrinfo）。心跳只能让它可见，
    救不了链条；必须有一个总时长上限，到点掐掉、记 124、继续往下走。
    """
    source = text(COMMON)
    assert "$script:TimeoutExitCode = 124" in source
    assert re.search(
        r"\[ValidateRange\(1,\s*90000\)\]\[int\]\$TimeoutSeconds\s*=\s*3600", source
    ), "超时上限必须带 1..90000 的取值范围（覆盖 25h 墙钟），且默认 1 小时"

    chain = text(SCRIPTS / "refresh.ps1")
    # 墙钟不再是字面值：它由 `HF_FILL_ENABLED` 派生（DECISIONS #182）。跑兜底段的那台
    # 最长要 25 小时（`--until` 跨度封顶 23 小时 + 链头与收尾余量），写死 10 小时会在
    # 半路把兜底段斩掉——而兜底段存在的理由正是把链外的整段时间用掉。
    assert "Get-HfWallClockSeconds -Root $root" in chain, "刷新链的墙钟必须走派生函数"
    assert "36000" not in chain, "别退回写死的 10 小时"


def _wall_clock_hours(source: str, name: str) -> int:
    """从 ps1 里取 `$script:WallClockXxx = N * 3600` 的 N。

    写成 `N * 3600` 而不是秒数，是为了让「几小时」这个意思在源码里一眼可见——
    这次的事故就是从一个看不出含义的 `36000` 开始的。
    """
    match = re.search(rf"\$script:{name} = (\d+) \* 3600", source)
    assert match, f"{name} 必须写成 `N * 3600`"
    return int(match.group(1))


def test_墙钟必须大于兜底段最长窗口() -> None:
    """10 小时是兜底段还没挂回链上时的口径，现在只够给不跑兜底段的机器。

    兜底段从链尾跑到次日起点前十分钟，`--until` 的跨度封顶 `MAX_SPAN`（23 小时），
    加上链头那一小时——墙钟一旦小于它，「03:50 收工」就变成「14:00 被强杀」，
    而摘要里只剩一行 124，看不出是谁下的手。
    """
    from hf_data_crawl.platform.deadline import MAX_SPAN

    source = text(COMMON)
    longest = _wall_clock_hours(source, "WallClockWithFill") * 3600
    shortest = _wall_clock_hours(source, "WallClockChainOnly") * 3600

    assert longest > MAX_SPAN.total_seconds() + 3600, "兜底段的墙钟必须盖住最长窗口"
    assert shortest < MAX_SPAN.total_seconds(), "不跑兜底段时不该给到 23 小时以上"

    # 2026-12-01 的事故：墙钟 25h=90000s，ValidateRange 却只到 86400，任务启动即
    # 参数校验失败，连日志都没写。两边必须逐字对得上。
    upper = re.search(r"\[ValidateRange\(1,\s*(\d+)\)\]\[int\]\$TimeoutSeconds", source)
    assert upper, "Invoke-HfTask 的 TimeoutSeconds 必须带 ValidateRange"
    assert longest <= int(upper.group(1)), "墙钟不能超过 Invoke-HfTask 的允许上限"


def test_任务时限与墙钟是同一份口径() -> None:
    """两处各算一遍这个数，一处改了另一处不改不会报错。

    症状是「墙钟还没到，任务先把进程树掐了」——或者反过来，任务等墙钟，
    而墙钟又比设计窗口长，一整天的班次被 IgnoreNew 挡掉。故两边取值必须逐字相同。
    """
    source = text(COMMON)
    with_fill = _wall_clock_hours(source, "WallClockWithFill")
    chain_only = _wall_clock_hours(source, "WallClockChainOnly")

    setup = text(SCRIPTS / "setup-schedule.ps1")
    expected = f"$wallHours = if ($fillEnabled) {{ {with_fill} }} else {{ {chain_only} }}"
    assert expected in setup, "注册脚本的任务时限必须与 Get-HfWallClockSeconds 同值"
    assert "Hours = $wallHours" in setup, "任务时限得真的用上那个值"


def test_超时要杀进程树而不是只杀父进程() -> None:
    """`uv` 是启动器，python 与 hf-data-crawl.exe 都在它下面。

    只杀 uv 会留下攥着写锁的孤儿——后面每一步都会因「拿不到锁」而失败，
    比不杀更糟。故必须 `taskkill /T`（整棵进程树）。
    """
    source = text(COMMON)
    assert "function Stop-ProcessTree" in source
    assert "/T /F" in source, "taskkill 必须带 /T，否则只杀得掉启动器"
    assert "Start-Process" in source
    assert "-RedirectStandardOutput" in source
    # 旧的同步调用拿不到进程句柄，超时无从谈起；管道还可能在缓冲满时死锁。
    assert "@Arguments *>> $log" not in source


def test_所有任务脚本都传了墙钟上限() -> None:
    """漏一个脚本，就等于留了一处无限等。"""
    for path in sorted(SCRIPTS.glob("*.ps1")):
        if path.name == COMMON.name:
            continue
        source = text(path)
        if "Invoke-HfTask" not in source:
            continue
        assert "-TimeoutSeconds" in source, f"{path.name} 调了 Invoke-HfTask 却没给上限"


def test_日志头部在收尾时补写() -> None:
    """`Start-Process` 的重定向会截断目标文件，先写头必被冲掉。

    所以运行期由 OS 直接写正文（能实时 tail），收尾再拼「头 + 正文 + 尾」，
    格式与旧版一致。这条断言钉住那个拼接，别让头部悄悄消失。
    """
    source = text(COMMON)
    assert re.search(r"\$header\s*\+\s*\$body\s*\+\s*\$footer", source), (
        "收尾必须把「头 + 正文 + 尾」拼回去，先写头会被 Start-Process 截断"
    )
    # 末尾不能多出空行：MONITORING 承诺「末行带实耗秒数」，多一行空白就食言了。
    assert re.search(r"\.TrimEnd\(", source)
    # 正文不以换行收尾时，尾行会粘在最后一行输出后面。
    assert '$body.EndsWith("`n")' in source
