"""`docs` 体检域。

从 doctor.py 拆出的检查域；判定逻辑与阈值保持原样。
"""

from __future__ import annotations

from pathlib import Path

from ..check_context import RunContext
from ..finding import Finding


def agent_docs(root: Path) -> list[Path]:
    """`.agents/**/*.md`，跳过 worktree 副本与本机记忆。"""
    base = root / ".agents"
    return [
        path
        for path in sorted(base.rglob("*.md"))
        if not (_LOCAL_AGENT_DIRS & set(path.relative_to(base).parts))
    ]


_DEPRECATED_TERMS: dict[str, str] = {
    "hf-daily": "旧的日常链任务，2026-11-19 并入 hf-refresh",
    "hf-compact": "旧的压缩任务，已并入 refresh 的串行头",
    "hf-sizes": "旧的规模任务，已并入 refresh 的并行段",
    "hf-files": "旧的文件清单任务，已并入 refresh 的并行段",
    "hf-archive": "旧的归档任务，已并入 refresh 的串行尾",
    "hf-readme": "旧的 README 保鲜任务，已并入 refresh 的并行段",
    "daily.ps1": "旧链脚本，被 refresh.ps1 取代",
    "clean-readme": "回滚掉的物化命令",
    "readme_clean": "回滚掉的物化表",
    "31 列": "契约 v5 的列数，当前是 35",
}


_HISTORY_MARKERS = (
    "已删除",
    "已并入",
    "已取代",
    "取代",
    "历史",
    "不再",
    "旧任务",
    "旧链",
    "旧的",
    "v2 时",
    "v4 时",
    "契约 v4",
    "契约 v5",
)


_LOCAL_AGENT_DIRS = frozenset({"worktrees", "memory"})


def doc_drift(ctx: RunContext) -> Finding:
    """「讲现在」的文档里，还有没有在讲已弃用的概念。

    每次重构都会留下这类残渣：代码改了，而描述这套代码的散文散在 README、
    operations、skill 里各写一份。`check_docs_links.py` 只能验链接与编号落地，
    验不了「这段话说得对不对」——2026-11-19 刷新链与契约 v6 之后，一次人工审计
    找出 16 处过时。这项把它变成可执行的检查。

    判定刻意**窄**：只认一份固定的弃用词表，不猜「这句话是否过时」。宁可漏，
    不可误报——体检红了没人看，比漏报更糟。行内带「已删除 / 已并入 / 历史」这类
    词的豁免：MONITORING 里「旧的六个任务已删除」是现状说明，不是漂移。

    `.agents/worktrees` 与 `.agents/memory` 是本机状态，不参与扫描：前者会把整份
    历史 DECISIONS/ADR 带进来（2026-11-20 实测本机 34 条假红，CI 全绿），后者是
    记忆文件，里面的旧路径本就不该按「当前口径」要求。
    """
    root = ctx.store.root.parent
    targets = [
        root / "README.md",
        root / "AGENTS.md",
        root / "CODING_STANDARDS.md",
        root / "docs" / "README.md",
        root / "docs" / "TODO.md",
        *sorted((root / "docs" / "operations").glob("*.md")),
        *sorted((root / "docs" / "agents").glob("*.md")),
        *agent_docs(root),
    ]
    found: list[str] = []
    scanned = 0
    for path in targets:
        if not path.exists():
            continue
        scanned += 1
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            continue
        for line_no, line in enumerate(lines, 1):
            if any(marker in line for marker in _HISTORY_MARKERS):
                continue
            for term, reason in _DEPRECATED_TERMS.items():
                if term in line:
                    found.append(f"{path.name}:{line_no} 提到 `{term}`（{reason}）")
    if found:
        detail = "；".join(found[:5]) + (f"；等 {len(found)} 处" if len(found) > 5 else "")
        return Finding(True, f"文档口径：{detail}")
    return Finding(False, f"文档口径：{scanned} 份「讲现在」的文档没有已弃用概念")
