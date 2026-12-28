"""打标提示词与证据拼装——与 v30 同源。

- **模态**：`docs/labeling/modality.md` 全文 + 契约摘录（v30 模态重判用的同一套）。
- **技术方向 / 语言**：v30 当时实际用的精简提示词（与 `docs/labeling` 的差异按 v30 结果为准）。
- **benchmark / 学科答题**：`docs/labeling/benchmark.md` / `subject.md` 现文。

五个维度一次一条调用（`TASKS`），每个维度只把证据拼进 user 消息；证据来自 `readme`、
`card_configs.features`、`preview.rows` 三张表，有哪个用哪个。拼装格式沿 v30 的 `### id=…`。
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

#: 五个维度键（也是 labels 表里五组列的名字来源）。
TASKS: tuple[str, ...] = ("modal", "tech", "lang", "benchmark", "subject")


@dataclass(frozen=True)
class Evidence:
    """一个待打标库的可见证据。三项都缺时模型只能按规范落「未知/未涉及」。"""

    id: str
    readme: str = ""
    features: tuple[str, ...] = ()
    rows: tuple[dict[str, str], ...] = ()


#: 与 v30 模态重判同一份（`run_modal_v25.CONTRACT`）。
_MODAL_CONTRACT = """## 共用取证与输出要求（摘自 contract.md）

证据等级：A=有样例或字段结构可直接核对；B=只有 README 的结构/声明；B′=README 与样例冲突；C=仅名称/标签推断；D=证据不足。
置信度：完全确认｜较大把握｜比较模糊｜无法确认。只有 A/B 级才能给「完全确认/较大把握」；C 级封顶「比较模糊」；D 级必须给「未知」。
原则：先看样例与字段结构，再看 README；冲突以样例为准并降档；不得按名称猜测；宁可少判不可错判。
只输出 JSON 数组，每个元素：
{"id":"...","模态":"...","置信度":"完全确认|较大把握|比较模糊|无法确认","依据":"30-100字，写看到哪个字段/哪条样例"}
模态取值只能是：文本-普通文本、文本-对话、文本-问答对（QA）、文本-代码、文本-交互轨迹、音频、图片、视频、文档、多模、未知、其他。
"""

#: v30 技术方向重判用的精简提示词（`run_tech_v24.SYSTEM`）。
_TECH_SYSTEM = """你是数据标注质检员，按「技术方向」最新版规范（V2.3，14 类）判定，只输出 JSON 数组。

取值（逐字）：
通用智能体与工具使用｜编程与软件工程｜推理｜搜索问答｜语言理解与内容生成｜信息分类｜信息抽取｜翻译｜感知与多模态理解｜媒体生成与编辑｜机器人与具身智能｜安全对齐与可信性｜其他｜未知

判据要点：
- 推理：数学、形式化、逻辑、证明、符号推导；不是一般常识问答。
- 搜索问答：检索增强问答、基于文档/知识库作答、证据定位；不是生成创作。
- 语言理解与内容生成：写作、摘要、改写、翻译之外的语言任务、对话内容生成。
- 信息分类 / 信息抽取 / 翻译：按定义严格区分；翻译必须跨语言对齐。
- 其他：读到了内容但确实归不进任何具体类——理由里必须说明缺什么条件，并给二级方向。
- 未知：读不到内容/证据不足。
原则：归类即承诺，必须有正面证据（字段、标签、监督目标）；禁止按名称或领域惯例推测；
并列 ≤3 项，用 ｜ 分隔，只有多个独立任务时才并列。单任务只给一个归属。
依据写「看到哪个字段/哪句、为什么符合该类的硬条件」，20–80 字。"""

#: v30 语言重判用的精简提示词（`run_lang_v3.SYSTEM`）。
_LANG_SYSTEM = """你是数据标注质检员，按「语言」维规范判定，只输出 JSON 数组。

标签：中文、英文、多语言、混杂、不适用、未知。
- 多语言 = 中英之外的单一主语言；混杂 = 多种语言且无主语言（单一语言不足 90%）；
- 不适用 = 确认没有实质性自然语言文本（纯数值/ID/时间戳表、纯图片、纯音频、无 caption 视频）；
- 未知 = 信息不足。

判定顺序：
1. 先看 features 字段名：若有 text / instruction / prompt / question / answer / caption / description / transcript / sentence 等文本字段，进第 2 步；
2. 看样例：字段里出现成句的英文（或其它语言）→ 判对应语言；字段只有数值/ID/URL → 不适用；
3. features 全是数值/图片/音频等非文本字段，样例也无数值以外的文本 → 不适用；
4. 只有 README 用英文写、数据本身无文本 → 不适用（README 语言不是数据语言）；
5. README 只讲许可证/来源、读不到内容 → 未知。
依据写「看到哪个字段/哪句」，20–60 字。"""

_BENCHMARK_OUTPUT = """## 输出要求

只输出 JSON 数组，每个元素：
{"id":"...","是否为benchmark":"明确是|疑似是|未涉及","置信度":"完全确认|较大把握|比较模糊|无法确认","身份依据":"30-120字，写仓库内部哪条声明/结构支持该判定","是否仅上游涉及benchmark":false}
"""

_SUBJECT_OUTPUT = """## 输出要求

只输出 JSON 数组，每个元素：
{"id":"...","学科分类":"22 个候选学科之一，或 无；最多 2 个，用 、 分隔","学段分类":"K12|大学本科|硕博及以上|无","是否学科知识":"是|否","证据级":"A|B|B′|C|D","依据":"30-120字"}
"""

_OUTPUT_LINES: dict[str, str] = {
    "modal": '输出 JSON 数组：[{"id":"...","模态":"...","置信度":"...","依据":"..."}]',
    "tech": '输出 JSON 数组：[{"id":"...","技术方向":"...","置信度":"...","依据":"..."}]',
    "lang": '输出 JSON 数组：[{"id":"...","语言":"...","置信度":"...","依据":"..."}]',
    "benchmark": (
        '输出 JSON 数组：[{"id":"...","是否为benchmark":"明确是|疑似是|未涉及","置信度":"...",'
        '"身份依据":"...","是否仅上游涉及benchmark":false}]'
    ),
    "subject": (
        '输出 JSON 数组：[{"id":"...","学科分类":"...","学段分类":"...","是否学科知识":"是|否",'
        '"证据级":"A|B|B′|C|D","依据":"..."}]'
    ),
}


def _docs_dir() -> Path:
    """`docs/labeling/` 的真实路径（从包位置向上找；安装成 wheel 时找不到就报错）。"""
    here = Path(__file__).resolve()
    for parent in here.parents:
        candidate = parent / "docs" / "labeling"
        if (candidate / "modality.md").is_file():
            return candidate
    raise FileNotFoundError(
        "找不到 docs/labeling/（打标提示词要读仓库里的规范原文；请从仓库检出运行）"
    )


def system_prompt(task: str) -> str:
    """一个维度的 system 提示词（规范原文或 v30 精简版）。"""
    docs = _docs_dir()
    if task == "modal":
        spec = (docs / "modality.md").read_text(encoding="utf-8")
        return (
            "你是数据标注质检员，严格按下面的「模态」维度规范判定，只输出 JSON 数组。\n\n"
            + spec
            + "\n\n"
            + _MODAL_CONTRACT
        )
    if task == "tech":
        return _TECH_SYSTEM
    if task == "lang":
        return _LANG_SYSTEM
    if task == "benchmark":
        spec = (docs / "benchmark.md").read_text(encoding="utf-8")
        return (
            "你是数据标注质检员，严格按下面的「benchmark」维度规范判定，只输出 JSON 数组。\n\n"
            + spec
            + "\n\n"
            + _BENCHMARK_OUTPUT
        )
    if task == "subject":
        spec = (docs / "subject.md").read_text(encoding="utf-8")
        return (
            "你是数据标注质检员，严格按下面的「学科答题」维度规范判定，只输出 JSON 数组。\n\n"
            + spec
            + "\n\n"
            + _SUBJECT_OUTPUT
        )
    raise ValueError(f"未知的维度：{task!r}")


def user_prompt(task: str, chunk: list[Evidence]) -> str:
    """一批证据 + 输出格式（格式行与 v30 的 `build()` 同形）。"""
    lines = [f"本批 {len(chunk)} 行。", ""]
    for item in chunk:
        lines.append(f"### id={item.id}")
        if item.features:
            lines.append("features: " + ", ".join(item.features))
        for row in item.rows:
            lines.append("样例: " + json.dumps(row, ensure_ascii=False))
        lines.append("README: " + (item.readme or "(无)"))
        lines.append("")
    lines.append(_OUTPUT_LINES[task])
    return "\n".join(lines)
