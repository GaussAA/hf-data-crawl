"""8label 标签库审计与归一（v8 → v9）：标缺陷、清越界、排复标队列。

为什么不是「补理由」
------------------
v8 没有 `<维度>判断理由` 列，也没有记录样例证据（`evidence_has_sample` 全假）。理由无法从
标签反推——硬写只会得到复述，违反「不编造证据」。所以这里只做能从数据本身验证的三件事：

1. **归一**越界取值（如 `多语言（需增加备注说明语言）` → `多语言`），原值留在 `语言_原值`；
2. **标出**自相矛盾（`否` 却带学科/学段）、`是` 但学段缺失、解析失败；
3. **排队**：按「先动哪一批」给每行一个复标优先级，供按 docs/labeling 重跑。

真正补理由要按 `docs/labeling/` 重新取证，不是本脚本能做的事。

用法：
    uv run python scripts/tools/audit_labels.py
    uv run python scripts/tools/audit_labels.py --input data/exports/hf_8label_v8_20261120.parquet

产物（默认写 data/exports/，随 data/ 忽略、不入库）：
    hf_8label_v9_audited_<YYYYMMDD>.parquet   原列 + 审计列
    hf_8label_v9_defects_<YYYYMMDD>.csv       自洽性非 ok 的行
    hf_8label_v9_report_<YYYYMMDD>.md         统计与下一步
"""

from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

import polars as pl

#: 语言维的 6 个允许取值（见 docs/labeling/language.md）。
LANGUAGE_LABELS = ("中文", "英文", "多语言", "混杂", "不适用", "未知")
#: 越界取值 → 规范取值。目前只有一条，来自把标注备注写进了标签列。
LANGUAGE_ALIASES = {"多语言（需增加备注说明语言）": "多语言"}
#: 学段的三个非空档。
STAGES = ("K12", "大学本科", "硕博及以上")
#: 空的学科/学段用「无」表示，不是 null。
NONE_LABEL = "无"
#: 技术方向的兜底取值：这两类占全库一半以上，是最该重判的部分。
DIRECTION_FALLBACK = ("其他", "未知")
#: 复标优先级，按「先动哪一批」排序。
PRIORITIES = ("P0矛盾", "P1学科待补", "P2技术方向兜底", "P3语言未知", "P4其余")


def _has_text(column: str) -> pl.Expr:
    """该列有非空、非空串的文本。"""
    return pl.col(column).cast(pl.Utf8).is_not_null() & (pl.col(column).cast(pl.Utf8) != "")


def _join_flags(flags: list[tuple[str, str]]) -> pl.Expr:
    """把命中的缺陷码用｜连起来；都不命中时为 "ok"。

    入参是「布尔列名 + 缺陷码」。每段只引用一次布尔列，避免把同一棵子树在多个 when
    分支里重复求值——百万行上那是几十倍的代价。
    """
    pieces = [
        pl.when(pl.col(name)).then(pl.lit(code + "｜")).otherwise(pl.lit(""))
        for name, code in flags
    ]
    joined = pl.concat_str(pieces).str.strip_chars_end("｜")
    return pl.when(joined == "").then(pl.lit("ok")).otherwise(joined)


def audit_frame(frame: pl.LazyFrame) -> pl.LazyFrame:
    """给一帧 v8 追加审计列并归一可归一的缺陷。纯函数：不读写文件。"""
    required = (
        "是否学科知识",
        "学科分类",
        "学段分类",
        "语言",
        "技术方向_v8",
        "身份依据",
        "语言覆盖说明",
        "parse_ok",
        "需人工复核",
    )
    missing = [name for name in required if name not in frame.collect_schema().names()]
    if missing:
        raise ValueError(f"输入缺列：{missing}")

    subject_flag = pl.col("是否学科知识").cast(pl.Utf8)
    is_yes = subject_flag == "是"
    is_no = subject_flag == "否"
    subject = pl.col("学科分类").cast(pl.Utf8).fill_null(NONE_LABEL).replace({"": NONE_LABEL})
    stage = pl.col("学段分类").cast(pl.Utf8).fill_null(NONE_LABEL).replace({"": NONE_LABEL})
    language = pl.col("语言").cast(pl.Utf8)

    # 布尔列先算一次，后面所有字符串列只引用列名，不重复展开表达式树。
    flagged = frame.with_columns(
        (is_no & (subject != NONE_LABEL)).alias("_f_no_subject"),
        (is_no & stage.is_in(STAGES)).alias("_f_no_stage"),
        (is_yes & (stage == NONE_LABEL)).alias("_f_yes_no_stage"),
        (is_yes & (subject == NONE_LABEL) & (stage == NONE_LABEL)).alias("_f_yes_none"),
        (language.is_not_null() & (language != "") & ~language.is_in(LANGUAGE_LABELS)).alias(
            "_f_language"
        ),
        pl.col("parse_ok").eq(False).fill_null(False).alias("_f_parse"),
    )

    consistency = _join_flags(
        [
            ("_f_no_subject", "否含学科"),
            ("_f_no_stage", "否含学段"),
            ("_f_yes_no_stage", "是但学段无"),
            ("_f_yes_none", "是但全无"),
            ("_f_language", "语言越界"),
            ("_f_parse", "解析失败"),
        ]
    )

    # 归一：越界语言按别名改判；`否` 的行学科与学段一律置「无」（规则：否 ⇒ 无）。
    language_clean = (
        pl.when(pl.col("_f_language")).then(language.replace(LANGUAGE_ALIASES)).otherwise(language)
    )
    subject_clean = pl.when(is_no).then(pl.lit(NONE_LABEL)).otherwise(subject)
    stage_clean = pl.when(is_no).then(pl.lit(NONE_LABEL)).otherwise(stage)

    has_language_prose = _has_text("语言覆盖说明")
    has_benchmark_prose = _has_text("身份依据")
    trail = (
        pl.when(has_language_prose & has_benchmark_prose)
        .then(pl.lit("语言+benchmark"))
        .when(has_language_prose)
        .then(pl.lit("仅语言"))
        .when(has_benchmark_prose)
        .then(pl.lit("仅benchmark"))
        .otherwise(pl.lit("无"))
    )

    direction = pl.col("技术方向_v8").cast(pl.Utf8)
    priority = (
        pl.when(consistency != "ok")
        .then(pl.lit(PRIORITIES[0]))
        .when(is_yes)
        .then(pl.lit(PRIORITIES[1]))
        .when(direction.is_null() | direction.is_in(DIRECTION_FALLBACK))
        .then(pl.lit(PRIORITIES[2]))
        .when(language_clean == "未知")
        .then(pl.lit(PRIORITIES[3]))
        .otherwise(pl.lit(PRIORITIES[4]))
    )

    # 备注只给动过的行：原值 + 处置，便于人工复核时不用回原表。
    note = (
        pl.when(pl.col("_f_language"))
        .then(
            pl.concat_str(
                [
                    pl.lit("语言越界：原值="),
                    language,
                    pl.lit(" → 多语言；清单完整性=待确认"),
                ]
            )
        )
        .when(pl.col("_f_no_subject") | pl.col("_f_no_stage"))
        .then(
            pl.concat_str(
                [
                    pl.lit("否含学科/学段：原 "),
                    subject,
                    pl.lit(" / "),
                    stage,
                    pl.lit(" → 无 / 无"),
                ]
            )
        )
        .when(pl.col("_f_yes_no_stage"))
        .then(pl.lit("是但学段无：保留原标签，未推断学段，待复核"))
        .when(pl.col("_f_parse"))
        .then(pl.lit("原库解析失败（parse_ok=false），标签可能不可靠"))
        .otherwise(pl.lit(""))
    )

    return flagged.with_columns(
        pl.when(pl.col("_f_language"))
        .then(language)
        .otherwise(pl.lit(None, dtype=pl.Utf8))
        .alias("语言_原值"),
        language_clean.alias("语言"),
        subject_clean.alias("学科分类"),
        stage_clean.alias("学段分类"),
        pl.when(pl.col("_f_language"))
        .then(pl.lit("待确认"))
        .otherwise(pl.col("清单完整性").cast(pl.Utf8).fill_null(""))
        .alias("清单完整性"),
        (pl.col("需人工复核").fill_null(False) | (consistency != "ok")).alias("需人工复核"),
        consistency.alias("自洽性"),
        trail.alias("留痕范围"),
        priority.alias("复标优先级"),
        note.alias("审计备注"),
    ).drop(
        "_f_no_subject", "_f_no_stage", "_f_yes_no_stage", "_f_yes_none", "_f_language", "_f_parse"
    )


def _report(frame: pl.DataFrame, gaps: dict[str, int], source: Path, outputs: list[Path]) -> str:
    lines = [
        "# 8label v9 审计报告",
        "",
        f"- 输入：`{source}`",
        f"- 行数：{frame.height}",
        *[f"- 输出：`{path}`" for path in outputs],
        "",
        "## 复标优先级",
        "",
        "| 优先级 | 含义 | 行数 |",
        "|---|---|---|",
    ]
    meaning = {
        "P0矛盾": "自洽性非 ok（越界、矛盾、解析失败），先修数据",
        "P1学科待补": "学科=是，缺判断理由与样例证据",
        "P2技术方向兜底": "技术方向为其他/未知，需重判",
        "P3语言未知": "语言=未知，需补证重判",
        "P4其余": "标签在，只缺理由",
    }
    counts = {
        row["复标优先级"]: row["len"] for row in frame.group_by("复标优先级").len().to_dicts()
    }
    for priority in PRIORITIES:
        lines.append(f"| {priority} | {meaning[priority]} | {counts.get(priority, 0)} |")

    lines += ["", "## 缺陷", "", "| 缺陷码 | 行数 | 处置 |", "|---|---|---|"]
    actions = {
        "否含学科": "学科置无，标复核",
        "否含学段": "学段置无，标复核",
        "是但学段无": "保留标签，标复核（不猜学段）",
        "是但全无": "保留标签，标复核（学科与学段都缺）",
        "语言越界": "别名归一为多语言，原值进语言_原值",
        "解析失败": "标复核（parse_ok=false）",
    }
    for code, action in actions.items():
        hit = frame.filter(pl.col("自洽性").str.contains(code, literal=True)).height
        lines.append(f"| {code} | {hit} | {action} |")

    lines += ["", "## 留痕范围", "", "| 有散文留痕的维度 | 行数 |", "|---|---|"]
    for row in frame.group_by("留痕范围").len().sort("len", descending=True).to_dicts():
        lines.append(f"| {row['留痕范围']} | {row['len']} |")
    lines.append("")
    lines.append(
        "注意：`留痕范围` 只统计 `身份依据` 与 `语言覆盖说明`。v8 **没有任何** "
        "`<维度>判断理由` 列——模态、技术方向、学科三维连散文留痕都没有；"
        "语言与 benchmark 有的是覆盖说明/身份依据，不等于 K6 要求的判断理由。"
    )

    lines += [
        "",
        "## 维度缺口（按列统计，不扣去重）",
        "",
        "| 维度 | 缺口 | 行数 |",
        "|---|---|---|",
    ]
    lines.append(f"| 学科 | 是，但无判断理由 | {gaps['学科是']} |")
    lines.append(f"| 技术方向 | 其他 / 未知 | {gaps['技术方向兜底']} |")
    lines.append(f"| 语言 | 未知 | {gaps['语言未知']} |")
    lines.append(f"| 五维 | 无任何散文留痕 | {gaps['无散文留痕']} |")
    lines.append("")
    lines.append(
        "**上面优先级表里的行数是「扣掉前面批次后剩下的」**，所以 P3 只有 "
        f"{counts.get('P3语言未知', 0)}，而语言未知的总缺口是 {gaps['语言未知']}——"
        "大部分已先被 P2 的技术方向兜底收走。排工期看上表，估工作量看这张。"
    )

    lines += [
        "",
        "## 下一步",
        "",
        "按 `docs/labeling/contract.md` 重新取证，顺序按上表优先级。粗估成本",
        "（每条 = `/info` + `/rows` + README，约 3 次请求，10 req/s）：",
        "",
        "| 批次 | 行数 | 约需请求 | 约需时长（串行 10 req/s） |",
        "|---|---|---|---|",
    ]
    for priority in PRIORITIES[:4]:
        count = counts.get(priority, 0)
        if not count:
            continue
        hours = count * 3 / 10 / 3600
        lines.append(f"| {priority} | {count} | {count * 3:,} | {hours:.1f} 小时 |")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="8label 标签库审计与归一")
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data/exports/hf_8label_v8_20261120.parquet"),
        help="v8 标签库 parquet",
    )
    parser.add_argument("--out-dir", type=Path, default=Path("data/exports"))
    parser.add_argument("--date", default=date.today().strftime("%Y%m%d"))
    args = parser.parse_args(argv)

    if not args.input.is_file():
        print(f"找不到输入：{args.input}")
        return 1

    source = pl.scan_parquet(args.input)
    audited = audit_frame(source)

    stem = f"hf_8label_v9_{args.date}"
    args.out_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = args.out_dir / f"{stem}_audited.parquet"
    defects_path = args.out_dir / f"{stem}_defects.csv"
    report_path = args.out_dir / f"{stem}_report.md"

    audited.sink_parquet(parquet_path, compression="zstd")

    defects = (
        pl.scan_parquet(parquet_path)
        .filter(pl.col("自洽性") != "ok")
        .select(
            "id",
            "URL",
            "数据集名称",
            "自洽性",
            "审计备注",
            "学科分类",
            "学段分类",
            "语言",
            "语言_原值",
            "技术方向_v8",
            "prompt_version",
        )
        .collect()
    )
    defects.write_csv(defects_path)

    summary = pl.scan_parquet(parquet_path).select("复标优先级", "自洽性", "留痕范围").collect()
    gaps = (
        pl.scan_parquet(parquet_path)
        .select(
            (pl.col("是否学科知识") == "是").sum().alias("学科是"),
            (pl.col("技术方向_v8").is_null() | pl.col("技术方向_v8").is_in(DIRECTION_FALLBACK))
            .sum()
            .alias("技术方向兜底"),
            (pl.col("语言") == "未知").sum().alias("语言未知"),
            (pl.col("留痕范围") == "无").sum().alias("无散文留痕"),
        )
        .collect()
        .to_dicts()[0]
    )
    report = _report(summary, gaps, args.input, [parquet_path, defects_path, report_path])
    report_path.write_text(report, encoding="utf-8")

    print(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
