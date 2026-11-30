"""判读表自检：键都在输入表里、列名都声明过、判读三列无空值、论文链接格式合法。

跑法（仓库根目录）：
    uv run python requests/REQ-0005-backfill-CAD数据集信息补充/method/scripts/verify_overrides.py
退出码 0 = 通过；1 = 有一处对不上（逐条打印）。
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml
from openpyxl import load_workbook

from hf_data_crawl.delivery.backfill import FillError, parse_reference

REQUEST_DIR = Path(__file__).resolve().parents[2]
INPUT = REQUEST_DIR / "input" / "CAD数据信息补充.xlsx"
SPEC = REQUEST_DIR / "spec.yaml"
OVERRIDES = REQUEST_DIR / "overrides.json"

JUDGED = ("是否有测试集", "构造方式", "数据模态", "技术方向", "语种", "是否benchmark")
PAPER = re.compile(
    r"^https?://(arxiv\.org/abs/|proceedings\.|openreview\.net/|doi\.org/|aclanthology\.org/|dl\.acm\.org/|ieeexplore\.)"
)


def main() -> int:
    spec = yaml.safe_load(SPEC.read_text(encoding="utf-8"))
    declared = set(spec["fill"]["columns"])
    overrides = json.loads(OVERRIDES.read_text(encoding="utf-8"))

    workbook = load_workbook(INPUT, data_only=True)
    sheet = workbook[workbook.sheetnames[0]]
    rows = list(sheet.iter_rows(values_only=True))
    header = [str(value or "").strip() for value in rows[0]]
    key_index = header.index(spec["fill"]["source"]["key_column"])
    ids: set[str] = set()
    bad_rows: list[str] = []
    for row in rows[1:]:
        raw = row[key_index]
        if raw in (None, ""):
            continue
        try:
            ids.add(parse_reference(str(raw)))
        except FillError:
            bad_rows.append(str(raw))

    problems: list[str] = []
    unknown_ids = sorted(set(overrides) - ids)
    unknown_columns = sorted(
        {column for values in overrides.values() for column in values} - declared
    )
    if unknown_ids:
        problems.append(f"判读表里有 {len(unknown_ids)} 个键不在输入表：{unknown_ids[:8]}")
    if unknown_columns:
        problems.append(f"判读表里有未声明的列：{unknown_columns}")

    empty_judged = [
        f"{ds_id}/{column}"
        for ds_id, values in overrides.items()
        for column in JUDGED
        if column in values and str(values[column]).strip() == ""
    ]
    if empty_judged:
        problems.append(f"判读列出现空值（应直接不写该键）：{empty_judged[:8]}")

    bad_paper = [
        f"{ds_id}: {values['论文URL']}"
        for ds_id, values in overrides.items()
        if "论文URL" in values and not PAPER.match(str(values["论文URL"]))
    ]
    if bad_paper:
        problems.append(f"论文URL 格式可疑：{bad_paper[:8]}")

    bench_values = {"是", "疑似是", "否"}
    bad_bench = [
        f"{ds_id}: {values['是否benchmark']}"
        for ds_id, values in overrides.items()
        if "是否benchmark" in values and values["是否benchmark"] not in bench_values
    ]
    if bad_bench:
        problems.append(f"是否benchmark 取值越界（应 ∈ {sorted(bench_values)}）：{bad_bench[:8]}")

    print(f"输入行：{len(ids)} 可解析 / {len(bad_rows)} 无法解析（{bad_rows[:3]}）")
    print(f"判读表：{len(overrides)} 个库；声明列 {len(declared)} 个")
    for column in JUDGED:
        count = sum(1 for values in overrides.values() if values.get(column))
        print(f"  {column}: {count}")
    paper = sum(1 for values in overrides.values() if values.get("论文URL"))
    print(f"  论文URL（判读补充）: {paper}")

    if problems:
        print(f"\n发现 {len(problems)} 个问题：")
        for item in problems:
            print(f"  - {item}")
        return 1
    print("\n自检通过。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
