"""标签库审计器的回归测试。

钉住五件事：越界语言被归一且原值留痕；`否` 行的学科/学段被清空；`是` 但学段缺失
只标复核、不猜学段；复标优先级按「先动哪一批」排序；缺列时不产出半截文件。
否则审计器很容易退化成「把原表抄一遍」。

一次 CLI 运行覆盖前四条（模块级 fixture），缺列场景单独跑一次。
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "tools" / "audit_labels.py"
DATE = "20260101"


def _frame(drop: str | None = None) -> pl.DataFrame:
    """8 行覆盖 P0–P4；`drop` 用于构造缺列场景。"""
    data: dict[str, list[object]] = {
        "id": [str(index) for index in range(1, 9)],
        "URL": [f"https://huggingface.co/datasets/org/ds{index}" for index in range(1, 9)],
        "数据集名称": [f"ds{index}" for index in range(1, 9)],
        "是否学科知识": ["是", "否", "是", "是", "是", "否", "否", "否"],
        "学科分类": ["数学", "计算机科学", "无", "数学", "数学", "无", "无", "无"],
        "学段分类": ["K12", "大学本科", "无", "K12", "K12", "无", "无", "无"],
        "语言": [
            "多语言（需增加备注说明语言）",
            "英文",
            "英文",
            "英文",
            "英文",
            "英文",
            "未知",
            "英文",
        ],
        "技术方向_v8": ["推理", "其他", "推理", "推理", "推理", "其他", "推理", "推理"],
        "身份依据": ["依据", "依据", "依据", "依据", "依据", "依据", "依据", "依据"],
        "语言覆盖说明": ["覆盖", "覆盖", "覆盖", "覆盖", "覆盖", "覆盖", "覆盖", "覆盖"],
        "parse_ok": [True, True, True, False, True, True, True, True],
        "需人工复核": [False] * 8,
        "清单完整性": ["", "", "", "", "", "", "", ""],
        "prompt_version": ["20261116-full-v3"] * 8,
    }
    if drop is not None:
        data.pop(drop)
    return pl.DataFrame(data)


def _run(tmp_path: Path, frame: pl.DataFrame) -> subprocess.CompletedProcess[str]:
    source = tmp_path / "labels.parquet"
    frame.write_parquet(source)
    return subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--input",
            str(source),
            "--out-dir",
            str(tmp_path / "out"),
            "--date",
            DATE,
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        check=False,
    )


@pytest.fixture(scope="module")
def audited(tmp_path_factory: pytest.TempPathFactory) -> pl.DataFrame:
    tmp = tmp_path_factory.mktemp("audit")
    result = _run(tmp, _frame())
    assert result.returncode == 0, result.stderr
    return pl.read_parquet(tmp / "out" / f"hf_8label_v9_{DATE}_audited.parquet").sort("id")


def test_越界语言被归一且原值留痕(audited: pl.DataFrame) -> None:
    row = audited.filter(pl.col("id") == "1").row(0, named=True)

    assert row["语言"] == "多语言"
    assert row["语言_原值"] == "多语言（需增加备注说明语言）"
    assert row["清单完整性"] == "待确认"
    assert row["自洽性"] == "语言越界"
    assert row["需人工复核"] is True
    assert row["审计备注"].startswith("语言越界")


def test_否行的学科与学段被清空(audited: pl.DataFrame) -> None:
    row = audited.filter(pl.col("id") == "2").row(0, named=True)

    assert (row["学科分类"], row["学段分类"]) == ("无", "无")
    assert "否含学科" in row["自洽性"]
    assert "否含学段" in row["自洽性"]
    assert row["审计备注"].startswith("否含学科")


def test_是但学段缺失只标复核不猜学段(audited: pl.DataFrame) -> None:
    row = audited.filter(pl.col("id") == "3").row(0, named=True)

    assert row["学段分类"] == "无"
    assert "是但学段无" in row["自洽性"]
    assert "是但全无" in row["自洽性"]
    assert row["需人工复核"] is True


def test_复标优先级按缺口排序(audited: pl.DataFrame) -> None:
    assert audited["复标优先级"].to_list() == [
        "P0矛盾",
        "P0矛盾",
        "P0矛盾",
        "P0矛盾",
        "P1学科待补",
        "P2技术方向兜底",
        "P3语言未知",
        "P4其余",
    ]
    # 只有 P0 行有处置备注：P1–P4 没动数据，不该出现说明。
    assert [note != "" for note in audited["审计备注"].to_list()] == [
        True,
        True,
        True,
        True,
        False,
        False,
        False,
        False,
    ]


def test_缺列时不产出文件(tmp_path: Path) -> None:
    result = _run(tmp_path, _frame(drop="技术方向_v8"))

    assert result.returncode == 1
    assert "ValueError" in result.stderr
    assert not (tmp_path / "out" / f"hf_8label_v9_{DATE}_audited.parquet").exists()
