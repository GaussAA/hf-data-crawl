"""一次性导入 v30 打标结果为 `labels` 表（并迁移 `dataset_summary`）。

- v30 的行键是 `URL`（`https://huggingface.co/datasets/<repo path>`），不是它的数字 `id`。
  取 URL 里的 repo path（大小写精确）作为 `labels.id`——与 `datasets.parquet.id` 同一体系。
- 只取 8 个标签 + 置信度 + 依据/来源那一组列（labels 表的 schema），v30 的 60+ 列里其余
  历史列（`技术方向_v6`、`语言_原值` 等）不带。
- `dataset_summary` 从 `base_library_20261118.parquet` 按 `repo_id` 精确迁移；字面「未知」
  原样保留（不归一 NULL），与源表一致；没迁移到的为 NULL。
- `label_version` 写 `"v30"`；`labeled_at` 为空（v30 没有可信的打标时刻）。
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import polars as pl

from ...platform import LABELS_SCHEMA, TIMESTAMP, url_for
from ...platform.store import DatasetStore

#: 从 v30 同名搬过来的列（其余四列在导入时现造）。
_FROM_V30: tuple[str, ...] = tuple(
    column
    for column in LABELS_SCHEMA
    if column not in ("id", "dataset_summary", "label_version", "labeled_at")
)


@dataclass(frozen=True)
class ImportSummary:
    rows: int
    summary_rows: int
    label_version: str = "v30"


def import_v30(store: DatasetStore, v30_path: Path, base_library_path: Path) -> ImportSummary:
    """把 v30 打标文件导入 `labels` 表（覆盖写）。返回摘要。"""
    raw = pl.read_parquet(v30_path, columns=[*_FROM_V30, "URL"])
    keys = (
        raw["URL"]
        .str.strip_chars()
        .str.strip_chars_end("/")
        .str.replace(r"^https?://huggingface\.co/datasets/", "")
    )
    frame = raw.drop("URL").with_columns(keys.alias("id")).select(["id", *_FROM_V30])
    frame = frame.with_columns(
        pl.Series("url", [url_for(ident) for ident in frame["id"].to_list()]).alias("url")
    )
    if frame["id"].n_unique() != frame.height:
        raise ValueError("v30 的 URL 解析出的 repo path 不唯一，不能作为 labels.id")
    frame = frame.with_columns(
        pl.lit("v30").alias("label_version"),
        pl.lit(None).cast(TIMESTAMP).alias("labeled_at"),
    )

    base = pl.read_parquet(base_library_path, columns=["repo_id", "dataset_summary"])
    base = base.unique(subset=["repo_id"], keep="first")
    frame = frame.join(base, left_on="id", right_on="repo_id", how="left")
    frame = frame.select(list(LABELS_SCHEMA))
    store.write("labels", frame)
    summary_rows = frame.filter(pl.col("dataset_summary").is_not_null()).height
    return ImportSummary(rows=frame.height, summary_rows=summary_rows)
