"""伴随导出 `data/exports/datasets_labeled.parquet`——与 datasets.parquet 逐行 1:1。

- 行集与行序取自 **当天的** `data/exports/datasets.parquet`（`id` 列）；
- 列 = `id` + `labels` 表全部标签列（含 `dataset_summary` / `label_version` / `labeled_at`）；
- 没打过标签的行保留：打标列与 `label_version` 都是 NULL——**NULL = 未打标**，
  与标签值「未知」（判过但无结论）是两回事；
- 是只读投影、可重建：删了重跑 `export-labeled` 即可。`datasets.parquet` 本身不动。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import polars as pl

from ...platform import LABELS_SCHEMA
from ...platform.atomic import write_parquet
from ...platform.store import DatasetStore
from ..wide import export_path

#: 伴随导出的落点（与 datasets.parquet 同目录）。写入口与 doctor 都从这里取。
LABELED_RELATIVE = Path("exports") / "datasets_labeled.parquet"


class LabeledExportError(RuntimeError):
    """伴随导出失败（datasets.parquet 还没生成、或行数对不上）。"""


@dataclass(frozen=True)
class LabeledExportSummary:
    path: Path
    rows: int
    columns: int
    bytes: int
    labeled: int

    def as_dict(self) -> dict[str, object]:
        return {
            "path": str(self.path),
            "rows": self.rows,
            "columns": self.columns,
            "bytes": self.bytes,
            "labeled": self.labeled,
        }


def labeled_export_path(store: DatasetStore) -> Path:
    """伴随导出的默认落点。"""
    return store.root / LABELED_RELATIVE


def export_labeled(store: DatasetStore) -> LabeledExportSummary:
    """按 datasets.parquet 的行集左连 labels 表，写出 datasets_labeled.parquet。"""
    wide = export_path(store)
    if not wide.exists():
        raise LabeledExportError(f"宽表导出不存在：{wide}；先跑 export-wide")
    # `url` 一律取 datasets.parquet 的那一列（未打标的行也有值）；labels 表里的 url 不用。
    ids = pl.read_parquet(wide, columns=["id", "url"])
    labels = store.read("labels") if store.has("labels") else pl.DataFrame(schema=LABELS_SCHEMA)
    columns = list(LABELS_SCHEMA)

    missing = [name for name in columns if name not in labels.columns]
    if missing:
        raise LabeledExportError(f"labels 表缺列：{missing}")
    # id 取 datasets.parquet 的那一列；labels 里多出来的 id（已下架）自然不出现。
    attached = labels.select([name for name in columns if name not in ("url",)])
    merged = ids.join(attached, on="id", how="left")
    if merged.height != ids.height:
        raise LabeledExportError(
            f"左连后行数变了：{merged.height} ≠ {ids.height}（labels.id 必须唯一）"
        )
    merged = merged.select(columns)
    destination = labeled_export_path(store)
    write_parquet(merged, destination)
    labeled = merged.filter(pl.col("label_version").is_not_null()).height
    return LabeledExportSummary(
        path=destination,
        rows=merged.height,
        columns=merged.width,
        bytes=os.path.getsize(destination),
        labeled=labeled,
    )
