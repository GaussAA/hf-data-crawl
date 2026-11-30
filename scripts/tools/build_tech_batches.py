"""技术方向重标切批：带 README，能命中 preview 的就把样例行内联进批次。

范围：`技术方向_v8 = 其他`（305,916 行）——v8 里最大的一块兜底。
判定侧只读批次，不联网；样例来自 preview 表（由 preview_queue.py 预取）。
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import polars as pl

V10 = Path("data/exports/hf_8label_v10_subject_20261124.parquet")
README = Path("data/enrich/readme.parquet")
PREVIEW = Path("data/enrich/preview.parquet")
OUT = Path(".scratch/labeling-pilot/tech")
BATCHES = OUT / "batches"
MAX_CELL = 200
MAX_FIELDS = 12


def key_of(url: object) -> str:
    text = str(url or "").strip().lower().rstrip("/")
    return text.split("/datasets/", 1)[-1] if "/datasets/" in text else text


def squeeze_cell(value: object) -> str:
    text = str(value)
    return text[:MAX_CELL] + "…" if len(text) > MAX_CELL else text


def load_readme() -> dict[str, str]:
    frame = pl.read_parquet(README, columns=["url", "status", "text"])
    texts: dict[str, str] = {}
    for row in frame.iter_rows(named=True):
        key = key_of(row["url"])
        if key and row["status"] == "ok" and row["text"]:
            texts.setdefault(key, row["text"])
    return texts


def load_preview() -> dict[str, dict]:
    frame = pl.read_parquet(
        PREVIEW, columns=["id", "status", "features", "rows", "config", "split"]
    )
    table: dict[str, dict] = {}
    for row in frame.iter_rows(named=True):
        if row["status"] != "ok" or not row["rows"]:
            continue
        try:
            rows = json.loads(row["rows"])
            features = json.loads(row["features"] or "[]")
        except Exception:  # noqa: BLE001
            continue
        names = [item.get("name") for item in features if isinstance(item, dict)]
        samples = []
        for item in rows[:5]:
            cells = item.get("row") if isinstance(item, dict) else None
            if not isinstance(cells, dict):
                continue
            samples.append(
                {key: squeeze_cell(value) for key, value in list(cells.items())[:MAX_FIELDS]}
            )
        if samples:
            table[key_of(row["id"])] = {
                "config": row["config"],
                "split": row["split"],
                "features": names,
                "rows": samples,
            }
    return table


def load_features() -> dict[str, list[str]]:
    """card_configs 里已有的字段名（API 抓过一次，零网络）。"""
    frame = pl.read_parquet("data/enrich/card_configs.parquet", columns=["id", "features"])
    table: dict[str, list[str]] = {}
    for row in frame.iter_rows(named=True):
        key = key_of(row["id"])
        if not key or key in table:
            continue
        try:
            features = json.loads(row["features"] or "[]")
        except Exception:  # noqa: BLE001
            continue
        names = [
            item.get("name") for item in features if isinstance(item, dict) and item.get("name")
        ]
        if names:
            table[key] = names[:20]
    return table


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=0, help="只切前 N 行做试跑")
    parser.add_argument("--chunk", type=int, default=30)
    parser.add_argument(
        "--min-readme", type=int, default=0, help="只保留 README 长度不少于 N 的行（0 = 不过滤）"
    )
    parser.add_argument(
        "--target",
        choices=("old", "v8"),
        default="old",
        help="old = 交付列（旧 17 类）的 未知/空/其他；v8 = V2.3 列的 其他",
    )
    args = parser.parse_args()

    out_dir = OUT if args.target == "old" else OUT.with_name("tech_v8")
    batches_dir = out_dir / "batches"
    batches_dir.mkdir(parents=True, exist_ok=True)
    print("读 README / preview / card_configs …")
    texts = load_readme()
    previews = load_preview()
    features = load_features()
    print(f"readme={len(texts)} preview_ok={len(previews)} feature_names={len(features)}")

    frame = pl.read_parquet(
        V10, columns=["id", "URL", "数据集名称", "模态", "技术方向", "技术方向_v8"]
    )
    if args.target == "v8":
        frame = frame.filter(pl.col("技术方向_v8") == "其他")
    else:
        frame = frame.filter(
            pl.col("技术方向").is_null() | pl.col("技术方向").is_in(["未知", "其他"])
        )
    if args.limit:
        frame = frame.head(args.limit)
    print(f"候选 {frame.height} 行（target={args.target}）")

    items = []
    with_preview = 0
    for row in frame.iter_rows(named=True):
        key = key_of(row["URL"])
        text = texts.get(key) or ""
        preview = previews.get(key)
        feature_names = features.get(key) or []
        if preview:
            with_preview += 1
        items.append(
            {
                "id": str(row["id"]),
                "url": row["URL"],
                "name": row["数据集名称"],
                "modality": row["模态"],
                "old_tech": row["技术方向"],
                "readme": text[:1500],
                "readme_status": "ok" if text else "missing",
                "features": feature_names,
                "preview": preview,
            }
        )

    items.sort(key=lambda item: item["id"])
    if args.min_readme:
        items = [item for item in items if len(item["readme"]) >= args.min_readme]
    manifest = []
    for index in range(0, len(items), args.chunk):
        chunk = items[index : index + args.chunk]
        name = f"t{index // args.chunk:05d}"
        (batches_dir / f"{name}.jsonl").write_text(
            "\n".join(json.dumps(item, ensure_ascii=False) for item in chunk) + "\n",
            encoding="utf-8",
        )
        manifest.append({"id": name, "rows": len(chunk)})
    (out_dir / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False), encoding="utf-8"
    )
    print(f"批次 {len(manifest)}，带 preview 的行 {with_preview}/{len(items)}")


if __name__ == "__main__":
    main()
