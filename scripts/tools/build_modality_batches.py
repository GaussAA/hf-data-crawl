"""模态重判切批：只取「模态判断置信度 = 比较模糊」的行（54,429 行有 README）。

证据：README + card_configs 字段名 + preview 样例；不给旧判，避免锚定。
批次 40 行，写 .scratch/labeling-pilot/modality/batches/mXXXXX.jsonl。
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import polars as pl

V12 = Path("data/exports/hf_8label_v12_tech_20261127.parquet")
README = Path("data/enrich/readme.parquet")
PREVIEW = Path("data/enrich/preview.parquet")
OUT = Path(".scratch/labeling-pilot/modality")
MAX_CELL = 200
MAX_FIELDS = 12


def key_of(url: object) -> str:
    text = str(url or "").strip().lower().rstrip("/")
    return text.split("/datasets/", 1)[-1] if "/datasets/" in text else text


def squeeze(value: object) -> str:
    text = str(value)
    return text[:MAX_CELL] + "…" if len(text) > MAX_CELL else text


def load_readme() -> dict[str, str]:
    frame = pl.read_parquet(README, columns=["url", "status", "text"])
    texts: dict[str, str] = {}
    for row in frame.iter_rows(named=True):
        k = key_of(row["url"])
        if k and row["status"] == "ok" and row["text"] and len(row["text"]) > 200:
            texts.setdefault(k, row["text"])
    return texts


def load_features() -> dict[str, list[str]]:
    frame = pl.read_parquet("data/enrich/card_configs.parquet", columns=["id", "features"])
    table: dict[str, list[str]] = {}
    for row in frame.iter_rows(named=True):
        k = key_of(row["id"])
        if not k or k in table:
            continue
        try:
            feats = json.loads(row["features"] or "[]")
        except Exception:  # noqa: BLE001
            continue
        names = [f.get("name") for f in feats if isinstance(f, dict) and f.get("name")]
        if names:
            table[k] = names[:20]
    return table


def load_preview() -> dict[str, dict]:
    frame = pl.read_parquet(PREVIEW, columns=["id", "status", "features", "rows"])
    table: dict[str, dict] = {}
    for row in frame.iter_rows(named=True):
        if row["status"] != "ok" or not row["rows"]:
            continue
        try:
            rows = json.loads(row["rows"])
            feats = json.loads(row["features"] or "[]")
        except Exception:  # noqa: BLE001
            continue
        names = [f.get("name") for f in feats if isinstance(f, dict)]
        samples = []
        for item in rows[:5]:
            cells = item.get("row") if isinstance(item, dict) else None
            if isinstance(cells, dict):
                samples.append({k: squeeze(v) for k, v in list(cells.items())[:MAX_FIELDS]})
        if samples:
            table[key_of(row["id"])] = {"features": names, "rows": samples}
    return table


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--chunk", type=int, default=40)
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()

    batches = OUT / "batches"
    batches.mkdir(parents=True, exist_ok=True)
    print("读 README / features / preview …")
    texts = load_readme()
    features = load_features()
    previews = load_preview()
    print(f"readme={len(texts)} features={len(features)} preview={len(previews)}")

    frame = pl.read_parquet(
        V12, columns=["id", "URL", "数据集名称", "模态", "模态判断置信度"]
    ).filter(pl.col("模态判断置信度") == "比较模糊")
    if args.limit:
        frame = frame.head(args.limit)
    print(f"候选 {frame.height}")

    items = []
    for row in frame.iter_rows(named=True):
        k = key_of(row["URL"])
        text = texts.get(k)
        if not text:
            continue
        items.append(
            {
                "id": str(row["id"]),
                "url": row["URL"],
                "name": row["数据集名称"],
                "readme": text[:2000],
                "features": features.get(k, []),
                "preview": previews.get(k),
            }
        )

    items.sort(key=lambda item: item["id"])
    manifest = []
    for index in range(0, len(items), args.chunk):
        chunk = items[index : index + args.chunk]
        name = f"m{index // args.chunk:05d}"
        (batches / f"{name}.jsonl").write_text(
            "\n".join(json.dumps(item, ensure_ascii=False) for item in chunk) + "\n",
            encoding="utf-8",
        )
        manifest.append({"id": name, "rows": len(chunk)})
    (OUT / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False), encoding="utf-8")
    with_preview = sum(1 for item in items if item["preview"])
    print(f"rows={len(items)} batches={len(manifest)} with_preview={with_preview}")


if __name__ == "__main__":
    main()
