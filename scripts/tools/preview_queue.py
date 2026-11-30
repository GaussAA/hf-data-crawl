"""队列式样例预取：名单 → 跳过已定局 → 抓 viewer 前几行 → 并入 preview 表。

为什么不让判定 agent 自己抓
--------------------------
同一库会在 5 个维度、多个批次里出现；并发各抓一次等于放大请求、还会让同一库
看到两套样例（标签不可复现）。这里做成**一个队列、一次抓取、全维复用**：
判定侧只读 preview 表，不联网。

与 `hf-data-crawl fetch-preview --ids` 的区别
-------------------------------------------
那条命令按 `--top` 从底库现算候选，适合「按热度铺一批」；这里读的是**给定的名单**
（切批器算出来的缺口），并复用同一条抓取/暂存/合并链路，避免第二套事实。

用法
----
    uv run python scripts/tools/preview_queue.py --queue .scratch/labeling-pilot/queue.txt --limit 200
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import date
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from hf_data_crawl.acquire.batch import StagingWriter as StagingDirWriter  # noqa: E402
from hf_data_crawl.acquire.commands import _open_transport  # noqa: E402
from hf_data_crawl.acquire.merge import merge_staged  # noqa: E402
from hf_data_crawl.acquire.preview import (  # noqa: E402
    AUTO_CONFIG,
    DEFAULT_RATE,
    PREVIEW_FLUSH_EVERY,
    PREVIEW_MERGE,
    HfPreviewApi,
    PreviewFetcher,
)
from hf_data_crawl.platform.store import DatasetStore  # noqa: E402

#: 已定局的状态：`ok` 与 `unavailable` 都不再重抓，`error` 才值得再试。
SETTLED = {"ok", "unavailable"}


def read_queue(path: Path) -> list[str]:
    text = path.read_text(encoding="utf-8").strip()
    if text.startswith("["):
        import json

        items = json.loads(text)
        return [str(item).strip() for item in items if str(item).strip()]
    return [line.strip() for line in text.splitlines() if line.strip()]


def read_settled(store: DatasetStore) -> set[str]:
    table = store.read("preview")
    if table.height == 0:
        return set()
    settled = table.filter(pl.col("status").is_in(list(SETTLED)))
    return set(settled["id"].to_list())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--queue", required=True, help="名单文件：一行一个 repo id，或 JSON 数组")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--limit", type=int, default=0, help="本轮最多抓几个（0 = 全名单）")
    parser.add_argument("--rows", type=int, default=5)
    parser.add_argument("--rate", type=float, default=DEFAULT_RATE)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--throttle-wait", type=float, default=30.0)
    parser.add_argument("--flush-every", type=int, default=PREVIEW_FLUSH_EVERY)
    args = parser.parse_args()

    store = DatasetStore(Path(args.data_dir))
    queue = read_queue(Path(args.queue))
    settled = read_settled(store)
    pending = [repo for repo in queue if repo not in settled]
    if args.limit > 0:
        pending = pending[: args.limit]
    print(
        f"名单 {len(queue)}，已定局 {len(queue) - len(pending) + (len(queue) - len([r for r in queue if r not in settled]))}，本轮 {len(pending)}"
    )
    if not pending:
        print("没有缺口，结束。")
        return

    snapshot = date.today()
    api = HfPreviewApi(
        _open_transport(None),
        rows=args.rows,
        config=AUTO_CONFIG,
        split="train",
        rate=args.rate,
        throttle_wait=args.throttle_wait,
    )
    started = time.monotonic()
    fetcher = PreviewFetcher(
        api,
        workers=args.workers,
        progress=lambda done, total: (
            print(f"  {done}/{total}", flush=True) if done % 200 == 0 else None
        ),
    )
    writer = StagingDirWriter(store, snapshot, PREVIEW_MERGE.staging_dir)
    summary, frame = fetcher.run(
        snapshot, pending, flush=writer.write, flush_every=args.flush_every
    )
    if frame.height > writer.flushed:
        writer.write(frame.slice(writer.flushed, frame.height - writer.flushed))
    merge_staged(store, PREVIEW_MERGE, lock_wait=5.0)

    elapsed = time.monotonic() - started
    total = store.read("preview").height
    print(
        f"完成 {frame.height} 行（{elapsed:.0f}s，{frame.height / max(elapsed, 1e-9):.2f} 行/s），"
        f"preview 表现有 {total} 行；status 分布："
        f"{summary.status_counts if hasattr(summary, 'status_counts') else summary}"
    )


if __name__ == "__main__":
    main()
