"""dataset_summary 补齐：给 `labels` 表里缺摘要的行按证据写一句中文摘要并写回。

每日链的 `label-summary` 步骤调用它：在 `label-new` 之后、`export-labeled` 之前。
目标 = `labels.dataset_summary` 为空或字面「未知」的行。证据 = README 正文（去 YAML 头）、
`card_configs` 字段名、`preview` 样例行、`datasets.parquet` 的 HF 元数据（pretty_name /
task_categories / modalities / languages / size_categories）以及已判的 8label 标签。
完全没有证据的行**不送模型**（避免编造），继续保持 NULL /「未知」。

一个 batch 一次调用；batch 里行数或 id 对不上就整批重试三次，仍失败只计数、次日再试。
摘要按批写回 `labels` 表（`merge_by_id` 流式并入），只写原来缺失的行——已有的有效摘要不覆盖。
"""

from __future__ import annotations

import json
import re
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import datetime

import polars as pl
import pyarrow as pa
import pyarrow.dataset as pads
import pyarrow.parquet as pq

from ...platform import exclusive
from ...platform.store import DatasetStore
from ..wide import export_path
from .client import ChatCompleter
from .pipeline import parse_response

SUMMARY_SYSTEM = """你是数据标注员。根据给出的证据，为每个 Hugging Face 数据集写一句中文摘要（dataset_summary）。

要求：
- 用中文，1–2 句，约 30–90 字，概括「这个数据集是什么、包含什么数据、主要用途」。
- 只写证据支持的内容；证据没提的不要编造、不要猜。
- 风格参照：
  1. 该数据集包含编程题目与代码解决方案，主要用于提升大语言模型的代码生成能力。
  2. 该数据集包含音频文件及其对应的文本转录，主要用于语音识别任务的训练与验证。
  3. 该数据集包含约250万条指令-回复对话数据，主要用于大语言模型的有监督微调（SFT）训练。
- 若只有稀疏元数据（如模态/任务类别/语言/规模），可以如实概括这些，例如「该数据集为图像模态数据，规模较小（少于 1K 条）」；不要编造具体内容。
- 若完全没有可用信息，dataset_summary 返回 "未知"。
只输出 JSON 数组，形如：[{"id":"...","dataset_summary":"..."}]"""

_TAIL = '\n\n输出 JSON 数组：[{"id":"...","dataset_summary":"..."}]'
_YAML = re.compile(r"^\s*---\s*\n.*?\n---\s*\n?", re.S)

#: 目标行要带的标签列（作为摘要证据的一部分）。
_LABEL_COLUMNS = (
    "模态",
    "技术方向",
    "语言",
    "是否为benchmark",
    "学科分类",
    "学段分类",
    "是否学科知识",
)
#: 从 datasets.parquet 取的 HF 元数据列。
_META_COLUMNS = ("pretty_name", "task_categories", "modalities", "languages", "size_categories")


class LabelSummaryInputError(ValueError):
    """`labels` 表还不存在（还没导入 v30 或还没开始打标）。"""


@dataclass(frozen=True)
class SummaryRunSummary:
    """一次 `label-summary` 的摘要（进 runs 台账 payload）。"""

    targets: int
    eligible: int
    attempted: int
    summarized: int
    unknown: int
    failed_batches: int
    remaining: int
    stopped_by_deadline: bool

    def as_dict(self) -> dict[str, object]:
        return {
            "targets": self.targets,
            "eligible": self.eligible,
            "attempted": self.attempted,
            "summarized": self.summarized,
            "unknown": self.unknown,
            "failed_batches": self.failed_batches,
            "remaining": self.remaining,
            "stopped_by_deadline": self.stopped_by_deadline,
        }


def _strip_yaml(text: str) -> str:
    """去掉 README 开头的 YAML frontmatter，只看正文。"""
    match = _YAML.match(text or "")
    return (text or "")[match.end() :].strip() if match else (text or "").strip()


def _fmt_list(value: object, limit: int = 12) -> str:
    if isinstance(value, list):
        return "、".join(str(item) for item in value[:limit])
    return "" if value is None else str(value)


def _build_blocks(store: DatasetStore, target: pl.DataFrame) -> list[tuple[str, str]]:
    """为一组目标行组装证据文本块；完全没有证据的行跳过（不送模型）。"""
    wanted = set(target["id"].to_list())
    match = pads.field("id").isin(pa.array(sorted(wanted)))

    bodies: dict[str, str] = {}
    readme_path = store.path("readme")
    if readme_path.exists():
        parquet = pq.ParquetFile(readme_path)
        for batch in parquet.iter_batches(batch_size=20000, columns=["id", "status", "text"]):
            filtered = batch.filter(match)
            if filtered.num_rows == 0:
                continue
            data = filtered.to_pydict()
            for ident, status, text in zip(data["id"], data["status"], data["text"]):
                if status == "ok" and text and str(ident) not in bodies:
                    bodies[str(ident)] = _strip_yaml(str(text))

    features: dict[str, list[str]] = {}
    configs_path = store.path("card_configs")
    if configs_path.exists():
        parquet = pq.ParquetFile(configs_path)
        for batch in parquet.iter_batches(batch_size=20000, columns=["id", "features"]):
            filtered = batch.filter(match)
            if filtered.num_rows == 0:
                continue
            data = filtered.to_pydict()
            for ident, raw in zip(data["id"], data["features"]):
                if str(ident) in features or not raw:
                    continue
                try:
                    parsed = json.loads(raw)
                except Exception:  # noqa: BLE001
                    continue
                names = [
                    str(item.get("name"))
                    for item in parsed
                    if isinstance(item, dict) and item.get("name")
                ]
                if names:
                    features[str(ident)] = names[:18]

    previews: dict[str, list[str]] = {}
    preview_path = store.path("preview")
    if preview_path.exists():
        parquet = pq.ParquetFile(preview_path)
        for batch in parquet.iter_batches(batch_size=5000, columns=["id", "status", "rows"]):
            filtered = batch.filter(match)
            if filtered.num_rows == 0:
                continue
            data = filtered.to_pydict()
            for ident, status, raw in zip(data["id"], data["status"], data["rows"]):
                if str(ident) in previews or status != "ok" or not raw:
                    continue
                try:
                    rows = json.loads(raw)
                except Exception:  # noqa: BLE001
                    continue
                cells: list[str] = []
                for item in rows[:2]:
                    row = item.get("row") if isinstance(item, dict) else None
                    if isinstance(row, dict):
                        cells.append(
                            json.dumps(
                                {str(k): str(v)[:80] for k, v in list(row.items())[:6]},
                                ensure_ascii=False,
                            )
                        )
                if cells:
                    previews[str(ident)] = cells

    meta: dict[str, dict[str, object]] = {}
    wide = export_path(store)
    if wide.exists():
        dm = pl.read_parquet(wide, columns=["id", *_META_COLUMNS]).filter(
            pl.col("id").is_in(list(wanted))
        )
        meta = {str(row["id"]): row for row in dm.iter_rows(named=True)}

    blocks: list[tuple[str, str]] = []
    for row in target.iter_rows(named=True):
        ident = str(row["id"])
        body = bodies.get(ident, "")[:1500]
        fl = features.get(ident, [])
        pv = previews.get(ident, [])
        meta_row = meta.get(ident, {})

        meta_parts: list[str] = []
        for key in _META_COLUMNS[1:]:
            value = _fmt_list(meta_row.get(key))
            if value:
                meta_parts.append(f"{key}={value}")
        pretty = str(meta_row.get("pretty_name") or "").strip()
        is_body = len(body.strip()) > 30
        if not (is_body or meta_parts or pretty or fl or pv):
            continue

        lines = [f"### id={ident}"]
        if pretty:
            lines.append("名称: " + pretty)
        lines.append("已判标签: " + "；".join(f"{name}={row.get(name)}" for name in _LABEL_COLUMNS))
        if meta_parts:
            lines.append("HF 元数据: " + "；".join(meta_parts))
        if fl:
            lines.append("字段: " + "、".join(fl))
        if pv:
            lines.append("样例行: " + " | ".join(pv))
        if is_body:
            lines.append("README 正文: " + body)
        blocks.append((ident, "\n".join(lines)))
    return blocks


def _call_batch(client: ChatCompleter, ids: list[str], blocks: list[str]) -> dict[str, str]:
    """一次 batch 调用；解析失败或 id/summary 不齐会重试（共 3 次）。"""
    prompt = "\n\n".join(blocks) + _TAIL
    wanted = set(ids)
    last_error = ""
    for _ in range(3):
        content = client.complete(SUMMARY_SYSTEM, prompt)
        try:
            rows = parse_response(content, len(ids))
        except ValueError as error:
            last_error = str(error)
            continue
        out: dict[str, str] = {}
        ok = True
        for row in rows:
            ident = str(row.get("id", ""))
            summary = str(row.get("dataset_summary") or "").strip()
            if ident not in wanted or ident in out or not summary:
                ok = False
                break
            out[ident] = summary
        if ok and len(out) == len(wanted):
            return out
        last_error = f"id/summary 不完整（{len(out)}/{len(wanted)}）"
    raise ValueError(f"batch 解析重试耗尽：{last_error}")


def summarize_missing(
    store: DatasetStore,
    client: ChatCompleter,
    *,
    limit: int | None = None,
    batch_size: int = 16,
    concurrency: int = 96,
    deadline: datetime | None = None,
    lock_wait: float = 0.0,
) -> SummaryRunSummary:
    """给缺少 `dataset_summary` 的 labels 行按证据生成摘要并写回；返回摘要。"""
    labels = store.read("labels", columns=["id", "dataset_summary", *_LABEL_COLUMNS])
    missing = (
        pl.col("dataset_summary").is_null()
        | (pl.col("dataset_summary").str.len_chars() == 0)
        | (pl.col("dataset_summary") == "未知")
    )
    target = labels.filter(missing)
    if target.height == 0:
        return SummaryRunSummary(0, 0, 0, 0, 0, 0, 0, False)

    blocks = _build_blocks(store, target)
    eligible = len(blocks)
    if limit:
        blocks = blocks[:limit]
    attempted = len(blocks)
    if attempted == 0:
        return SummaryRunSummary(target.height, 0, 0, 0, 0, 0, target.height, False)

    batches = [blocks[i : i + batch_size] for i in range(0, len(blocks), batch_size)]
    deadline_ts = deadline.timestamp() if deadline is not None else None

    def over_deadline() -> bool:
        return deadline_ts is not None and time.time() >= deadline_ts

    results: dict[str, str] = {}
    failed_batches = 0
    stopped_by_deadline = False
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        inflight: dict[Future[dict[str, str]], list[str]] = {}
        iterator = iter(batches)
        exhausted = False
        while True:
            while not exhausted and len(inflight) < concurrency:
                if over_deadline():
                    stopped_by_deadline = True
                    exhausted = True
                    break
                batch = next(iterator, None)
                if batch is None:
                    exhausted = True
                    break
                ids = [ident for ident, _ in batch]
                texts = [block for _, block in batch]
                inflight[pool.submit(_call_batch, client, ids, texts)] = ids
            if not inflight:
                break
            finished, _ = wait(list(inflight), return_when=FIRST_COMPLETED)
            for future in finished:
                inflight.pop(future)
                try:
                    results.update(future.result())
                except Exception:  # noqa: BLE001 - 该批次日重试
                    failed_batches += 1

    if results:
        updates = pl.DataFrame({"id": list(results.keys()), "new_summary": list(results.values())})
        ids_list = updates["id"].to_list()
        with exclusive(store.root, "label-summary", lock_wait):
            sub = (
                pl.scan_parquet(store.path("labels")).filter(pl.col("id").is_in(ids_list)).collect()
            )
            still_missing = (
                pl.col("dataset_summary").is_null()
                | (pl.col("dataset_summary") == "未知")
                | (pl.col("dataset_summary").str.len_chars() == 0)
            )
            sub = (
                sub.join(updates, on="id", how="left")
                .with_columns(
                    pl.when(still_missing & pl.col("new_summary").is_not_null())
                    .then(pl.col("new_summary"))
                    .otherwise(pl.col("dataset_summary"))
                    .alias("dataset_summary")
                )
                .drop("new_summary")
            )
            store.merge_by_id("labels", sub)

    summarized = sum(1 for value in results.values() if value != "未知")
    unknown = sum(1 for value in results.values() if value == "未知")
    return SummaryRunSummary(
        targets=target.height,
        eligible=eligible,
        attempted=attempted,
        summarized=summarized,
        unknown=unknown,
        failed_batches=failed_batches,
        remaining=target.height - len(results),
        stopped_by_deadline=stopped_by_deadline,
    )
