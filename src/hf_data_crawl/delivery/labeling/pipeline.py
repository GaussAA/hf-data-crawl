"""每日增量打标：给 `datasets.parquet` 里尚未出现在 `labels` 表的行补 8label。

流程（ADR-0010）：

1. 待打标 = `datasets.parquet` 的 `id` 减去 `labels` 表的 `id`；只打没打过标签的，
   已有标签的行不因 README 变更自动重打。
2. 证据 = 当日已就绪的三张表：`readme`（正文）、`card_configs`（字段名/类型）、
   `preview`（样例行）。有哪个用哪个——没有证据的按规范落「未知 / 未涉及」。
3. 五个维度各发一条 `/chat/completions`（模态 / 技术方向 / 语言 / benchmark / 学科答题），
   每批 `batch_size` 个 id。提示词与 v30 同源（见 `prompts.py`）。
4. 一个 id 的五维都拿到结果才写进 `labels` 表；缺任何一维的行**不写**，次日自动重试。
5. 时间预算：到 `deadline` 就不再发新批；在途的跑完、写表、返回。没打完的留给次日。

一行标签的 `label_version` = 打标日期（`YYYY-MM-DD`），v30 存量行是 `"v30"`。
"""

from __future__ import annotations

import json
import re
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import UTC, datetime

import polars as pl
import pyarrow as pa
import pyarrow.dataset as pads
import pyarrow.parquet as pq

from ...platform import LABELS_SCHEMA, exclusive, url_for
from ...platform.store import DatasetStore
from ..wide import export_path
from .client import ChatCompleter
from .prompts import TASKS, Evidence, system_prompt, user_prompt

_CONFIDENCE = ("完全确认", "较大把握", "比较模糊", "无法确认")
_CONF_MAP = {
    "高": "较大把握",
    "中高": "较大把握",
    "high": "较大把握",
    "中": "比较模糊",
    "中低": "比较模糊",
    "medium": "比较模糊",
    "低": "比较模糊",
    "low": "无法确认",
}
_TRUE = {"true", "是", "1", "yes", "y"}
_FALSE = {"false", "否", "0", "no", "n"}


class LabelInputError(ValueError):
    """打标所需的表还没就绪（例如 datasets.parquet 不存在）。"""


@dataclass(frozen=True)
class LabelRunSummary:
    """一次 `label-new` 的摘要（进 runs 台账 payload）。"""

    pending: int
    attempted: int
    labeled: int
    incomplete: int
    failed_requests: int
    remaining: int
    stopped_by_deadline: bool

    def as_dict(self) -> dict[str, object]:
        return {
            "pending": self.pending,
            "attempted": self.attempted,
            "labeled": self.labeled,
            "incomplete": self.incomplete,
            "failed_requests": self.failed_requests,
            "remaining": self.remaining,
            "stopped_by_deadline": self.stopped_by_deadline,
        }


def _clean_conf(value: object) -> str:
    """置信度归一到四个字面值（K2）：模型偶尔会回「高 / 0.8 / 中」。"""
    text = str(value or "").strip()
    if text in _CONFIDENCE:
        return text
    if text in _CONF_MAP:
        return _CONF_MAP[text]
    try:
        score = float(text)
    except ValueError:
        return "比较模糊"
    if score >= 0.8:
        return "较大把握"
    if score >= 0.5:
        return "比较模糊"
    return "无法确认"


def _as_bool(value: object) -> bool | None:
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in _TRUE:
        return True
    if text in _FALSE:
        return False
    return None


def _text(value: object) -> str:
    return str(value or "").strip()


def _dimension_values(task: str, row: dict[str, object], source: str) -> dict[str, object] | None:
    """模型返回的一行 → labels 表里该维度的列；失败返回 None（该 id 不完整，次日重试）。"""
    if task == "modal":
        label = _text(row.get("模态"))
        if not label:
            return None
        return {
            "模态": label,
            "模态判断置信度": _clean_conf(row.get("置信度")),
            "模态判读依据": _text(row.get("依据")),
            "模态判读来源": source,
        }
    if task == "tech":
        label = _text(row.get("技术方向"))
        if not label:
            return None
        return {
            "技术方向": label,
            "技术方向判断置信度": _clean_conf(row.get("置信度")),
            "技术方向判读依据": _text(row.get("依据")),
            "技术方向判读来源": source,
        }
    if task == "lang":
        label = _text(row.get("语言"))
        if not label:
            return None
        return {
            "语言": label,
            "多语言备注": "",
            "语言判断置信度": _clean_conf(row.get("置信度")),
            "语言判读依据": _text(row.get("依据")),
            "语言判读来源": source,
        }
    if task == "benchmark":
        label = _text(row.get("是否为benchmark"))
        if label not in ("明确是", "疑似是", "未涉及"):
            return None
        upstream = _as_bool(row.get("是否仅上游涉及benchmark"))
        if upstream is None:
            return None
        return {
            "是否为benchmark": label,
            "是否为benchmark判断置信度": _clean_conf(row.get("置信度")),
            "身份依据": _text(row.get("身份依据")),
            "是否仅上游涉及benchmark": upstream,
        }
    if task == "subject":
        return {
            "学科分类": _text(row.get("学科分类")),
            "学段分类": _text(row.get("学段分类")),
            "是否学科知识": _text(row.get("是否学科知识")),
            "学科答题判断理由": _text(row.get("依据")),
            "学科证据级": _text(row.get("证据级")),
            "学科判读来源": source,
        }
    raise ValueError(f"未知的维度：{task!r}")


def pending_ids(store: DatasetStore) -> list[str]:
    """`datasets.parquet` 里还没进 `labels` 表的 id（保持 datasets.parquet 的行序）。"""
    wide = export_path(store)
    if not wide.exists():
        raise LabelInputError(f"还没有宽表导出：{wide}；先跑 export-wide")
    ids = pl.read_parquet(wide, columns=["id"])["id"].to_list()
    known: set[str] = set()
    if store.has("labels"):
        known = set(store.read("labels", columns=["id"])["id"].to_list())
    return [ident for ident in ids if ident not in known]


def _clip(value: object, limit: int = 120) -> str:
    text = str(value)
    return text[:limit] + "…" if len(text) > limit else text


def _load_evidence(
    store: DatasetStore, wanted: set[str], *, readme_chars: int = 1500
) -> dict[str, Evidence]:
    """流式读三张证据表，只留 `wanted` 里的 id；整表不进内存。

    不是每批 `to_pydict()` 后再用 Python 过滤——那会把 2 GB 的 readme 全文逐批搬进
    Python 对象，实测会 MemoryError（2026-12-24 凌晨崩过两次）。先用 pyarrow 的
    dataset 表达式在 C++ 侧筛出本批的几行，再转 Python。
    """
    readmes: dict[str, str] = {}
    features: dict[str, tuple[str, ...]] = {}
    rows: dict[str, tuple[dict[str, str], ...]] = {}
    match = pads.field("id").isin(pa.array(sorted(wanted)))

    readme_path = store.path("readme")
    if readme_path.exists():
        parquet = pq.ParquetFile(readme_path)
        for batch in parquet.iter_batches(batch_size=20000, columns=["id", "status", "text"]):
            filtered = batch.filter(match)
            if filtered.num_rows == 0:
                continue
            data = filtered.to_pydict()
            for ident, status, text in zip(data["id"], data["status"], data["text"]):
                if status == "ok" and text and len(text) > 100:
                    readmes.setdefault(str(ident), str(text)[:readme_chars])

    configs_path = store.path("card_configs")
    if configs_path.exists():
        parquet = pq.ParquetFile(configs_path)
        for batch in parquet.iter_batches(batch_size=20000, columns=["id", "features"]):
            filtered = batch.filter(match)
            if filtered.num_rows == 0:
                continue
            data = filtered.to_pydict()
            for ident, raw in zip(data["id"], data["features"]):
                if ident in features or not raw:
                    continue
                try:
                    parsed = json.loads(raw)
                except Exception:  # noqa: BLE001
                    continue
                if isinstance(parsed, list) and parsed:
                    names = tuple(
                        str(item.get("name"))
                        for item in parsed
                        if isinstance(item, dict) and item.get("name")
                    )
                    if names:
                        features[str(ident)] = names[:20]

    preview_path = store.path("preview")
    if preview_path.exists():
        parquet = pq.ParquetFile(preview_path)
        for batch in parquet.iter_batches(batch_size=5000, columns=["id", "status", "rows"]):
            filtered = batch.filter(match)
            if filtered.num_rows == 0:
                continue
            data = filtered.to_pydict()
            for ident, status, raw in zip(data["id"], data["status"], data["rows"]):
                if ident in rows or status != "ok" or not raw:
                    continue
                try:
                    parsed_rows = json.loads(raw)
                except Exception:  # noqa: BLE001
                    continue
                cells: list[dict[str, str]] = []
                for item in parsed_rows[:3]:
                    row = item.get("row") if isinstance(item, dict) else None
                    if isinstance(row, dict):
                        cells.append(
                            {str(key): _clip(value) for key, value in list(row.items())[:10]}
                        )
                if cells:
                    rows[str(ident)] = tuple(cells)

    out: dict[str, Evidence] = {}
    for ident in wanted:
        out[ident] = Evidence(
            id=ident,
            readme=readmes.get(ident, ""),
            features=features.get(ident, ()),
            rows=rows.get(ident, ()),
        )
    return out


def _strip_fences(text: str) -> str:
    body = text.strip()
    if body.startswith("```"):
        body = re.sub(r"^```[a-zA-Z]*\n?", "", body)
        body = re.sub(r"\n?```$", "", body)
    return body.strip()


def parse_response(content: str, expected: int) -> list[dict[str, object]]:
    """模型正文 → JSON 数组；条数不符或解析不出就抛 `ValueError`。"""
    text = _strip_fences(content)
    start = text.find("[")
    end = text.rfind("]")
    if start == -1 or end == -1:
        raise ValueError("响应里没有 JSON 数组")
    try:
        rows = json.loads(text[start : end + 1])
    except json.JSONDecodeError as error:
        raise ValueError(f"JSON 解析失败：{error}") from error
    if not isinstance(rows, list) or len(rows) != expected:
        raise ValueError(
            f"条数不符：{len(rows) if isinstance(rows, list) else 'not list'} != {expected}"
        )
    return [row for row in rows if isinstance(row, dict)]


def _call_dimension(
    client: ChatCompleter,
    task: str,
    systems: dict[str, str],
    evidence: dict[str, Evidence],
    ids: list[str],
) -> dict[str, dict[str, object]]:
    """一次维度调用：返回 id → 模型返回的那一行（只保留本批的 id）。

    解析失败（条数不符 / id 集合不全）会再调同一批：这类失败多半是输出截断，
    重试通常能恢复（传输层的重试已在 `client.complete` 里）。三次都失败才抛。
    """
    wanted = set(ids)
    prompt = user_prompt(task, [evidence[i] for i in ids])
    last_error = ""
    for _ in range(3):
        content = client.complete(systems[task], prompt)
        try:
            parsed = parse_response(content, len(ids))
        except ValueError as error:
            last_error = str(error)
            continue
        out: dict[str, dict[str, object]] = {}
        for row in parsed:
            ident = str(row.get("id", ""))
            if ident in wanted:
                out[ident] = row
        if len(out) == len(wanted):
            return out
        last_error = f"返回的 id 集合不全（{len(out)}/{len(wanted)}）"
    raise ValueError(f"{task} 解析重试耗尽：{last_error}")


def label_new(
    store: DatasetStore,
    client: ChatCompleter,
    *,
    limit: int | None = None,
    batch_size: int = 8,
    concurrency: int = 96,
    deadline: datetime | None = None,
    version: str | None = None,
    now: datetime | None = None,
    lock_wait: float = 0.0,
) -> LabelRunSummary:
    """给未打标的行打标（增量），返回摘要；已写进 `labels` 表。"""
    pending = pending_ids(store)
    target = pending[:limit] if limit else pending
    if not target:
        return LabelRunSummary(len(pending), 0, 0, 0, 0, len(pending), False)

    moment = now or datetime.now(tz=UTC)
    label_version = version or moment.astimezone().strftime("%Y-%m-%d")
    source = label_version

    evidence = _load_evidence(store, set(target))
    systems = {task: system_prompt(task) for task in TASKS}
    batches = [target[i : i + batch_size] for i in range(0, len(target), batch_size)]
    jobs: list[tuple[str, list[str]]] = [(task, ids) for ids in batches for task in TASKS]

    deadline_ts = deadline.timestamp() if deadline is not None else None

    def over_deadline() -> bool:
        return deadline_ts is not None and time.time() >= deadline_ts

    results: dict[str, dict[str, dict[str, object]]] = {task: {} for task in TASKS}
    failed_requests = 0
    stopped_by_deadline = False
    finished_jobs = 0
    last_report = 0
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        inflight: dict[Future[dict[str, dict[str, object]]], tuple[str, list[str]]] = {}
        iterator = iter(jobs)
        exhausted = False
        while True:
            while not exhausted and len(inflight) < concurrency:
                if over_deadline():
                    stopped_by_deadline = True
                    exhausted = True
                    break
                job = next(iterator, None)
                if job is None:
                    exhausted = True
                    break
                task, ids = job
                future = pool.submit(_call_dimension, client, task, systems, evidence, ids)
                inflight[future] = job
            if not inflight:
                break
            finished, _ = wait(list(inflight), return_when=FIRST_COMPLETED)
            for future in finished:
                task, _ids = inflight.pop(future)
                try:
                    results[task].update(future.result())
                except Exception:  # noqa: BLE001 - 网络/解析失败只计数；该批次日重试
                    failed_requests += 1
            finished_jobs += len(finished)
            if finished_jobs - last_report >= 50 or finished_jobs == len(jobs):
                last_report = finished_jobs
                print(
                    f"[label-new] {finished_jobs}/{len(jobs)} 个维度调用已完成"
                    f"（失败 {failed_requests}）",
                    flush=True,
                )

    completed: list[dict[str, object]] = []
    for ident in target:
        cols: dict[str, object] = {}
        ok = True
        for task in TASKS:
            row = results[task].get(ident)
            if row is None:
                ok = False
                break
            values = _dimension_values(task, row, source)
            if values is None:
                ok = False
                break
            cols.update(values)
        if not ok:
            continue
        cols["id"] = ident
        cols["url"] = url_for(ident)
        cols["dataset_summary"] = None
        cols["label_version"] = label_version
        cols["labeled_at"] = moment
        completed.append(cols)

    if completed:
        frame = pl.DataFrame(completed, schema=LABELS_SCHEMA, strict=False)
        # 模型调用不在锁里；只在最后并入 labels 表时拿一下短锁。
        with exclusive(store.root, "label-new", lock_wait):
            # 流式并入（不把 1.1M 行的整表读进内存）；行序变「旧行 + 新行」，无人依赖。
            store.merge_by_id("labels", frame)

    labeled = len(completed)
    return LabelRunSummary(
        pending=len(pending),
        attempted=len(target),
        labeled=labeled,
        incomplete=len(target) - labeled,
        failed_requests=failed_requests,
        remaining=len(pending) - labeled,
        stopped_by_deadline=stopped_by_deadline,
    )


def resolve_deadline(text: str | None, now: datetime | None = None) -> datetime | None:
    """把 `--until` 的 HH:MM / ISO 时刻解析成绝对墙钟时刻（口径同 preview 的 `--until`）。"""
    if not text:
        return None
    from ...platform.deadline import resolve_deadline as _resolve

    return _resolve(text, now=now)
