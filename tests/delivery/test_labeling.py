"""8label 每日打标：labels 表、增量流水线与伴随导出（ADR-0010）。

不打网络：模型端点用假的 `complete()` 顶替，只验证编排与数据口径：
- 只给 datasets.parquet 里还没有标签的行打标；已有标签不改写；
- 五维全拿到结果才写 labels 表（缺一维就不写，次日重试）；
- 导出与 datasets.parquet 逐行 1:1，未打标的行打标列是 NULL（不是「未知」）；
- import_v30 的行键取 URL 里的 repo path，dataset_summary 按 repo_id 精确迁移。
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

from hf_data_crawl.delivery.labeling import (
    LabeledExportError,
    export_labeled,
    import_v30,
    label_new,
    labeled_export_path,
    parse_response,
    pending_ids,
)
from hf_data_crawl.platform.atomic import write_parquet
from hf_data_crawl.platform.store import DatasetStore
from hf_data_crawl.platform.tables import LABELS_SCHEMA, TIMESTAMP

MOMENT = datetime(2026, 12, 23, 1, 0, tzinfo=UTC)


def _datasets(store: DatasetStore, ids: list[str]) -> Path:
    target = store.root / "exports" / "datasets.parquet"
    frame = pl.DataFrame(
        {"id": ids, "url": [f"https://huggingface.co/datasets/{ident}" for ident in ids]}
    )
    write_parquet(frame, target)
    return target


def _label_row(
    ident: str, *, version: str = "v30", summary: str | None = None
) -> dict[str, object]:
    row: dict[str, object] = {name: None for name in LABELS_SCHEMA}
    row["id"] = ident
    row["模态"] = "文本-普通文本"
    row["技术方向"] = "语言理解与内容生成"
    row["语言"] = "英文"
    row["是否为benchmark"] = "未涉及"
    row["是否仅上游涉及benchmark"] = False
    row["学科分类"] = "无"
    row["学段分类"] = "无"
    row["是否学科知识"] = "否"
    row["dataset_summary"] = summary
    row["label_version"] = version
    row["labeled_at"] = MOMENT
    return row


def _labels(store: DatasetStore, rows: list[dict[str, object]]) -> None:
    store.write("labels", pl.DataFrame(rows, schema=LABELS_SCHEMA, strict=False))


class FakeClient:
    """按提示词判断维度；可配置某个维度抛错（模拟端点失败）。"""

    def __init__(
        self, *, fail: set[str] | None = None, say: dict[str, object] | None = None
    ) -> None:
        self.fail = fail or set()
        self.say = say or {}
        self.requests = 0
        self.tokens = 0
        self.throttles = 0

    def _task(self, system: str) -> str:
        for key, marker in (
            ("modal", "「模态」"),
            ("tech", "「技术方向」"),
            ("lang", "「语言」"),
            ("benchmark", "「benchmark」"),
            ("subject", "「学科答题」"),
        ):
            if marker in system:
                return key
        raise AssertionError("不认识这个维度的系统提示词")

    def complete(self, system: str, user: str) -> str:
        self.requests += 1
        task = self._task(system)
        if task in self.fail:
            raise RuntimeError("模拟端点失败")
        ids = re.findall(r"^### id=(.+)$", user, re.M)
        rows: list[dict[str, object]] = []
        for ident in ids:
            if task == "modal":
                rows.append(
                    {
                        "id": ident,
                        "模态": self.say.get("模态", "文本-普通文本"),
                        "置信度": "较大把握",
                        "依据": "字段是纯文本",
                    }
                )
            elif task == "tech":
                rows.append(
                    {
                        "id": ident,
                        "技术方向": self.say.get("技术方向", "语言理解与内容生成"),
                        "置信度": "较大把握",
                        "依据": "文本生成任务",
                    }
                )
            elif task == "lang":
                rows.append({"id": ident, "语言": "英文", "置信度": "较大把握", "依据": "英文字段"})
            elif task == "benchmark":
                rows.append(
                    {
                        "id": ident,
                        "是否为benchmark": "未涉及",
                        "置信度": "比较模糊",
                        "身份依据": "README 未提 benchmark",
                        "是否仅上游涉及benchmark": False,
                    }
                )
            else:
                rows.append(
                    {
                        "id": ident,
                        "学科分类": "无",
                        "学段分类": "无",
                        "是否学科知识": "否",
                        "证据级": "B",
                        "依据": "不是学科知识",
                    }
                )
        return json.dumps(rows, ensure_ascii=False)


def test_parse_response_接受围栏且条数不符要报错() -> None:
    body = "```json\n" + json.dumps([{"id": "a"}, {"id": "b"}]) + "\n```"
    assert len(parse_response(body, 2)) == 2
    with pytest.raises(ValueError, match="条数不符"):
        parse_response(body, 3)


def test_只给没有标签的行打标且已有标签不改写(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    _datasets(store, ["acme/old", "acme/new1", "acme/new2"])
    _labels(store, [_label_row("acme/old", version="v30", summary="旧摘要")])
    assert pending_ids(store) == ["acme/new1", "acme/new2"]

    client = FakeClient()
    summary = label_new(
        store, client, batch_size=1, concurrency=2, now=MOMENT, version="2026-12-23"
    )

    assert (summary.pending, summary.attempted, summary.labeled, summary.remaining) == (2, 2, 2, 0)
    labels = store.read("labels")
    assert labels.height == 3
    old = labels.filter(pl.col("id") == "acme/old").to_dicts()[0]
    assert old["label_version"] == "v30" and old["dataset_summary"] == "旧摘要"
    fresh = labels.filter(pl.col("id") == "acme/new1").to_dicts()[0]
    assert fresh["label_version"] == "2026-12-23"
    assert fresh["模态"] == "文本-普通文本"
    assert fresh["模态判读来源"] == "2026-12-23"
    assert fresh["是否仅上游涉及benchmark"] is False
    assert fresh["dataset_summary"] is None
    assert client.requests == 10  # 2 个 id 各一批 × 5 个维度


def test_缺任一维度就不写labels表(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    _datasets(store, ["acme/a"])
    store.write("labels", pl.DataFrame([], schema=LABELS_SCHEMA))
    client = FakeClient(fail={"subject"})
    summary = label_new(
        store, client, batch_size=1, concurrency=2, now=MOMENT, version="2026-12-23"
    )
    assert summary.labeled == 0
    assert summary.incomplete == 1
    assert store.read("labels").height == 0
    assert pending_ids(store) == ["acme/a"]


def test_到点就不再发新批(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    _datasets(store, ["acme/a"])
    deadline = datetime.now() - timedelta(minutes=1)
    summary = label_new(store, FakeClient(), deadline=deadline, now=MOMENT)
    assert summary.stopped_by_deadline is True
    assert summary.labeled == 0


def test_伴随导出与datasets逐行一致且未打标为NULL(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    _datasets(store, ["acme/old", "acme/new"])
    _labels(
        store, [_label_row("acme/old", version="v30", summary="摘要"), _label_row("acme/ghost")]
    )

    summary = export_labeled(store)
    out = pl.read_parquet(labeled_export_path(store))
    assert list(out["id"]) == ["acme/old", "acme/new"]
    assert list(out.columns) == list(LABELS_SCHEMA)
    assert summary.rows == 2 and summary.labeled == 1
    new = out.filter(pl.col("id") == "acme/new").to_dicts()[0]
    assert new["label_version"] is None and new["模态"] is None
    old = out.filter(pl.col("id") == "acme/old").to_dicts()[0]
    assert old["dataset_summary"] == "摘要"


def test_没有宽表导出时伴随导出直接拒绝(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    with pytest.raises(LabeledExportError, match="export-wide"):
        export_labeled(store)


def test_import_v30按URL取键并迁摘要(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    from hf_data_crawl.delivery.labeling.migrate import _FROM_V30

    rows = []
    for url in (
        "https://huggingface.co/datasets/acme/Alpha",
        "https://huggingface.co/datasets/acme/beta",
    ):
        row: dict[str, object] = {name: None for name in _FROM_V30}
        row["模态"] = "文本-普通文本"
        row["是否仅上游涉及benchmark"] = False
        row["URL"] = url
        rows.append(row)
    v30 = tmp_path / "v30.parquet"
    pl.DataFrame(rows).write_parquet(v30)
    base = tmp_path / "base.parquet"
    pl.DataFrame(
        {"repo_id": ["acme/Alpha", "acme/gone"], "dataset_summary": ["摘要A", "摘要G"]}
    ).write_parquet(base)

    summary = import_v30(store, v30, base)
    assert summary.rows == 2 and summary.summary_rows == 1
    labels = store.read("labels").sort("id")
    assert labels["id"].to_list() == ["acme/Alpha", "acme/beta"]
    assert labels["dataset_summary"].to_list() == ["摘要A", None]
    assert set(labels["label_version"].to_list()) == {"v30"}
    assert labels.schema["labeled_at"] == TIMESTAMP


def test_client_config_兼容通用与自部署两套环境变量(monkeypatch: pytest.MonkeyPatch) -> None:
    """`.env` 从 AGENT_*_SELF_DEPLOYED 换成通用的 AGENT_* 时客户端照样能读到。"""
    from hf_data_crawl.delivery.labeling.client import _config

    for name in (
        "AGENT_BASE_URL",
        "AGENT_API_KEY",
        "AGENT_MODEL",
        "AGENT_BASE_URL_SELF_DEPLOYED",
        "AGENT_API_KEY_SELF_DEPLOYED",
        "AGENT_MODEL_SELF_DEPLOYED",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AGENT_BASE_URL", "http://x/v1/")
    monkeypatch.setenv("AGENT_API_KEY", "k")
    monkeypatch.setenv("AGENT_MODEL", "m")
    assert _config() == ("http://x/v1", "k", "m")

    monkeypatch.setenv("AGENT_BASE_URL_SELF_DEPLOYED", "http://old/v1/")
    monkeypatch.setenv("AGENT_API_KEY_SELF_DEPLOYED", "oldk")
    monkeypatch.setenv("AGENT_MODEL_SELF_DEPLOYED", "oldm")
    assert _config() == ("http://old/v1", "oldk", "oldm")


class FakeSummaryClient:
    """给 summary 提示词的假客户端：每条 id 回一条摘要。"""

    def __init__(self) -> None:
        self.requests = 0
        self.tokens = 0
        self.throttles = 0

    def complete(self, system: str, user: str) -> str:
        assert "dataset_summary" in system
        ids = re.findall(r"^### id=(.+)$", user, re.M)
        self.requests += 1
        return json.dumps(
            [{"id": ident, "dataset_summary": f"生成摘要:{ident}"} for ident in ids],
            ensure_ascii=False,
        )


def test_摘要只给缺摘要且有证据的行生成并写回(tmp_path: Path) -> None:
    from hf_data_crawl.delivery.labeling import summarize_missing

    store = DatasetStore(tmp_path / "data")
    ids = ["acme/a", "acme/b", "acme/c", "acme/d", "acme/e"]
    write_parquet(
        pl.DataFrame(
            {
                "id": ids,
                "url": [f"https://huggingface.co/datasets/{i}" for i in ids],
                "pretty_name": [None, None, None, None, None],
                "task_categories": [[], [], [], [], []],
                "modalities": [[], [], [], [], ["text"]],
                "languages": [[], [], [], [], []],
                "size_categories": [[], [], [], [], []],
            }
        ),
        store.root / "exports" / "datasets.parquet",
    )
    rows = [_label_row(i) for i in ids]
    rows[0]["dataset_summary"] = "已有摘要"
    rows[1]["dataset_summary"] = None
    rows[2]["dataset_summary"] = None
    rows[3]["dataset_summary"] = "未知"
    rows[4]["dataset_summary"] = None
    _labels(store, rows)
    body = "这是一个很长的 README 正文，用来证明该数据集包含可供摘要的证据内容。"
    write_parquet(
        pl.DataFrame(
            {
                "id": ["acme/b", "acme/d"],
                "status": ["ok", "ok"],
                "text": [body, body],
            }
        ),
        store.path("readme"),
    )

    client = FakeSummaryClient()
    summary = summarize_missing(store, client, batch_size=2, concurrency=2)

    # 目标 = b/c/d/e（a 有摘要）；有证据 = b（正文）、d（正文）、e（元数据）；c 没证据跳过
    assert (summary.targets, summary.eligible, summary.attempted) == (4, 3, 3)
    assert summary.summarized == 3 and summary.failed_batches == 0
    lab = {r["id"]: r for r in store.read("labels", columns=["id", "dataset_summary"]).to_dicts()}
    assert lab["acme/a"]["dataset_summary"] == "已有摘要"
    assert lab["acme/b"]["dataset_summary"] == "生成摘要:acme/b"
    assert lab["acme/c"]["dataset_summary"] is None
    assert lab["acme/d"]["dataset_summary"] == "生成摘要:acme/d"
    assert lab["acme/e"]["dataset_summary"] == "生成摘要:acme/e"
