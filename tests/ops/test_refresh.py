"""刷新鲜编排器：续跑判断、依赖跳过、软边界、并行段与台账。

这些测试不打网络：`run_step` 被换成假的，只验证**编排**——哪一步该跑、哪一步
该跳过、跳过的原因写没写对。真子进程的行为由各自的命令测试覆盖。
"""

from __future__ import annotations

import json
from argparse import Namespace
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from hf_data_crawl.ops import refresh
from hf_data_crawl.ops.refresh import Step, StepResult
from hf_data_crawl.platform.store import DatasetStore


def seed_run(
    store: DatasetStore,
    command: str,
    *,
    status: str = "success",
    payload: dict[str, object] | None = None,
    when: datetime | None = None,
) -> None:
    """写一条运行记录，模拟上一次跑过这一步。`when` 默认此刻。"""
    runs = store.root / "runs"
    runs.mkdir(parents=True, exist_ok=True)
    stamp = when or datetime.now()
    body = {
        "command": command,
        "status": status,
        "reason": None,
        "started_at": stamp.isoformat(timespec="microseconds"),
        "finished_at": stamp.isoformat(timespec="microseconds"),
        "payload": payload or {},
    }
    (runs / f"{stamp:%Y%m%dT%H%M%S}-{command}.json").write_text(
        json.dumps(body, ensure_ascii=False), encoding="utf-8"
    )


def _result(plan: refresh.Plan, name: str) -> StepResult | None:
    """按步骤名取结果。`Plan` 不再自带查询方法：生产代码不按名回查，测试自己取。"""
    return next((item for item in plan.results if item.name == name), None)


def fake_steps(monkeypatch, codes: dict[str, int] | None = None) -> list[str]:
    """把 `run_step` 换成记账的假实现，返回被调用过的步骤名。"""
    calls: list[str] = []

    def fake(step, root: Path) -> StepResult:
        calls.append(step.name)
        return StepResult(step.name, (codes or {}).get(step.name, 0), 0.0)

    monkeypatch.setattr(refresh, "run_step", fake)
    return calls


def test_今天已成功的步骤会被跳过(tmp_path: Path, monkeypatch) -> None:
    store = DatasetStore(tmp_path / "data")
    seed_run(store, "compact")
    seed_run(store, "collect", payload={"stopped_reason": "end"})
    seed_run(store, "build")

    calls = fake_steps(monkeypatch)
    plan = refresh.execute(store, log=lambda _: None)

    assert "compact" not in calls
    assert "collect" not in calls
    assert "build" not in calls
    compact = _result(plan, "compact")
    assert compact is not None and compact.note == "今天已完成"
    # 采集基于前一步的 current，后两段照常跑。
    assert "reconcile" in calls


def test_水位线早停的采集不算采集定稿(tmp_path: Path, monkeypatch) -> None:
    """`stopped_reason == "end"` 才是扫完全站；水位线早停要重跑。"""
    store = DatasetStore(tmp_path / "data")
    seed_run(store, "collect", payload={"stopped_reason": "watermark_no_new"})

    calls = fake_steps(monkeypatch)
    refresh.execute(store, log=lambda _: None)

    assert "collect" in calls


def test_依赖失败的步骤被跳过(tmp_path: Path, monkeypatch) -> None:
    store = DatasetStore(tmp_path / "data")
    calls = fake_steps(monkeypatch, {"build": 1})

    plan = refresh.execute(store, log=lambda _: None)

    export = _result(plan, "export")
    assert export is not None
    assert export.code is None, "build 失败时导出不该跑"
    assert "依赖未完成" in export.note
    assert "export" not in calls


def test_依赖齐全时导出与交付都会跑(tmp_path: Path, monkeypatch) -> None:
    store = DatasetStore(tmp_path / "data")
    calls = fake_steps(monkeypatch)

    plan = refresh.execute(store, log=lambda _: None)

    assert "export" in calls
    assert "deliver" in calls
    assert plan.failed == []


def test_超过启动窗口时并行段跳过(tmp_path: Path, monkeypatch) -> None:
    """软边界：到点不再启动新抓取，但 doctor 这类收尾照常。"""
    store = DatasetStore(tmp_path / "data")
    calls = fake_steps(monkeypatch)

    plan = refresh.execute(store, launch_hours=0, budget_hours=0, log=lambda _: None)

    assert "reconcile" not in calls
    reconcile = _result(plan, "reconcile")
    assert reconcile is not None and reconcile.note.startswith("超过启动窗口")
    assert "doctor" in calls, "体检是唯一能说明哪里没跑完的环节"


def test_失败步骤体现在退出码与摘要里(tmp_path: Path, monkeypatch) -> None:
    store = DatasetStore(tmp_path / "data")
    fake_steps(monkeypatch, {"readme": 1})

    outcome = refresh.run(Namespace(budget_hours=8.5, launch_hours=8.0), store)

    assert outcome.failed
    assert outcome.reason is not None and "readme" in outcome.reason
    steps = {item["name"]: item for item in outcome.payload["steps"]}
    assert steps["readme"]["code"] == 1
    assert steps["readme"]["note"] == ""


def test_refresh子命令解析出默认预算() -> None:
    from hf_data_crawl.ops.parsers import build_parser

    args = build_parser().parse_args(["refresh"])

    assert args.budget_hours == refresh.DEFAULT_BUDGET_HOURS
    assert args.launch_hours == refresh.DEFAULT_LAUNCH_HOURS


# ---------------------------------------------------------------- --only 与 --strict


def test_only模式只跑点名的步骤(tmp_path: Path, monkeypatch) -> None:
    """手动补一步时，其余步骤记为「不在 --only 里」而不是「依赖未完成」——
    两种跳过原因指向不同的下一步动作，写混了人就不知道该查哪里。"""
    store = DatasetStore(tmp_path / "data")
    calls = fake_steps(monkeypatch)

    plan = refresh.execute(store, only=frozenset({"doctor"}), log=lambda _: None)

    assert calls == ["doctor"]
    export = _result(plan, "export")
    assert export is not None and export.note == "不在 --only 里"


def test_only的依赖提示指出缺哪个前置(tmp_path: Path, capsys) -> None:
    """`--only` 刻意不看依赖，但**静默**与**知情**是两件事。

    2026-11-19 之前，`--only export` 可以在 build 没跑过时导出一份「新鲜的旧数据」，
    而输出里一个字都没提。这条盯的就是那句话。
    """
    store = DatasetStore(tmp_path / "data")

    refresh._report_dependencies(store, frozenset({"export"}), strict=False)

    out = capsys.readouterr().out
    assert "export 缺前置" in out
    assert "build" in out and "reconcile" in out
    assert "--strict" in out


def test_only的前置今天都跑过就不提示(tmp_path: Path, capsys) -> None:
    """提示只在真缺前置时出现；天天提示等于没提示。"""
    store = DatasetStore(tmp_path / "data")
    seed_run(store, "build")
    seed_run(store, "reconcile", payload={"stopped_reason": "end"})
    seed_run(store, "fetch-sizes")
    seed_run(store, "fetch-readme", payload={"stopped_reason": "end"})
    seed_run(store, "parse-readme")

    refresh._report_dependencies(store, frozenset({"export"}), strict=False)

    assert capsys.readouterr().out == ""


def test_strict在缺前置时拒绝且说清代价(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")

    with pytest.raises(SystemExit) as caught:
        refresh._report_dependencies(store, frozenset({"export"}), strict=True)

    message = str(caught.value)
    assert "--strict" in message and "可能基于旧数据" in message


def test_未知步骤名在参数层就报错(tmp_path: Path) -> None:
    """`--only exprot` 静默什么都不跑，比报错坏得多——人以为补完了。"""
    store = DatasetStore(tmp_path / "data")
    args = Namespace(only="exprot", strict=False, budget_hours=8.5, launch_hours=8.0)

    with pytest.raises(SystemExit) as caught:
        refresh.run(args, store)

    message = str(caught.value)
    assert "未知步骤名" in message and "exprot" in message
    assert "export" in message, "要列出可选步骤名，否则还得去翻源码"


# ---------------------------------------------------------------- 失败传播与预算


def test_采集失败时下游整条跳过(tmp_path: Path, monkeypatch) -> None:
    """采集没定稿，build 就没有可信的 current；再往下导出的是半截数据。"""
    store = DatasetStore(tmp_path / "data")
    fake_steps(monkeypatch, {"collect": 1})

    plan = refresh.execute(store, log=lambda _: None)

    build = _result(plan, "build")
    assert build is not None and build.code is None
    assert build.note.startswith("依赖未完成")
    export = _result(plan, "export")
    assert export is not None and export.code is None


def test_超过时间预算时导出与交付留给次日(tmp_path: Path, monkeypatch) -> None:
    """预算是硬线：导出与交付宁可留到明天，也不要在窗口末尾赶出一份没人看过的档案。"""
    store = DatasetStore(tmp_path / "data")
    fake_steps(monkeypatch)

    plan = refresh.execute(store, budget_hours=0, launch_hours=8, log=lambda _: None)

    for name in ("export", "deliver"):
        result = _result(plan, name)
        assert result is not None and result.code is None
        assert result.note == "超过时间预算，留给次日续跑"
    assert _result(plan, "doctor") is not None


def test_今天的失败记录不算已完成(tmp_path: Path, monkeypatch) -> None:
    store = DatasetStore(tmp_path / "data")
    seed_run(store, "compact", status="failed")

    calls = fake_steps(monkeypatch)
    refresh.execute(store, log=lambda _: None)

    assert "compact" in calls


def test_全部成功时退出码为零(tmp_path: Path, monkeypatch) -> None:
    """全成功时不该带着退出码 1 回去。"""
    store = DatasetStore(tmp_path / "data")
    fake_steps(monkeypatch)
    args = Namespace(budget_hours=8.5, launch_hours=8.0)

    outcome = refresh.run(args, store)

    assert outcome.code == 0
    assert outcome.reason is None
    assert outcome.payload["blocked"] == [], "没有未完成就别写这一段"


def test_超窗口没跑到的步骤以未完成报出(tmp_path: Path, monkeypatch) -> None:
    """链条没一步失败，但导出没跑——不能以退出码 0 收场。

    这正是「未完成」单列一类的理由：把它们算进 `failed` 会淹没真正的故障，
    算成「跳过」又会让整条链全绿退出，而当天根本没导出（#149）。
    """
    store = DatasetStore(tmp_path / "data")
    fake_steps(monkeypatch)
    args = Namespace(budget_hours=0, launch_hours=0)

    outcome = refresh.run(args, store)

    assert outcome.payload["failed"] == [], "没有一步真的跑失败"
    assert "export" in outcome.payload["blocked"]
    assert outcome.code == 1
    assert outcome.reason is not None and "未完成" in outcome.reason


def test_失败与未完成在原因里各占一段(tmp_path: Path, monkeypatch) -> None:
    """两件事要分开说：哪一步退出非零、哪几步压根没跑。"""
    store = DatasetStore(tmp_path / "data")
    fake_steps(monkeypatch, {"collect": 1})
    args = Namespace(budget_hours=8.5, launch_hours=8.0)

    outcome = refresh.run(args, store)

    assert outcome.reason is not None
    assert "collect(退出 1)" in outcome.reason
    assert "未完成" in outcome.reason and "build" in outcome.reason


def test_doctor非零只算告警不算链条失败(tmp_path: Path, monkeypatch) -> None:
    """体检把「导出落后」「Raw 断日」这类待办也计入非零；若让它拖垮链条，
    整条链会天天报红，铃声很快就没人听。详情由 `data/ALERT.txt` 承载。"""
    store = DatasetStore(tmp_path / "data")
    fake_steps(monkeypatch, {"doctor": 1})
    args = Namespace(budget_hours=8.5, launch_hours=8.0)

    outcome = refresh.run(args, store)

    assert outcome.code == 0, outcome.reason


def test_run_step把子进程输出写进日志(tmp_path: Path) -> None:
    """终端只收摘要，细节进 `logs/`：跑失败时要能回去看，而不是靠终端滚回去找。

    用一条不存在的子命令，退出码必然非零——这条测的是「有没有落盘」，不是命令本身。
    """
    step = refresh.Step(name="probe", args=("no-such-subcommand",))

    result = refresh.run_step(step, tmp_path)

    assert result.code != 0
    assert result.log is not None and result.log.is_file()
    assert result.log.name.endswith("-refresh-probe.log")
    assert result.log.read_text(encoding="utf-8").strip(), "日志不能是空的"


# ---------------------------------------------------------------- 续跑的边角


def test_昨天成功的记录不算今天完成(tmp_path: Path, monkeypatch) -> None:
    """台账跨天延续，判据必须带日期；只看「成功过」会让今天的步骤一个都不跑。"""
    store = DatasetStore(tmp_path / "data")
    seed_run(store, "compact", when=datetime.now() - timedelta(days=1))

    calls = fake_steps(monkeypatch)
    refresh.execute(store, log=lambda _: None)

    assert "compact" in calls


def test_并行段里已完成的那一步不再跑(tmp_path: Path, monkeypatch) -> None:
    # 台账记的是子命令名 `fetch-sizes`，步骤短名是 `sizes`。这条用例原先按短名
    # 播种，于是「续跑」在真实台账上从来没有生效过，测试却一直绿。
    # 采集与派生也要种上：两者的候选集来自 `current`，上游没跑完时「已完成」不算数。
    store = DatasetStore(tmp_path / "data")
    base = datetime.now().replace(hour=0, minute=10, second=0, microsecond=0)
    seed_run(store, "collect", payload={"stopped_reason": "end"}, when=base)
    seed_run(store, "build", when=base + timedelta(minutes=3))
    seed_run(store, "fetch-sizes", when=base + timedelta(minutes=5))

    calls = fake_steps(monkeypatch)
    plan = refresh.execute(store, log=lambda _: None)

    assert "sizes" not in calls
    sizes = _result(plan, "sizes")
    assert sizes is not None and sizes.note == "今天已完成"


def test_前置比它完成得晚时今天已完成不算数(tmp_path: Path, monkeypatch) -> None:
    """00:32 刷过规模、23:08 才定稿采集——那份规模用的是昨夜的底库。

    「今天完成过」只回答了名字，没回答先后。2026-11-20 实况：00:32 的
    `fetch-sizes` 按前一天 11-19 的底库刷了 163 个，22:53 起全站采集才定稿；
    照集合判定，这两步都算「今天已完成」，于是当晚新采到与刚变更的库一个都没轮到
    ——摘要里三行「今天已完成」，看着毫无异常。改成比完成时刻之后，
    上游晚于自己完成的下游一律重开。
    """
    store = DatasetStore(tmp_path / "data")
    base = datetime.now().replace(hour=0, minute=32, second=0, microsecond=0)
    seed_run(store, "fetch-sizes", when=base)
    seed_run(store, "fetch-readme", when=base + timedelta(seconds=20))
    seed_run(store, "collect", payload={"stopped_reason": "end"}, when=base + timedelta(hours=22))
    seed_run(store, "build", when=base + timedelta(hours=22, minutes=1))

    calls = fake_steps(monkeypatch)
    plan = refresh.execute(store, log=lambda _: None)

    assert "sizes" in calls, "采集晚于规模抓取，规模必须按新底库重刷"
    assert "readme" in calls, "采集晚于 README 抓取，README 必须按新底库重抓"
    assert "build" not in calls, "采集之后已经跑过 build，它不该重跑"
    sizes = _result(plan, "sizes")
    assert sizes is not None and sizes.note == "", "不该再记成「今天已完成」"


def test_收尾段里已完成的那一步不再跑(tmp_path: Path, monkeypatch) -> None:
    """导出已交过就不再导：同一天重导一次，档案里会多出一条没人要的版本。

    前置也要一并种上——只种 `export-wide` 而 build/parse/sizes/readme 都没种时，
    「已完成」会因依赖封闭被收回（那份导出用的是没更新的底层数据），见下一条。
    """
    store = DatasetStore(tmp_path / "data")
    seed_run(store, "collect", payload={"stopped_reason": "end"})
    seed_run(store, "build")
    seed_run(store, "reconcile", payload={"stopped_reason": "end"})
    seed_run(store, "fetch-sizes")
    seed_run(store, "fetch-readme")
    seed_run(store, "parse-readme")
    seed_run(store, "export-wide")

    calls = fake_steps(monkeypatch)
    plan = refresh.execute(store, log=lambda _: None)

    assert "export" not in calls
    export = _result(plan, "export")
    assert export is not None and export.note == "今天已完成"


def test_半轮对账不算今天已完成(tmp_path: Path, monkeypatch) -> None:
    """`reconcile --max-pages 100` 是 success、退出码 0，但它只扫了前 100 页。

    只认 `status` 会让半轮顶替真正的全量轮。doctor 的 `_last_sweep_date` 早就按
    `stopped_reason=end` 判定，编排器此前没有——同一件事两套判据。
    """
    store = DatasetStore(tmp_path / "data")
    seed_run(store, "collect", payload={"stopped_reason": "end"})
    seed_run(store, "build")
    seed_run(store, "reconcile", payload={"stopped_reason": "max_pages", "pages": 100})

    calls = fake_steps(monkeypatch)
    refresh.execute(store, log=lambda _: None)

    assert "reconcile" in calls, "半轮对账要重跑"


def test_上游重跑时下游不算已完成(tmp_path: Path, monkeypatch) -> None:
    """台账只记「今天成功过」，记不住它用的是哪一版数据。

    2026-11-20：白天手动跑过 build / export，夜里 collect 才补上当天采集。照台账
    办，这两个会被「今天已完成」挡掉，导出就停在旧采集上，而摘要只写一行「今天
    已完成」——看起来一切正常。
    """
    store = DatasetStore(tmp_path / "data")
    seed_run(store, "build")
    seed_run(store, "export-wide")
    seed_run(store, "fetch-sizes")
    seed_run(store, "fetch-readme")
    seed_run(store, "parse-readme")
    # collect 今天没有一次「扫到末页」，所以 build 的前置没成。

    calls = fake_steps(monkeypatch)
    refresh.execute(store, log=lambda _: None)

    assert "collect" in calls
    assert "build" in calls, "上游重跑，build 必须重建"
    assert "export" in calls, "导出要基于重建后的 current"


def test_only点名一步时正常跑完并返回零(tmp_path: Path, monkeypatch) -> None:
    store = DatasetStore(tmp_path / "data")
    calls = fake_steps(monkeypatch)
    args = Namespace(only="doctor", strict=False, budget_hours=8.5, launch_hours=8.0)

    outcome = refresh.run(args, store)

    assert calls == ["doctor"]
    assert outcome.code == 0


# ---------------------------------------------------------------- 并行段的分支


def test_only点名并行步骤时不看依赖(tmp_path: Path, monkeypatch) -> None:
    """`--only sizes` 只在锁外抓规模，不该因为 reconcile 今天没跑就不动。"""
    store = DatasetStore(tmp_path / "data")
    calls = fake_steps(monkeypatch)

    refresh.execute(store, only=frozenset({"sizes"}), log=lambda _: None)

    assert calls == ["sizes"]


def test_依赖提示忽略不认识的名字(tmp_path: Path, capsys) -> None:
    """`run` 之前会校验步骤名，但这条提示是公开函数——直接调用时不能崩。"""
    store = DatasetStore(tmp_path / "data")

    refresh._report_dependencies(store, frozenset({"nope"}), strict=False)

    assert capsys.readouterr().out == ""


def test_归档在链上且有排期(tmp_path: Path, monkeypatch) -> None:
    """`doctor` 的 archive_backlog 一过 30 天就报红；没人跑 archive 就是永久红。"""
    store = DatasetStore(tmp_path / "data")
    calls = fake_steps(monkeypatch)

    refresh.execute(store, log=lambda _: None)

    assert "archive" in calls


# ---------------------------------------------------------------- 台账与步骤名


#: 步骤短名 → 台账里真正记的命令名。只列对不上的，对得上的默认同名。
LEDGER_ALIASES = {
    "sizes": "fetch-sizes",
    "readme": "fetch-readme",
    "parse": "parse-readme",
    "export": "export-wide",
    "deliver": "request-run-due",
}


def test_每一步的台账命令名与它实际跑的子命令一致() -> None:
    """`Step.args[0]` 就是 cli 写进台账的 `command`（`request` 例外）。

    这条不测行为，测的是**声明**：改了 args 却忘了改 `command`，续跑就从
    「跳过今天已完成的」退化成「每天重跑一遍」，两种情况的输出一模一样。
    """
    for step in refresh.ALL_STEPS:
        if step.args[0] == "request":
            # cli 按 `args[1]` 记命令名（request-run / request-run-due），不是写死一个。
            assert step.ledger == "-".join(step.args[:2]), step.name
        else:
            assert step.ledger == step.args[0], step.name


def test_对不上名的步骤都能被台账认出来(tmp_path: Path) -> None:
    """真实台账按子命令名落盘；续跑必须把这些名字换算回步骤名。"""
    store = DatasetStore(tmp_path / "data")
    for command in LEDGER_ALIASES.values():
        seed_run(store, command)

    done = refresh.today_successes(store)

    assert set(LEDGER_ALIASES) <= done
    assert "compact" not in done, "没跑过的步骤不能算完成"


def test_窗口外不启动新抓取但摘要里有留痕(tmp_path: Path, monkeypatch) -> None:
    """窗口超时时并行段的每一步都必须出现在摘要里。

    不标的话它在摘要里连一行都没有——正是「静默少跑一步」的形状，doctor 与
    翻日志的人都看不出来。
    """
    store = DatasetStore(tmp_path / "data")
    calls = fake_steps(monkeypatch)

    plan = refresh.execute(store, launch_hours=0.0, log=lambda _: None)

    assert "reconcile" not in calls
    sizes = _result(plan, "sizes")
    assert sizes is not None and sizes.code is None
    assert "启动窗口" in sizes.note


def test_skip把下游一起跳过() -> None:
    """只跳上游不跳下游，下游就是在旧数据上拼出来的结果，跑它只是白占预算。"""
    dropped = refresh._skip_closure(refresh.ALL_STEPS, frozenset({"readme"}))

    assert "readme" in dropped
    assert "parse" in dropped, "parse 依赖 readme，上游不跑它就是在旧正文上重算"
    assert "sizes" not in dropped


def test_决策层里被skip的步骤带原因且不参与依赖判断() -> None:
    """跳过原因要分清「用户点名」与「被上游带下水」——两种指向不同的下一步动作。"""
    dropped = refresh._skip_closure(refresh.ALL_STEPS, frozenset({"readme"}))
    decisions = refresh.decide(
        refresh.ALL_STEPS,
        done=set(),
        failed=set(),
        dropped=dropped,
        requested=frozenset({"readme"}),
    )

    running = [item.step.name for item in decisions if item.run]
    notes = {item.step.name: item.note for item in decisions if not item.run}
    assert "readme" not in running
    assert notes["readme"] == "被 --skip 跳过"
    # 下游（依赖 readme 的）也一起被跳过，标的是上游原因
    downstream = [step.name for step in refresh.ALL_STEPS if "readme" in step.needs]
    assert downstream, "readme 至少有一个下游（parse）"
    for name in downstream:
        assert notes.get(name) == "上游被 --skip 跳过"


def test_依赖未完成不算失败步骤(tmp_path: Path, monkeypatch) -> None:
    """一次 collect 失败，不该把 build/export/deliver 全算成「失败步骤」。

    下游没动是后果，不是独立故障。此前串行两段把这种情形也塞进 failed，摘要里的
    失败列表被下游淹没，真正该看的那一条反而要翻（并行段当时就没标，两处已经分叉）。
    """
    store = DatasetStore(tmp_path / "data")
    fake_steps(monkeypatch, {"collect": 1})

    plan = refresh.execute(store, log=lambda _: None)

    assert [item.name for item in plan.failed] == ["collect"]
    build = _result(plan, "build")
    assert build is not None and build.code is None and "依赖未完成" in build.note


def test_决策是纯函数_不消耗也不改动入参() -> None:
    """决策不该有副作用：同输入同输出，`done` / `failed` 一个都不许改。

    它们一旦被决策顺带更新，串行段的「逐步决策」就失去意义——剩余步骤会看到
    还没发生的完成状态。
    """
    done = {"collect"}
    failed = {"sizes"}
    first = refresh.decide(refresh.ALL_STEPS, done, failed)
    second = refresh.decide(refresh.ALL_STEPS, done, failed)

    assert [item.note for item in first] == [item.note for item in second]
    assert done == {"collect"} and failed == {"sizes"}


def test_跳过原因按优先级只取第一条() -> None:
    """`--skip readme` 的 `parse` 会同时满足「被上游带下水」与「依赖未完成」。

    必须报前者：后者看着像故障，而它只是用户自己点的名。
    """
    dropped = refresh._skip_closure(refresh.ALL_STEPS, frozenset({"readme"}))
    decision = refresh.decide_one(
        refresh.STEP_BY_NAME["parse"],
        done=set(),
        failed=set(),
        dropped=dropped,
        requested=frozenset({"readme"}),
    )

    assert not decision.run
    assert decision.note == "上游被 --skip 跳过"


def test_文件清单转入并行段_样例仍挂链尾() -> None:
    """files 覆盖 100% 后转入并行段，preview 仍走末段兜底。

    files 的日常工作量只剩新库缺口，和 sizes/readme 同级；preview 仍是几十小时的
    长跑，必须留在链尾并自带死线。
    """
    parallel = {step.name: step for step in refresh.PARALLEL}
    assert "files" in parallel
    files = parallel["files"]
    assert files.args[:3] == ("fetch-files", "--top", "0")
    assert files.args[files.args.index("--workers") + 1] == "12"
    assert "--until" not in files.args, "并行段由 budget/launch 管，不该自带兜底死线"
    assert files.needs == ("build",), "候选集来自 current，必须等 build"
    assert files.ledger == "fetch-files"

    by_fill = {step.name: step for step in refresh.FILL}
    assert set(by_fill) == {"preview"}
    preview = by_fill["preview"]
    assert preview.args[preview.args.index("--top") + 1] == "0"
    assert preview.args[preview.args.index("--until") + 1] == refresh.FILL_UNTIL
    assert preview.ledger == "fetch-preview"
    assert refresh.FILL_UNTIL < "00:30", "必须赶在次日链起点之前收工"

    front = (*refresh.SERIAL_HEAD, *refresh.PARALLEL, *refresh.SERIAL_TAIL)
    assert "preview" not in {step.name for step in front}
    assert "files" in {step.name for step in refresh.PARALLEL}


def test_preview挂了长跑必须带节流等待() -> None:
    """默认「撞一次 429 就整轮中止」：手工跑十来分钟无所谓，挂链上会白跑一整晚。"""
    preview = next(step for step in refresh.FILL if step.name == "preview")

    assert preview.args[preview.args.index("--throttle-wait") + 1] == "600"


def test_only能点名文件清单(tmp_path: Path, monkeypatch) -> None:
    """`--only files` 要能跑起来。它现在是并行段的日常步骤。"""
    store = DatasetStore(tmp_path / "data")
    calls = fake_steps(monkeypatch)
    args = Namespace(only="files", strict=False, budget_hours=8.5, launch_hours=8.0)

    refresh.run(args, store)

    assert calls == ["files"]


def test_兜底段不受启动窗口限制(tmp_path: Path, monkeypatch) -> None:
    """链跑到第 9 小时，preview 仍必须启动。

    套上 `launch_hours` 会得到反效果：越忙的那天越跳过兜底，正好在最需要它的时候
    缺席。files 已转入并行段，仍该被窗口拦住，作对照。
    """
    store = DatasetStore(tmp_path / "data")
    calls = fake_steps(monkeypatch)

    # `fill_on` 显式钉住：这条测的是「启动窗口拦不拦它」，与「本机该不该跑」无关。
    # 不钉就会读 `HF_FILL_ENABLED`，在关了兜底段的机器上必红。
    refresh.execute(store, launch_hours=0.0, fill_on=True, log=lambda _: None)

    assert "preview" in calls, "启动窗口不该拦住兜底段"
    assert "files" not in calls, "并行段仍该被窗口拦住（files 已移入）"
    assert "sizes" not in calls, "并行段仍该被窗口拦住（对照组）"


# ---------------------------------------------------------------- 班次配置


def test_兜底段的死线跟着班次起点走(tmp_path: Path, monkeypatch) -> None:
    """班次挪到四点，收工点必须是三点五十，而不是写死的 00:20。

    这条盯的就是「改了一处、另一处不动」：任务 04:00 起跑、兜底段仍按 00:20 收工，
    就只能跑 20 小时；挪到 22:00 则只跑两小时。两台机器错开时间的前提是这一条成立。
    """
    store = DatasetStore(tmp_path / "data")
    seen: list[Step] = []

    def fake(step: Step, root: Path) -> StepResult:
        seen.append(step)
        return StepResult(step.name, 0, 0.0)

    monkeypatch.setattr(refresh, "run_step", fake)

    refresh.execute(store, log=lambda _: None, fill_deadline="03:50", fill_on=True)

    preview = next(step for step in seen if step.name == "preview")
    assert preview.args[preview.args.index("--until") + 1] == "03:50"


def test_兜底段可以整机关掉并留痕(tmp_path: Path, monkeypatch) -> None:
    """多机部署时只有一台该跑；另一台跳过要在摘要里说出来。

    不记 blocked：这是设计内跳过，不是「该做的没做完」。但也不能一声不响——
    次日有人翻摘要问「为什么 files 没跑」时，答案得在那行 note 里。
    """
    store = DatasetStore(tmp_path / "data")
    calls = fake_steps(monkeypatch)

    plan = refresh.execute(store, log=lambda _: None, fill_deadline="00:20", fill_on=False)

    assert "preview" not in calls
    assert "files" in calls, "files 已转入并行段，不受兜底开关影响"
    result = _result(plan, "preview")
    assert result is not None and result.code is None
    assert "HF_FILL_ENABLED" in result.note
    assert "preview" not in plan.blocked, "设计内跳过，不该算进未完成"


def test_班次配置写错时拒绝启动(tmp_path: Path, monkeypatch) -> None:
    """拼错的时间必须在开跑前炸掉，而不是跑完十几小时后才表现为提前收工。"""
    monkeypatch.setenv("HF_DAILY_START", "25:00")
    store = DatasetStore(tmp_path / "data")
    args = Namespace(only=None, skip=None, strict=False, budget_hours=8.5, launch_hours=8.0)

    with pytest.raises(SystemExit, match="班次配置有误"):
        refresh.run(args, store)


def test_没配让路窗口就不带quiet() -> None:
    """单机部署不该凭空多一个参数：多一个不生效的开关，日后没人敢删。"""
    assert "--quiet" not in refresh.fill_steps("00:20")[0].args
    files = next(step for step in refresh.PARALLEL if step.name == "files")
    assert "--quiet" not in files.args


def test_让路窗口从环境变量带到并行文件清单(tmp_path: Path, monkeypatch) -> None:
    """files 移入并行段后仍要遵守 `HF_FILL_QUIET`，否则多机部署会互相抢配额。"""
    monkeypatch.setenv("HF_FILL_QUIET", "00:20-02:00")
    store = DatasetStore(tmp_path / "data")
    seen: dict[str, tuple[str, ...]] = {}

    def fake(step, root: Path) -> StepResult:
        seen[step.name] = step.args
        return StepResult(step.name, 0, 0.0)

    monkeypatch.setattr(refresh, "run_step", fake)
    refresh.execute(store, log=lambda _: None, only=frozenset({"files"}))

    args = seen["files"]
    assert args[args.index("--quiet") + 1] == "00:20-02:00"


def test_文档在链尾且排在体检之前() -> None:
    """`docs` 每日刷新，且必须在 `prune` 之后、`doctor` 之前。

    位置不是随手放的：目录体积与文件数要等 prune 删完备份才准；`doctor` 里有一条
    「文档还在讲已废弃概念」的检查，先刷新再体检，那一项才是在判文档本身。
    这条钉的是顺序——把 docs 挪到 prune 前面，文档就会天天报偏大的体积。
    """
    names = [step.name for step in refresh.SERIAL_TAIL]

    assert "docs" in names
    assert names.index("prune") < names.index("docs") < names.index("doctor")


def test_文档步骤的命令名与它实际跑的子命令一致() -> None:
    """续跑按台账里的命令名认「今天完成过」；写错就退化成每天重跑。"""
    step = next(step for step in refresh.ALL_STEPS if step.name == "docs")

    assert step.args == ("docs",)
    assert step.ledger == "docs"
    assert step.needs == ("build",)


def test_打标步骤是软步骤且带班次收工点(tmp_path: Path, monkeypatch) -> None:
    """label 失败只记台账、不拖垮链条；`--until` 由 execute 按班次收工点注入。"""
    store = DatasetStore(tmp_path / "data")
    seen: dict[str, tuple[str, ...]] = {}
    order: list[str] = []

    def fake(step: Step, root: Path) -> StepResult:
        order.append(step.name)
        if step.name == "label":
            seen["args"] = step.args
        code = 1 if step.name == "label" else 0
        return StepResult(step.name, code, 0.0)

    monkeypatch.setattr(refresh, "run_step", fake)
    outcome = refresh.run(Namespace(budget_hours=8.5, launch_hours=8.0), store)

    assert seen["args"] == ("label-new", "--until", refresh.fill_until())
    assert (
        order.index("export")
        < order.index("doctor")
        < order.index("label")
        < order.index("label-summary")
        < order.index("export-labeled")
    )
    assert outcome.code == 0, "软步骤失败不算链条失败"
    assert outcome.payload["optional_failed"] == ["label"]
    assert outcome.payload["failed"] == ["label"]


def test_README里没有的打标步骤不会被待办台账当成已完成(tmp_path: Path, monkeypatch) -> None:
    """软步骤失败没进 done：下一次跑还会再试（没打出的行本来就没标签）。"""
    store = DatasetStore(tmp_path / "data")
    calls: list[str] = []

    def fake(step: Step, root: Path) -> StepResult:
        calls.append(step.name)
        return StepResult(step.name, 1 if step.name == "label" else 0, 0.0)

    monkeypatch.setattr(refresh, "run_step", fake)
    refresh.run(Namespace(budget_hours=8.5, launch_hours=8.0), store)
    assert "label" in calls
