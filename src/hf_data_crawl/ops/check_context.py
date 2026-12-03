"""体检共享上下文：一次读取，所有检查共用。"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

import polars as pl

from ..pipeline import state
from ..platform.runs import read_runs
from ..platform.store import DatasetStore


@dataclass(frozen=True)
class RunContext:
    """一次体检看到的世界：读一次，各处共用。

    `current` 与 `runs` 在这里读齐；其余表按需走 `frame()`，一次体检只读一遍。
    新增检查只写判定，取数走同一个上下文。
    """

    store: DatasetStore
    now: datetime
    runs: list[dict[str, Any]]
    current: pl.DataFrame
    current_ids: frozenset[str]
    requests_root: Path | None = None
    _frames: dict[str, pl.DataFrame] = field(
        default_factory=dict, repr=False, compare=False, hash=False
    )

    def frame(self, table: str) -> pl.DataFrame:
        """按表名取一份，一次体检只读一遍。"""
        cached = self._frames.get(table)
        if cached is None:
            cached = self.store.read(table)
            self._frames[table] = cached
        return cached

    @property
    def tables_read(self) -> frozenset[str]:
        """这次体检到目前为止读过的表。"""
        return frozenset(self._frames)

    @property
    def today(self) -> date:
        """日历日；只给“某张表最老停在哪天”这类判据用。"""
        return self.now.date()


def build_context(store: DatasetStore, now: datetime, requests_root: Path | None) -> RunContext:
    """把每项检查都要的 current 与 runs 读齐；其余按需走 `frame()`。"""
    current = state.read_current(store)
    return RunContext(
        store=store,
        now=now,
        runs=read_runs(store),
        current=current,
        current_ids=frozenset(current["id"].to_list()) if current.height else frozenset(),
        requests_root=requests_root,
    )
