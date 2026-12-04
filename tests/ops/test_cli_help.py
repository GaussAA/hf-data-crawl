"""命令行的自述文本不能自己崩。

`argparse` 在 `print_help` 时会把 `help=` 当 `%` 格式串处理一遍，文本里出现裸
`%` 就抛 `ValueError`。**运行时不受影响**（只有 `--help` 走那条路），所以这类
缺陷不会让链变红，只会让来查用法的人撞一脸 traceback。
"""

from __future__ import annotations

import argparse

import pytest

from hf_data_crawl.ops.parsers import build_parser


def _subcommands(parser: argparse.ArgumentParser) -> list[str]:
    """取全部子命令名。`_subparsers` 是 argparse 的私有结构，这里只读不改。"""
    for action in parser._actions:  # noqa: SLF001 - 只读地取 choices
        if isinstance(action, argparse._SubParsersAction):  # noqa: SLF001
            return sorted(action.choices)
    return []


def test_每个子命令的help都能打印() -> None:
    """2026-12-04 实测：`fetch-readme --help` 直接 traceback。

    成因是两处裸百分号（「高 50%」「99.75% 是 gated」）。链一直正常，因为
    格式化只在打印帮助时发生——正因如此，它不会被任何端到端测试发现。
    """
    parser = build_parser()
    commands = _subcommands(parser)
    assert len(commands) >= 20, "子命令没取全，这条测试就形同虚设"

    broken: list[str] = []
    for command in commands:
        try:
            with pytest.raises(SystemExit) as caught:
                parser.parse_args([command, "--help"])
            if caught.value.code != 0:
                broken.append(f"{command}（退出码 {caught.value.code}）")
        except ValueError as exc:  # argparse 的 % 格式化炸在这里
            broken.append(f"{command}（{exc}）")

    assert not broken, "这些子命令的 --help 打不出来：" + "、".join(broken)
