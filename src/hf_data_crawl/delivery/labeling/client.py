"""模型端点客户端：OpenAI 兼容的 `/chat/completions`，只发给 `.env` 配的自部署端点。

配置键与 `scripts/tools/llm_batch_label.py` 同一套（那份脚本是这次产出 v30 时用的）：
`AGENT_BASE_URL_SELF_DEPLOYED` / `AGENT_API_KEY_SELF_DEPLOYED` / `AGENT_MODEL_SELF_DEPLOYED`。
缺了就抛 `LabelConfigError`——**不**回落到别的模型，免得打标悄悄换成另一套口径。
"""

from __future__ import annotations

import json
import os
import random
import threading
import time
import urllib.error
import urllib.request
from typing import Protocol


class ChatCompleter(Protocol):
    """能完成一轮 `system/user` 对话的最小接口（`ChatClient` 与测试替身都满足）。"""

    def complete(self, system: str, user: str) -> str: ...


class LabelClientError(RuntimeError):
    """模型端点调用失败（重试耗尽、返回空内容、配置缺失）。"""


def _config() -> tuple[str, str, str]:
    base = os.environ.get("AGENT_BASE_URL_SELF_DEPLOYED", "").strip().rstrip("/")
    key = os.environ.get("AGENT_API_KEY_SELF_DEPLOYED", "").strip()
    model = os.environ.get("AGENT_MODEL_SELF_DEPLOYED", "").strip()
    missing = [
        name
        for name, value in (
            ("AGENT_BASE_URL_SELF_DEPLOYED", base),
            ("AGENT_API_KEY_SELF_DEPLOYED", key),
            ("AGENT_MODEL_SELF_DEPLOYED", model),
        )
        if not value
    ]
    if missing:
        raise LabelClientError(f"缺少模型端点配置：{', '.join(missing)}（写在仓库根 .env 里）")
    return base, key, model


class ChatClient:
    """一次对话补全的最小客户端；`complete()` 线程安全。"""

    def __init__(self, *, timeout: float = 600.0, attempts: int = 4) -> None:
        self.base, self.key, self.model = _config()
        self.timeout = timeout
        self.attempts = attempts
        self._lock = threading.Lock()
        self.requests = 0
        self.tokens = 0
        self.throttles = 0

    def complete(self, system: str, user: str) -> str:
        """发一轮对话，返回 assistant 正文；所有重试都失败时抛 `LabelClientError`。"""
        payload = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "temperature": 0,
            "max_tokens": 6000,
        }
        data = json.dumps(payload).encode()
        last_error = ""
        for attempt in range(self.attempts):
            request = urllib.request.Request(
                f"{self.base}/chat/completions",
                data=data,
                headers={
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer {self.key}",
                },
            )
            try:
                with urllib.request.urlopen(request, timeout=self.timeout) as response:  # noqa: S310
                    body = json.loads(response.read())
                choice = body["choices"][0]
                message = choice["message"]
                content = str(message.get("content") or "").strip()
                with self._lock:
                    self.requests += 1
                    usage = body.get("usage") or {}
                    self.tokens += int(usage.get("total_tokens") or 0)
                if content:
                    return content
                last_error = "返回空内容"
                time.sleep(3 * (attempt + 1))
            except urllib.error.HTTPError as exc:
                if exc.code == 429:
                    with self._lock:
                        self.throttles += 1
                    last_error = "HTTP 429"
                    time.sleep(6 * (attempt + 1) + random.random() * 3)
                    continue
                detail = exc.read()[:200].decode("utf-8", "replace")
                last_error = f"HTTP {exc.code}: {detail}"
                if attempt + 1 < self.attempts:
                    time.sleep(2 * (attempt + 1))
            except Exception as exc:  # noqa: BLE001 - 网络/解析异常一律重试
                last_error = f"{type(exc).__name__}: {exc}"
                if attempt + 1 < self.attempts:
                    time.sleep(2 * (attempt + 1))
        raise LabelClientError(f"模型调用重试耗尽（{self.attempts} 次）：{last_error}")
