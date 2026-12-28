"""8label 打标：`labels` 受管表、每日增量打标与 `datasets_labeled.parquet` 伴随导出。

入口（公开面）：

- `label_new` —— 每日增量：给 `datasets.parquet` 里还没有标签的行打标，写 `labels` 表；
- `summarize_missing` —— 给缺 `dataset_summary` 的行按证据生成中文摘要并写回；
- `export_labeled` —— 由 `datasets.parquet` + `labels` 表重建伴随导出；
- `import_v30` —— 一次性把 v30 打标结果导入 `labels` 表（并迁移 `dataset_summary`）。

规范见 `docs/labeling/`，取舍见 ADR-0010。
"""

from .client import ChatClient, LabelClientError
from .export import (
    LABELED_RELATIVE,
    LabeledExportError,
    LabeledExportSummary,
    export_labeled,
    labeled_export_path,
)
from .migrate import ImportSummary, import_v30
from .pipeline import (
    LabelInputError,
    LabelRunSummary,
    label_new,
    parse_response,
    pending_ids,
    resolve_deadline,
)
from .summary import SummaryRunSummary, summarize_missing

__all__ = [
    "ChatClient",
    "ImportSummary",
    "LABELED_RELATIVE",
    "LabelClientError",
    "LabelInputError",
    "LabelRunSummary",
    "LabeledExportError",
    "LabeledExportSummary",
    "SummaryRunSummary",
    "export_labeled",
    "import_v30",
    "label_new",
    "labeled_export_path",
    "parse_response",
    "pending_ids",
    "resolve_deadline",
    "summarize_missing",
]
