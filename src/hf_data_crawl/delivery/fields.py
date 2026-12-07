"""默认交付字段契约：不指定字段时，数据集筛选需求交什么。

为什么要有这份契约
------------------
`datasets` 宽视图是**管道全景**（列数见 `wide_column_names()`，不在此抄），不是给人看的交付面：水印
（`first_seen_at`）、抓取状态（`files_status` / `truncated`）、卡片凭证
（`source_sha`）、内部标记（`xet_enabled` / `resource_group`）全在里面；还有一批
只对头部补过、`card_num_rows` 1.6% / `card_dataset_bytes` 1.4% / `arxiv_ids` 3.7%
的近乎全空列。默认 `SELECT *` 把这些一股脑倒给对方，等于**没有定义口径**——
对方得自己猜哪列能用，而「下载量」与「累计下载量」并列出现又不附定义，歧义
照样会发生。

于是把「默认交什么」收敛成一份显式契约，三处共用：

- `wide.export_wide` 按它写 `data/exports/datasets.parquet`——这份文件即契约的
  物化，可直接交给 BI / DuckDB / Polars 当默认参考底库；
- `requirement.compile_sql` 在 `output.columns` 为空时按它投影；
- `doctor._artifact_freshness` 勾稽导出文件的列集与它是否一致，防漂移。

**为什么不让查询运行时去读导出文件的 schema**：导出物每天才刷新一次，可能滞后于
底库。若口径依赖它，就会出现「数据来自 A 版导出、manifest 记的是 B 版 current
指纹」的不一致。真源是本文件；导出物与查询都从它派生，doctor 负责盯住两者。

四条取舍判据
------------
1. **描述数据集本身**，不是采集/派生管道的内部状态。
2. **覆盖可用**：只对头部补过、九成行是空的列不进默认面。用户点名要的字段即使
   覆盖偏低也保留，并在说明里写明「未声明则为空，不代表没有」。
3. **同一语义只留主口径**，避免两张表都叫「大小」却互不相干；确需并列的两个
   字节口径，在 `COLUMN_NOTES` 里写清区别。
4. **词表登记过的口径优先**（`metrics.py`），它们自带可照抄进 README 的定义。

v2：把详情页那行标签补齐
------------------------
v1 只按覆盖率与语义裁列，没拿 Hugging Face 详情页逐项对值，结果把**无前缀标签**
（`Tags: keyword / reranking / persona …`）整组裁掉了——页面上看得见、库里找不着。
`tags` 是 API 返回的原样全量标签（带 `task_categories:` 之类前缀），`plain_tags`
是拆出来的自定义标签，正是页面红圈里那串。两列都补回来。

同时补三件事，专治「页面有、库里像没有」：

- `PAGE_FIELDS`：页面标签名 ↔ 库列名 ↔ 值的显示形式，照抄进交付 README；
- `FALLBACKS`：少数数据集只在卡片 YAML 里声明、没同步进 `tags` 的，
  默认投影用 `card_*` 兜底（实测 1,795 行任务、894 行规模、11 行语言）；
- `display_expr`：CSV 是给人看的，列表值按页面形式展平；parquet / 查询仍存机器码，
  便于筛算。数据与展示分开，谁都不将就。

v3 的扁平化已撤销（见 v5）
--------------------------
v3 曾把标签列用 `array_to_string(..., ';')` 压成字符串，起因是自家 parquet
预览器（`GaussAA/vscode-office`）取列名时用了 hyparquet 的**物理叶子路径**
（`tags.list.element`），而行对象按**顶层字段名**组键，两套键对不上，导致
LIST 列整列显示 NULL。

那处缺陷已在上游修好（PR #27 合入 `3848ad8`：列清单改遍历 `schemaTree.children`，
嵌套列显示为一格 JSON）。**折衷手段失去了存在理由，故 v5 撤销**：默认投影恢复
LIST 原值，与 `gold.datasets` 视图完全同构——按单标签精确筛选不必再换到视图去查，
导出物与视图的列语义也终于一致了。

一条不变的原则：**为绕过外部缺陷而加的变换，缺陷修好后就该撤掉**，否则它会变成
无人知其所以然的隐性契约，日后谁想按标签筛都得先问一句「这里为什么是字符串」。

v4：克制扩充，另立扩展字段清单
------------------------------
大帅问「地区、论文、应用能不能也加」。实测两条反直觉的事实：`regions` 虽
100% 非空，但 **99.94% 是 HF 自动推断的 `us`**，零信息量；论文类 `arxiv_ids`
3.67% / `dois` 0.42% / `paperswithcode_id` 0.17%，九成以上库没声明。
HF 列表接口也不提供「被哪些模型 / Space 使用」这类应用字段。

默认面只加 5 列有实际信息量的：`pretty_name`（展示名 14.17%）、
`multilinguality`、`arxiv_ids`（论文）、`source_datasets` / `task_ids`（用途与来源）。
其余约 15 个语义字段不进默认面，改由 `EXTENDED_FIELDS` 登记定义（覆盖率不写进
源码，见该常量的注释）：
它们一直都在宽视图里，`spec.output.columns` 点名即可投列——**默认面管的是
「不指定时给什么」，不是「总共有什么」**。低覆盖列塞回默认面，等于把 v1 裁掉的
「九成空」问题请回来。

v7：`task_ids` 移回扩展清单，`paper_url` 留下
---------------------------------------------
v4 把 `task_ids` 当「有实际信息量的用途字段」放进来时它还有 0.72%；到 v7 实测
0.74%，且**有值的 8,503 / 8,548 行（99.5%）同时有 `task_categories`**，独有的只有
45 行。它给的是大类之下更细一级（`text-classification` 下钻到
`multi-class-classification`），属于「点名叫得出来才要」的东西，不是默认面该有的。

同组的 `paper_url` 只有 0.89%，却**留在默认面**：那 10,310 行里有 2,224 行的
`arxiv_ids` 是空的——对这些库它是唯一的论文链接（HF papers、PDF 直链），删了就
再也查不到。

**判据不是覆盖率，是有没有替代来源。** 对照 `regions`：100% 非空但 99.94% 是同一个
`us`，那才是真该删的。低覆盖的列因此分两种——「有别的列能给」与「只有它能给」：
前者移出默认面，后者保留并在 `THIN_COLUMN_EXEMPTIONS` 登记，否则 `doctor` 每天都会
为它报同一条告警，最后变成噪声。

改这份清单要升 `CONTRACT_VERSION`：交付档案会钉住当时的版本号，否则同一份
需求的两份交付会显得「口径没变却列数变了」。
"""

from __future__ import annotations

import polars as pl

from ..platform.tables import TABLES, PolarsType
from ..query.gold import wide_column_names

#: 契约版本。增删字段、改列序、改列类型都要加一；只改说明文字不必。
#:
#: 版本号只增不减：历史交付档案钉住的是当时那一版，倒退会让两份档案都说不清。
#: 故 v3 的扁平化撤销后记作 v5，而不是退回 v2。
CONTRACT_VERSION = 7

#: 分组 → 列。顺序即交付列序：标识在前、画像居中、数值在后，便于人读。
GROUPS: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "标识与来源",
        ("id", "url", "author", "created_at", "last_modified", "first_seen_at", "last_seen_at"),
    ),
    ("内容描述", ("readme", "has_readme")),
    (
        "热度",
        ("downloads", "downloads_all_time", "likes"),
    ),
    (
        "可用性与许可",
        ("status", "gated", "licenses", "xet_enabled"),
    ),
    (
        "语言与模态",
        ("languages", "modalities"),
    ),
    (
        "任务与数据类型",
        ("task_categories", "formats", "libraries"),
    ),
    ("标签", ("tags",)),
    (
        "补充画像",
        ("pretty_name", "multilinguality"),
    ),
    (
        "学术关联与用途",
        ("arxiv_ids", "source_datasets", "paper_url", "citation_bibtex"),
    ),
    (
        "规模",
        ("size_categories", "server_num_rows"),
    ),
    (
        "大小",
        ("main_size", "server_num_bytes_parquet"),
    ),
    (
        "结构",
        ("split", "features"),
    ),
)

#: 默认交付字段，按 GROUPS 顺序展开。别在别处手抄第二份。
DEFAULT_COLUMNS: tuple[str, ...] = tuple(column for _, columns in GROUPS for column in columns)

#: 不在 `gold.datasets` 视图里、由 `export_wide` 现场 join 的契约列。
#:
#: 两个理由之一：体积太大（`readme` 正文清洗后约 2 GB、`features` 265 MB），放进
#: 视图会让**每次**查询都拖着它们走；或粒度不同（`split` / `features` 在
#: `card_configs` 里是 config 级，要先聚合成 id 级）。
#:
#: 它们仍算契约列：交付物里必须有、`contract_errors` 认可、`data/DATA.md` 会写。
#: 只是「从哪来」与视图列不同——`wide.py` 的第二步专门负责这一半。
INJECTED_COLUMNS: tuple[str, ...] = (
    "readme",
    "split",
    "features",
    "paper_url",
    "citation_bibtex",
)

#: 视图里那部分契约列，按契约顺序。`projection_sql()` 只投这些。
VIEW_COLUMNS: tuple[str, ...] = tuple(
    column for column in DEFAULT_COLUMNS if column not in INJECTED_COLUMNS
)

#: 每列一句人话定义。会进交付 README 与数据说明，所以要说清口径与歧义。
#:
#: 其中 12 列与 `ops/fielddocs.py` 的 `COMMON` 同名：那边是内部表的数据字典
#: （讲管道语义），这里是交付面的客户口径。两份不同是**有意的**——`delivery`(3)
#: 也不能 import `ops`(4)，合并只能合到这里，那会让数据字典反过来依赖交付契约。
#: 改一列时两边都要看一眼，理由与判据见 DECISIONS #107。
COLUMN_NOTES: dict[str, str] = {
    "id": "数据集唯一标识（作者/名称），也是交付结果的排序兜底键",
    "url": "Hugging Face 数据集页面地址，可直接点开",
    "author": "仓库所属用户名或组织",
    "created_at": "仓库创建时刻（UTC）",
    "last_modified": "最后一次提交的时刻（UTC）",
    "first_seen_at": "本底库第一次见到该库的快照时间（UTC）；用于筛「新上架」",
    "last_seen_at": "本底库最近一次在列表接口见到该库的快照时间（UTC）；早于当前快照说明它可能已下架",
    "readme": "README 正文：已去 YAML 头、HTML 标签与图片徽章，链接只留文字，代码块保留；不是卡片摘要。极少数原文本身以 --- 开头，未做二次判断",
    "has_readme": "作者是否写了 README：true 有正文 / false 明确没有 / 空表示读不到（受限）",
    "downloads": "近 30 天下载量，不是累计值；累计值见 downloads_all_time",
    "downloads_all_time": "历史累计下载量，正常只增不减（上游偶有清零）；与近 30 天下载量是两个口径",
    "likes": "点赞总数",
    "status": "active 在架 / disappeared 已删除 / restricted 转私有 / renamed 已改名",
    "gated": "门禁：false 公开 / manual 需人工审批 / auto 自动授权",
    "licenses": "许可证标签列表（HF 结构化枚举，如 license:mit）；未声明为空，不代表无许可",
    "xet_enabled": "是否启用 HF 的 Xet 存储（影响下载方式）；空表示上游未返回该字段",
    "languages": "数据集语言标签列表（页面 Languages）；存 ISO 码如 ko，页面显示 Korean；未声明为空",
    "modalities": "数据模态标签（页面 Modalities，图像/文本/音频/视频等）；未声明则为空",
    "task_categories": "任务类别标签（页面 Tasks，即目标用途）；存 text-generation，页面显示 Text Generation",
    "formats": "文件格式标签列表（页面 Formats，parquet/json/csv 等）",
    "libraries": "支持库标签列表（页面 Libraries，datasets、pandas 等）",
    "tags": "API 返回的原样标签全量（页面 Tags 的完整形式，含 task_categories: 之类前缀），可追溯、可按任意前缀再拆",
    "pretty_name": "卡片里的展示名（可能与作者/名称完全不同）；未声明则为空",
    "multilinguality": "多语言性标记（单语 / 多语 / 翻译等）；未声明则为空",
    "arxiv_ids": "关联的 arXiv 论文编号，如 2507.02259；仅少数库在卡片里声明",
    "source_datasets": "该数据集派生自哪些上游数据集；取值由作者填写，未必是 HF 数据集 id",
    "paper_url": "README 里声明的论文链接；未声明则为空",
    "citation_bibtex": "README 里给出的 BibTeX 引用块；未声明则为空",
    "size_categories": "规模档位标签（页面 Size）；存 100K<n<1M，页面显示 100K - 1M",
    "server_num_rows": "datasets-server 实测行数；与卡片声明行数是两个口径",
    "main_size": "仓库主分支字节数（页面 Total file size 的机器值），十进制换算 MB 请除以 1e6",
    "server_num_bytes_parquet": "datasets-server 转成 parquet 后的字节数，是数据文件体积而非仓库体积",
    "split": "该库所有 config 的 split 去重列表（train/validation/test 等）；空表示上游未返回",
    "features": '该库某个非空 config 的字段定义（JSON 文本，形如 [{"dtype":"string","name":"id"}]）；多 config 库取到哪个不保证',
}

#: 每列**类型族**。契约原先只声明列名，于是「列名没变、类型变了」没有绊线：
#: 2026 年那轮 `tags` 从 VARCHAR 改回 LIST（契约 v3→v5）正是这种变更，而
#: `doctor` 与 `export_wide` 三处勾稽都只比列名元组，全绿。
#:
#: 存「族」而不是精确 dtype，是因为时间列在 duckdb / parquet / polars 之间的
#: 时区与精度表示并不统一（`Datetime(us)` vs `Datetime(us, "UTC")`），逐位比较
#: 会天天假红。族只有四种，抓的正是 VARCHAR ↔ LIST、整数 ↔ 浮点这类真变更。
COLUMN_TYPES: dict[str, str] = {
    # 标识与文本
    "id": "text",
    "url": "text",
    "author": "text",
    "readme": "text",
    "status": "text",
    "gated": "text",
    "pretty_name": "text",
    "paper_url": "text",
    "citation_bibtex": "text",
    "features": "text",
    # 时间
    "created_at": "time",
    "last_modified": "time",
    "first_seen_at": "time",
    "last_seen_at": "time",
    # 数值（布尔在 `type_family` 里归 number）
    "downloads": "number",
    "downloads_all_time": "number",
    "likes": "number",
    "server_num_rows": "number",
    "main_size": "number",
    "server_num_bytes_parquet": "number",
    "has_readme": "number",
    "xet_enabled": "number",
    # 多值列
    "licenses": "list",
    "languages": "list",
    "modalities": "list",
    "task_categories": "list",
    "formats": "list",
    "libraries": "list",
    "size_categories": "list",
    "tags": "list",
    "multilinguality": "list",
    "arxiv_ids": "list",
    "source_datasets": "list",
    "split": "list",
}


def type_family(dtype: PolarsType) -> str:
    """把 polars 类型折成契约用的四种族。不认识的返回类型本身，便于比对时点破。

    空列（`pl.Null`）返回 `unknown`：它只出现在**手工构造的空表**里，真实导出物的
    列类型由视图决定，不会是 Null。比对时把 unknown 当通配，否则夹具里的空表会让
    「列类型不符」天天假红。
    """
    if dtype == pl.Null:
        return "unknown"
    if dtype == pl.Utf8 or dtype == pl.String:
        return "text"
    if isinstance(dtype, pl.List):
        return "list"
    if dtype in (pl.Date, pl.Datetime):
        return "time"
    if dtype == pl.Boolean or dtype.is_numeric():
        return "number"
    return str(dtype)


#: 默认面里覆盖率长期低于 1%、但**没有替代来源**因此保留的列。
#:
#: `doctor` 的「交付面取值」会对 `< 1%` 的列报一条待办（该在契约重审时决定去留）。
#: 已决定「留」的列必须登记在这里，否则每次体检都报同一条——而一条天天出现的告警
#: 等于没有告警，真有一天某列掉到 0 也会被淹没。
#:
#: 登记要同时满足三条，缺一不可：覆盖率 < 1%、同组没有别的列能替它、且它不是一个
#: 恒定值（`regions` 那种 100% 非空但 99.94% 都是 `us` 的，该删，不是豁免）。
THIN_COLUMN_EXEMPTIONS: dict[str, str] = {
    "paper_url": "0.89%；但有值的行里 2,224 行 arxiv_ids 为空，是这些库唯一的论文链接",
}


#: 详情页标签行 → 库列 → 值的显示形式。交付 README 照抄，回答「页面那一项在哪一列」。
#: 一行可以对应多列（Tags 既有原样全量，也有拆出的自定义标签）。
PAGE_FIELDS: tuple[tuple[str, tuple[str, ...], str], ...] = (
    ("Tasks", ("task_categories",), "Text Generation ↔ `text-generation`"),
    ("Modalities", ("modalities",), "Tabular, Text ↔ `tabular` / `text`"),
    ("Formats", ("formats",), "json ↔ `json`"),
    ("Languages", ("languages",), "Korean ↔ `ko`（ISO 码）"),
    ("Size", ("size_categories",), "100K - 1M ↔ `100K<n<1M`（档位，非精确行数）"),
    ("Tags", ("tags",), "原文全量（含 `task_categories:` 等前缀），无前缀子集可按需自滤"),
    ("Libraries", ("libraries",), "Datasets, pandas, Polars, +1 ↔ 列表四项，`+1` 是末项折叠显示"),
    ("License", ("licenses",), "cc-by-nc-4.0 ↔ 结构化枚举列表 `license:cc-by-nc-4.0`"),
    ("Downloads last month", ("downloads",), "12 ↔ 快照时点的近 30 天下载量，会随时间变化"),
    ("Total file size", ("main_size",), "729 MB ↔ 字节数；页面按文件大小统计，口径可能略有出入"),
)

#: 不进默认面、但一直都在宽视图里的语义字段。
#:
#: 登记在这里是为了回答「总共有什么、怎么拿」：默认面管「不指定时给什么」，
#: 不是「总共有什么」。
#:
#: **刻意不写覆盖档**：覆盖率随上游与补抓节奏天天漂，写进源码就等于抄下一份会
#: 过期且无从判断新旧的数字（与 README 那条「不抄数」同一理由）。要覆盖率就去
#: `data/DATA.md` 第八节或交付 README，两处都按当期底库现算。
EXTENDED_FIELDS: tuple[tuple[str, str], ...] = (
    ("regions", "数据覆盖地区标签"),
    ("dois", "关联的 DOI 编号"),
    ("paperswithcode_id", "Papers with Code 条目 id"),
    ("arxiv", "卡片里声明的 arXiv 编号"),
    ("citation", "作者给出的引用格式（BibTeX 或纯文本）"),
    ("license_link", "许可证全文链接"),
    ("card_homepage", "项目主页"),
    (
        "card_description",
        "卡片 YAML 声明的一句话摘要（作者口径），与 readme 正文不是一回事",
    ),
    ("annotations_creators", "标注者类型（专家 / 众包 / 机器生成）"),
    ("language_creators", "语料来源（原始采集 / 翻译 / 机器生成）"),
    ("card_multilinguality", "卡片声明的多语言性；与 multilinguality 近重复"),
    ("card_source_datasets", "卡片声明的上游数据集；与 source_datasets 近重复"),
    (
        "task_ids",
        "具体任务标识，比 task_categories 的大类更细一级（0.74% 有值，且 99.5% 与 "
        "task_categories 并存，v7 起移出默认面）",
    ),
    ("card_num_rows", "卡片声明的行数；与 datasets-server 实测行数是两个口径"),
    ("card_dataset_bytes", "卡片声明的数据体积"),
    ("card_config_count", "卡片里列出的 config 个数"),
    ("server_num_bytes_original", "datasets-server 统计的原始文件体积"),
    ("server_configs", "datasets-server 返回的 config 明细（JSON 文本）"),
    ("file_formats", "文件清单的扩展名计数（JSON 文本）；清单截断时只是下限"),
    ("total_bytes", "文件清单里这些文件的总字节数；清单截断时只是下限"),
)

#: 交付 README 与数据说明里对扩展字段的统一说明。
EXTENDED_NOTE = (
    "以下字段一直都在 `gold.datasets` 视图里，只是**不进默认交付面**：低覆盖列塞回"
    "默认面会让九成行重新变空。需要时在 spec 里写 `output.columns: [id, <列名>]` "
    "即可投列（列名既认词条也认视图列名）。空值表示作者未声明，不代表没有。"
    "覆盖率按当期底库现算——数字会随每日采集与补抓漂移，所以不抄进源码。"
)

#: 默认投影的兜底：主列为空时取卡片 YAML 声明的同义列。
#:
#: 只在这四列做，因为实测差集极小（1,795 / 894 / 11 / 64 行，合计不到 0.25%）；
#: 不改 `gold.datasets` 视图语义——内部查询仍能看到「标签列」与「卡片列」各自原值，
#: 便于追查到底哪一侧缺了。默认交付面才做合并。
FALLBACKS: dict[str, str] = {
    "task_categories": "card_task_categories",
    "languages": "card_languages",
    "size_categories": "card_size_categories",
}

#: 契约列 → 值来自哪张附表。只登记「来源表可能整体没采集」的列。
#:
#: 用途只有一个：某列**整列为空**时，先看来源表有没有数据，才知道该报故障还是报
#: 「计划内还没抓」。`size`（datasets-server，全量约 3.6 小时）与 `carddata`
#: （卡片批次，按下载量补头部）都可能长期为空；把两者与「本该有值却没了」混成
#: 一类，体检要么天天红（没人再看），要么永远不红（`private` 整列静默变空那次）。
#:
#: 没登记在此的列，值来自 `current` / `silver`，整列为空一律算故障。
COLUMN_SOURCES: dict[str, str] = {
    "pretty_name": "carddata",
    "server_num_rows": "size",
    "server_num_bytes_parquet": "size",
    "readme": "readme",
    "has_readme": "readme",
    "split": "card_configs",
    "features": "card_configs",
    "paper_url": "readme_fields",
    "citation_bibtex": "readme_fields",
}

#: CSV 展平时做「机器码 → 页面形式」变换的列。parquet 与 SQL 结果不变。
DISPLAY_COLUMNS: frozenset[str] = frozenset({"languages", "task_categories", "size_categories"})

#: 常见 ISO 639-1 → 英文名。未收录的（yue / ceb / cmn …）保留原码，不乱猜。
_LANGUAGE_NAMES: dict[str, str] = {
    "ar": "Arabic",
    "bn": "Bengali",
    "ca": "Catalan",
    "cs": "Czech",
    "da": "Danish",
    "de": "German",
    "el": "Greek",
    "en": "English",
    "es": "Spanish",
    "eu": "Basque",
    "fa": "Persian",
    "fi": "Finnish",
    "fr": "French",
    "he": "Hebrew",
    "hi": "Hindi",
    "hu": "Hungarian",
    "id": "Indonesian",
    "it": "Italian",
    "ja": "Japanese",
    "ko": "Korean",
    "ms": "Malay",
    "nl": "Dutch",
    "no": "Norwegian",
    "pl": "Polish",
    "pt": "Portuguese",
    "ro": "Romanian",
    "ru": "Russian",
    "sv": "Swedish",
    "sw": "Swahili",
    "ta": "Tamil",
    "te": "Telugu",
    "th": "Thai",
    "tr": "Turkish",
    "uk": "Ukrainian",
    "ur": "Urdu",
    "vi": "Vietnamese",
    "zh": "Chinese",
}


def projection_sql() -> str:
    """默认投影的 SQL 列清单：契约列序不变，少数列带卡片兜底。

    按 `FALLBACKS` 给四列补上卡片 YAML 的声明，其余列原样投出。别名一律取契约列
    名，所以导出文件、`compile_sql` 结果与契约三者的列集逐列一致，`doctor` 的勾稽
    不必为兜底另写一套。列类型与 `gold.datasets` 视图同构——视图里是 LIST 的，
    投出来也是 LIST，不做任何压平（v3 那层压平已随 v5 撤销）。

    兜底只在「主列为空」时生效，并保持两种空的分野（2026-11-17 修正，DECISIONS #95）：

    - 主列有值 → 原值；
    - 主列是**空列表**（`silver` 里 `fill_null([])` 的结果，意为作者未声明）→ 兜底；
      兜底也没命中（卡片 LEFT JOIN 未命中）→ **仍是空列表**，不塌成 NULL；
    - 主列是 **NULL**（该 id 在 `silver` 里根本没有行，意为「不知道」）→ 兜底；
      兜底也没有就保持 NULL。

    此前 ELSE 直接吐兜底列，于是「主列空列表 + 兜底未命中」一律塌成 NULL：实测
    `languages` 941,307 行、`plain_tags` 832,492 行由空列表变成 NULL，而同一列在
    `gold.datasets` 视图里是空列表。后果不是显示问题——`NOT list_contains(...)`
    遇 NULL 得 NULL，`WHERE` 会把整行滤掉，拿导出物筛「不含某语言」会静默漏行；
    导出物号称与视图同构，这曾是唯一没对上的地方。
    """
    parts: list[str] = []
    for column in VIEW_COLUMNS:
        fallback = FALLBACKS.get(column)
        if fallback is None:
            parts.append(f'"{column}"')
            continue
        parts.append(
            f'CASE WHEN coalesce(array_length("{column}"), 0) > 0 THEN "{column}" '
            f'WHEN "{column}" IS NULL THEN "{fallback}" '
            f'ELSE coalesce("{fallback}", CAST([] AS VARCHAR[])) END AS "{column}"'
        )
    return ", ".join(parts)


def _display_item(column: str) -> pl.Expr:
    """逐元素映射表达式；必须用在 `list.eval` 里（`pl.element()` 的上下文）。

    刻意全用 Polars 原生表达式而非 Python UDF：一次交付可能几十万行，逐格回调
    会把分钟级查询拖成小时级。
    """
    item = pl.element()
    if column == "languages":
        item = item.replace_strict(_LANGUAGE_NAMES, default=item)
    elif column == "task_categories":
        item = item.str.replace_all("-", " ").str.to_titlecase()
    elif column == "size_categories":
        item = item.str.replace_all("<n<", " - ").str.replace("^n<", "< ").str.replace("^n>", "> ")
    return item


def display_expr(column: str) -> pl.Expr:
    """LIST 列 → `;` 字符串，并换成页面形式（CSV 交付与展示用）。

    只影响 CSV / 展示这一层：parquet 与 SQL 结果仍是 LIST 原值，便于筛算。
    """
    return pl.col(column).list.eval(_display_item(column)).list.join(";").alias(column)


def contract_errors() -> list[str]:
    """契约自检；返回问题描述列表，空列表表示通过。

    放在这里而不是散在各消费方：拼错列名、重复列、漏写说明、丢了 `id` 兜底、
    对照表指向不存在的列，都该在「改完就发现」。
    """
    problems: list[str] = []
    known = set(wide_column_names())
    # 注入列由 `export_wide` 现场 join 产出，不在视图里；其余契约列必须在视图里。
    injected = set(INJECTED_COLUMNS)
    unknown = [
        column for column in DEFAULT_COLUMNS if column not in known and column not in injected
    ]
    if unknown:
        problems.append(f"契约里有宽视图不存在的列：{unknown}")
    if len(DEFAULT_COLUMNS) != len(set(DEFAULT_COLUMNS)):
        problems.append("契约里有重复列")
    if not DEFAULT_COLUMNS or DEFAULT_COLUMNS[0] != "id":
        problems.append("契约第一列必须是 id（排序兜底与对人的可读性都靠它）")
    missing_notes = [column for column in DEFAULT_COLUMNS if column not in COLUMN_NOTES]
    if missing_notes:
        problems.append(f"这些列缺中文说明：{missing_notes}")
    missing_types = [column for column in DEFAULT_COLUMNS if column not in COLUMN_TYPES]
    if missing_types:
        problems.append(f"这些列缺类型声明：{missing_types}")
    extra_types = sorted(set(COLUMN_TYPES) - set(DEFAULT_COLUMNS))
    if extra_types:
        problems.append(f"类型声明里有契约之外的列：{extra_types}")
    extra_notes = sorted(set(COLUMN_NOTES) - set(DEFAULT_COLUMNS))
    if extra_notes:
        problems.append(f"说明里有契约之外的列：{extra_notes}")
    # 豁免清单指向已移出默认面的列，是一条**永远不生效**的登记：它不会报错，
    # 只会让人以为「这列已经处理过了」。移出契约时必须同步删掉它的豁免。
    stray_exemptions = sorted(set(THIN_COLUMN_EXEMPTIONS) - set(DEFAULT_COLUMNS))
    if stray_exemptions:
        problems.append(f"豁免清单里有契约之外的列：{stray_exemptions}")
    missing_fallbacks = [
        source
        for column, source in FALLBACKS.items()
        if column not in DEFAULT_COLUMNS or source not in known
    ]
    if missing_fallbacks:
        problems.append(f"兜底列在契约或宽视图里找不到：{missing_fallbacks}")
    missing_page = [
        column
        for _label, columns, _note in PAGE_FIELDS
        for column in columns
        if column not in DEFAULT_COLUMNS
    ]
    if missing_page:
        problems.append(f"页面对照表指向契约之外的列：{missing_page}")
    if not DISPLAY_COLUMNS <= set(DEFAULT_COLUMNS):
        problems.append("CSV 展平映射里有契约之外的列")
    extended = [column for column, _definition in EXTENDED_FIELDS]
    if len(extended) != len(set(extended)):
        problems.append("扩展字段清单里有重复列")
    unknown_extended = [column for column in extended if column not in known]
    if unknown_extended:
        problems.append(f"扩展字段清单里有视图不存在的列：{unknown_extended}")
    overlap = sorted(set(extended) & set(DEFAULT_COLUMNS))
    if overlap:
        problems.append(f"扩展字段清单与默认面重复：{overlap}")
    bad_sources = [
        (column, source)
        for column, source in COLUMN_SOURCES.items()
        if column not in DEFAULT_COLUMNS or source not in TABLES
    ]
    if bad_sources:
        problems.append(f"来源登记指向契约之外的列或不存在的表：{bad_sources}")
    return problems
