"""字段语义：每一列「是什么意思」。

为什么单独一份
--------------
`tables.py` 记的是**结构**（有哪些列、什么类型），机器读得懂；这一份记的是
**含义**，机器猜不出来。两者分开，`docs` 命令才能把「结构自动、语义人工」
拼成一份完整的数据字典。

维护规则
--------
- 只写「这一列回答什么问题」，不写「它是怎么算出来的」——后者属于代码注释。
- 通用列放 `COMMON`，各表共用；表内同名列覆盖通用说明。
- 新增列却忘了写说明时，`docs` 命令会把它标成「待补」并计数，
  `tests/ops/test_docs.py` 会因此变红——不会悄悄漏掉。
- `COMMON` 里有 12 列与交付契约的 `delivery/fields.py::COLUMN_NOTES` 同名。那边写给
  客户（口径与歧义），这边写内部管道语义，两份不同是有意的：`delivery`(3) 不许
  import `ops`(4)，合并只能合到那边，代价是数据字典反过来依赖交付契约。改一列时
  两边都看一眼，判据见 DECISIONS #107。
"""

from __future__ import annotations

#: 多张表共用的列。
COMMON: dict[str, str] = {
    "id": "数据集标识，形如 `作者/名称`，全库唯一",
    "url": "数据集页面地址，形如 `https://huggingface.co/datasets/作者/名称`；"
    "由 `id` 拼出，可直接点开",
    "author": "拥有者账号（`id` 的前半段）",
    "sha": "主分支最新提交哈希；仓库内容一变它就变",
    "created_at": "仓库创建时刻（UTC，带时区的时间类型，可直接做时间运算）",
    "last_modified": "最后一次提交的时刻（UTC）；增量扫描按它排序",
    "snapshot_date": "快照日期，也是分区键——同一条记录落在哪个 `dt=` 目录",
    "downloads": "**近 30 天**下载量。不是累计值，也不是当日增量",
    "downloads_all_time": "历史累计下载量；正常只增不减，但上游偶有清零，不能假设绝对单调",
    "likes": "点赞数",
    "trending_score": "HF 计算的趋势分：进趋势榜为正、未进榜为 `0`（**不是空值**）；"
    "随时间漂移，**不能用来排序翻页**",
    "gated": "访问门槛：`false` 公开、`manual` 需人工审批、`auto` 自动授权",
    "private": "是否私有。私有库对外不可见，但公开索引里可能仍留一条记录",
    "disabled": "是否被平台禁用",
    "main_size": "主分支的仓库字节数（含 LFS 指针指向的实际大小）",
    "xet_enabled": "是否使用 Xet 存储后端；实测全库皆为 `true`（上游默认全开），当前无区分度",
    "resource_group": "所属资源组；原值是复合结构，按 JSON 文本存储。**列表接口从不返回此字段**（实测请求了也拿不到），故整列为空",
    "description": "数据集简介：卡片正文（README）的纯文本摘要，HF 会截断并附「见数据集页」；"
    "不是作者填的一行简介；无正文则为空",
    "tags": "原始标签全集，形如 `license:mit`、`language:en`；维度列都由它拆出",
}


#: 各表专属列。与 `COMMON` 同名的以这里为准。
FIELD_DOCS: dict[str, dict[str, str]] = {
    "bronze": {
        "raw": "该条记录对应的原始 JSON 整行——其余各层都能重算，只有它能回溯上游",
        "page_file": "来源分块文件名，用于把一行追回到具体的 raw 文件",
    },
    "silver": {
        "task_categories": "任务大类（`text-classification`、`image-segmentation` 等）",
        "task_ids": "具体任务标识，比大类更细",
        "languages": "语言代码，已把三字码折成两字码（`eng`→`en`）；无 ISO 639-1 码的语言（`yue`、`ceb`）保持原样",
        "size_categories": "规模档位（`n<1K`、`1K<n<10K` … `n>1T`）",
        "licenses": "许可证（`mit`、`apache-2.0`、`cc-by-4.0` 等）",
        "libraries": "适配的框架库（`datasets`、`pandas`、`polars` …）",
        "modalities": "模态（`text`/`image`/`audio`/`video`/`3d`/`tabular` 等；无前缀的 `multimodal` 也会并入，属本仓库扩展取值）",
        "formats": "数据文件格式（`parquet`、`csv`、`json`、`arrow` …）",
        "regions": "数据覆盖的地区；几乎全库都有值，但绝大多数是 HF 自动推断的 `us`，"
        "区分度极低（实测覆盖见本文件第八节）",
        "multilinguality": "多语言性标记（单语 / 多语）",
        "source_datasets": "该数据集派生自哪些上游数据集",
        "annotations_creators": "标注者类型（专家、众包、机器生成等）",
        "language_creators": "语料来源（原始采集、翻译、机器生成等）",
        "arxiv_ids": "关联的 arXiv 论文编号",
        "dois": "关联的 DOI",
        "plain_tags": "不带前缀的标签（旧式 `text`/`image` 标记都在这里）",
        "snapshot_date": "该行**生效**的日期；同 id 取最新一行即为当前属性",
    },
    "observations": {
        "snapshot_date": (
            "这次观测发生的日期。分层采样下头部每天有、长尾每周轮到一天才有，"
            "所以同一 id 的相邻两行可能隔 1 天也可能隔 7 天"
        ),
    },
    "current": {
        "first_seen_at": "首次出现在库里的日期",
        "last_seen_at": "最后一次被扫描到的日期；停更不等于下架",
        "status": "`active` 在架 / `disappeared` 已删除 / `restricted` 转私有 / `renamed` 已改名",
    },
    "carddata": {
        "snapshot_date": "最近一次成功抓到这张卡的日期（按 id 覆盖的单文件表，不分区）",
        "source_sha": (
            "抓这张卡时该库的 commit sha。拿它与 `sha`（仓库当前版本）对照，"
            "就能判断卡片是否落后——`snapshot_date` 只说什么时候抓的，不说内容对应哪一版。"
            "加列之前抓的行为空，属预期"
        ),
        "pretty_name": "卡片里的展示名（可能与 `作者/名称` 完全不同）",
        "paperswithcode_id": "Papers with Code 上的条目 id",
        "arxiv": "卡片声明的 arXiv 编号",
        "license_name": "卡片声明的许可证名称",
        "license_link": "许可证全文链接",
        "citation": "作者给出的引用格式（BibTeX 或纯文本）",
        "card_description": "卡片 YAML 里 `description:` 键写的摘要（作者口径），极少数库声明；"
        "与 `description` 不是一回事",
        "card_tags": "卡片 YAML 里声明的标签（作者口径，非平台规范化）",
        "card_task_categories": "卡片声明的任务大类",
        "card_languages": "卡片声明的语言",
        "card_size_categories": "卡片声明的规模档",
        "card_multilinguality": "卡片声明的多语言性",
        "card_annotations_creators": "卡片声明的标注者类型",
        "card_language_creators": "卡片声明的语料来源",
        "card_source_datasets": "卡片声明的上游数据集",
        "card_homepage": "项目主页",
        "card_config_count": "卡片里列出的 config 个数",
        "card_num_rows": "**作者声明**的总行数（跨 config 累加），未必准",
        "card_dataset_bytes": "作者声明的数据体积",
        "card_download_bytes": "作者声明的下载体积（压缩后）",
    },
    "card_configs": {
        "snapshot_date": "最近一次成功抓到这张卡的日期（随卡片批次，按 id 覆盖）",
        "config_name": "配置名（一个数据集可以有多个 config，如不同语言子集）",
        "split": "切分名（`train`、`test`、`validation`）",
        "num_bytes": "该 split 的原始字节数",
        "num_examples": "该 split 的行数",
        "dataset_size": "该 config 生成 arrow 后的内存占用（卡片口径）；"
        "**在同一 config 的每条 split 行上重复**，跨行求和先按 `config_name` 去重",
        "download_size": "该 config 的下载体积（压缩后，卡片口径）；同样按 split 行重复，"
        "直接按行求和会放大",
        "features": "列名与数据类型的 JSON 描述——整条管线里唯一能回答「有哪些列」的来源",
        "data_files": "该 split 由哪些文件构成（JSON 数组，可能是通配符）",
    },
    "size": {
        "status": "`ok` 拿到数据 / `unavailable` 上游没有这份数据 / `error` 临时失败；"
        "宽视图里改名为 `size_status`，否则会被 `current.status` 撞掉",
        "num_rows": "datasets-server **实测**行数，与 `card_num_rows` 是两个口径；"
        "宽视图里改名为 `server_num_rows`，以免两个口径并排时分不清",
        "estimated_num_rows": "上游给出的估算行数（未做精确统计时才有）；"
        "宽视图里改名为 `server_estimated_rows`",
        "num_bytes_original": "原始文件字节数；宽视图里改名为 `server_num_bytes_original`",
        "num_bytes_parquet": "转成 parquet 后的字节数；宽视图里改名为 `server_num_bytes_parquet`",
        "num_bytes_memory": "载入内存后的估算占用；宽视图里改名为 `server_num_bytes_memory`",
        "config_count": "上游报告的 config 个数；宽视图里改名为 `server_config_count`",
        "num_columns_max": "各 config 中列数的最大值；宽视图里改名为 `server_num_columns`",
        "configs": "各 config 的明细（JSON 文本）；宽视图里改名为 `server_configs`",
        "snapshot_date": "最近一次成功补抓的日期",
        "fetched_at": (
            "这一行被抓取的**时刻**。只有日期会漏判「同日二次变更」："
            "`last_modified` 与 `snapshot_date` 的日期相等时，判据永远不成立，"
            "该行也就永远停在旧值。加列之前的旧行为空，判据回退成该日零点"
        ),
    },
    "files": {
        "status": "`ok` 拿到文件清单 / `unavailable` 仓库不可访问 / `error` 临时失败",
        "file_count": "该库 type=file 的条目数（详情 `siblings` 一次拿全）；truncated 时只是下限",
        "total_bytes": "这些文件的 size 之和；全部缺失时留空，不拿 0 冒充",
        "formats": "扩展名计数（JSON 文本）；无扩展名的归入 (none)",
        "has_readme": "清单里是否存在以 README 开头的文件；详情读不到时为空（这次没看见，不是作者没写）",
        "truncated": "清单是否被截断（详情撞 10 万条目上限 / tree 分页未取完）；为 true 时上面四项只是下限",
        "snapshot_date": "最近一次补抓文件清单的日期",
    },
    "readme": {
        "status": "`ok` 拿到全文 / `absent` 仓库没有 README / `denied` 门禁或私有读不到 / "
        "`error` 临时失败。后三种都不是「作者没写」",
        "source_sha": "抓这份 README 时该库的 commit sha；与 `sha` 不一致说明仓库已改过，"
        "全文可能不是当前版本",
        "bytes": "README 的字节数；非 `ok` 行为空",
        "text": "README 原文（含 YAML 头），Markdown 文本；与 `description`"
        "（HF 截断的摘要）不是一回事",
        "snapshot_date": "最近一次成功抓取 README 的日期（按 id 覆盖的单文件表，不分区）",
    },
    "readme_fields": {
        "source_sha": "抽这些字段时那条 README 记录的 commit sha，与 `readme.source_sha` "
        "同源；仓库改过之后这里的取值可能落后于当前 `sha`",
        "homepage": "项目主页。**只在 README 正文里**（`- **Homepage:** ...`），"
        "YAML 头不一定写，所以 `carddata.card_homepage` 对这类库是空的",
        "paper_title": "配套论文标题。同样取自正文的 `**Paper:**` 行；"
        "只有正文写了、且写成了 Markdown 链接或裸标题才有值",
        "paper_url": "配套论文链接（多为 arXiv）。`paper_title` 与它至少有一个为空——"
        "作者写成裸链接时只有 url、写成纯标题时只有 title",
        "point_of_contact": "数据集联系人。命中率仅 1%，别拿它当「作者」用——"
        "`author` 才是仓库拥有者",
        "citation_bibtex": "正文 `## Citation` 段落里的 BibTeX 原文。"
        "**这是 citation 的主要来源**：YAML 的 `citation` 只有 3,844 条，这里是它的十几倍。"
        "模板占位符 `[More Information Needed]` 已被排除，有值即为真条目",
    },
    "preview": {
        "status": "`ok` 取到行 / `unavailable` 这个库没有 viewer 或受限（401 与 404 的报文"
        "一字不差，分不开）/ `error` 临时失败；后两者只有前者落库",
        "config": "取样例时用的 config 名。目前由命令参数给（默认 `default`），不是从底库读的",
        "split": "取样例时用的 split 名，同上（默认 `train`）",
        "rows_total": "viewer 报的这个 split 共多少行；与 `row_count` 不同——样例只有几行，"
        "别把它当总量",
        "row_count": "本次实际取回几行（默认 3）",
        "features": "列名与类型的 JSON（viewer 的 `features`）。**这个库有哪些列、什么类型**"
        "只有这里知道：底库其余表记的都是聚合后的列，不是数据本身的列",
        "rows": "行的 JSON：`[{row_idx, row}]`；结构化值（列表列、图像/音频对象）已压成字符串",
        "truncated": "本次是否有单元格被截断（每格上限 500 字符，超过的结尾带「…（截断）」）",
        "snapshot_date": "抓取所属的快照日",
        "fetched_at": "抓取时刻。viewer 的内容随上游重写而变，这份数据只代表这一刻，不是可复现交付",
    },
    "labels": {
        "模态": "8label 模态维取值（12 个；`文本-` 下 5 个二级：普通文本 / 对话 / 问答对 / 代码 / 交互轨迹）",
        "模态判断置信度": "模态判定的置信度：完全确认 / 较大把握 / 比较模糊 / 无法确认",
        "模态判读依据": "模态判定的依据：看到哪个字段、哪条样例、为什么符合硬判据",
        "模态判读来源": "该行模态判读的版本号：v30 存量写 `20261221-modal-v27` 等来源；每日新增写打标日期",
        "技术方向": "8label 技术方向维取值（V2.3 最新版词表 14 类；多任务可用 ｜ 并列 ≤3 项）",
        "技术方向判断置信度": "技术方向判定的置信度：完全确认 / 较大把握 / 比较模糊 / 无法确认",
        "技术方向判读依据": "技术方向判定的依据：命中哪类的硬条件、看到什么字段或样例",
        "技术方向判读来源": "该行技术方向判读的版本号或日期",
        "语言": "8label 语言维取值：中文 / 英文 / 多语言 / 混杂 / 不适用 / 未知",
        "多语言备注": "`语言=多语言` 时注明是哪一种非中英语言；其余为空串",
        "语言判断置信度": "语言判定的置信度：完全确认 / 较大把握 / 比较模糊 / 无法确认",
        "语言判读依据": "语言判定的依据：看到哪个字段或哪句文本",
        "语言判读来源": "该行语言判读的版本号或日期",
        "是否为benchmark": "benchmark 身份三档：明确是 / 疑似是 / 未涉及",
        "是否为benchmark判断置信度": "benchmark 判定的置信度：完全确认 / 较大把握 / 比较模糊 / 无法确认",
        "身份依据": "benchmark 判定的身份依据：仓库内部哪条声明、评测协议或字段结构支持这个判断",
        "是否仅上游涉及benchmark": "只有仓库内部明确说明上游是 Benchmark、当前仓库仅为衍生训练数据时才为 true；其余一律 false",
        "学科分类": "学科答题维的学科（22 个候选之一，可并列最多 2 个、用 、 分隔；无学科知识时为 `无`）",
        "学段分类": "学科答题维的学段：K12 / 大学本科 / 硕博及以上 / 无",
        "是否学科知识": "数据集内容主体是否学科知识：是 / 否",
        "学科答题判断理由": "学科判定当时给出的理由（体裁初筛与学科/学段的依据）",
        "学科证据级": "学科判定的证据等级：A / B / B′ / C / D（v30 存量的留痕；每日新增由模型给出）",
        "学科判读来源": "该行学科判读的版本号或日期",
        "dataset_summary": "数据集的一句话中文摘要：存量来自 `base_library_20261118.parquet` 的 `dataset_summary`"
        "（按 repo_id 迁移，字面「未知」原样保留）；缺失或「未知」的行由 `label-summary` 按证据"
        "（README 正文 / 字段 / 样例 / HF 元数据 / 已判标签）生成后写回。完全无证据的行仍是 NULL 或「未知」",
        "label_version": "这一行被打标时的版本：v30 存量 = `v30`，每日新增 = 打标日期 `YYYY-MM-DD`；未打标的行在导出里为 NULL",
        "labeled_at": "打标时刻（UTC）；v30 存量没有可信的打标时刻，为 NULL",
    },
}


def describe(table_name: str, column: str) -> str | None:
    """取一列的含义：表内说明优先，其次通用说明。"""
    return FIELD_DOCS.get(table_name, {}).get(column) or COMMON.get(column)
