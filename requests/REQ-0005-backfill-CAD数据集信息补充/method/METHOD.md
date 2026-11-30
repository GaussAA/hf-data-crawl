# 过程记录：REQ-0005 CAD数据集信息补充

这份需求交付的是「补全后的表」。表里每一格要么有底库来源，要么有标签/判读依据——
来源都在本目录里，判据可复跑。方法是：**机械的交给引擎，判断的交给判读表，判读表由脚本生成。**

v2 起，对方提供了团队自己的 8label v8 标签库（`data/exports/hf_8label_v8_20261120.parquet`），
「数据模态 / 技术方向 / 语种 / 是否benchmark」四列整列改取该标签；README 判读只保留
「是否有测试集 / 构造方式」两列。v3 起再追加一列「HF 任务类别」，把 8label 粗分类
之外的细粒度任务码并行保留，不改前 16 列。v4 追加 `dataset_summary`，取 hf-update
base_library 生成的中文摘要，与 HF `description` 并排。

## 需求成立性

**这是症状还是成因**：对方给的是一张 16 列、310 行的 CAD 数据集清单，只有 `url`
一列有值，其余 15 列全空。这是「表还没填」的现场，不是某个动作留下的症状；要的结果
就是「每一行的每个字段有一个可解释的值」。不需要改表结构，也不需要删列。

**照做会丢什么**：什么都不删。`overwrite: false` 只填空格，`url` 列一格不动；输入
在受理时复制进 `input/`，此后只读，原件（Downloads 里那份）不会被改。

**有没有更小/更准的改法**：15 列里 8 列底库有直接字段，1 列（论文 URL）能按
arXiv 号拼，2 列（是否有测试集 / 构造方式）底库没有对应字段——`card_config` 的
split 只覆盖 110 个库且几乎全为空，`datasets-server` 的 splits 也不入库，只能读
README 原文判。剩下 4 列（模态 / 技术方向 / 语种 / benchmark）v1 用 HF 标签和关键词
规则凑，v2 改取团队 8label v8 标签（模型判读 + 人工复核），口径更统一。

## 目标

把 310 行清单补到「能拿去用」的程度，判「做完了」的标准：

- 310 行原样返回，行序、`url` 列不变；
- 机械列全部由引擎填入，判读/标签列全部有值或有明确留空理由；
- 每一格能回答来源：底库某列 / 8label 标签 / README 某条证据 / 无客观来源；
- 判读表（`overrides.json`）能由脚本重算，判据写死在本文与脚本里。

## 步骤

1. **受理**：`request new REQ-0005 --kind backfill --source CAD数据信息补充.xlsx`，
   原件复制进 `input/`；源表 310 数据行、16 列，表头第 1 行，标识列 `url`。
2. **底库体检**：309 行能解析成 `作者/名称`，1 行是 `https://huggingface.co/papers/2602.16317`
   （论文链接，不是数据集）；308 行命中底库，缺 `DongXintong/HistCAD`。
3. **逐列分类**（写进 `spec.yaml` 的 `fill.columns`，17 列声明）：
   - `field` 8 列：名称、简介、发布时间、更新时间、量级、大小、下载量、点赞量；
   - `template` 1 列：论文 URL 按 `arxiv_ids` 拼；
   - `manual` 7 列：数据模态、技术方向、语种、是否benchmark（8label 标签）、
     是否有测试集、构造方式（README 判读）、dataset_summary（base_library）；
   - `append` 2 列：HF 任务类别、dataset_summary（原表没有，追加到最右侧）；
   - 论文 URL 另有判读补充（10 条只在 README 侧栏、正文里的 arXiv 链接）。
4. **判读**：`uv run python method/scripts/judge.py` 生成 `overrides.json`
   （README 两列 + 论文链接 + 8label 四列；规则见下节）。
5. **自检**：`uv run python method/scripts/verify_overrides.py`——判读表键是否都在输入表、
   列名是否都声明过、判读列有没有空值、benchmark 取值是否越界。
6. **预演**：`request run REQ-0005 --dry-run`，看行数与逐列覆盖；覆盖率不对回第 3 步。
7. **预览**：`request run REQ-0005 --preview`，打开产物看排版与长文本。
8. **交付**：`request run REQ-0005`，产物只落 `deliveries/<时刻>/`。

## 机器算的 / 标签 / 人判的

| 列 | 谁做 | 来源 / 判据 |
| --- | --- | --- |
| 数据名称（机构名＋数据集名称） | 引擎 | `datasets.id`（`作者/名称`，正是表头要的两段） |
| 简介 | 引擎 | `datasets.description`（HF 摘要，prose 压平，不改写） |
| 发布时间 / 更新时间 | 引擎 | `created_at` / `last_modified`，取日期 |
| 数据量级(条) | 引擎 | `server_num_rows`（datasets-server 实测，多 config 求和）；238/308 有值，其余上游 unavailable，留空 |
| 数据大小(GB) | 引擎 | `main_size` 按十进制折 GB（1 GB = 10^9 字节），仓库字节口径 |
| 下载量 / 点赞量 | 引擎 | `downloads`（近 30 天，页面口径）/ `likes` |
| 数据模态 | 8label | `模态`：多模 / 文本-代码 / 图片 / 视频 / 文档 …（303 命中，296 有值） |
| 技术方向 | 8label | `技术方向_v8`：媒体生成与编辑 / 感知与多模态理解 / 编程与软件工程 …（296 有值） |
| 语种 | 8label | `语言`：英文 / 中文 / 多语言 / 混杂 / 不适用（278 有值） |
| 论文URL | 引擎 + 判读 | 先按 `arxiv_ids` 首项拼 `arxiv.org/abs/`；未登记的由判读补 README 侧栏 / 正文里的链接 |
| 是否有测试集 | 判读 | 见下「README 判读规则」 |
| 构造方式 | 判读 | 见下「README 判读规则」 |
| 是否benchmark | 8label | `是否为benchmark`：明确是→是、疑似是→疑似是、未涉及→否（303 有值） |
| HF 任务类别（v3 追加列） | 引擎 | `task_categories` 译中文、按 `、` 连接；一库多任务时全列（177 有值），平台未标注的留空 |
| dataset_summary（v4 追加列） | base_library | `base_library_20261118` 的 `dataset_summary`，hf-update 生成的中文一句摘要（262 有值）；「未知」与未收录的留空 |

## 8label 四列口径

- 来源：`data/exports/hf_8label_v8_20261120.parquet`（1,136,189 行 × 45 列，sha256
  `32d7a488…`，2026-11-20 版本），按 `完整名称` 与清单 join；命中 303/309 个库。
- 标签是模型判读 + 人工复核的结论，不是 HF 平台原始字段；四列内部口径统一。
- 取值映射：
  - 数据模态：`模态` 原样（多模 / 文本-代码 / 文本-问答对 / 图片 / 视频 / 文档 …），`未知` 留空。
  - 技术方向：`技术方向_v8` 原样（多标签用 `｜` 连接），`未知` 留空、`其他` 保留。
  - 语种：`语言` 原样（英文 / 中文 / 多语言 / 混杂 / 不适用 / 未知），`未知` 留空。
  - 是否benchmark：`明确是`→`是`、`疑似是`→`疑似是`、`未涉及`→`否`。
- 6 个库不在标签库里：`lance-format/benchcad-lance`、`danielrosehill/Modular-Storage-3D-Models`、
  `mikbalarikan/recadbench-inputs`、`kulibinai/millbill`、`SBMLaserHelp/free-dxf-files-catalog`、
  `DongXintong/HistCAD`——这四列留空。

## README 判读规则

规则都写在 `method/scripts/judge.py` 里，这里说明口径。**证据不足一律留空**，不写「否」
来凑满一列。

**是否有测试集**（是 / 否 / 空）

- 是：README YAML 里声明的 split（`configs[].data_files[].split` 或
  `dataset_info.splits[].name`）含 `test` / `eval` / `bench` / `held-out` 语义；
  或正文出现 `test set` / `test split` / `test subset` / `evaluation set` /
  `held-out` / `train/test`。
- 否：YAML 声明了 split，但全部只是 `train` / `validation` / `val` / `dev` / `all`。
- 空：没有声明 split、正文也没提。

**构造方式**（合成生成 / 真实采集 / 人工标注 / 模型生成 / 多源整理 / 空）

判据窗口取 README 正文前 700 字（标题与自述段）加平台标签：

| 取值 | 证据 |
| --- | --- |
| 模型生成 | `LLM-generated`、`used GPT-4o to annotate/generate`、`generated/annotated by (GPT|LLM|model|agent)`；全文命中 |
| 合成生成 | 标签 `synthetic` / `synthetic-data` / `procedural-3d` / `rendered`；或正文 `synthetic`、`synthesized`、`rendered images/views`、`render pipeline`、`procedurally generated` |
| 真实采集 | `collected from`、`crawled`、`scraped`、`harvested`、`web-collected`、`captured from`、`screen recording`、`recorded workflows`、`human-performed`；标签 `screen-recording` / `motion-capture` / `human-computer-interaction` |
| 人工标注 | `annotated by`、`human-annotated`、`expert-annotated`、`manual(ly) annotate` |
| 多源整理 | `curated`、`aggregated`、`compiled from`、`assembled from`、`derived from` |

优先级：模型生成 → 合成生成 → 真实采集 → 人工标注 → 多源整理；**两族以上证据同时
出现时留空**（例如既 `collected from` 又 `rendered`，分不清主构造方式）。

**论文URL**

- `arxiv_ids` 有值 → 引擎模板拼 `https://arxiv.org/abs/<id>`（59 条）。
- 否则取 `readme_fields.paper_url`：README 侧栏共 10 条论文链接，其中 9 条与 `arxiv_ids`
  重叠，净增 1 条（`Biabai/op-cad` 的 PMLR 链接）。
- 正文里的 arXiv 链接正则兜底：52 个库能命中，但基本都与 `arxiv_ids` 重叠，净增 0。
- 三处都没有 → 留空（不去网上现搜：310 条逐条检索成本与误配风险都不可控）。

## 脚本

| 脚本 | 干什么 | 怎么跑 |
| --- | --- | --- |
| `method/scripts/judge.py` | 读输入表 + `data/exports/` 的 8label 标签库 + 底库 README，生成 `overrides.json`（README 两列 + 论文链接 + 8label 四列）；只写判读表，不动输入与产物 | `uv run python requests/REQ-0005-backfill-CAD数据集信息补充/method/scripts/judge.py` |
| `method/scripts/verify_overrides.py` | 判读表自检：键是否都在输入表、列名是否都声明过、判读列有没有空值、论文链接与 benchmark 取值是否合法 | `uv run python requests/REQ-0005-backfill-CAD数据集信息补充/method/scripts/verify_overrides.py` |

判读表是**生成物**：要改判读，先改 `judge.py` 里的规则或人工在 `overrides.json`
里覆写单格，再重跑 `request method` 重算指纹。规则改动必须在「变更记录」里写一句
「换了什么、为什么换」。

## 环境

- 底库：`data/exports/datasets.parquet`；本次基于哪一版，见交付档案 `manifest.source.current_md5`
- 代码：`hf-data-crawl` 的版本与提交号，见交付档案 `manifest.method.env`
- 8label 标签库：`data/exports/hf_8label_v8_20261120.parquet`（335 MB，放在 `data/` 下随底库忽略、不入库；1,136,189 行，sha256 `32d7a488…`）
- base_library：`data/exports/base_library_20261118.parquet`（219 MB，1,136,189 行，与底库同源）
- 依赖：`openpyxl`（读表）、`pyyaml`（读 README 的 YAML 头）、`polars`（读标签库）

## 变更记录

- **v1（2026-11-23）**：建立。15 列口径、三列 README 判读规则、论文 URL 来源都按本文件执行。
- **v2（2026-11-23）**：对方补了 8label v8 标签库。四列（数据模态 / 技术方向 / 语种 /
  是否benchmark）整列改取标签库，覆盖 v1 的 HF 标签与 README 关键词结果；README 判读
  缩到两列（是否有测试集 / 构造方式）。为什么换：团队自有标签口径统一、覆盖 303/309，
  比平台标签译名与关键词规则更可比。口径 diff 见 `request diff REQ-0005 v1 v2`。
- **v3（2026-11-23）**：追加一列「HF 任务类别」（append），保存 HF 的细粒度任务码
  （文生3D / 视觉问答 …），与 8label 的 12 类「技术方向」并排、不混口径；前 16 列与 v2
  逐格相同。同时把 335 MB 的 8label parquet 从 `input/` 移到 `data/exports/`（随底库
  忽略，避免入库），判读脚本与指纹同步更新。为什么加列：v2 换分类后细任务码无处可查，
  6 个 8label 未命中的库也丢了任务信息。口径 diff 见 `request diff REQ-0005 v2 v3`。
- **v4（2026-11-23）**：再追加一列 `dataset_summary`（append），取 hf-update
  `base_library_20261118` 的中文摘要（262/309 有值，「未知」的 41 条留空）；与 HF 的
  `description`（「简介」列）并排，两个来源不互相替代。前 17 列与 v3 逐格相同。
  为什么加：对方要一句可读的中文摘要，HF 的 description 常是英文卡片的截断原文。
  口径 diff 见 `request diff REQ-0005 v3 v4`。
- **v4 之后：仅指纹重记（2026-11-30）**：`judge.py` 与 `verify_overrides.py` 在 v4 定稿后
  又有过改动，`method.json` 里的 `sha256` 没跟着更新，`doctor` 因此报「指纹与索引不符」。
  本次只跑 `request method REQ-0005` 重记指纹，**未改判据、未重跑脚本、未动
  `overrides.json` 与任何交付档案**。
  为什么不能算「已核验」：判读依赖 `hf_8label_v8_20261120.parquet` 与
  `base_library_20261118.parquet`，两者随底库忽略、只存在于做交付的那台机器上。重记指纹
  只能证明「索引与当前脚本一致」，证明不了「脚本产出的判读没变」。**若那次改动动过规则，
  须在持有这两个 parquet 的机器上重跑 `judge.py`，再用 `request diff` 比对 v4 产物。**

## 已知边界

- **8label 未命中 6 个库**：四列留空；其中 5 个仍在底库，可从「HF 任务类别」列看到细任务码，`DongXintong/HistCAD` 两边都没有。
- **dataset_summary 有 47 个库没有**：41 条在 base_library 里标为「未知」，6 条未收录；
  这些行该列留空，不影响其他列。
- **dataset_summary 是 hf-update 生成的摘要**（基于 README/description 的模型归纳），
  不是作者原文；与「简介」（HF 抓的卡片摘要）可能不一致，需要原文时以 README 为准。
- **8label 分类是粗粒度**：模态分到「多模 / 文本-代码 / 图片」这一层，技术方向是 12 类分类；
  更细的任务码（text-to-3D、visual-question-answering）在 v3 追加的「HF 任务类别」列里，
  两列并排、不混口径。
- **README 是抓取时刻的版本**。判读基于底库里的 README 原文，HF 上改了就无法逐字复现
  同一判断；复现的是「按同一规则重新判一遍」，不是逐字相同。
- **是否有测试集只认 README 声明**。底库没有 datasets-server 的 splits；README 里没写
  的库判成空，不代表一定没有测试集。
- **构造方式**是规则判读，不是逐条人工通读；两族证据冲突或措辞不命中关键词的留空。
- **2 行整行留空**：`papers/2602.16317` 不是数据集链接，`DongXintong/HistCAD` 底库未收录。
- **论文 URL 不联网补**：只在底库登记的 arXiv 号、README 侧栏与正文里找；三者都没有
  的留空。
- **单位不统一的两列**：「数据量级(条)」是 datasets-server 行数，「数据大小(GB)」是
  仓库字节；两者不是同一口径，不能相除推平均行宽。
