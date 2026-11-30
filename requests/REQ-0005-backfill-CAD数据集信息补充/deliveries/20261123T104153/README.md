# REQ-0005 CAD数据集信息补充

- 提出人：大帅
- 用途：按约定口径补全 310 条 CAD 数据集清单的 15 列空字段，供 CAD 数据集选型与调研
- 交付时刻：2026-11-23 10:41:53
- 需求形态：`backfill`
- 需求版本：v1（口径指纹 `3acbcb5f613ca7e7…`）
- 交付节奏：manual

## 口径

- 形态：按 URL 清单回填表格（`kind: backfill`）
- 输入快照：`input/CAD数据信息补充.xlsx`（需求目录内，33,501 字节，sha256 `6a2f3ed6736b8c8a…`）
- 表结构：sheet Sheet1，表头第 1 行，标识列 `url`
- 产物：`deliveries/<时刻>/CAD数据信息补充-已补全.xlsx`，只写在需求目录内；外部文件一律不动
- 取值：只填空格；未命中底库的行整行留空；需要判读的列由 `overrides.json` 提供，引擎不猜
- 声明 15 列，本轮写入 3532 格，原有内容保留 0 格，空 1118 格

### 逐列规则

| 列名 | 来源 | 写入 | 人工判读 | 保留 | 空 |
| --- | --- | --- | --- | --- | --- |
| 数据名称（机构名＋数据集名称） | `id` | 308 | 0 | 0 | 2 |
| 简介 | `description` · prose | 299 | 0 | 0 | 11 |
| 发布时间 | `created_at` · date | 308 | 0 | 0 | 2 |
| 更新时间 | `last_modified` · date | 308 | 0 | 0 | 2 |
| 数据量级(条) | `server_num_rows` | 238 | 0 | 0 | 72 |
| 数据大小(GB) | `main_size` · gb | 308 | 0 | 0 | 2 |
| 下载量 | `downloads` | 308 | 0 | 0 | 2 |
| 点赞量 | `likes` | 308 | 0 | 0 | 2 |
| 数据模态 | `modalities` · 拼接 `、` | 250 | 0 | 0 | 60 |
| 技术方向 | `task_categories` · 拼接 `、` | 177 | 0 | 0 | 133 |
| 语种 | `languages` · 拼接 `、` | 182 | 0 | 0 | 128 |
| 论文URL | 模板 `https://arxiv.org/abs/{arxiv_ids}` | 60 | 1 | 0 | 250 |
| 是否有测试集 | 人工判读：README 未声明 test 划分、正文也没写 test set/split；判据见 METHOD.md | 110 | 110 | 0 | 200 |
| 构造方式 | 人工判读：须读 README 判定构造方式（合成生成 / 真实采集 / 人工标注 / 模型生成 / 多源整理），判不出的留空 | 119 | 119 | 0 | 191 |
| 是否benchmark | 人工判读：名称、标签与 README 首段均未自称 benchmark；不按「像评测集」推断 | 249 | 249 | 0 | 61 |

### 需人工判读（引擎不猜）

- **是否有测试集**：README 未声明 test 划分、正文也没写 test set/split；判据见 METHOD.md
- **构造方式**：须读 README 判定构造方式（合成生成 / 真实采集 / 人工标注 / 模型生成 / 多源整理），判不出的留空
- **是否benchmark**：名称、标签与 README 首段均未自称 benchmark；不按「像评测集」推断

### 未命中底库 3 条

https://huggingface.co/papers/2602.16317、https://huggingface.co/datasets/DongXintong/HistCAD、https://huggingface.co/papers/2602.16317

### 未声明的列（不填、原样保留）

url

### 口径补充说明

- **下载量口径**：近 30 天下载量（downloads），即 HuggingFace 数据集页面显示的那个数字；历史累计值（downloads_all_time）未采用，普遍大一个量级。
- **数据大小口径**：仓库实际字节数（main_size）按十进制折算 GB（1 GB = 10^9 字节），与 HF 仓库页同一口径；不是数据本身体积，也不是解压后大小。
- **数据量级口径**：datasets-server 实测行数（server_num_rows，多 config 时是各 config 之和）；本批 238/308 有值，其余上游返回 unavailable，留空而不拿卡片声明（本批仅 3 条）冒充。
- **简介口径**：description 是 HF 从卡片正文抓的摘要（会截断并附「见数据集页」），不是作者填的一句话简介；prose 只压平空白与 HTML 残片，不改写措辞。
- **技术方向口径**：取平台归一后的 task_categories（页面 Tags 行那批任务的英文枚举）译成中文；作者未标注任务大类的库留空，不按名称猜。
- **语种口径**：取 HF 的 language 标签译名；`code` 表示数据集以代码为主要内容，记为「代码」，不是自然语言。
- **论文URL口径**：先取底库登记的 arXiv 号拼 abs 链接（59 条）；未登记的由判读表补 README 侧栏 paper_url（净增 1 条 PMLR 链接）或正文里的 arXiv 链接。三个来源都没有的留空，不去网上现搜（310 条逐条检索成本与误配风险都不可控）。
- **判读口径**：「是否有测试集 / 构造方式 / 是否benchmark」三列底库没有对应字段：splits 底库只在 card_config 里存了 110 个库、且几乎全为空，只能读 README 原文判。判据与取值规则见 method/METHOD.md；判不出的留空并在产物「补全说明」页点名，不猜。
- **判读表**：overrides.json 由 method/scripts/judge.py 生成：输入是输入表的 url 列 + 底库 README 原文/侧栏字段，输出逐库判读值；规则改动后重跑该脚本即可复现。
- **未命中原因**：310 行里有 2 行落不到底库：DongXintong/HistCAD（底库未收录）、papers/2602.16317（论文链接，不是数据集 id）；引擎把无法解析的那行同时记进 bad 与 missing，报告里会看到 3 条记录、实际 2 个库。两行整行留空。
- **内部流程列**：对方表里暂无「处理人 / 质检结果 / 存储路径」这类内部流程列；将来若加，底库无权填，保持空白。

> 数据来源说明：取自本地 HuggingFace 底库（对账后快照，见交付 manifest 的 source.current_md5）；判读三列与部分论文链接来自底库里的 README 原文与侧栏字段，未凭记忆或现场浏览填写。


## 基于哪一版底库

- `current.parquet` md5：`8b4732afe4cff6125e45e0e7e0d62aa7`
- 底库总行数：1,146,505
- 最新观测日：2026-11-23

底库每天都在变，所以这份结果只在「这一版底库」下成立。要核对来源，
跑 `hf-data-crawl request show REQ-0005` 看交付台账。

## 结果

- 行数：310
- 列数：15
- `CAD数据信息补充-已补全.xlsx`：110,732 字节，sha256 `ec70808a1190f168…`

## 复现

- 做法：`method/METHOD.md`（步骤、判据、哪步机器哪步人判）
- 脚本：`method/scripts/`，逐份 sha256 与所依赖的代码版本
  见 `manifest.json` 的 `method` 段

```bash
hf-data-crawl request run REQ-0005 --force
```

同一版底库、同一份输入表下重跑，sha256 应当与上面一致。若不一致，
说明底库或输入表已经变过。

只想先看看产物长什么样（不新增交付）：`hf-data-crawl request run REQ-0005 --preview`。
