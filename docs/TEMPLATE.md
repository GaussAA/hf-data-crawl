# TEMPLATE：把这套 ELT 骨架用到新项目

> **这是一份“模式清单”，不是可安装的套件。** 可复制的是不变量、守卫测试与文档约定，
> 不是 Hugging Face 业务代码。当前 `platform/` 仍混有 HF 常量，**不要整包拷走**；
> 详见下文「platform 的边界」。

## 先定边界

| 要复制的 | 不要复制的 |
|---|---|
| 切片依赖规则、原子写、表登记、锁、台账、留存、交付锚点 | 36 个 HF 子命令、五维标签、墓碑换版、HF 页面口径 |
| 守卫测试的**形状**（断言什么，而不是照抄断言值） | `DECISIONS.md` 全文、`requests/` 里的历史档案 |
| `docs/` 的“谁拥有什么”与“不抄数”约定 | `data/`、`reports/` 等本机产物 |

## 必抄：15 条不变量

这些条目不是“风格建议”，每一条都应该在新项目里有一条能打红的测试或机器校验。

| # | 不变量 | 当前证据 | 新项目怎么落 |
|---:|---|---|---|
| 1 | 切片单向依赖，禁止倒灌 | `tests/test_architecture.py` 覆盖普通导入、函数内导入与 `TYPE_CHECKING` | 先定切片图，再把依赖检查写成测试；不要靠 code review |
| 2 | 写入只有一个原子入口 | `platform/atomic.py`、`platform/store.py` | 临时文件 + 原子替换；禁止业务代码直接 `write_parquet` |
| 3 | 每张表的身份集中登记 | `platform/tables.py`（路径 / schema / `Origin`） | 建 `TableSpec` 注册表，读写/重建/清理都从它取 |
| 4 | 层间 id 集合相等 | `ops/doctor.py` 的层间勾稽；`tests/` 有对应守卫 | 对 current / observations / silver / 导出各做一次集合比较 |
| 5 | 标记文件 + 后缀重放 | `pipeline/marker.py`、`pipeline/recovery.py` | 重建先写标记；恢复从最早坏日**后缀重放**，不是只重算当天 |
| 6 | 源指纹决定是否重算 | `pipeline/lineage.py`、`state/lineage.json` | 每日输入内容哈希；指纹不符才重算，不靠 mtime |
| 7 | 三档锁：写 / 读快照 / 锁外长任务 | `platform/lock.py`、README「锁分三档」 | 长抓取不持锁；只在 staging 合并时拿短锁 |
| 8 | `ALERT.txt` 存在即信号 | `ops/doctor.py` 的告警出口 | 监控读文件元数据即可；不要让告警依赖进程常驻 |
| 9 | 告警 ≠ 失败 | `ops/cli.py`、`scripts/_common.ps1` 的退出码 | 告警记 `problem/degraded`，不能和“链失败”共用一个码 |
| 10 | 交付四锚点 | `delivery/` 的 manifest / 输入 / 方法 / `code_sha256` | 档案钉住底库、输入、方法、代码内容；不钉 commit |
| 11 | 只在 transport 一条缝打桩 | `acquire/hf/transport.py` 与测试的 fake transport | 网络边界收成一个 Protocol；测试不 mock 业务函数 |
| 12 | 覆盖率是观测，不是闸门 | `pyproject.toml` / CI 的 coverage 配置 | 报告缺失区域；不要设一个诱导补空测试的硬阈值 |
| 13 | 生成物禁止手改 | `ops/datadoc.py`、`docs/README.md` 的所有权表 | 生成物由命令重建；文档写明“生成物，不进仓库” |
| 14 | 文档不抄数 | `docs/README.md` 的“谁拥有什么” | 数字只留在数据/统计产物；正文写判据与命令 |
| 15 | 决策编号只增不改 | `DECISIONS.md`、`scripts/tools/check_docs_links.py` | 编号是稳定引用键；旧条目不改写，新增条目说明修订 |

## 选抄：按项目代价决定

| 机制 | 适合什么项目 | 代价 / 边界 |
|---|---|---|
| 目录切片（platform / pipeline / acquire / query / delivery / ops） | 有多条数据流、多人协作 | 小项目可能过度分层；先有倒灌风险再切 |
| 一条 `refresh` 链 + 计划任务 | 每日例行、需要续跑与补跑 | 单次任务简单时，直接 cron 更便宜 |
| `runs/` 台账 + staging 分片 | 长任务、会中断、要断点续跑 | 要同时维护锁、清理与合并路径 |
| 观测流水 / 当前态分离 | 需要跨日趋势、增速榜 | 存储与查询复杂度上升；不是每个项目都需要 |
| 生成 `docs` 与报告 | 产物要给人看、口径会变 | 生成器与链接校验也要维护 |

## 别抄：HF 业务与历史包袱

- **Hugging Face 领域**：`DATASET_URL`、`url_for()`、`HF_*` 环境变量、标签/卡片/五维标注、
  墓碑换版与 HF 页面显示口径。
- **36 个命令**：CLI 是组合根，不是通用接口；新项目只保留自己的命令。
- **`DECISIONS.md` 全文**：读“为什么”有价值，但不要把 3,600+ 行历史一起搬走；
  只带走你实际需要的不变量。
- **`ops/checks/` 的 30+ 项检查**（`doctor.py` 只是注册表与入口）：借
  `ctx → Finding` 与 `problem/degraded` 结构，不要照抄 HF 阈值。
- **`requests/` 与 `data/`**：需求档案、交付物、原始响应都是项目数据，不是骨架。
- **`platform` 整包**：见下节。

## `platform` 的边界：当前不可直接拷

`platform/` 是“最接近内核”的切片，但仍有两处确定的领域泄漏：

| 位置 | 泄漏 | 复制时必须做什么 |
|---|---|---|
| `platform/tables.py` | `DATASET_URL = "https://huggingface.co/datasets/"`、`url_for()` | 把 URL/页面口径移回业务侧；内核只留 `TableSpec` / `Origin` |
| `platform/schedule.py` | `HF_DAILY_START` / `HF_FILL_ENABLED` 等环境变量名 | 改成项目自己的配置键，或把调度配置移出内核 |

因此：**当前能抄的是模式与测试，不是 `platform` 整包。** 如果以后要做成可安装的
`elt-kit`，先完成 [TODO](TODO.md) 里的 C1：剥离领域常量、定义包边界、补跨版本测试；
在那之前，`uv add` 之类的建议都不成立。

## 新项目起步顺序

1. **定切片与依赖图**：先写 `test_architecture.py` 的最小版本，再写业务模块。
2. **定表身份**：建 `TableSpec` / `Origin`，把路径、schema、来源钉在一处。
3. **定写入与锁**：原子写入口、写锁、读快照锁；长任务只写 staging。
4. **定输入指纹与恢复**：marker + 后缀重放；每日 lineage。
5. **定网络边界**：一个 transport Protocol；测试只在这一层打桩。
6. **定观测与交付**：`Finding(problem/degraded)`、`ALERT.txt`、交付四锚点。
7. **最后才加命令**：CLI 只做组合根；命令数增长到 50+ 时再考虑注册下沉。

不要从“复制 36 个命令”开始；那是产品表面，不是骨架。

## 相关文档

- [项目导航](../AGENTS.md)（切片硬规则、提交前检查）
- [谁拥有什么](README.md)（文档分工）
- [DECISIONS](../DECISIONS.md)（编号决策与不变量）
- [ADR-0008 刷新链](adr/0008-refresh-chain-parallel.md)（串并、续跑、兜底）
- [监控与告警](operations/MONITORING.md)、[恢复](operations/RECOVERY.md)
- [TODO](TODO.md)（C1/C3/C4/C5/C6 的触发条件）
