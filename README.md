<div align="center">

# aqdata-quality

**面向 A 股行情数据的 Point-in-Time 数据质量门禁与语义清洗工具包**

[![Python](https://img.shields.io/badge/python-3.10%2B-blue)](https://www.python.org/)
[![Version](https://img.shields.io/badge/version-0.5.0-blue)]()
[![Tests](https://img.shields.io/badge/tests-89%20passed-brightgreen)]()
[![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)
[![Data](https://img.shields.io/badge/data-synthetic%20only-lightgrey)]()

</div>

---

## 项目简介

`aqdata-quality` 是一个**轻量、可审计、强调 Point-in-Time（PIT）**的 Python 数据质量工具包，关注量化数据管线中常被忽略的一层：

```text
原始行情 / 财务 / 衍生数据
        ↓
  数据契约与 Schema 校验
        ↓
  质量门禁（fatal / warning）
        ↓
  语义化、PIT 清洗（拒绝未来函数）
        ↓
  新鲜度 / 溯源 / 修复 / 审计
        ↓
  可复现的研究面板或模型输入
```

它**不是下载器**，也不内置任何供应商行情或 Token。它位于“原始 Parquet 文件”和“下游因子 / 事件研究 / 回测”之间，专门解决那些不会让程序报错、却会悄悄让研究结论失真的数据问题。

> 项目使用**纯合成数据**运行演示，所有结果均可本地复现。

**目录：** [核心能力](#核心能力) · [架构](#架构) · [快速开始](#快速开始) · [核心设计](#核心设计) · [使用示例](#使用示例) · [CLI 命令](#cli-命令) · [项目结构](#项目结构) · [测试与 CI](#测试与-ci) · [文档导航](#文档导航) · [边界与取舍](#边界与取舍)

---

## 为什么需要它

行情数据的问题通常不是“程序崩了”，而是“结果悄悄错了”：

- 文件停留在旧日期，回测区间被静默截断；
- 同一天出现两行数据，组合权重被重复计算；
- 缺失字段被 `fillna(0)` 填成 0，估值因子出现极端值；
- 除法产生 `+inf` / `-inf`，未处理就进入排序；
- 计算横截面中位数时混入了未来日期；
- 上游 Schema 变更，下游多出一列静默 `NaN`；
- 分钟或 Tick 数据缺了一天，但看起来仍是一条“正常记录”。

一句 `df.fillna(0)` 可能让 Dashboard 变绿，却让研究结论变错。本项目把清洗当作**有语义、可追溯、严格遵守时间因果**的操作。

---

## 核心能力

| 能力模块 | 说明 |
| :-- | :-- |
| 数据契约 | `DatasetSpec`、版本化 `DatasetContract`、Schema diff、字段类型 / 主键 / 必填检查、兼容性判断 |
| 质量门禁 | 日线 / 分钟 / Tick 校验器，显式区分 `fatal` 与 `warning`，支持按规则名称升降级或禁用 |
| PIT 语义清洗 | 按列语义选择填充策略；同日横截面中位数、仅历史 `ffill`、`NaN` / `±inf` 显式处理、`_na_` 缺失标记 |
| 时点连接 | `asof_join`、`bitemporal_asof_join`（`effective_date <= t` 且 `known_at <= t`）、区间成员连接 |
| 契约与血缘 | 契约注册表、`ContractMigrator` 迁移工具、列级 `LineageGraph`、可筛选 Schema Registry UI（Owner + 列级 Diff） |
| 可观测与审计 | 结构化报告、Run Manifest（阶段耗时 + 产物 SHA-256）、JSONL 历史、Provenance、Inventory |
| 修复与增量 | 重试队列、可插拔修复执行器 + 审计、`IncrementalQualityGate` 水位 / 重复分区 / Schema Drift 检查 |
| 数据工程 | 分区 Parquet 数据湖（Local / S3 兼容后端）、`LakeCatalog` 快照 / 时间旅行 / 回滚、S3Storage |
| 统计与跨源 | 横截面 / PIT 滚动异常检测（MAD / Z-score / IQR）、行业与市值中性化、跨源对账、多供应商 Quorum |
| 编排与告警 | DAG + 审批门、重试与并行、持久化告警投递（指数退避 / 死信队列）、日志 / 回调 / Webhook |
| 服务化 | 本地 Job Service + HTTP JSON API、5 字段 Cron、crontab / Kubernetes CronJob / Airflow 适配 |
| 报告与基准 | 自包含 HTML 报告、交互式历史 Dashboard、pandas / Polars / DuckDB 扫描基准 + `tracemalloc` 内存分析 |

> 当前功能范围已冻结在 **P0–P4**。这是一个个人项目，刻意不再继续堆叠基础设施层；边界与取舍见[边界与取舍](#边界与取舍)。

---

## 架构

```mermaid
flowchart TB
    subgraph SRC["输入数据（由外部提供）"]
        A1["日线 Parquet"]
        A2["分钟线 Parquet"]
        A3["Tick 成交"]
        A4["财务 / 事件 / 衍生缓存"]
    end

    subgraph GATE["契约与质量门禁"]
        B1["DatasetContract / DatasetSpec"]
        B2["质量校验器<br/>fatal / warning"]
        B3["RuleConfig"]
        B4["Schema Diff / Normalize<br/>不填补数值"]
    end

    subgraph CLEAN["PIT 语义清洗"]
        C1["列语义分类"]
        C2["同日横截面中位数<br/>历史 ffill / 事件补 0"]
        C3["_na_ 标记<br/>NaN ±inf 处理"]
    end

    subgraph OPS["可观测与运维"]
        D1["Freshness / Provenance / Inventory"]
        D2["Repair Queue / Audit"]
        D3["Run Manifest / History / HTML Report"]
        D4["Lineage / Contract Registry / Schema UI"]
    end

    subgraph EXT["数据工程扩展"]
        E1["分区数据湖 + Catalog 快照"]
        E2["增量门禁 / DAG 审批"]
        E3["告警 / Job API / 调度器"]
        E4["pandas / Polars / DuckDB 基准"]
    end

    subgraph OUT["下游使用"]
        F1["因子面板"]
        F2["事件研究"]
        F3["回测 / 风险模型"]
        F4["HTML / JSON 报告"]
    end

    A1 --> B1
    A2 --> B1
    A3 --> B1
    A4 --> B1
    B1 --> B2
    B1 --> B4
    B3 --> B2
    B2 -->|"fatal：阻断发布"| D2
    B2 -->|"通过 / warning"| C1
    B4 --> C1
    C1 --> C2 --> C3
    C3 --> F1
    C3 --> F2
    C3 --> F3
    C3 --> D1
    C3 --> D3
    C3 --> D4
    C3 --> E1
    C3 --> E2
    D3 --> E3
    E4 -.-> B2
    D3 --> F4
```

### 分层模块

| 分层 | 目录 / 模块 | 职责 |
| :-- | :-- | :-- |
| 契约 | `contracts/` | DatasetSpec、版本化契约、Owner、迁移、规则配置、Schema Diff |
| 适配 | `adapters/` | 通用本地 Parquet 读取与列名映射（不内置供应商数据） |
| 校验 | `validators/` | 日线 / 分钟 / Tick 校验、统计异常、跨源对账、Polars / DuckDB 扫描 |
| 后端 | `backends/` | 可选 DuckDB SQL 校验与分区统计 |
| 存储 | `storage/` | 分区数据湖、Lake Catalog 快照、LocalStorage / S3Storage |
| 清洗 | `cleaning/` | 列语义分类、PIT 填充、`_na_` 标记、清洗报告 |
| 连接 | `joins/` | As-of、Bitemporal、区间成员连接 |
| 血缘 | `lineage/` | 数据集 / 列级血缘图与 Mermaid 导出 |
| 增量 | `incremental.py` | 水位、重复分区、乱序与 Schema Drift 门禁 |
| 修复 | `repair/` | 重试队列、可插拔执行器、审计轨迹 |
| 编排 | `orchestration/` | DAG、重试、并行波次、审批门与恢复 |
| 服务 | `service/` | Job Service、HTTP JSON API、Cron 与外部调度适配 |
| 可观测 | `freshness/` `provenance/` `catalog/` `run/` | 新鲜度、来源证据、Inventory、Run Manifest |
| 告警 | `alerts.py` | 规则评估、日志 / 回调 / Webhook、持久重试、死信队列 |
| 报告 | `reporting/` | HTML 报告、交互 Dashboard、Schema UI、SVG Sparkline |
| 基准 | `benchmark.py` | pandas / Polars / DuckDB 耗时与内存基准 |

---

## 快速开始

### 环境要求

```text
Python >= 3.10
核心依赖：numpy、pandas、pyarrow
可选依赖：Polars、DuckDB、boto3
```

### 安装并运行 Demo

```bash
python -m pip install -e .
aqdq demo --out-dir demo_output
```

需要运行完整测试 / 三引擎基准时：

```bash
python -m pip install -e ".[dev,analytics]"
aqdq demo --out-dir demo_output
```

可选扩展安装：

| Extra | 安装内容 |
| :-- | :-- |
| `.[fast]` | Polars 快速扫描 |
| `.[duckdb]` | DuckDB SQL 校验 |
| `.[analytics]` | Polars + DuckDB |
| `.[s3]` | boto3，用于真实 S3 访问 |
| `.[all]` | Polars + DuckDB + boto3 |
| `.[dev]` | 开发依赖 |

运行后打开：

```text
demo_output/demo_report.html      # 主报告
demo_output/dashboard.html        # 交互式历史 Dashboard
demo_output/schema_registry.html  # 可筛选 Schema Registry
```

### Demo 会生成什么

Demo 使用固定的合成数据，故意注入：

```text
重复日期、OHLC 不一致、负成交量、缺失必需列
30 分钟部分缺失、分钟缺失、Tick 缺失
极端收益、NaN / ±inf、事件 / 快照 / Flag / Market 缺失
过期参考数据集
```

主要产物：

```text
demo_output/
├── demo_report.html / demo_report.json
├── dashboard.html
├── schema_registry.html
├── contract_stock_daily_demo.json / contracts.json / migration_report.json
├── lineage.json / lineage.mmd
├── repair_queue.json / repair_audit.jsonl
├── alert_events.jsonl / alert_state.json
├── benchmark.json
├── history.jsonl / run_history.jsonl
├── run_manifest.json
├── provenance.jsonl / inventory.json / inventory.csv
├── lake/
│   ├── _catalog.json
│   └── panel_cleaned/
│       ├── _manifest.json
│       ├── _snapshots/v000001.json / v000002.json
│       └── date=.../part-*.parquet
└── demo_data/
```

Demo 也会展示：

- Bitemporal 财报修订：未来公告的历史版本不会提前出现在过去；
- 修复执行器：重复日期文件 `21 → 20` 行并写入审计；
- 数据湖快照：两次 `commit`、时间旅行读取、`rollback`；
- 多供应商 Quorum 对账：一个供应商偏离被识别；
- 持久化告警：进入 `sent` 状态并保留状态文件；
- 三引擎基准：pandas / Polars / DuckDB 的耗时、吞吐、峰值内存与相对速度。

---

## 核心设计

### 1. 按列语义清洗，而不是统一 `fillna(0)`

| 语义类型 | 典型字段 | 默认处理 | 设计理由 |
| :-- | :-- | :-- | :-- |
| `EVENT` | 龙虎榜、大宗交易、事件标记 | 填 `0` | 没有事件就是真实的 0 |
| `FLAG` | 0/1 标记 | 填 `0` | 标记默认不触发 |
| `SNAPSHOT` | 融资融券、质押、股东数 | 按股票 `ffill`，再填 `0` | 快照在下一次更新前有效 |
| `MARKET` | 北向、利率、汇率、市场收益 | 按日期 `ffill`，再填 `0` | 市场级广播数据 |
| `DENSE` | 估值、财务比率、Alpha 因子 | 同日横截面中位数 → 按股票 `ffill` → `0` | 缺失不等于 0，需要保留横截面可比性 |
| `PRICEVOL` | 开 / 高 / 低 / 收 / 量 / 额 | **不填充** | 停牌或缺失行不能被伪造出来 |

`DENSE` 列的横截面中位数受 `min_cross` 保护，避免只用少量股票就计算中位数。

### 2. Point-in-Time 约束

1. **同日横截面中位数**：日期 `t` 的特征只能使用同为 `t` 日的其他股票观测值。
2. **仅历史前向填充**：日期 `t` 只能从 `<= t` 的日期传播。
3. **不使用全样本统计量**：不使用全样本均值 / 中位数做填充。
4. **缺失标记**：`_na_<column>` 保留原始值是否缺失 / 非有限的信息。
5. **严格后检**：稠密 / 事件 / 快照列清洗后若仍有非有限值，直接报错。

测试中专门验证：**修改未来日期的值不会改变过去日期的填充结果**。

### 3. `fatal` 与 `warning` 的边界

| 级别 | 示例 | 行为 |
| :-- | :-- | :-- |
| `fatal` | 缺少必需列、重复日期 / 时间戳、OHLC 关系错误、负成交量、Tick 缺日、严重分钟缺口 | 阻断发布，进入修复队列 |
| `warning` | 极端收益、成交额缺失、低流动性部分缺失、参考数据过期 | 允许发布，但必须显式可见 |

`RuleConfig` 可以按检查项名称升级、降级或禁用规则，适合记录**有意识的、有理由的例外**。

### 4. 校验器只报告，不静默修改数据

校验器不会偷偷修 OHLC、不会自动删重复行。它返回结构化 `QualityReport`（级别、数量、样例）；修复通过独立的 `RetryQueue` / `RepairRunner` 执行并留下审计轨迹。

### 5. 结构化与可复现

所有校验器、清洗器、报告都返回可序列化对象；Run Manifest 记录阶段、耗时和产物 SHA-256，便于复现一次数据处理。

---

## 使用示例

### 1. 校验日线数据

```python
import pandas as pd
from aqdata_quality.validators import check_daily_frame, QualityGate

df = pd.read_parquet("daily/000001.parquet")
report = check_daily_frame(df, code="000001")

print(report.status)       # ok / warn / fatal
print(report.to_dict())

QualityGate().enforce(report)  # fatal 时抛出 QualityFatal
```

### 2. PIT 语义清洗面板

```python
import pandas as pd
from aqdata_quality.cleaning import CleaningPolicy, clean_panel

panel = pd.read_parquet("panel_raw.parquet")

policy = CleaningPolicy(add_na_flags=True, min_cross=20)
result = clean_panel(
    panel,
    policy=policy,
    date_col="Date",
    code_col="stock_code",
)

cleaned = result.df
print(result.report.to_table())
```

逐股票读取、共享同日横截面中位数表、不一次性把全市场面板读进内存：

```python
from aqdata_quality.cleaning import clean_all_dfs

result = clean_all_dfs(all_dfs, policy=policy)
cleaned_frames = result.frames
print(result.report.na_after_pct)
```

### 3. Bitemporal 财报修订连接

```python
from aqdata_quality.joins import bitemporal_asof_join

joined = bitemporal_asof_join(
    observations,
    revisions,
    left_time="Date",
    effective_col="effective_date",
    known_col="known_at",
    by="stock_code",
)
```

只有同时满足 `effective_date <= Date` 且 `known_at <= Date` 的修订版本才会被匹配；未来公告不会回流到过去。

### 4. 数据契约与增量门禁

```python
from aqdata_quality.contracts import DatasetContract, ContractRegistry
from aqdata_quality.incremental import IncrementalQualityGate

contract = DatasetContract.from_frame(
    df,
    dataset="stock_daily",
    version="1.0.0",
    keys=("Date",),
    date_col="Date",
    owner="data-platform",
)
ContractRegistry("contracts.json").register(contract)

gate = IncrementalQualityGate(state_path="state/stock_daily.json")
result = gate.process(batch_df, code="000001")
print(result.accepted, result.watermark_after)
```

### 5. 数据湖、Catalog 与服务入口

```python
from aqdata_quality.storage import LakeCatalog, LocalStorage, PartitionedParquetStore
from aqdata_quality.service import default_service, make_api_server

store = PartitionedParquetStore(
    LocalStorage("warehouse"), layout="date", immutable_versions=True,
)
catalog = LakeCatalog(store.backend)
store.write(cleaned, "panel_cleaned")
snapshot = catalog.commit("panel_cleaned", store, operation="initial_write")

service = default_service(store_path="jobs.json", allowed_roots=["data"])
server = make_api_server(service, host="127.0.0.1", port=8765)
```

完整 API 与更多示例见[文档导航](#文档导航)及 `examples/`。

---

## CLI 命令

安装后提供命令 `aqdq`：

| 命令 | 用途 |
| :-- | :-- |
| `aqdq demo` | 生成合成脏数据、完整 HTML 报告及全部演示产物 |
| `aqdq validate` | 校验 Parquet 文件 / 目录，支持 `--rules`、`--manifest`、`--engine pandas\|polars\|duckdb` |
| `aqdq clean` | 清洗面板，输出报告与 Manifest |
| `aqdq health` | 检查数据集新鲜度，`--strict` 违约时非零退出 |
| `aqdq dashboard` | 从历史 JSONL 生成可交互筛选的 Dashboard |
| `aqdq schema-ui` | 生成可筛选 Schema Registry（Owner + 列级 Diff） |
| `aqdq alerts` | 评估告警规则，支持日志 / 回调 / Webhook、持久重试与死信状态 |
| `aqdq benchmark` | pandas / Polars / DuckDB 基准与内存分析 |
| `aqdq approvals` | 查看 / 批准 / 拒绝工作流审批 |
| `aqdq scheduler` | 导出 crontab / Kubernetes CronJob / Airflow DAG |
| `aqdq serve` | 启动本地 HTTP Job API |
| `aqdq inventory` | 构建 Parquet Inventory 与 Schema 指纹 |

常用示例：

```bash
# 校验（fatal 时非零退出）
aqdq validate --input data/daily --dataset stock_daily --engine pandas
aqdq validate --input minute30 --dataset min30_bars \
  --expected-dates 2026-12-22,2026-12-23,2026-12-24

# 清洗并生成报告 / Manifest
aqdq clean \
  --input panel_raw.parquet \
  --output panel_cleaned.parquet \
  --policy examples/config.json \
  --report cleaning_report.json \
  --manifest clean_manifest.json

# 告警（持久状态 + 重试）
aqdq alerts --history history.jsonl --rules examples/alerts.json \
  --log alerts.jsonl --state alert_state.json
aqdq alerts --state alert_state.json --log alerts.jsonl --retry-pending

# 服务与调度
aqdq serve --host 127.0.0.1 --port 8765 --jobs-store jobs.json --allowed-root data
aqdq scheduler --config examples/schedules.json --format airflow --out dag.py

# 基准
aqdq benchmark --files 4 --rows 500 --out benchmark.json
```

`validate` 遇到 `fatal` 时以非零状态退出；`health --strict` 在新鲜度违反 SLA 时以非零状态退出。

---

## 项目结构

```text
aqdata_quality/
├── README.md
├── pyproject.toml
├── Makefile
├── LICENSE
├── src/aqdata_quality/
│   ├── contracts/       # DatasetSpec、DatasetContract、Owner、迁移、RuleConfig
│   ├── adapters/        # 本地 Parquet 适配器与列名映射
│   ├── validators/      # 校验器、统计异常、跨源对账、Polars/DuckDB 扫描
│   ├── backends/        # DuckDB SQL 后端
│   ├── storage/         # 分区数据湖、Lake Catalog、Local/S3 后端
│   ├── service/         # Job Service、HTTP API、Cron 与外部调度适配
│   ├── cleaning/        # 列语义分类、PIT 填充、清洗报告
│   ├── joins/           # As-of、Bitemporal、区间成员连接
│   ├── lineage/         # 数据集 / 列级血缘图
│   ├── incremental.py   # 水位、重复分区、Schema Drift 门禁
│   ├── freshness/       # 交易日新鲜度检查
│   ├── provenance/      # 来源证据 Sidecar 注册表
│   ├── catalog/         # Parquet Inventory
│   ├── repair/          # 重试队列、可插拔执行器、审计
│   ├── orchestration/   # DAG、审批、Workflow Runner
│   ├── alerts.py        # 告警规则、通道、持久重试、死信队列
│   ├── benchmark.py     # 三引擎基准与内存分析
│   ├── run/             # Run Manifest 与产物校验和
│   ├── reporting/       # HTML 报告、Dashboard、Schema UI、SVG
│   ├── demo.py          # 合成数据端到端 Demo
│   └── cli.py           # aqdq CLI
├── tests/               # 89 个 unittest 测试
├── docs/                # 设计文档与各模块说明
├── examples/            # 配置、规则、调度与告警示例
└── .github/workflows/   # CI 与基准测试工作流
```

---

## 测试与 CI

```bash
# 推荐命令（项目测试基于 unittest）
PYTHONPATH=src python -m unittest discover -s tests -v

# 或
make test
```

当前测试数量：

```text
Ran 89 tests
OK
```

覆盖范围包括：

- 日线 / 分钟 / Tick 校验器与 Schema Diff；
- PIT 清洗策略、同日横截面中位数、历史 `ffill`、`NaN` / `±inf` 处理；
- Bitemporal / As-of / 区间成员连接；
- 数据契约版本、迁移、Owner、Schema UI Diff；
- Lineage、Incremental Gate、修复审计；
- 数据湖、S3 Backend、Catalog 快照 / 时间旅行 / 回滚；
- DAG 审批、重试与恢复；
- 统计异常（含行业 / 市值中性）、跨源对账与多供应商 Quorum；
- 持久告警重试 / 退避 / 死信队列；
- Job Service、HTTP API（含 Token 认证与路径白名单）、Cron 与调度渲染；
- 三引擎扫描一致性、Benchmark 内存分析；
- Demo 全链路与 CLI 集成。

CI 配置：

- `.github/workflows/ci.yml`：Python 3.10 / 3.12 矩阵，安装 `.[dev,analytics]`，运行测试、Demo 并上传报告产物；
- `.github/workflows/benchmark.yml`：手动触发 + 每周定时运行三引擎基准，校验全部成功并上传 `benchmark.json`。

---

## 文档导航

### 核心设计

- [整体架构](docs/architecture.md)
- [清洗策略](docs/cleaning_policy.md)
- [质量规则](docs/quality_rules.md)
- [Point-in-Time 约束](docs/pit.md)
- [Bitemporal / As-of 连接](docs/bitemporal.md)

### 契约与治理

- [版本化数据契约](docs/contracts.md)
- [契约迁移与 Schema UI](docs/migration_schema_ui.md)
- [列级 Lineage](docs/lineage.md)
- [规则配置](docs/rules_config.md)
- [Run Manifest 与历史](docs/manifest_history.md)
- [增量质量门禁](docs/incremental.md)

### 存储、编排与服务

- [分区数据湖与对象存储](docs/storage_lake.md)
- [Lake Catalog 快照与时间旅行](docs/lake_catalog.md)
- [工作流 DAG 与审批](docs/orchestration.md)
- [Job Service 与 HTTP API](docs/service_api.md)
- [调度器与外部适配器](docs/service_api.md#external-scheduler-adapters)

### 修复、告警与统计

- [修复执行器与审计](docs/repair_audit.md)
- [告警规则与交互 Dashboard](docs/alerts_dashboard.md)
- [持久化告警与死信队列](docs/durable_alerts.md)
- [统计异常与跨源对账](docs/statistical_reconciliation.md)
- [DuckDB 后端与历史 Dashboard](docs/duckdb_dashboard.md)
- [Benchmark 与内存分析](docs/benchmark.md)

---

## 边界与取舍

当前功能范围**冻结在 P0–P4**，这是一个个人项目，不打算继续扩展为完整的数据平台。有意保留的边界如下：

| 未包含内容 | 原因 / 当前替代方案 |
| :-- | :-- |
| 行情下载器、供应商 SDK、API Token | 工具包只负责质量层；输入由你自己的数据管线提供 |
| 真实行情数据 | Demo 与测试全部使用合成数据，保证可复现且不携带供应商数据 |
| 分布式任务队列 / 集群调度 | Job Service 为本地线程模型；外部调度通过 crontab / K8s / Airflow 导出接入 |
| 完整 Iceberg / Delta 事务日志 | Lake Catalog 使用 JSON Manifest，单写者语义；支持快照、时间旅行、回滚 |
| Manifest 自动压缩与 GC | 快照与不可变文件保留用于审计；暂不自动清理 |
| OS 级 RSS 内存分析 | Benchmark 使用 `tracemalloc`，反映 Python 侧分配，不覆盖全部原生 C++ 内存 |
| TLS / 多租户权限 | HTTP API 仅面向本地或受信内网，可选 `X-API-Key`；生产请置于反向代理后 |
| 前端框架 / 数据库服务 | 报告与 Schema UI 均为无外部依赖单文件 HTML |
| 进一步 P5 功能 | 个人作品已足够完整，不继续堆叠模块 |

其他运行边界：

- `bitemporal_asof_join` 使用候选合并实现，面向研究规模面板；
- Freshness 默认使用工作日差，交易日历可显式传入；
- DuckDB / Polars / boto3 均为可选依赖；未安装时核心功能仍只依赖 `numpy + pandas + pyarrow`；
- 工作流执行与 API 服务是本地 / 线程模型，不声称分布式能力。

如果未来需要二次开发，现有扩展点包括：替换 `StorageBackend`、注册新的 `JobService` handler、实现自定义告警 Channel、替换调度器适配输出、扩展 `DatasetContract` 与规则集。

---

## 数据与许可

- Demo 与测试仅使用**合成数据**；
- 仓库不包含任何供应商行情、账号或 API Token；
- 许可证：[MIT](LICENSE)；
- 完整文档见 [`docs/`](docs/)，示例配置见 [`examples/`](examples/)。

