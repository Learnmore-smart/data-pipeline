# Data Pipeline Skill 🚀

[English](#english-version) | [中文版](#中文版)

---

<h2 id="english-version">🇬🇧 English Version</h2>

A comprehensive, production-grade guide and orchestrator for designing, building, and maintaining reliable data pipelines. This skill provides architectural decision frameworks, code templates, and best practices for ETL/ELT workflows.

## 🌟 Introduction

In modern data engineering, the most common issues aren't just "writing code," but rather dealing with **Data Pipeline Disasters**—downstream reports crashing due to missing data quality checks, monolithic DAGs that fail and cannot be partially retried, or unrecognized CDC (Change Data Capture) latency causing delayed business decisions.

**Data Pipeline Skill** encapsulates industry best practices covering the entire ETL/ELT lifecycle to ensure your data workflows are robust, observable, and testable.

## 🎯 Problems Solved

| Pain Point | Our Solution |
|------------|--------------|
| **ETL vs ELT Decision** | Clear comparison frameworks and use-case analysis to choose the right paradigm. |
| **Batch vs Stream** | A decision tree based on data latency requirements (e.g., 15-min / 1-min thresholds). |
| **Silent Data Corruption** | Implementation of 8 distinct data quality check dimensions (Null, Unique, Range, Freshness, etc.). |
| **Monolithic/Messy DAGs** | Architectural principles for breaking down jobs and designing modular, retry-able DAGs. |
| **Painful Troubleshooting** | Built-in 3-tier error handling strategies and monitoring/alerting rules. |
| **Unreliable Pipelines** | 5 types of testing methodologies specifically tailored for data pipelines. |

## ✨ Core Features & Highlights

### 1. Architecture Decision Frameworks
- **ETL (Extract-Transform-Load):** Best for small-to-medium data volumes needing complex transformations before reaching the warehouse.
- **ELT (Extract-Load-Transform):** The modern standard for massive data volumes leveraging cloud data warehouse computing power.
- **Processing Paradigms:** Lambda vs. Kappa architectures, Batch vs. Stream evaluation rules.

### 2. Comprehensive Data Extraction Patterns
We provide exact patterns for bringing data into your ecosystem:
- **Full Load:** For small tables or initial syncs.
- **Incremental (Timestamp/ID):** For standard RDBMS tables.
- **Change Data Capture (CDC):** Best practices for high-volume logs (Debezium, Airbyte, Fivetran).
- **API Extraction:** Includes production-ready Python templates with built-in pagination, rate-limiting, and exponential backoff retry logic.

### 3. DBT-Style Transformation Layer Design
Adopt a modular structure to make data lineage crystal clear:
- `staging/ (stg_*)`: 1:1 mapping with raw data for base cleaning and type casting.
- `intermediate/ (int_*)`: Core business logic, joining, and deduplication.
- `marts/ (fct_ / dim_*)`: Final, business-facing fact and dimension tables.

### 4. Data Quality Check Framework
Built-in validation concepts to prevent downstream reporting failures:
- Null Checks, Uniqueness, Referential Integrity, Range/Format Validation, Freshness, Row Counts, and Distribution Analysis.
- Ready-to-use Python `DataQualityCheck` class patterns.

### 5. Orchestration Tool Comparisons
Comparison matrices for top orchestration tools to fit your specific scale and team:
- **Apache Airflow:** General-purpose, massive community.
- **Dagster:** Data-asset oriented, modern paradigm.
- **Prefect:** Developer-friendly, highly intuitive.

## 🛠 Technical Implementation Details

- **File Format:** Standard `SKILL.md` structure
- **Code Examples:** High-quality Python + SQL snippets for extraction, transformation, loading, and quality assertions.
- **Specializations:** Dedicated sections on 3-tier error handling and alert routing.

## 💡 Ideal Use Cases & Audience

- 📊 **Data Engineers:** Designing new, robust ETL/ELT pipelines from scratch.
- 🏢 **Data Team Leads:** Standardizing pipeline development practices across the team.
- 🔧 **后端/Backend Developers:** Building reliable data sync/migration loops.
- 📈 **Data Analysts:** Understanding the upstream data lineage and transformation rules.

## 🚀 Before & After

**Before using this skill:**
- Designing architecture from scratch every time.
- Discovering missing data quality checks only *after* the dashboard breaks.
- Retrying entire multi-hour DAGs just because one minor task failed.
- Silent pipeline failures running unnoticed for days.

**After using this skill:**
- Rapidly selecting the right architecture pattern for the job.
- Data Quality checks natively embedded at each pipeline stage.
- Modular, resilient DAGs that support partial retries.
- Comprehensive monitoring and second-level anomaly alerting.

---
*Built with hard-learned lessons from production data pipelines. Stop fixing monolithic DAGs and start building resilient data assets.*

---

<h2 id="中文版">🇨🇳 中文版</h2>

全面且达到生产标准的数据管道设计、构建与维护指南。本技能为您提供 ETL/ELT 工作流的架构选型框架、代码模板以及行业最佳实践。

## 🌟 简介

在现代数据工程中，最常见的问题往往不是“写不出代码”，而是应对 **数据管道灾难**——例如缺少数据质量校验导致下游报表全部崩坏、单体 DAG 报错后无法局部重试，或者未能及时发现 CDC（变更数据捕获）延迟而导致业务决策延误。

**Data Pipeline Skill** 封装了覆盖 ETL/ELT 全生命周期的行业最佳实践，确保您的数据工作流具备高健壮性、可观测性和可测试性。

## 🎯 解决痛点

| 痛点 | 我们的解决方案 |
|------------|--------------|
| **ETL vs ELT 难以抉择** | 清晰的对比框架与场景分析，帮您选择最合适的范式。 |
| **批处理 vs 流处理** | 基于数据延迟需求的决策树（以 15 分钟 / 1 分钟为分界线）。 |
| **静默数据损坏** | 实现 8 个维度的数据质量检查（空值、唯一性、范围、新鲜度等）。 |
| **单体/混乱的 DAG** | 拆分任务的架构原则，设计模块化、支持重试的健壮 DAG。 |
| **排查错误太痛苦** | 内置三级错误处理策略及完善的监控/告警规则。 |
| **管道不可靠** | 专为数据管道量身定制的 5 种测试方法。|

## ✨ 核心功能与亮点

### 1. 架构选型决策框架
- **ETL（提取-转换-加载）：** 适合中小数据量且在入库前需要复杂转换的场景。
- **ELT（提取-加载-转换）：** 现代数据工程标配，适合利用云数仓算力处理海量数据。
- **处理架构：** Lambda 与 Kappa 架构对比，批处理与流处理的评估规则。

### 2. 全面的数据抽取模式
我们为您将数据接入生态系统提供确切的模式指导：
- **全量加载：** 适用于小表或首次全量同步。
- **增量（时间戳/ID）：** 适用于标准关系型数据库（RDBMS）表。
- **变更数据捕获（CDC）：** 处理高并发/海量日志的最佳实践（Debezium, Airbyte, Fivetran）。
- **API 抽取：** 包含内置的分页、限流控制以及指数退避重试逻辑的生产级 Python 模板。

### 3. dbt 风格的转换层设计
采用模块化结构，让数据血缘一目了然：
- `staging/ (stg_*)`：1:1 映射原始数据，进行基础清洗和类型转换。
- `intermediate/ (int_*)`：核心业务逻辑、表关联及去重处理。
- `marts/ (fct_ / dim_*)`：最终面向业务的事实表与维度表。

### 4. 数据质量检查框架
内置校验概念，有效防止下游报表故障：
- 包含空值检查、唯一性、引用完整性、范围与格式验证、数据新鲜度、行数及数据分布分析。
- 提供开箱即用的 Python `DataQualityCheck` 类模式。

### 5. 编排工具横向对比
提供主流编排工具的对比矩阵，适配您的团队规模与需求：
- **Apache Airflow：** 通用性强，社区极其庞大。
- **Dagster：** 数据资产导向，代表现代编排范式。
- **Prefect：** 开发者友好，界面直观易用。

## 🛠 技术实现细节

- **文件格式：** 标准的 `SKILL.md` 结构。
- **代码示例：** 涵盖数据抽取、转换、加载及质量断言的高质量 Python 与 SQL 代码片段。
- **特色内容：** 专设的三级错误处理与不同级别告警路由指南。

## 💡 理想使用场景与受众

- 📊 **数据工程师：** 从零设计全新、健壮的 ETL/ELT 数据管道。
- 🏢 **数据团队负责人：** 在团队内部推行和统一管道开发规范。
- 🔧 **后端开发者：** 构建可靠的数据同步与迁移流程。
- 📈 **数据分析师：** 深入理解上游数据血缘及转换规则。

## 🚀 使用前后的对比

**使用本技能之前：**
- 每次都在从头构思架构。
- 报表挂了才发现没有做数据质量检查。
- 全量重跑耗时数小时的 DAG，仅仅因为某个小任务出错。
- 管道静默失败，数据卡了几天都无人知晓。

**使用本技能之后：**
- 快速针对业务场景选定正确的架构模式。
- 在管道的各个阶段原生内嵌数据质量校验。
- 拥有模块化、高弹性并支持断点/局部重试的 DAG。
- 拥有完善的监控体系和次级异常告警。

---
*基于生产环境数据管道踩坑经验沉淀。告别修补单体 DAG，开始构建健壮的数据资产！*
