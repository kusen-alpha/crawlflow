# 上手

这一组页面只回答一个问题：**怎样在 10 分钟内完成第一条事件流。**

## 选择入口

| 你的情况 | 从这里开始 |
| --- | --- |
| 第一次使用，想完成一条最小流程 | [安装](install.md) → [第一个流程](quickstart.md) |
| 已有采集脚本，想拆成用 `next_stages` 串成链的 Stage 与 Job | 先看 [Stage 契约](../guides/stages.md) |
| 需要管理浏览器/会话等活对象、跨进程引用或 App 生命周期 | [资源与生命周期](../guides/resources.md) |
| 需要进程退出后继续执行、失败后跳过已成功 Job 续跑 | [状态存储](../guides/state-stores.md)（SQLite 后端）与 [Job 级续跑](../guides/stages.md#job-级续跑) |
| 想让外部查看状态、暂停/注入/重试或投递信号 | [控制面与重试](../guides/control-plane.md) |

## 最短路径

1. [安装](install.md)：Python ≥ 3.10，核心包零第三方依赖；HTTP 控制面按需安装 `fastapi` extra。
2. [第一个流程](quickstart.md)：用 `next_stages` 定义三段 Stage 链（含一个 `parallel(...)` Job 组），完成一次运行。
3. 建立四个心智模型：**Flow 是从入口沿 `next_stages` 展开的 Stage 计划（元组串行、`parallel(...)` 组并行）**，**Stage 是串行 Job 与 `parallel` 组构成的执行计划**，**state 与 runtime 分离**，**干预是写控制指令或快照而不是直接执行**。
4. 需要持久化时换 `SQLiteStateStore`；需要后台执行或外部干预时挂上 `App` 与控制面。

## 完成之后

- 把真实采集器拆成 Stage 与 Job：[Stage 契约](../guides/stages.md)。
- 部署到生产：[部署与安全](../guides/deployment.md)。
- 从旧版本或 server1 接入：[迁移备查](../guides/migration-notes.md)。
