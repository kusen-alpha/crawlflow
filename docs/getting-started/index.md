# 上手

这一组页面只回答一个问题：**怎样在 10 分钟内跑完第一条事件流。**

## 选择入口

| 你的情况 | 从这里开始 |
| --- | --- |
| 第一次使用，想跑一条最小流程 | [安装](install.md) → [第一个流程](quickstart.md) |
| 已有采集脚本，想拆成有次序、可并发的 Stage | 先看 [Stage 契约](../guides/stages.md) |
| 需要进程退出后继续跑 | [状态存储](../guides/state-stores.md)（SQLite 后端） |
| 想让外部查看状态、暂停/注入/重试 | [控制面与重试](../guides/control-plane.md) |

## 最短路径

1. [安装](install.md)：Python ≥ 3.10，核心包零第三方依赖。
2. [第一个流程](quickstart.md)：定义三段 Stage（含一对并行），跑通一次运行。
3. 建立三个心智模型：**stage 是 DAG 节点**，**state 与 runtime 分离**，**干预是写控制指令而不是直接执行**。
4. 需要持久化时换 `SQLiteStateStore`，需要外部干预时挂上控制面。

## 完成之后

- 把真实采集器拆成 Stage：[Stage 契约](../guides/stages.md)。
- 部署到生产：[部署与安全](../guides/deployment.md)。
- 从旧版本或 server1 接入：[迁移备查](../guides/migration-notes.md)。
