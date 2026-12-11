# 指南

指南按“任务”组织，而不是按模块组织。先建立调度模型的心智模型，再按需要跳到具体做法。

## 先读这两页

| 页面 | 解决什么问题 |
| --- | --- |
| [Stage 契约](stages.md) | DAG 怎么排、环回怎么算、失败/子 Run/协调/暂停如何生效？ |
| [状态存储](state-stores.md) | 运行状态存在哪、怎么续跑、并发如何约束？ |

## 按任务查找

| 任务 | 页面 |
| --- | --- |
| 写同步或异步 Stage、配置超时与重试 | [Stage 契约](stages.md) |
| 声明前向边与入口、并行分支、环回 | [Stage 契约](stages.md#前向边与并行) |
| 扇出子 Run、限速/限并发 | [Stage 契约](stages.md#子-run) |
| 选择内存/SQLite 后端、控制事件增长 | [状态存储](state-stores.md) |
| 暂停/注入/恢复、对失败节点重试 | [控制面与重试](control-plane.md) |
| 单进程/多进程部署、gevent 环境、安全边界 | [部署与安全](deployment.md) |
| 从 0.2 或 server1 迁移 | [迁移备查](migration-notes.md) |

## 概念顺序

建议按以下顺序建立心智模型：

1. **Flow 是一张 DAG**：节点是 Stage，边由 `next_stages` 给出，入口由 `Flow(entry=...)` 指定；从入口不可达的节点不执行。
2. **Context 分两区**：`state` 可序列化并进入快照；`runtime` 是进程内活对象，续跑后由 `ctx.acquire` 惰性重建。
3. **状态提交按副本**：Stage 成功才合并 `state`，失败丢弃；失败 Stage 的下游保持 `pending`。
4. **子 Run 是数据**：`spawn` 起独立运行，`join` 拿状态，失败由父 Stage 决定如何处理。
5. **干预走控制面**：暂停/恢复/取消/重试/注入都写快照或指令，真正的推进由引擎/worker 完成。
6. **单 Run 单写入者**：一次 `resume` 调用整体推进一个 Run，CAS 版本号兜底并发冲突。

需要字段级契约时查[参考](../reference/index.md)；需要“为什么这样设计”时查[设计与内部](../design/index.md)。
