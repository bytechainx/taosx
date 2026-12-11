# pool 子模块

层级：L2

父级：[仓库模块图](../../../AGENTS.md)

- `health.rs`：读取池状态与指标，以 SQL 探测服务端就绪状态。
- `query.rs`：受并发许可约束的 REST SQL 执行，以及独立的 WebSocket 短会话入口。

[PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
