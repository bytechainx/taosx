//! 连接池的状态快照、指标导出与健康检查。
// [INPUT]: 依赖 TaosPool 的池状态与 SQL 执行入口。
// [OUTPUT]: 提供池状态、指标快照、健康检查与 ping 方法。
// [POS]: pool 的可观测性边界，从状态和服务端查询取得健康信息。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::sync::atomic::Ordering;

use super::super::{TaosClient, TaosHealth, TaosPoolStats};
use super::{TaosPool, CLOSED_BIT, IN_FLIGHT_MASK};
use crate::config::{TaosConfig, TsPrecision};
use crate::error::{TaosError, TaosResult};
use crate::metrics::TaosMetricsSnapshot;

impl TaosPool {
    /// 工作客户端（`Clone` 便宜，内部共享 `Arc`）。
    #[must_use]
    pub fn client(&self) -> TaosClient {
        self.clone()
    }

    /// 配置。
    #[must_use]
    pub fn config(&self) -> &TaosConfig {
        &self.inner.config
    }

    /// 当前生效精度。
    #[must_use]
    pub fn precision(&self) -> TsPrecision {
        self.inner
            .precision
            .read()
            .map_or(TsPrecision::Ms, |guard| *guard)
    }

    /// 池瞬时统计。
    #[must_use]
    pub fn stats(&self) -> TaosPoolStats {
        let state = self.inner.state.load(Ordering::Acquire);
        TaosPoolStats {
            in_flight: state & IN_FLIGHT_MASK,
            closed: state & CLOSED_BIT != 0,
        }
    }

    /// 进程内有界操作计数快照（含进程级 WS 探测累计）。
    #[must_use]
    pub fn metrics(&self) -> TaosMetricsSnapshot {
        self.inner.metrics.snapshot()
    }

    /// 指标以 Prometheus 文本导出。
    #[must_use]
    pub fn metrics_prometheus(&self) -> String {
        self.metrics().to_prometheus_text()
    }

    /// 是否已关闭。
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.state.load(Ordering::Acquire) & CLOSED_BIT != 0
    }

    /// liveness：仅看本地池是否仍接受请求（不访问网络）。
    #[must_use]
    pub fn liveness(&self) -> bool {
        !self.is_closed()
    }
}

impl TaosPool {
    /// 健康检查：本地 open + 有 deadline 的 `SELECT SERVER_VERSION()`。
    ///
    /// 未就绪时返回 `Ok(TaosHealth { ready: false, .. })` 而非 `Err`。
    ///
    /// # Errors
    ///
    /// 当前实现将远端故障与池关闭状态折入 `TaosHealth { ready: false, .. }`；保留 `TaosResult` 签名用于兼容演进。
    pub async fn health_check(&self) -> TaosResult<TaosHealth> {
        let stats = self.stats();
        let precision = self.precision();
        if stats.closed {
            self.inner.metrics.inc_health_not_ready();
            return Ok(TaosHealth {
                ready: false,
                precision,
                server_version: None,
                stats,
                metrics: self.metrics(),
                detail: "池已关闭".to_owned(),
            });
        }
        match self.exec("SELECT SERVER_VERSION()").await {
            Ok(result) if result.code == 0 => {
                self.inner.metrics.inc_ping_ok();
                self.inner.metrics.inc_health_ready();
                Ok(TaosHealth {
                    ready: true,
                    precision,
                    server_version: result.rows.first().and_then(|row| row.first()).cloned(),
                    stats: self.stats(),
                    metrics: self.metrics(),
                    detail: "就绪".to_owned(),
                })
            }
            Ok(result) => {
                self.inner.metrics.inc_ping_err();
                self.inner.metrics.inc_health_not_ready();
                Ok(TaosHealth {
                    ready: false,
                    precision,
                    server_version: None,
                    stats: self.stats(),
                    metrics: self.metrics(),
                    detail: format!("ping code={}", result.code),
                })
            }
            Err(error) => {
                self.inner.metrics.inc_ping_err();
                self.inner.metrics.inc_health_not_ready();
                Ok(TaosHealth {
                    ready: false,
                    precision,
                    server_version: None,
                    stats: self.stats(),
                    metrics: self.metrics(),
                    detail: format!("不可用: {error}"),
                })
            }
        }
    }

    /// 轻量健康检查：`SELECT SERVER_VERSION()` 成功且 `code == 0` 则返回 `Ok(())`。
    ///
    /// # Errors
    ///
    /// 池已关闭、网络/超时失败或服务端返回非 0 状态码时返回 [`TaosError`]。
    pub async fn ping(&self) -> TaosResult<()> {
        match self.exec("SELECT SERVER_VERSION()").await {
            Ok(result) if result.code == 0 => {
                self.inner.metrics.inc_ping_ok();
                Ok(())
            }
            Ok(result) => {
                self.inner.metrics.inc_ping_err();
                Err(TaosError::Unavailable(format!("ping code={}", result.code)))
            }
            Err(error) => {
                self.inner.metrics.inc_ping_err();
                Err(error)
            }
        }
    }
}
