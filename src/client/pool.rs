//! `TaosPool` 的构造、主机故障转移、并发许可与关闭排空。
// [INPUT]: 依赖 client 的池状态、HTTP 客户端构造与 SQL 标识符校验。
// [OUTPUT]: 提供 TaosPool 的连接与生命周期接口。
// [POS]: client 的池实现入口，委托 health 和 query 提供健康检查与 SQL 执行。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use tokio::sync::{Notify, Semaphore};
use tokio::time::timeout;

use super::sql::{escape_str, validate_ident};
use super::{
    build_http_client, build_http_client_async, PoolInner, RequestGuard, TaosPool, CLOSED_BIT,
    IN_FLIGHT_MASK,
};
use crate::config::{TaosConfig, TransportMode, TsPrecision};
use crate::error::{TaosError, TaosResult};
use crate::metrics::OpCounters;
use crate::native;

mod health;
mod query;

use self::query::SqlTarget;

impl TaosPool {
    /// 同步构造（**仅校验配置**，不建立网络连接、不探测服务端）。
    ///
    /// 适用于 fail-closed 校验与离线背压路径；生产入口请使用 [`TaosPool::connect`]。
    ///
    /// 本路径为同步构造：`tls_ca_file` 以 `std::fs` 同步读取（同步上下文合法，
    /// R-RT-010 只约束 async 路径）；async 使用者经 [`TaosPool::connect`] 无阻塞 I/O。
    ///
    /// # Errors
    ///
    /// 配置校验失败、CA 文件读取/解析失败或 HTTP 客户端构建失败时返回 [`TaosError::Config`]。
    pub fn new(config: TaosConfig) -> TaosResult<Self> {
        config.validate()?;
        let http = build_http_client(&config)?;
        Ok(Self::from_config_and_http(config, http))
    }

    /// 异步构造（语义同 [`TaosPool::new`]；CA 读取移入 `spawn_blocking`，`connect` 路径专用）。
    /// `pub(super)`：与 `acquire` 同理——被门面内联测试驱动，crate 外不可见（R-API-001）。
    pub(super) async fn new_async(config: TaosConfig) -> TaosResult<Self> {
        config.validate()?;
        let http = build_http_client_async(&config).await?;
        Ok(Self::from_config_and_http(config, http))
    }

    /// 池唯一装配点（同步/异步构造路径共享，W-1）。
    fn from_config_and_http(config: TaosConfig, http: reqwest::Client) -> Self {
        let initial_precision = config.precision.unwrap_or(TsPrecision::Ms);
        let max_in_flight = config.max_in_flight;
        Self {
            inner: Arc::new(PoolInner {
                http,
                config,
                precision: RwLock::new(initial_precision),
                sem: Arc::new(Semaphore::new(max_in_flight)),
                state: AtomicUsize::new(0),
                drained: Notify::new(),
                metrics: OpCounters::new(),
            }),
        }
    }
}

impl TaosPool {
    /// 连接：构建 HTTP 客户端、可选建库、探测精度、`ping`（会发网，不是惰性构造）。
    ///
    /// - `TransportMode::NativeWs` 时先做一次原生 WS 握手探测（失败即返回）。
    /// - `database` 非空时经 REST 执行 `CREATE DATABASE IF NOT EXISTS` 并探测精度。
    /// - 配置精度与数据库实际精度不一致时 fail-closed。
    /// - 两种传输最后都 `ping`。主 `host` 不可用时按 `config.hosts` 顺序故障转移。
    ///
    /// # Errors
    ///
    /// 配置非法、精度不匹配或所有候选主机建连/建库/`ping` 均失败时返回对应 [`TaosError`]。
    pub async fn connect(config: TaosConfig) -> TaosResult<Self> {
        config.validate()?;
        let mut last_error = TaosError::Unavailable("无可用 TDengine endpoint".to_owned());
        for host in config.endpoint_hosts() {
            let mut attempt_config = config.clone();
            attempt_config.host = host;
            match Self::connect_one(attempt_config).await {
                Ok(pool) => return Ok(pool),
                Err(error) => last_error = error,
            }
        }
        Err(last_error)
    }

    /// 从环境变量连接（前缀 `FOUNDATIONX_TAOSX_`）。
    ///
    /// # Errors
    ///
    /// 环境变量解析失败或底层 [`TaosPool::connect`] 失败时返回 [`TaosError`]。
    pub async fn connect_from_env() -> TaosResult<Self> {
        Self::connect(TaosConfig::from_env()?).await
    }

    /// 单主机连接流程。
    async fn connect_one(config: TaosConfig) -> TaosResult<Self> {
        config.validate()?;

        if config.transport == TransportMode::NativeWs {
            native::connect_native_ws(&config).await?;
        }
        let pool = Self::new_async(config).await?;

        // 两种传输都走 REST 建库 / 精度探测 / ping（NativeWs 只是在这之前多一次握手）。
        // SQL 数据面默认仍走 REST；WS 短会话用 `exec_sql_ws`。
        if !pool.inner.config.database.is_empty() {
            let database = pool.inner.config.database.clone();
            validate_ident(&database)?;
            pool.exec_sql_raw(
                &format!("CREATE DATABASE IF NOT EXISTS `{database}` KEEP 3650"),
                SqlTarget::Server,
            )
            .await?;
            let detected = pool.detect_precision().await?;
            if let Some(configured) = pool.inner.config.precision {
                if configured != detected {
                    return Err(TaosError::Config(format!(
                        "配置精度 {configured:?} 与数据库精度 {detected:?} 不一致"
                    )));
                }
            }
            *pool
                .inner
                .precision
                .write()
                .map_err(|_| TaosError::Config("精度状态锁已中毒".to_owned()))? = detected;
        }

        pool.ping().await?;
        Ok(pool)
    }
}

impl TaosPool {
    /// 从 `information_schema.ins_databases` 探测数据库精度。
    async fn detect_precision(&self) -> TaosResult<TsPrecision> {
        let database = self.inner.config.database.clone();
        validate_ident(&database)?;
        let escaped = escape_str(&database);
        let sql = format!(
            "SELECT `precision` FROM information_schema.ins_databases WHERE name='{escaped}'"
        );
        let result = self.exec_sql_raw(&sql, SqlTarget::Server).await?;
        result
            .rows
            .first()
            .and_then(|row| row.first())
            .and_then(|value| TsPrecision::parse(value))
            .ok_or_else(|| {
                TaosError::Unavailable("无法从 information_schema 探测数据库精度".to_owned())
            })
    }
}

impl TaosPool {
    /// 关闭池：标记关闭、关闭信号量并等待在途请求排空（受 `close_timeout` 约束）。
    ///
    /// 可重复调用；已关闭时再次调用仍会等待排空。
    ///
    /// # Errors
    ///
    /// 超过 `close_timeout` 仍有在途请求未完成时返回 [`TaosError::Timeout`]。
    pub async fn close(&self) -> TaosResult<()> {
        self.inner.state.fetch_or(CLOSED_BIT, Ordering::AcqRel);
        self.inner.sem.close();
        let drain = async {
            loop {
                let notified = self.inner.drained.notified();
                let mut notified = std::pin::pin!(notified);
                notified.as_mut().enable();
                if self.inner.state.load(Ordering::Acquire) & IN_FLIGHT_MASK == 0 {
                    return;
                }
                notified.await;
            }
        };
        timeout(self.inner.config.close_timeout, drain)
            .await
            .map_err(|_| TaosError::Timeout("close 等待在途请求排空超时".to_owned()))?;
        Ok(())
    }

    /// 获取 in-flight 许可（含 acquire 超时与关闭检查）。
    pub(super) async fn acquire(&self) -> TaosResult<RequestGuard> {
        self.ensure_open()?;
        let acquired = timeout(
            self.inner.config.acquire_timeout,
            Arc::clone(&self.inner.sem).acquire_owned(),
        )
        .await;
        match acquired {
            Ok(Ok(permit)) => loop {
                let state = self.inner.state.load(Ordering::Acquire);
                if state & CLOSED_BIT != 0 {
                    drop(permit);
                    return Err(TaosError::Closed("pool 已关闭".to_owned()));
                }
                let next = state
                    .checked_add(1)
                    .ok_or_else(|| TaosError::Config("in-flight 计数溢出".to_owned()))?;
                if self
                    .inner
                    .state
                    .compare_exchange_weak(state, next, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return Ok(RequestGuard {
                        _permit: permit,
                        inner: Arc::clone(&self.inner),
                    });
                }
            },
            Ok(Err(_)) => Err(TaosError::Closed("背压信号量已关闭".to_owned())),
            Err(_) => Err(TaosError::Timeout(format!(
                "获取 in-flight 许可超时（max={}）",
                self.inner.config.max_in_flight
            ))),
        }
    }

    /// 关闭检查。
    fn ensure_open(&self) -> TaosResult<()> {
        if self.is_closed() {
            return Err(TaosError::Closed("pool 已关闭".to_owned()));
        }
        Ok(())
    }
}
