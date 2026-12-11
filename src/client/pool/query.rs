//! 连接池的 REST SQL 执行与原生 WebSocket 短会话入口。
// [INPUT]: 依赖 pool 的并发许可、client 的 REST 响应解析和 native 的 WebSocket 会话。
// [OUTPUT]: 提供 SQL 执行、超级表校验及连接阶段使用的服务级 REST 执行。
// [POS]: pool 的 SQL 数据面，按传输区分 REST 请求与独立的 WebSocket 会话。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use tracing::debug;

use super::super::response::{
    parse_taos_json, read_response_limited, truncate, validate_decimal_schema,
};
use super::super::sql::{format_metric_insert_sql, validate_stable_ident};
use super::super::TaosExecResult;
use super::TaosPool;
use crate::error::{TaosError, TaosResult};
use crate::native;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SqlTarget {
    Server,
    Database,
}

impl TaosPool {
    /// 在配置 database 上下文执行 SQL。
    ///
    /// # Errors
    ///
    /// SQL 超过字节上限、池已关闭、背压超时、网络失败或服务端返回错误码时返回 [`TaosError`]。
    pub async fn exec(&self, sql: &str) -> TaosResult<TaosExecResult> {
        self.exec_sql_raw(sql, SqlTarget::Database).await
    }

    /// 将一条通用运行时运维指标写入 `TDengine`（格式化后委托 [`TaosPool::exec`]）。
    ///
    /// 仅用于通用运行时监控指标，不改变 [`crate::TaosPoint`] 或
    /// [`crate::WriteBatcher`] 行情写入路径。
    ///
    /// # Errors
    ///
    /// 指标点校验/格式化失败返回 [`TaosError::Invalid`]；执行阶段错误由 [`TaosPool::exec`] 透传。
    pub async fn exec_metric(
        &self,
        point: &crate::point::TaosMetricPoint,
    ) -> TaosResult<TaosExecResult> {
        let sql = format_metric_insert_sql(point)?;
        self.exec(&sql).await
    }

    /// 执行只读查询 SQL（语义同 [`TaosPool::exec`]，便于调用方表达意图）。
    ///
    /// # Errors
    ///
    /// 错误语义与 [`TaosPool::exec`] 一致。
    pub async fn query(&self, sql: &str) -> TaosResult<TaosExecResult> {
        self.exec(sql).await
    }

    /// 通过 Native WS 执行一条 SQL，返回同一次 query 元数据值与全部行的本地 JSON。
    ///
    /// String 签名不变，不承诺原响应逐字保留；未知元数据值保留，`data` 替换为行数组。
    /// DDL 不 fetch 且 `data` 为空；Bytes 为字节值数组，Timestamp 保留原整数与 precision。
    /// 实际 JSON 编码字节受响应上限约束，非有限行值报错，转换与末尾检查受 timeout 约束。
    /// 完整语义见 [`crate::exec_sql_ws`]；不占用 REST 连接池，也不承诺 wire 含 `data`。
    ///
    /// # Errors
    ///
    /// 错误语义与 [`crate::exec_sql_ws`] 一致。
    pub async fn exec_sql_ws(&self, sql: &str) -> TaosResult<String> {
        native::exec_sql_ws(self.config(), sql).await
    }

    /// 通过 Native WS 读取一条查询的完整结果集（`fetch` / `fetch_block` 直到读完）。
    ///
    /// 语义见 [`crate::exec_sql_ws_rows`]；与 [`TaosPool::exec_sql_ws`] 一样是独立短会话，
    /// 不占用 REST 连接池。
    ///
    /// # Errors
    ///
    /// 错误语义与 [`crate::exec_sql_ws_rows`] 一致。
    pub async fn exec_sql_ws_rows(&self, sql: &str) -> TaosResult<native::WsQueryResult> {
        native::exec_sql_ws_rows(self.config(), sql).await
    }
}

impl TaosPool {
    /// 写入序列前确保超级表存在（`ts TIMESTAMP, bid NCHAR(64), ask NCHAR(64)`）。
    ///
    /// # Errors
    ///
    /// 超级表名非法返回 [`TaosError::Invalid`]；建表执行或 schema 精度校验失败返回对应 [`TaosError`]。
    pub async fn ensure_stable(&self, table: &str) -> TaosResult<()> {
        validate_stable_ident(table)?;
        let sql = format!(
            "CREATE STABLE IF NOT EXISTS `{table}` (\
               ts TIMESTAMP, bid NCHAR(64), ask NCHAR(64)\
             ) TAGS (symbol NCHAR(128))"
        );
        let result = self.exec(&sql).await?;
        if result.code != 0 {
            return Err(TaosError::from_taos_code(result.code, "ensure_stable 失败"));
        }
        self.verify_decimal_schema(table).await
    }

    /// 校验 `bid` / `ask` 必须为 `NCHAR(64+)`，拒绝 DOUBLE 精度降级。
    pub(in crate::client) async fn verify_decimal_schema(&self, table: &str) -> TaosResult<()> {
        validate_stable_ident(table)?;
        let result = self.exec(&format!("DESCRIBE `{table}`")).await?;
        validate_decimal_schema(&result)
    }
}

impl TaosPool {
    /// 池级 SQL 入口：字节上限 + 背压 + 计数。
    pub(super) async fn exec_sql_raw(
        &self,
        sql: &str,
        target: SqlTarget,
    ) -> TaosResult<TaosExecResult> {
        if sql.len() > self.inner.config.batch_max_bytes {
            self.inner.metrics.inc_sql_err();
            return Err(TaosError::Invalid(format!(
                "SQL 请求超过 batch_max_bytes={} 字节",
                self.inner.config.batch_max_bytes
            )));
        }
        self.inner.metrics.add_sql_bytes(sql.len());
        let _guard = self.acquire().await?;
        match self.exec_sql_raw_inner(sql, target).await {
            Ok(result) => {
                self.inner.metrics.inc_sql_ok();
                Ok(result)
            }
            Err(error) => {
                self.inner.metrics.inc_sql_err();
                Err(error)
            }
        }
    }

    /// 单次 REST 请求（已持有 in-flight 许可）。
    async fn exec_sql_raw_inner(&self, sql: &str, target: SqlTarget) -> TaosResult<TaosExecResult> {
        let config = &self.inner.config;
        let url = match target {
            SqlTarget::Database => config.rest_sql_db_url(),
            SqlTarget::Server => config.rest_sql_url(),
        };

        debug!(target: "taosx", database = %config.database, "taos rest sql");

        let response = self
            .inner
            .http
            .post(&url)
            .basic_auth(&config.user, Some(&config.password))
            .header(reqwest::header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(sql.to_owned())
            .send()
            .await
            .map_err(|error| {
                if error.is_timeout() {
                    TaosError::Timeout(format!("请求超时: {error}"))
                } else {
                    TaosError::Connection(format!("请求失败: {error}"))
                }
            })?;

        let status = response.status();
        let text = read_response_limited(response, config.max_response_bytes).await?;
        self.inner.metrics.add_response_bytes(text.len());

        if !status.is_success() {
            // 标准 §4：响应正文可能夹带凭据或 SQL 片段，一律不入错误消息
            //（错误会向上传播进调用方日志/UI，泄露面不可控）。诊断信息改走
            // debug 日志通道（默认关闭、运维显式 opt-in），截断至 256 字符
            // 限制日志侧泄露面（R-SEC-006 / R-OBS-003）。
            debug!(
                target: "taosx",
                status = status.as_u16(),
                body = %truncate(&text, 256),
                "非成功 HTTP 响应正文（仅诊断，不入错误消息）"
            );
            return Err(TaosError::from_http_status(
                status.as_u16(),
                "响应正文已省略",
            ));
        }

        let result = parse_taos_json(&text)?;
        if result.rows.len() > config.max_query_rows {
            return Err(TaosError::Unavailable(format!(
                "SQL 结果超过 max_query_rows={}",
                config.max_query_rows
            )));
        }
        Ok(result)
    }
}
