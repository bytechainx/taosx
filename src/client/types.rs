//! `TDengine` 客户端的公共数据类型。
//!
//! 自 `client.rs` 拆出（生产段超 800 行的拆分）；公共路径由门面的 `pub use` 保持不变。

use crate::config::TsPrecision;
use crate::error::{TaosError, TaosResult};
use crate::metrics::TaosMetricsSnapshot;
use crate::point::TaosPoint;

/// REST 执行结果（精简）。
#[derive(Debug, Clone)]
pub struct TaosExecResult {
    /// 驱动 code（0 = 成功）。
    pub code: i32,
    /// 行数据（字符串化单元格）。
    pub rows: Vec<Vec<String>>,
    /// 列名（若响应携带 `column_meta`）。
    pub columns: Vec<String>,
    /// 受影响行数（写路径可能有）。
    pub affected_rows: Option<i64>,
}

/// REST 执行结果（严格保留 SQL `NULL` 语义）。
///
/// 与 [`TaosExecResult`] 相比，单元格保留 `Option<String>`：`Value::Null` 映射为
/// `None`，空字符串 `""` 映射为 `Some(String::new())`，禁止把 SQL `NULL` 压平为空串。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaosNullableExecResult {
    /// 驱动 code（0 = 成功）。
    pub code: i32,
    /// 行数据（`None` 表示 SQL `NULL`，`Some("")` 表示空字符串）。
    pub rows: Vec<Vec<Option<String>>>,
    /// 列名（若响应携带 `column_meta`）。
    pub columns: Vec<String>,
    /// 受影响行数（写路径可能有）。
    pub affected_rows: Option<i64>,
}

/// 池运行时快照。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaosPoolStats {
    /// 正在执行的请求数。
    pub in_flight: usize,
    /// 是否已关闭。
    pub closed: bool,
}

/// 健康检查结果（有 deadline 的轻量 SQL + 本地状态）。
///
/// - `ready == true`：池未关闭且 `SELECT SERVER_VERSION()` 成功，并带回生效精度。
/// - `ready == false`：本地已关闭或远端不可达；**不**用 `Err` 表示「未就绪」，
///   便于编排探针区分「依赖暂不可用」与「探针实现错误」。
/// - 配置精度与探测精度冲突只在 `connect` 时 fail-closed；本探针只报告当前生效精度。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaosHealth {
    /// 是否可服务写查。
    pub ready: bool,
    /// 当前生效时间精度。
    pub precision: TsPrecision,
    /// 服务端版本字符串（若可得）。
    pub server_version: Option<String>,
    /// 池瞬时统计。
    pub stats: TaosPoolStats,
    /// 操作计数快照。
    pub metrics: TaosMetricsSnapshot,
    /// 中文简短说明（不含凭据）。
    pub detail: String,
}

impl TaosHealth {
    /// 编排探针用：仅看 `ready`。
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.ready
    }
}

/// 批量写入结果报告（行数与 chunk 计数）。
///
/// - 全部成功：`failed == 0` 且 `accepted == 请求行数`。
/// - 中途失败：通过 [`BatchWritePartialError`] 带回**已成功提交**的 `accepted`
///   与未提交的 `failed`；**不**自动重试（非幂等写重试为 NO-GO）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BatchWriteReport {
    /// 已成功提交的行数。
    pub accepted: usize,
    /// 未提交行数（含失败 chunk 及其后未尝试行）。
    pub failed: usize,
    /// 成功 chunk 数。
    pub chunks_ok: usize,
    /// 计划 chunk 总数。
    pub chunks_total: usize,
}

impl BatchWriteReport {
    /// 是否整批完成且无失败行。
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.failed == 0 && self.chunks_ok == self.chunks_total
    }
}

/// 批量写入部分成功错误：结构化报告与根因一并返回。
#[derive(Debug)]
pub struct BatchWritePartialError {
    /// 失败瞬间的可定位报告。
    pub report: BatchWriteReport,
    /// 驱动/传输错误。
    pub source: TaosError,
}

impl std::fmt::Display for BatchWritePartialError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "write_batch 部分成功 accepted={} failed={} chunks_ok={}/{}: {}",
            self.report.accepted,
            self.report.failed,
            self.report.chunks_ok,
            self.report.chunks_total,
            self.source
        )
    }
}

impl std::error::Error for BatchWritePartialError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

impl From<BatchWritePartialError> for TaosError {
    fn from(value: BatchWritePartialError) -> Self {
        let message = value.to_string();
        value.source.with_message(message)
    }
}

/// 单表区间批量读请求。
///
/// 语义与 [`crate::TaosPool::query_series`] 的单次调用一致：`start_ns` / `end_ns`
/// 为纳秒闭区间，表不存在返回空集。批量入口只改变调度方式（多请求合并下发、
/// 由池 `max_in_flight` 统一限流），不改变单请求的读语义。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesQuery {
    /// 目标表名（稳定表名或子表名，走标识符白名单校验）。
    pub table: String,
    /// 区间起点（纳秒，闭区间）。
    pub start_ns: i64,
    /// 区间终点（纳秒，闭区间）。
    pub end_ns: i64,
}

impl SeriesQuery {
    /// 构造单表区间读请求。
    #[must_use]
    pub fn new(table: impl Into<String>, start_ns: i64, end_ns: i64) -> Self {
        Self {
            table: table.into(),
            start_ns,
            end_ns,
        }
    }
}

/// 批量读的单项结果。
///
/// 与请求顺序一一对应：`table` 回显请求表名，`result` 承载该表的独立成败——
/// 单表失败不拖垮同批其他表（对齐「批量读按项隔离」语义）。
#[derive(Debug)]
pub struct SeriesQueryOutcome {
    /// 请求表名回显。
    pub table: String,
    /// 该表的查询结果（`Ok` 为按 `ts` 升序的技术行）。
    pub result: TaosResult<Vec<TaosPoint>>,
}

/// 超级表批量读的单个子表分组。
///
/// `table` 为 `TBNAME` 返回的子表名；`points` 为该子表在查询区间内按 `ts`
/// 升序的技术行。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StableSeriesGroup {
    /// 子表名（`TBNAME`）。
    pub table: String,
    /// 该子表的技术行（`ts` 升序）。
    pub points: Vec<TaosPoint>,
}
