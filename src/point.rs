//! `TDengine` 写入点 DTO 与建表/查询所需的最小技术行表示。

/// `TDengine` 写入点。
///
/// 该类型只描述当前物理表协议：一个纳秒时间戳、一个 tag 值（写入 `symbol`
/// tag）和两个 `NCHAR` 单元格（第 0、1 项分别写入 `bid`、`ask` 列）。列名仅为
/// 存量表兼容约束，不赋予 DTO 业务语义。
///
/// 时间戳始终以纳秒表示，写入时按数据库精度换算；未对齐目标精度的时间戳会在
/// [`crate::build_insert_sql_chunks`] 处 fail-closed，不会被静默截断。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaosPoint {
    /// 纳秒 epoch；写入时按数据库精度换算。
    pub timestamp_ns: i64,
    /// 写入 `symbol` tag 的原始技术标签值。
    pub tag_value: String,
    /// 写入两个 `NCHAR(64)` 数据列的原始文本值。
    pub values: [String; 2],
}

impl TaosPoint {
    /// 构造一个技术写入点。
    #[must_use]
    pub fn new(
        tag_value: impl Into<String>,
        timestamp_ns: i64,
        first_value: impl Into<String>,
        second_value: impl Into<String>,
    ) -> Self {
        Self {
            timestamp_ns,
            tag_value: tag_value.into(),
            values: [first_value.into(), second_value.into()],
        }
    }
}

/// 通用运行时运维指标写入点（与行情 [`TaosPoint`] 及 [`crate::WriteBatcher`] 完全隔离）。
///
/// 仅用于通用运行时监控指标（不涉及 `macro_data` 行情或观测数据写入）；
/// SQL 构造见 [`crate::format_metric_insert_sql`]。
#[derive(Debug, Clone, PartialEq)]
pub struct TaosMetricPoint {
    /// 毫秒级 epoch 时间戳。
    pub ts_ms: i64,
    /// 目标超级表名（须通过标识符白名单校验）。
    pub supertable: String,
    /// 目标子表名（须通过标识符白名单校验）。
    pub subtable: String,
    /// 指标名称（非空）。
    pub metric_name: String,
    /// 指标数值（须为有限 `f64`，拒绝 `NaN` / `Inf`）。
    pub value: f64,
    /// JSON 编码标签字符串（写入前执行 SQL 字面量转义）。
    pub labels_json: String,
    /// 组件名（TAG）。
    pub component: String,
    /// 数据源或实例标识（TAG）。
    pub source_id: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constructor_preserves_protocol_cells() {
        let point = TaosPoint::new("series-a", 42, "1.2300", "4.5600");
        assert_eq!(point.timestamp_ns, 42);
        assert_eq!(point.tag_value, "series-a");
        assert_eq!(point.values, ["1.2300", "4.5600"]);
    }

    #[test]
    fn constructor_accepts_owned_and_borrowed() {
        let owned = TaosPoint::new(
            String::from("A"),
            1,
            String::from("0.1"),
            String::from("0.2"),
        );
        let borrowed = TaosPoint::new("A", 1, "0.1", "0.2");
        assert_eq!(owned, borrowed);
    }

    #[test]
    fn metric_point_keeps_runtime_fields() {
        let metric = TaosMetricPoint {
            ts_ms: 1_700_000_000_000,
            supertable: "runtime_metrics".to_owned(),
            subtable: "runtime_metrics_ingest".to_owned(),
            metric_name: "ingest_latency_ms".to_owned(),
            value: 12.5,
            labels_json: r#"{"env":"prod"}"#.to_owned(),
            component: "ingest".to_owned(),
            source_id: "node_1".to_owned(),
        };
        assert_eq!(metric.ts_ms, 1_700_000_000_000);
        assert_eq!(metric.supertable, "runtime_metrics");
        assert_eq!(metric.subtable, "runtime_metrics_ingest");
        assert_eq!(metric.metric_name, "ingest_latency_ms");
        assert_eq!(metric.value.to_bits(), 12.5_f64.to_bits());
        assert_eq!(metric.labels_json, r#"{"env":"prod"}"#);
        assert_eq!(metric.component, "ingest");
        assert_eq!(metric.source_id, "node_1");
    }
}
