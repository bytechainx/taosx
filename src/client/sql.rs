//! SQL 构造与安全校验。
//!
//! 自 `client.rs` 拆出（生产段超 800 行的拆分）；`build_insert_sql_chunks` 仍由门面
//! 以 `pub use` 重导出，外部路径不变。

use std::fmt::Write as _;

use crate::config::{TsPrecision, HARD_MAX_BATCH_BYTES, HARD_MAX_BATCH_ROWS, MAX_IDENT_BYTES};
use crate::error::{TaosError, TaosResult};
use crate::point::{TaosMetricPoint, TaosPoint};

/// 多子表 INSERT 前缀。
pub(super) const INSERT_PREFIX: &str = "INSERT INTO ";

/// 超级表名最大 UTF-8 字节数。
pub(super) const MAX_STABLE_NAME_BYTES: usize = 94;

/// tag 值最大 UTF-8 字节数（十六进制编码后进入子表名）。
pub(super) const MAX_SYMBOL_BYTES: usize = 48;

/// 构建分块 INSERT SQL（纯函数；由调用方驱动 chunk 尺寸）。
///
/// 每个 chunk 生成一条多子表 `INSERT INTO ... USING ... TAGS (...) VALUES (...)`：
///
/// - `table` 必须是合法标识符（字母/下划线开头、≤94 字节），否则返回
///   [`TaosError::Invalid`]；
/// - 子表名由 `table` + tag 值的十六进制编码构成，tag 值不直接进入标识符；
/// - 字符串字面量按 `TDengine` 规则转义（`\` → `\\`、`'` → `\'`、NUL → `\0`）；
/// - 时间戳按 `precision` 换算，**未对齐目标精度时 fail-closed**，不静默截断。
///
/// `max_rows` 必须在 `1..=HARD_MAX_BATCH_ROWS` 且单行不得超过 [`HARD_MAX_BATCH_BYTES`]。
///
/// # Errors
///
/// 超级表名非法、`max_rows` 越界、tag 超长、时间戳未对齐目标精度或单行超字节上限时返回 [`TaosError::Invalid`]。
pub fn build_insert_sql_chunks(
    table: &str,
    points: &[TaosPoint],
    precision: TsPrecision,
    max_rows: usize,
) -> TaosResult<Vec<String>> {
    Ok(build_insert_sql_chunks_with_limits(
        table,
        points,
        precision,
        max_rows,
        HARD_MAX_BATCH_BYTES,
    )?
    .into_iter()
    .map(|(sql, _rows)| sql)
    .collect())
}

/// 单个 SQL chunk 及其行数。
pub(super) type SqlChunk = (String, usize);

/// 带字节上限的分块构造；返回 `(sql, 行数)` 以支持精确的部分成功报告。
pub(super) fn build_insert_sql_chunks_with_limits(
    table: &str,
    points: &[TaosPoint],
    precision: TsPrecision,
    max_rows: usize,
    max_bytes: usize,
) -> TaosResult<Vec<SqlChunk>> {
    validate_stable_ident(table)?;
    if max_rows == 0 || max_rows > HARD_MAX_BATCH_ROWS {
        return Err(TaosError::Invalid(format!(
            "max_rows 必须为 1..={HARD_MAX_BATCH_ROWS}"
        )));
    }
    if max_bytes < INSERT_PREFIX.len() || max_bytes > HARD_MAX_BATCH_BYTES {
        return Err(TaosError::Invalid(format!(
            "max_bytes 必须为 {}..={HARD_MAX_BATCH_BYTES}",
            INSERT_PREFIX.len()
        )));
    }
    if points.is_empty() {
        return Ok(Vec::new());
    }

    let mut chunks = Vec::new();
    let mut sql = String::from(INSERT_PREFIX);
    let mut rows = 0usize;
    for point in points {
        let subtable = subtable_name(table, &point.tag_value)?;
        let tag = escape_str(&point.tag_value);
        let timestamp = encode_timestamp(point.timestamp_ns, precision)?;
        let first = escape_str(&point.values[0]);
        let second = escape_str(&point.values[1]);
        let row = format!(
            "`{subtable}` USING `{table}` TAGS ('{tag}') VALUES ({timestamp},'{first}','{second}')"
        );
        let separator = usize::from(rows > 0);
        let next_len = sql
            .len()
            .checked_add(separator)
            .and_then(|length| length.checked_add(row.len()))
            .ok_or_else(|| TaosError::Invalid("批量 SQL 字节数溢出".to_owned()))?;
        if rows > 0 && (rows >= max_rows || next_len > max_bytes) {
            chunks.push((sql, rows));
            sql = String::from(INSERT_PREFIX);
            rows = 0;
        }
        let row_len = INSERT_PREFIX
            .len()
            .checked_add(row.len())
            .ok_or_else(|| TaosError::Invalid("单行 SQL 字节数溢出".to_owned()))?;
        if row_len > max_bytes {
            return Err(TaosError::Invalid(format!(
                "单行 SQL 超过 batch_max_bytes={max_bytes}"
            )));
        }
        if rows > 0 {
            sql.push(' ');
        }
        sql.push_str(&row);
        rows += 1;
    }
    if rows > 0 {
        chunks.push((sql, rows));
    }
    Ok(chunks)
}

/// 供流式 API 使用：分块提示必须 ≥ 1。
pub(crate) fn validate_chunk_hint(chunk_hint: usize) -> TaosResult<()> {
    if chunk_hint == 0 {
        return Err(TaosError::Invalid("chunk_hint 必须 ≥ 1".to_owned()));
    }
    Ok(())
}

/// 子表名：`{stable}_s{tag 值十六进制}`（tag 值不直接进入标识符）。
pub(super) fn subtable_name(stable: &str, tag_value: &str) -> TaosResult<String> {
    validate_stable_ident(stable)?;
    if tag_value.len() > MAX_SYMBOL_BYTES {
        return Err(TaosError::Invalid(format!(
            "tag 值超过 {MAX_SYMBOL_BYTES} UTF-8 字节"
        )));
    }
    let mut encoded = String::with_capacity(tag_value.len().saturating_mul(2));
    for byte in tag_value.as_bytes() {
        write!(&mut encoded, "{byte:02x}")
            .map_err(|_| TaosError::Invalid("tag 子表编码失败".to_owned()))?;
    }
    let name = format!("{stable}_s{encoded}");
    validate_ident(&name)?;
    Ok(name)
}

/// 超级表名校验（合法标识符且 ≤ [`MAX_STABLE_NAME_BYTES`] 字节）。
pub(super) fn validate_stable_ident(name: &str) -> TaosResult<()> {
    validate_ident(name)?;
    if name.len() > MAX_STABLE_NAME_BYTES {
        return Err(TaosError::Invalid(format!(
            "stable 名称超过 {MAX_STABLE_NAME_BYTES} 字节"
        )));
    }
    Ok(())
}

/// SQL 标识符白名单校验（防注入）。
pub(super) fn validate_ident(name: &str) -> TaosResult<()> {
    if name.is_empty() || name.len() > MAX_IDENT_BYTES {
        return Err(TaosError::Invalid("非法标识符长度".to_owned()));
    }
    let mut characters = name.chars();
    let Some(first) = characters.next() else {
        return Err(TaosError::Invalid("空标识符".to_owned()));
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(TaosError::Invalid("标识符须以字母或下划线开头".to_owned()));
    }
    if !characters.all(|character| character.is_ascii_alphanumeric() || character == '_') {
        return Err(TaosError::Invalid("标识符含非法字符".to_owned()));
    }
    Ok(())
}

/// SQL 字符串字面量转义（`\` → `\\`，`'` → `\'`，NUL → `\0`）。
///
/// NUL 转义属**防御性加固**：`TDengine` C 层解析器对字面量中 NUL 字节的
/// strlen 截断行为未经证实（见对抗审查报告 §4.1 裁决），此处主动消除
/// NUL 进入 SQL 文本的可能，避免截断导致的语义漂移。
///
/// `pub(super)`（=`pub(in crate::client)`）：与 `validate_ident` 对称，对 `client`
/// 子树（含 `pool`）可见，不构成公开 API 面（R-API-001）。
pub(super) fn escape_str(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\'', "\\'")
        .replace('\0', "\\0")
}

/// 纳秒时间戳 → 目标精度数值；不允许静默精度损失。
pub(super) fn encode_timestamp(timestamp_ns: i64, precision: TsPrecision) -> TaosResult<i64> {
    let stored = precision.from_nanos(timestamp_ns);
    if precision.try_to_nanos(stored)? != timestamp_ns {
        return Err(TaosError::Invalid(format!(
            "时间戳 {timestamp_ns} ns 无法无损表示为 {} 精度（请对齐精度或改用 ns 库）",
            precision.as_str()
        )));
    }
    Ok(stored)
}

/// 构造通用运行时运维指标超级表的建表 SQL（`CREATE STABLE IF NOT EXISTS`）。
///
/// 仅用于通用运行时监控指标，与行情 [`crate::TaosPool::ensure_stable`] 路径隔离，
/// 不涉及 `macro_data` 行情或观测数据。
///
/// # Errors
///
/// `supertable` 非合法超级表标识符时返回 [`TaosError::Invalid`]。
pub fn create_runtime_metrics_stable_sql(supertable: &str) -> TaosResult<String> {
    validate_stable_ident(supertable)?;
    Ok(format!(
        "CREATE STABLE IF NOT EXISTS `{supertable}` (\
           ts TIMESTAMP, metric_name NCHAR(128), metric_value DOUBLE, labels_json NCHAR(1024)\
         ) TAGS (component NCHAR(64), source_id NCHAR(64))"
    ))
}

/// 构造单条通用运行时运维指标写入 SQL（纯函数，含严格标识符校验、有限值检查与 SQL 转义）。
///
/// 仅用于通用运行时监控指标，不改变 [`TaosPoint`] 或 [`crate::WriteBatcher`] 行情写入路径。
///
/// # Errors
///
/// 超级表/子表标识符非法、`metric_name` 为空或 `value` 非有限浮点数时返回 [`TaosError::Invalid`]。
pub fn format_metric_insert_sql(point: &TaosMetricPoint) -> TaosResult<String> {
    validate_stable_ident(&point.supertable)?;
    validate_ident(&point.subtable)?;
    if point.metric_name.trim().is_empty() {
        return Err(TaosError::Invalid("metric_name 不能为空".to_owned()));
    }
    if !point.value.is_finite() {
        return Err(TaosError::Invalid(
            "metric value 必须为有限浮点数（禁止 NaN/Inf）".to_owned(),
        ));
    }
    let normalized_value = if point.value == 0.0 { 0.0 } else { point.value };
    let component = escape_metric_literal(&point.component);
    let source_id = escape_metric_literal(&point.source_id);
    let metric_name = escape_metric_literal(&point.metric_name);
    let labels_json = escape_metric_literal(&point.labels_json);
    Ok(format!(
        "INSERT INTO `{}` USING `{}` TAGS ('{}', '{}') VALUES ({}, '{}', {}, '{}')",
        point.subtable,
        point.supertable,
        component,
        source_id,
        point.ts_ms,
        metric_name,
        normalized_value,
        labels_json,
    ))
}

/// 对通用运维指标字符串字面量做严格 SQL 转义（`\`、`'`、NUL、换行、制表及其他控制字符）。
fn escape_metric_literal(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '\'' => escaped.push_str("\\'"),
            '\0' => escaped.push_str("\\0"),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            c if c.is_control() => {
                // 其余 ASCII/Unicode 控制字符统一转为十六进制转义序列，避免原始控制符进入 SQL。
                let _ = write!(&mut escaped, "\\x{:02x}", u32::from(c));
            }
            c => escaped.push(c),
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::{
        create_runtime_metrics_stable_sql, escape_str, format_metric_insert_sql,
        MAX_STABLE_NAME_BYTES,
    };
    use crate::config::MAX_IDENT_BYTES;
    use crate::error::TaosError;
    use crate::point::TaosMetricPoint;

    fn sample_metric() -> TaosMetricPoint {
        TaosMetricPoint {
            ts_ms: 1_700_000_000_123,
            supertable: "runtime_metrics".to_owned(),
            subtable: "runtime_metrics_worker_1".to_owned(),
            metric_name: "queue_depth".to_owned(),
            value: 12.5,
            labels_json: r#"{"region":"cn"}"#.to_owned(),
            component: "worker".to_owned(),
            source_id: "src_1".to_owned(),
        }
    }

    #[test]
    fn plain_text_passes_through() {
        assert_eq!(escape_str("test"), "test");
    }

    #[test]
    fn single_quote_is_escaped() {
        assert_eq!(escape_str("it's"), "it\\'s");
    }

    #[test]
    fn backslash_is_escaped() {
        assert_eq!(escape_str("a\\b"), "a\\\\b");
    }

    /// P2-6：NUL 字节必须转义为 `\0` 两字符序列（防御性加固）。
    #[test]
    fn nul_byte_is_escaped() {
        assert_eq!(escape_str("a\0b"), "a\\0b");
        assert_eq!(escape_str("\0"), "\\0");
        assert_eq!(escape_str("\0'\\"), "\\0\\'\\\\");
    }

    #[test]
    fn metric_insert_sql_escapes_quotes_backslashes_and_control_chars() {
        let mut metric = sample_metric();
        metric.metric_name = "lat'ency\\ms\n\r\t\0\x07".to_owned();
        metric.labels_json = "{\"msg\":\"a'b\\\\c\\n\x1b\"}".to_owned();
        metric.component = "comp'\\1\n".to_owned();
        metric.source_id = "src\r\t\0id".to_owned();
        metric.value = -0.0;

        let sql = format_metric_insert_sql(&metric).expect("合法指标必须成功格式化");
        assert!(
            !sql.chars().any(char::is_control),
            "生成的 SQL 不得包含任何原始控制字符: {sql}"
        );
        assert!(sql.contains("INSERT INTO `runtime_metrics_worker_1` USING `runtime_metrics`"));
        assert!(
            sql.contains(r"TAGS ('comp\'\\1\n', 'src\r\t\0id')"),
            "{sql}"
        );
        assert!(
            sql.contains(r"VALUES (1700000000123, 'lat\'ency\\ms\n\r\t\0\x07', 0, "),
            "{sql}"
        );
        assert!(sql.contains(r"\x1b"), "{sql}");
    }

    #[test]
    fn metric_insert_sql_rejects_nan_inf_and_empty_name() {
        for bad_value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut metric = sample_metric();
            metric.value = bad_value;
            let err = format_metric_insert_sql(&metric).expect_err("NaN/Inf 必须拒绝");
            assert!(matches!(err, TaosError::Invalid(_)), "{err:?}");
        }

        let mut empty_name = sample_metric();
        empty_name.metric_name = "   ".to_owned();
        let err = format_metric_insert_sql(&empty_name).expect_err("空 metric_name 必须拒绝");
        assert!(matches!(err, TaosError::Invalid(_)));
    }

    #[test]
    fn metric_sql_validates_supertable_and_subtable_identifiers() {
        for bad in [
            "",
            "1bad",
            "db.table",
            "bad-name",
            "a; DROP TABLE x",
            &"a".repeat(MAX_STABLE_NAME_BYTES + 1),
        ] {
            let mut metric = sample_metric();
            metric.supertable = bad.to_owned();
            assert!(
                matches!(
                    format_metric_insert_sql(&metric),
                    Err(TaosError::Invalid(_))
                ),
                "非法 supertable 必须拒绝: {bad}"
            );
            assert!(
                matches!(
                    create_runtime_metrics_stable_sql(bad),
                    Err(TaosError::Invalid(_))
                ),
                "建表 SQL 非法 supertable 必须拒绝: {bad}"
            );
        }

        for bad in [
            "",
            "1sub",
            "db.sub",
            "sub-name",
            "sub;drop",
            &"b".repeat(MAX_IDENT_BYTES + 1),
        ] {
            let mut metric = sample_metric();
            metric.subtable = bad.to_owned();
            assert!(
                matches!(
                    format_metric_insert_sql(&metric),
                    Err(TaosError::Invalid(_))
                ),
                "非法 subtable 必须拒绝: {bad}"
            );
        }

        let stable_sql = create_runtime_metrics_stable_sql("runtime_metrics")
            .expect("合法 supertable 建表 SQL 必须成功");
        assert!(stable_sql.starts_with("CREATE STABLE IF NOT EXISTS `runtime_metrics`"));
        assert!(stable_sql.contains("metric_value DOUBLE"));
        assert!(stable_sql.contains("TAGS (component NCHAR(64), source_id NCHAR(64))"));
    }
}
