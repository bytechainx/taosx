//! AIDD 对抗 / 边界用例（特性 002）。
//!
//! 候选由 AI 生成，逐条人工复核后仅保留「结论=保留」项；丢弃项登记于 PR 描述。
//!
//! // AIDD: 超级表名 94/95 字节边界 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §2 标识符限长 | 结论=保留
//! // AIDD: tag 值 48/49 字节边界 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §2 tag 限长与子表编码 | 结论=保留
//! // AIDD: tag 值十六进制编码的碰撞抵抗 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §2 子表名不直接携带 tag | 结论=保留
//! // AIDD: 未对齐时间戳与饱和运算 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §2 禁止浮点与静默精度损失 | 结论=保留
//! // AIDD: 硬上限取等与越界 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §3 越界 fail-fast | 结论=保留
//! // AIDD: TDengine 错误码 896 / 0x2603 / 9826 / 0 / -1 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §3 重试仅针对瞬时错误 | 结论=保留
//! // AIDD: 库名标识符 192/193 字节边界 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §2 标识符白名单含限长（库名 / 超级表名） | 结论=保留
//! // AIDD: 非 2xx 响应体夹带凭据 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §4 错误消息不回显凭据 | 结论=保留
//! // AIDD: 2xx 但正文非法 JSON 且夹带凭据 | 来源=AI | 复核=ZoneCNH/2026-09-22 | 依据=标准.md §4 错误消息不回显凭据 | 结论=保留
//! // AIDD: AIDD-10 批量区间读项级失败与池关闭交错 | 来源=AI | 复核=ZoneCNH/2026-12-05 | 依据=标准.md §3 与 TaosPool::close 排空契约 | 结论=保留
//! // AIDD: AIDD-11 超级表查询结果行数取等与越界 | 来源=AI | 复核=ZoneCNH/2026-12-05 | 依据=标准.md §3 与 query_stable_series 行数上限契约 | 结论=保留
//! // AIDD: AIDD-12 批处理请求取消与关闭交错 | 来源=AI | 复核=ZoneCNH/2026-12-05 | 依据=标准.md §3 与 ReadBatcher::query、ReadBatcher::close 契约 | 结论=保留

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]
#![expect(
    clippy::doc_markdown,
    reason = "文件头含机器解析的 AIDD 元数据行，需保持原文不插入反引号"
)]

use std::time::Duration;

use taosx::{
    build_insert_sql_chunks, TaosConfig, TaosError, TaosPoint, TaosPool, TsPrecision,
    HARD_MAX_BATCH_ROWS, HARD_MAX_CLOSE_TIMEOUT,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// 边界：超级表名恰好 94 字节放行、95 字节拒绝（限长为下界闭、上界闭）。
#[test]
fn stable_name_length_boundary() {
    let at_limit = "a".repeat(94);
    assert!(
        build_insert_sql_chunks(&at_limit, &[], TsPrecision::Ns, 1)
            .expect("94 字节应通过白名单")
            .is_empty(),
        "空点集应产出空分块而非错误"
    );

    let over_limit = "a".repeat(95);
    let error =
        build_insert_sql_chunks(&over_limit, &[], TsPrecision::Ns, 1).expect_err("95 字节必须拒绝");
    assert!(matches!(error, TaosError::Invalid(_)), "{error:?}");
}

/// 边界：tag 值恰好 48 字节放行、49 字节拒绝（十六进制编码前按原始字节计长）。
#[test]
fn tag_value_length_boundary() {
    let at_limit = "B".repeat(48);
    let chunks = build_insert_sql_chunks(
        "ticks",
        &[TaosPoint::new(at_limit, 1, "1.0", "1.1")],
        TsPrecision::Ns,
        1,
    )
    .expect("48 字节 tag 应通过");
    assert_eq!(chunks.len(), 1);

    let over_limit = "B".repeat(49);
    let error = build_insert_sql_chunks(
        "ticks",
        &[TaosPoint::new(over_limit, 1, "1.0", "1.1")],
        TsPrecision::Ns,
        1,
    )
    .expect_err("49 字节 tag 必须拒绝");
    assert!(matches!(error, TaosError::Invalid(_)), "{error:?}");
}

/// 边界：不同 tag 值必须映射到不同子表，且子表名不携带原始 tag 字符。
#[test]
fn tag_hex_encoding_is_collision_resistant() {
    let subtable_of = |tag: &str| {
        let sql = build_insert_sql_chunks(
            "ticks",
            &[TaosPoint::new(tag, 1, "1.0", "1.1")],
            TsPrecision::Ns,
            1,
        )
        .expect("分块")
        .remove(0);
        sql.split('`').nth(1).expect("子表名带反引号").to_owned()
    };

    let slash = subtable_of("BTC/USDT");
    let underscore = subtable_of("BTC_USDT");
    assert_ne!(slash, underscore, "分隔符不同不得映射到同一子表");
    for name in [&slash, &underscore] {
        assert!(name.starts_with("ticks_s"), "{name}");
        assert!(
            name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
            "子表名不得携带原始 tag 字符: {name}"
        );
    }
}

/// 边界：未对齐目标精度的时间戳 fail-closed；极值换算走饱和运算、不 panic。
#[test]
fn timestamp_alignment_and_saturation() {
    let unaligned = TaosPoint::new("A", 1_500, "0", "0");
    let error = build_insert_sql_chunks("ticks", &[unaligned], TsPrecision::Us, 1)
        .expect_err("1500 ns 无法无损表示为 us，必须拒绝");
    assert!(matches!(error, TaosError::Invalid(_)), "{error:?}");
    assert!(error.to_string().contains("精度"), "{error}");

    let aligned = TaosPoint::new("A", 1_500_000, "0", "0");
    let sql = build_insert_sql_chunks("ticks", &[aligned], TsPrecision::Us, 1)
        .expect("1500 us 对齐应通过")
        .remove(0);
    assert!(sql.contains("VALUES (1500,"), "{sql}");

    assert_eq!(TsPrecision::Ms.to_nanos(i64::MAX), i64::MAX, "饱和不溢出");
    assert_eq!(TsPrecision::Us.to_nanos(i64::MIN), i64::MIN, "饱和不溢出");
    assert_eq!(TsPrecision::Ms.from_nanos(i64::MIN), i64::MIN / 1_000_000);
}

/// 边界：硬上限取等放行、越界拒绝；分块行数为 0 一律拒绝。
#[test]
fn hard_limit_boundaries() {
    let at_limit = TaosConfig {
        close_timeout: HARD_MAX_CLOSE_TIMEOUT,
        ..TaosConfig::default()
    };
    at_limit.validate().expect("close_timeout 取等应放行");

    let over = TaosConfig {
        close_timeout: HARD_MAX_CLOSE_TIMEOUT + std::time::Duration::from_millis(1),
        ..TaosConfig::default()
    };
    let error = over.validate().expect_err("超过硬上限必须拒绝");
    assert!(matches!(error, TaosError::Config(_)), "{error:?}");

    let points = [TaosPoint::new("A", 1, "0", "0")];
    let error = build_insert_sql_chunks("ticks", &points, TsPrecision::Ns, HARD_MAX_BATCH_ROWS + 1)
        .expect_err("max_rows 越界必须拒绝");
    assert!(matches!(error, TaosError::Invalid(_)), "{error:?}");
    let error = build_insert_sql_chunks("ticks", &points, TsPrecision::Ns, 0)
        .expect_err("max_rows = 0 必须拒绝");
    assert!(matches!(error, TaosError::Invalid(_)), "{error:?}");

    // 离线背压池在越界配置下同样 fail-closed。
    let error = TaosPool::new(TaosConfig {
        max_in_flight: 0,
        ..TaosConfig::default()
    })
    .expect_err("max_in_flight = 0 必须拒绝");
    assert!(matches!(error, TaosError::Config(_)), "{error:?}");
}

/// 边界：库名标识符恰好 192 字节放行、193 字节拒绝（与子表名共用同一限长）。
#[test]
fn database_ident_length_boundary() {
    let at_limit = TaosConfig {
        database: "d".repeat(192),
        ..TaosConfig::default()
    };
    at_limit.validate().expect("192 字节库名应通过白名单");

    let over_limit = TaosConfig {
        database: "d".repeat(193),
        ..TaosConfig::default()
    };
    let error = over_limit
        .validate()
        .expect_err("193 字节库名必须 fail-closed 拒绝");
    assert!(matches!(error, TaosError::Config(_)), "{error:?}");

    // 空库名表示「不指定库」，仍应放行（走无库路径的 REST 端点）。
    TaosConfig {
        database: String::new(),
        ..TaosConfig::default()
    }
    .validate()
    .expect("空库名表示未指定，必须放行");
}

/// 边界：TDengine 错误码分类的极值与非正数输入。
#[test]
fn taos_error_code_boundaries() {
    assert!(
        TaosError::from_taos_code(896, "繁忙").is_retryable(),
        "896 为唯一可重试业务码"
    );
    assert!(TaosError::from_taos_code(0x2603, "表不存在").is_not_found());
    assert!(TaosError::from_taos_code(9826, "表不存在(兼容码)").is_not_found());
    assert!(!TaosError::from_taos_code(0x2603, "表不存在").is_retryable());

    // 0 与非正数落在 Backend，且保留原始码（便于诊断，不影响可重试判定）。
    for code in [0, -1, i32::MIN] {
        let error = TaosError::from_taos_code(code, "内部错误");
        assert!(
            matches!(error, TaosError::Backend { .. }),
            "{code}: {error:?}"
        );
        assert_eq!(error.taos_code(), Some(code), "{code} 必须保留错误码");
        assert!(!error.is_retryable(), "{code} 不可重试");
    }

    // 正数非特例码归入参数错误（不可重试）。
    assert!(matches!(
        TaosError::from_taos_code(i32::MAX, "语法错误"),
        TaosError::Invalid(_)
    ));
}

/// 本地一次性 HTTP 桩：按给定状态码与正文应答一次。
async fn spawn_http_mock(status: u16, reason: &'static str, body: &'static str) -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("绑定临时端口");
    let port = listener.local_addr().expect("读取临时端口").port();
    tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut buffer = [0_u8; 4096];
            let _ = stream.read(&mut buffer).await;
            let response = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });
    port
}

/// 指向本地桩、跳过建库与精度探测的池。
fn offline_pool(port: u16) -> TaosPool {
    TaosPool::new(TaosConfig {
        port,
        database: String::new(),
        timeout: Duration::from_secs(2),
        acquire_timeout: Duration::from_secs(2),
        ..TaosConfig::default()
    })
    .expect("离线构造池")
}

/// 边界：远端响应正文夹带凭据 / SQL 时，错误消息一律不得回显正文（标准 §4）。
#[tokio::test]
async fn error_messages_never_echo_response_body() {
    const LEAKED: &str = "password=s3cr3t-from-server; SELECT secret_col FROM t";

    // (1) 非 2xx：分类由 HTTP 状态决定，正文只作诊断来源，绝不进消息。
    let port = spawn_http_mock(400, "Bad Request", LEAKED).await;
    let error = offline_pool(port)
        .exec("SELECT 1")
        .await
        .expect_err("非 2xx 必须失败");
    let message = error.to_string();
    assert!(
        !message.contains("s3cr3t-from-server"),
        "错误不得回显响应正文中的凭据: {message}"
    );
    assert!(
        !message.contains("secret_col") && !message.contains("SELECT"),
        "错误不得回显响应正文 / SQL 片段: {message}"
    );
    assert!(!error.is_retryable());

    // (2) 2xx 但正文非法 JSON：解析失败同样不得回显正文。
    let port = spawn_http_mock(200, "OK", "not-json password=s3cr3t-from-server").await;
    let error = offline_pool(port)
        .exec("SELECT 1")
        .await
        .expect_err("非法 JSON 必须失败");
    assert!(matches!(error, TaosError::Serialization(_)), "{error:?}");
    let message = error.to_string();
    assert!(
        !message.contains("s3cr3t-from-server"),
        "错误不得回显响应正文中的凭据: {message}"
    );
    assert!(
        !message.contains("not-json"),
        "错误不得回显响应正文: {message}"
    );
}

mod batch_read_boundaries {
    use super::*;
    use futures_util::poll;
    use std::sync::Arc;
    use taosx::{ReadBatcher, ReadBatcherConfig, SeriesQuery};
    use tokio::net::TcpStream;
    use tokio::time::timeout;

    const IO_DEADLINE: Duration = Duration::from_secs(10);
    const SCHEMA: &str = r#"{"code":0,"column_meta":[["field","VARCHAR",16],["type","VARCHAR",16],["length","VARCHAR",8]],"data":[["ts","TIMESTAMP","8"],["bid","NCHAR","64"],["ask","NCHAR","64"]],"rows":3}"#;
    const SERIES: &str = r#"{"code":0,"column_meta":[["ts","TIMESTAMP",8],["bid","NCHAR",64],["ask","NCHAR",64],["symbol","NCHAR",16]],"data":[[1,"1.0","1.1","BTC"]],"rows":1}"#;

    async fn listener_and_pool(
        max_in_flight: usize,
        max_query_rows: usize,
    ) -> (TcpListener, TaosPool) {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("绑定临时端口");
        let pool = TaosPool::new(TaosConfig {
            port: listener.local_addr().expect("读取临时端口").port(),
            database: String::new(),
            max_in_flight,
            max_query_rows,
            timeout: IO_DEADLINE,
            acquire_timeout: IO_DEADLINE,
            close_timeout: IO_DEADLINE,
            ..TaosConfig::default()
        })
        .expect("构造离线连接池");
        (listener, pool)
    }

    async fn accept_sql(listener: &TcpListener) -> (TcpStream, String) {
        timeout(IO_DEADLINE, async {
            let (mut stream, _) = listener.accept().await.expect("接收连接");
            let mut request = Vec::new();
            let mut chunk = [0_u8; 1024];
            loop {
                let count = stream.read(&mut chunk).await.expect("读取请求");
                assert_ne!(count, 0, "HTTP 请求未收齐");
                request.extend_from_slice(&chunk[..count]);
                let text = std::str::from_utf8(&request).expect("测试 SQL 为 ASCII");
                if let Some(header_end) = text.find("\r\n\r\n") {
                    let length = text[..header_end]
                        .lines()
                        .filter_map(|line| line.split_once(':'))
                        .find(|(name, _)| name.eq_ignore_ascii_case("Content-Length"))
                        .expect("SQL 请求包含 Content-Length")
                        .1
                        .trim()
                        .parse::<usize>()
                        .expect("解析正文长度");
                    let body = header_end + 4;
                    if request.len() >= body + length {
                        return (stream, text[body..body + length].to_owned());
                    }
                }
            }
        })
        .await
        .expect("等待本地 SQL 请求超时")
    }

    async fn reply_sql(mut stream: TcpStream, body: &str) {
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        timeout(IO_DEADLINE, stream.write_all(response.as_bytes()))
            .await
            .expect("应答超时")
            .expect("写入应答");
    }

    #[tokio::test]
    async fn aidd_10_series_batch_preserves_order_while_pool_drains() {
        let (listener, pool) = listener_and_pool(2, 3).await;
        let batch_pool = pool.clone();
        let batch = tokio::spawn(async move {
            let queries = [
                SeriesQuery::new("bad_table", 0, i64::MAX),
                SeriesQuery::new("active_table", 0, i64::MAX),
                SeriesQuery::new("queued_table", 0, i64::MAX),
            ];
            batch_pool.query_series_batch(&queries).await
        });

        let first = accept_sql(&listener).await;
        let second = accept_sql(&listener).await;
        let ((bad, bad_sql), (active, active_sql)) = if first.1.contains("bad_table") {
            (first, second)
        } else {
            (second, first)
        };
        assert_eq!(bad_sql, "DESCRIBE `bad_table`");
        assert_eq!(active_sql, "DESCRIBE `active_table`");
        assert_eq!(pool.stats().in_flight, 2);
        let mut close = std::pin::pin!(pool.close());
        assert!(poll!(&mut close).is_pending(), "有在途 SQL 时应等待排空");
        assert!(pool.stats().closed);

        reply_sql(active, SCHEMA).await;
        reply_sql(bad, r#"{"code":-1,"desc":"injected failure"}"#).await;
        timeout(IO_DEADLINE, close)
            .await
            .expect("关闭超时")
            .expect("关闭成功");
        let outcomes = timeout(IO_DEADLINE, batch)
            .await
            .expect("批量读超时")
            .expect("批量读任务正常退出");
        assert_eq!(
            outcomes
                .iter()
                .map(|item| item.table.as_str())
                .collect::<Vec<_>>(),
            ["bad_table", "active_table", "queued_table"]
        );
        assert!(matches!(
            outcomes[0].result,
            Err(TaosError::Backend { code: -1, .. })
        ));
        assert!(matches!(outcomes[1].result, Err(TaosError::Closed(_))));
        assert!(matches!(outcomes[2].result, Err(TaosError::Closed(_))));
        assert_eq!(pool.stats().in_flight, 0);
    }

    #[tokio::test]
    async fn aidd_11_stable_series_row_limit_rejects_overflow() {
        let (listener, pool) = listener_and_pool(1, 3).await;
        let server = async {
            for count in [3, 4] {
                let (stream, sql) = accept_sql(&listener).await;
                assert_eq!(sql, "DESCRIBE `stable`");
                reply_sql(stream, SCHEMA).await;

                let (stream, sql) = accept_sql(&listener).await;
                assert!(sql.contains("symbol, TBNAME FROM `stable`"), "{sql}");
                assert!(sql.ends_with("ORDER BY ts ASC LIMIT 4"), "{sql}");
                let data = (1..=count)
                    .map(|ts| serde_json::json!([ts, "1.0", "1.1", "BTC", "child"]))
                    .collect::<Vec<_>>();
                let body = serde_json::json!({
                    "code": 0,
                    "column_meta": [["ts","TIMESTAMP",8],["bid","NCHAR",64],["ask","NCHAR",64],["symbol","NCHAR",16],["TBNAME","VARCHAR",128]],
                    "data": data,
                    "rows": count,
                });
                reply_sql(stream, &body.to_string()).await;
            }
        };
        let client = async {
            let groups = pool
                .query_stable_series("stable", 0, i64::MAX)
                .await
                .expect("三行取等");
            assert_eq!(groups.len(), 1);
            assert_eq!(groups[0].table, "child");
            assert_eq!(groups[0].points.len(), 3);
            assert_eq!(groups[0].points[2].timestamp_ns, 3_000_000);
            let error = pool
                .query_stable_series("stable", 0, i64::MAX)
                .await
                .expect_err("四行必须拒绝");
            assert!(
                matches!(error, TaosError::Unavailable(message) if message.contains("max_query_rows=3"))
            );
        };
        tokio::join!(server, client);
    }

    #[tokio::test]
    async fn aidd_12_dropped_waiter_does_not_block_batch_or_close() {
        let (listener, pool) = listener_and_pool(2, 3).await;
        let batcher = Arc::new(ReadBatcher::new(
            pool.clone(),
            ReadBatcherConfig {
                max_requests: 3,
                flush_interval: Duration::from_secs(60),
            },
        ));
        let mut dropped = Box::pin(batcher.query("drop_me", 0, i64::MAX));
        let mut survivor = Box::pin(batcher.query("survivor", 0, i64::MAX));
        assert!(poll!(&mut dropped).is_pending());
        assert!(poll!(&mut survivor).is_pending());
        assert_eq!(batcher.pending_len().await, 2);
        drop(dropped);

        let flushing = Arc::clone(&batcher);
        let flush = tokio::spawn(async move { flushing.flush().await });
        let first = accept_sql(&listener).await;
        let second = accept_sql(&listener).await;
        let mut schemas = [first.1.as_str(), second.1.as_str()];
        schemas.sort_unstable();
        assert_eq!(schemas, ["DESCRIBE `drop_me`", "DESCRIBE `survivor`"]);

        let mut close = std::pin::pin!(batcher.close());
        assert!(poll!(&mut close).is_pending(), "关闭应等待在途刷写");
        assert!(matches!(
            batcher.query("too_late", 0, i64::MAX).await,
            Err(TaosError::Closed(_))
        ));
        reply_sql(first.0, SCHEMA).await;
        reply_sql(second.0, SCHEMA).await;
        let (first_stream, first_sql) = accept_sql(&listener).await;
        let (second_stream, second_sql) = accept_sql(&listener).await;
        let mut selects = [first_sql.as_str(), second_sql.as_str()];
        selects.sort_unstable();
        assert!(selects[0].contains("FROM `drop_me`"), "{selects:?}");
        assert!(selects[1].contains("FROM `survivor`"), "{selects:?}");
        reply_sql(first_stream, SERIES).await;
        reply_sql(second_stream, SERIES).await;

        let report = timeout(IO_DEADLINE, flush)
            .await
            .expect("刷写超时")
            .expect("刷写任务正常退出")
            .expect("刷写成功");
        assert_eq!((report.requests, report.ok, report.failed), (2, 2, 0));
        let points = timeout(IO_DEADLINE, survivor)
            .await
            .expect("同批请求超时")
            .expect("同批请求成功");
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].tag_value, "BTC");
        assert_eq!(
            timeout(IO_DEADLINE, close)
                .await
                .expect("关闭超时")
                .expect("关闭成功")
                .requests,
            0
        );
        assert_eq!(batcher.totals().await, (2, 0));
        assert_eq!(batcher.pending_len().await, 0);
        assert_eq!(pool.stats().in_flight, 0);
    }

    #[tokio::test]
    async fn aidd_12_cancel_flush_driver_does_not_strand_close() {
        let (listener, pool) = listener_and_pool(2, 3).await;
        let batcher = ReadBatcher::new(
            pool.clone(),
            ReadBatcherConfig {
                max_requests: 2,
                flush_interval: Duration::from_secs(60),
            },
        );
        let mut survivor = Box::pin(batcher.query("survivor", 0, i64::MAX));
        assert!(poll!(&mut survivor).is_pending());
        assert_eq!(batcher.pending_len().await, 1);

        let mut driver = Box::pin(batcher.query("driver", 0, i64::MAX));
        let hold_last_select = async {
            let mut select_count = 0;
            loop {
                let (stream, sql) = accept_sql(&listener).await;
                if sql.starts_with("DESCRIBE ") {
                    reply_sql(stream, SCHEMA).await;
                } else {
                    assert!(sql.starts_with("SELECT "), "{sql}");
                    select_count += 1;
                    if select_count == 2 {
                        break stream;
                    }
                    reply_sql(stream, SERIES).await;
                }
            }
        };
        let last_select = tokio::select! {
            result = &mut driver => panic!("桩未应答前，触发刷写的请求不应完成：{result:?}"),
            stream = hold_last_select => stream,
        };
        let mut close = Box::pin(batcher.close());
        assert!(poll!(&mut close).is_pending(), "关闭应等待在途刷写");
        drop(driver);
        tokio::task::yield_now().await;
        assert!(
            poll!(&mut close).is_pending(),
            "取消刷写驱动者后，关闭仍应等待最后一个 SELECT 响应"
        );
        reply_sql(last_select, SERIES).await;

        let completion = async {
            let (closed, remaining) = tokio::join!(
                timeout(Duration::from_secs(3), close),
                timeout(Duration::from_secs(3), survivor),
            );
            closed
                .unwrap_or_else(|_| {
                    panic!("取消刷写驱动者后，close 超时；同批请求结果：{remaining:?}")
                })
                .expect("关闭成功");
            let points = remaining.expect("同批请求完成").expect("同批请求成功");
            assert_eq!(points.len(), 1);
            assert_eq!(points[0].tag_value, "BTC");
            assert_eq!(points[0].timestamp_ns, 1_000_000);
        };
        completion.await;
        assert_eq!(batcher.pending_len().await, 0);
        assert_eq!(batcher.totals().await, (2, 0));
        assert_eq!(pool.stats().in_flight, 0);
    }
}
