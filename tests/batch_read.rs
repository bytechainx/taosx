//! 批量读路径离线契约：本地 TCP mock 按请求内容分类应答，覆盖
//! `query_series_batch` / `query_stable_series` / `ReadBatcher`。
//!
//! mock 不回放固定序列，而是按 SQL 关键字分发（`DESCRIBE` / `TBNAME` /
//! `SELECT` / 表名），因此天然支持 `query_series_batch` 的并发乱序请求。

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use taosx::{ReadBatcher, ReadBatcherConfig, SeriesQuery, TaosConfig, TaosError, TaosPool};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const DESCRIBE_OK: &str = concat!(
    r#"{"code":0,"column_meta":[["field","VARCHAR",16],["type","VARCHAR",16],["length","VARCHAR",8]],"#,
    r#""data":[["ts","TIMESTAMP","8"],["bid","NCHAR","64"],["ask","NCHAR","64"]],"rows":3}"#
);
const TABLE_MISSING: &str = r#"{"code":9731,"desc":"Table does not exist"}"#;
const BACKEND_ERROR: &str = r#"{"code":100,"desc":"injected backend failure"}"#;
const EMPTY_OK: &str = r#"{"code":0,"column_meta":[],"data":[],"rows":0}"#;

fn series_body(rows: &[(&str, i64, &str, &str)]) -> String {
    // (symbol, ts_ms, bid, ask)
    let data = rows
        .iter()
        .map(|(symbol, ts_ms, bid, ask)| format!(r#"[{ts_ms},"{bid}","{ask}","{symbol}"]"#))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        r#"{{"code":0,"column_meta":[["ts","TIMESTAMP",8],["bid","NCHAR",64],["ask","NCHAR",64],["symbol","NCHAR",16]],"data":[{data}],"rows":{}}}"#,
        rows.len()
    )
}

fn stable_body(rows: &[(&str, &str, i64, &str, &str)]) -> String {
    // (tbname, symbol, ts_ms, bid, ask)
    let data = rows
        .iter()
        .map(|(tbname, symbol, ts_ms, bid, ask)| {
            format!(r#"[{ts_ms},"{bid}","{ask}","{symbol}","{tbname}"]"#)
        })
        .collect::<Vec<_>>()
        .join(",");
    format!(
        r#"{{"code":0,"column_meta":[["ts","TIMESTAMP",8],["bid","NCHAR",64],["ask","NCHAR",64],["symbol","NCHAR",16],["TBNAME","VARCHAR",128]],"data":[{data}],"rows":{}}}"#,
        rows.len()
    )
}

async fn read_request(stream: &mut tokio::net::TcpStream) -> String {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 1024];
    loop {
        let read = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut chunk))
            .await
            .expect("read timeout")
            .expect("read");
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
        let text = String::from_utf8_lossy(&buffer).into_owned();
        if let Some(header_end) = text.find("\r\n\r\n") {
            let content_length = text[..header_end]
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|value| value.trim().parse::<usize>().unwrap_or(0))
                })
                .unwrap_or(0);
            if buffer.len() >= header_end + 4 + content_length {
                break;
            }
        }
    }
    String::from_utf8_lossy(&buffer).into_owned()
}

async fn write_response(stream: &mut tokio::net::TcpStream, body: &str) {
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await.expect("write");
    let _ = stream.shutdown().await;
}

fn pool_for(port: u16) -> TaosPool {
    TaosPool::new(TaosConfig {
        port,
        database: String::new(),
        timeout: Duration::from_secs(2),
        acquire_timeout: Duration::from_secs(2),
        ..TaosConfig::default()
    })
    .expect("pool")
}

/// 通用分类 mock：每个连接读一次请求、按关键字应答、记录请求文本。
/// `respond` 返回 owned body，支持按表名定制。
async fn spawn_classifier<F>(respond: F) -> (u16, Arc<Mutex<Vec<String>>>)
where
    F: Fn(&str) -> String + Send + Sync + 'static,
{
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorder = Arc::clone(&requests);
    let respond = Arc::new(respond);
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let sink = Arc::clone(&recorder);
            let respond = Arc::clone(&respond);
            tokio::spawn(async move {
                let request = read_request(&mut stream).await;
                sink.lock().expect("record").push(request.clone());
                let body = respond(&request);
                write_response(&mut stream, &body).await;
            });
        }
    });
    (port, requests)
}

fn count_containing(requests: &Arc<Mutex<Vec<String>>>, needle: &str) -> usize {
    requests
        .lock()
        .expect("requests")
        .iter()
        .filter(|request| request.contains(needle))
        .count()
}

/// `query_series_batch`：多表并发、按请求顺序返回、单表失败隔离。
#[tokio::test]
async fn query_series_batch_orders_and_isolates() {
    let (port, _requests) = spawn_classifier(|request| {
        if request.contains("DESCRIBE") {
            DESCRIBE_OK.to_owned()
        } else if request.contains("bad_table") {
            BACKEND_ERROR.to_owned()
        } else if request.contains("FROM `t1`") {
            series_body(&[
                ("BTC", 1_700_000_000_000, "1.0", "1.1"),
                ("BTC", 1_700_000_001_000, "2.0", "2.1"),
            ])
        } else if request.contains("FROM `t3`") {
            series_body(&[("ETH", 1_700_000_002_000, "3.0", "3.1")])
        } else {
            EMPTY_OK.to_owned()
        }
    })
    .await;
    let pool = pool_for(port);

    let queries = [
        SeriesQuery::new("t1", 0, i64::MAX),
        SeriesQuery::new("bad_table", 0, i64::MAX),
        SeriesQuery::new("t3", 0, i64::MAX),
    ];
    let outcomes = pool.query_series_batch(&queries).await;
    assert_eq!(outcomes.len(), 3);
    assert_eq!(outcomes[0].table, "t1");
    assert_eq!(outcomes[1].table, "bad_table");
    assert_eq!(outcomes[2].table, "t3");

    let first = outcomes[0].result.as_ref().expect("t1 必须成功");
    assert_eq!(first.len(), 2);
    assert_eq!(first[0].tag_value, "BTC");
    assert_eq!(first[0].timestamp_ns, 1_700_000_000_000_000_000);

    assert!(
        outcomes[1].result.is_err(),
        "bad_table 必须隔离为项级错误: {:?}",
        outcomes[1].result
    );

    let third = outcomes[2].result.as_ref().expect("t3 必须成功");
    assert_eq!(third.len(), 1);
    assert_eq!(third[0].tag_value, "ETH");
}

/// `query_series_batch`：空输入返回空输出，不产生任何请求。
#[tokio::test]
async fn query_series_batch_empty_input() {
    let (port, requests) = spawn_classifier(|_| EMPTY_OK.to_owned()).await;
    let pool = pool_for(port);
    let outcomes = pool.query_series_batch(&[]).await;
    assert!(outcomes.is_empty());
    assert_eq!(count_containing(&requests, "SELECT"), 0);
}

/// `query_stable_series`：TBNAME 分组、组名排序、组内 ts 升序。
#[tokio::test]
async fn query_stable_series_groups_by_tbname() {
    let (port, _requests) = spawn_classifier(|request| {
        if request.contains("DESCRIBE") {
            DESCRIBE_OK.to_owned()
        } else if request.contains("TBNAME") {
            stable_body(&[
                ("stable_s01", "BTC", 1_700_000_000_000, "1.0", "1.1"),
                ("stable_s02", "ETH", 1_700_000_000_500, "2.0", "2.1"),
                ("stable_s01", "BTC", 1_700_000_001_000, "3.0", "3.1"),
            ])
        } else {
            EMPTY_OK.to_owned()
        }
    })
    .await;
    let pool = pool_for(port);

    let groups = pool
        .query_stable_series("stable", 0, i64::MAX)
        .await
        .expect("stable 批量读必须成功");
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].table, "stable_s01");
    assert_eq!(groups[0].points.len(), 2);
    assert_eq!(groups[0].points[0].timestamp_ns, 1_700_000_000_000_000_000);
    assert_eq!(groups[0].points[1].timestamp_ns, 1_700_000_001_000_000_000);
    assert_eq!(groups[1].table, "stable_s02");
    assert_eq!(groups[1].points.len(), 1);
    assert_eq!(groups[1].points[0].tag_value, "ETH");
}

/// `query_stable_series`：stable 不存在返回空 Vec（对齐 `query_series` 语义）。
#[tokio::test]
async fn query_stable_series_missing_returns_empty() {
    let (port, _requests) = spawn_classifier(|request| {
        if request.contains("DESCRIBE") {
            TABLE_MISSING.to_owned()
        } else {
            EMPTY_OK.to_owned()
        }
    })
    .await;
    let pool = pool_for(port);
    let groups = pool
        .query_stable_series("missing_stable", 0, i64::MAX)
        .await
        .expect("不存在 stable 必须返回空集");
    assert!(groups.is_empty(), "不存在 stable 必须返回空分组");
}

/// `query_stable_series`：`start > end` fail-closed。
#[tokio::test]
async fn query_stable_series_rejects_inverted_range() {
    let (port, _requests) = spawn_classifier(|_| EMPTY_OK.to_owned()).await;
    let pool = pool_for(port);
    let error = pool
        .query_stable_series("stable", 100, 50)
        .await
        .expect_err("start > end 必须拒绝");
    assert!(matches!(error, TaosError::Invalid(_)), "{error:?}");
}

/// `ReadBatcher`：阈值触发合并下发,多请求各自拿到结果。
#[tokio::test]
async fn read_batcher_threshold_flushes_batch() {
    let (port, _requests) = spawn_classifier(|request| {
        if request.contains("DESCRIBE") {
            DESCRIBE_OK.to_owned()
        } else if request.contains("FROM `t1`") {
            series_body(&[("BTC", 1_700_000_000_000, "1.0", "1.1")])
        } else if request.contains("FROM `t2`") {
            series_body(&[("ETH", 1_700_000_000_500, "2.0", "2.1")])
        } else {
            EMPTY_OK.to_owned()
        }
    })
    .await;
    let batcher = Arc::new(ReadBatcher::new(
        pool_for(port),
        ReadBatcherConfig {
            max_requests: 2,
            flush_interval: Duration::from_secs(60),
        },
    ));

    let (first, second) = tokio::join!(
        batcher.query("t1", 0, i64::MAX),
        batcher.query("t2", 0, i64::MAX),
    );
    let first = first.expect("t1 必须成功");
    let second = second.expect("t2 必须成功");
    assert_eq!(first[0].tag_value, "BTC");
    assert_eq!(second[0].tag_value, "ETH");
    assert_eq!(batcher.totals().await, (2, 0));
    assert_eq!(batcher.pending_len().await, 0);

    let report = batcher.close().await.expect("close");
    assert_eq!(report.requests, 0, "队列已空时 close 无下发");
}

/// `ReadBatcher`：孤立请求靠自身 poll 间隔完成下发;`close` 后拒绝新查询。
#[tokio::test]
async fn read_batcher_single_query_and_close_gate() {
    let (port, _requests) = spawn_classifier(|request| {
        if request.contains("DESCRIBE") {
            DESCRIBE_OK.to_owned()
        } else {
            series_body(&[("BTC", 1_700_000_000_000, "1.0", "1.1")])
        }
    })
    .await;
    let batcher = ReadBatcher::new(
        pool_for(port),
        ReadBatcherConfig {
            max_requests: 64,
            flush_interval: Duration::from_millis(20),
        },
    );

    let rows = tokio::time::timeout(Duration::from_secs(5), batcher.query("solo", 0, i64::MAX))
        .await
        .expect("孤立请求必须在窗口内返回")
        .expect("solo 必须成功");
    assert_eq!(rows.len(), 1);

    let report = batcher.close().await.expect("close");
    assert_eq!(report.requests, 0);
    let error = batcher
        .query("late", 0, i64::MAX)
        .await
        .expect_err("close 后 query 必须拒绝");
    assert!(matches!(error, TaosError::Closed(_)), "{error:?}");

    let flushed = batcher.flush().await.expect_err("closed 后 flush 必须拒绝");
    assert!(matches!(flushed, TaosError::Closed(_)), "{flushed:?}");
}

/// `ReadBatcher`：显式 `flush` 立即下发待发请求。
#[tokio::test]
async fn read_batcher_explicit_flush() {
    let (port, _requests) = spawn_classifier(|request| {
        if request.contains("DESCRIBE") {
            DESCRIBE_OK.to_owned()
        } else {
            series_body(&[("BTC", 1_700_000_000_000, "1.0", "1.1")])
        }
    })
    .await;
    let batcher = Arc::new(ReadBatcher::new(
        pool_for(port),
        ReadBatcherConfig {
            max_requests: 64,
            flush_interval: Duration::from_secs(60),
        },
    ));

    let worker = {
        let batcher = Arc::clone(&batcher);
        tokio::spawn(async move { batcher.query("t", 0, i64::MAX).await })
    };
    // 轮询等待请求进入待发队列（spawn 调度时延不定）。
    for _ in 0..100 {
        if batcher.pending_len().await == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(batcher.pending_len().await, 1);

    let report = batcher.flush().await.expect("flush");
    assert_eq!(report.requests, 1);
    assert_eq!(report.ok, 1);
    let rows = worker.await.expect("join").expect("query");
    assert_eq!(rows.len(), 1);

    batcher.close().await.expect("close");
}

#[tokio::test]
async fn dropped_close_finishes_after_inflight_flush() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("绑定桩");
    let batcher = ReadBatcher::new(
        pool_for(listener.local_addr().expect("桩地址").port()),
        ReadBatcherConfig {
            max_requests: 1,
            flush_interval: Duration::from_secs(60),
        },
    );
    let mut query = Box::pin(batcher.query("btc", 0, i64::MAX));
    let (mut stream, _) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::select! {
            result = &mut query => panic!("桩应答前请求已完成：{result:?}"),
            connection = listener.accept() => connection.expect("接收请求"),
        }
    })
    .await
    .expect("刷写应发出 SQL");
    assert!(read_request(&mut stream).await.contains("DESCRIBE "));
    let mut queued = Box::pin(batcher.query("queued", 0, i64::MAX));
    assert!(futures_util::poll!(&mut queued).is_pending());
    assert_eq!(batcher.pending_len().await, 1);
    let mut close = Box::pin(batcher.close());
    assert!(futures_util::poll!(&mut close).is_pending());
    drop(close);

    write_response(&mut stream, DESCRIBE_OK).await;
    let (mut stream, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
        .await
        .expect("SELECT 超时")
        .expect("接收 SELECT");
    assert!(read_request(&mut stream).await.contains("SELECT "));
    write_response(&mut stream, &series_body(&[("BTC", 1, "1", "2")])).await;
    assert_eq!(query.await.expect("同批请求成功")[0].tag_value, "BTC");

    for (sql, body) in [
        ("DESCRIBE `queued`", DESCRIBE_OK.to_owned()),
        ("FROM `queued`", series_body(&[("BTC", 1, "1", "2")])),
    ] {
        let (mut stream, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
            .await
            .expect("取消关闭等待后仍应排空队列")
            .expect("接收待发请求");
        assert!(read_request(&mut stream).await.contains(sql));
        write_response(&mut stream, &body).await;
    }
    assert_eq!(queued.await.expect("待发请求成功")[0].tag_value, "BTC");
    assert_eq!(batcher.totals().await, (2, 0));

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if matches!(batcher.flush().await, Err(TaosError::Closed(_))) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("取消关闭等待后仍应完成关闭");
    assert_eq!(batcher.pending_len().await, 0);
}

#[tokio::test]
async fn dropped_only_waiter_is_flushed_by_window() {
    let (port, requests) = spawn_classifier(|sql| {
        if sql.contains("DESCRIBE ") {
            DESCRIBE_OK.to_owned()
        } else {
            series_body(&[("BTC", 1, "1", "2")])
        }
    })
    .await;
    let batcher = ReadBatcher::new(
        pool_for(port),
        ReadBatcherConfig {
            max_requests: 2,
            flush_interval: Duration::from_millis(50),
        },
    );
    let mut query = Box::pin(batcher.query("btc", 0, i64::MAX));
    assert!(futures_util::poll!(&mut query).is_pending());
    assert_eq!(batcher.pending_len().await, 1);
    drop(query);

    tokio::time::timeout(Duration::from_secs(3), async {
        while batcher.totals().await == (0, 0) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("窗口任务应自行完成刷写");
    assert!(requests
        .lock()
        .expect("SQL 记录")
        .iter()
        .any(|sql| { sql.contains("SELECT ") && sql.contains("FROM `btc`") }));
    assert_eq!(batcher.totals().await, (1, 0));
    assert_eq!(batcher.pending_len().await, 0);
}
