//! 原生 WS `conn` 会话握手的离线用例（阶段 1）。
//!
//! `TDengine` 的 `/rest/ws` 是**两步协议**：先发 `{"action":"conn",…}` 建会话，服务端回
//! `code == 0` 后才接受 `{"action":"query",…}`；未握手时服务端对所有请求回
//! `code:65535`（"server not connected"）。本文件用本地 accept 侧 mock（无需新依赖）
//! 覆盖四类判据：
//!
//! 1. 握手成功（`conn` `code 0` → `query` `code 0`）⇒ `Ok`，保留 query 元数据并返回全部行；
//! 2. 握手失败（`conn` 非 0）⇒ `Err`，且**不得**继续发 query；
//! 3. 响应 `code` 非 0 ⇒ `Err`（原实现把 `code:65535` 信封当成功返回 = fail-open 缺陷）；
//! 4. 状态字段缺失/畸形（非 JSON / 无 `code` / `code` 非整数 / 非数据帧）⇒ 一律 `Err`。
//!
//! 另含 **fail-open 必红对照** `not_connected_envelope_must_fail`：未握手场景第 0 批
//! 即 65535 信封，原实现把它原样当成功返回。其余用例的先红归因逐条写在各自文档注释里
//! （③ 那条先红于「缺握手」，**不是**于错误信封）。
//!
//! 成功路径读取合成 INT 块直到 completed，并保留源元数据；错误路径仍逐阶段拒绝。

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

use taosx::{exec_sql_ws, TaosConfig, TaosError, TransportMode};

/// 被查询的探针 SQL（与立项报告 P1/P3 一致）。
const SERVER_VERSION_QUERY: &str = "SELECT SERVER_VERSION()";

/// mock 记录的客户端请求文本（按到达顺序）。
type Requests = Arc<Mutex<Vec<String>>>;

/// `conn` 握手成功响应帧（P2 形态；响应内不含 token）。
fn conn_ok_frame() -> Message {
    Message::Text(r#"{"code":0,"message":"","action":"conn","req_id":0,"timing":2576500}"#.into())
}

/// `query` 成功响应帧（P3 形态：含字段元数据，`id` 为会话内递增序号）。
fn query_ok_frame() -> Message {
    Message::Text(
        r#"{"code":0,"message":"","action":"query","id":1,"is_update":false,"affected_rows":0,"fields_count":1,"fields_names":["server_version()"],"fields_types":[4],"fields_lengths":[4],"precision":0,"unknown_metadata":{"source":"原文","values":[true,null,17]}}"#
            .into(),
    )
}

/// `code:65535` 错误信封（P1/P5 形态）。
fn not_connected_frame() -> Message {
    Message::Text(
        r#"{"code":65535,"message":"server not connected","action":"query","req_id":0,"timing":30586}"#
            .into(),
    )
}

/// 启动本地 WS mock server：每收到一个客户端数据帧，就发送 `batches[i]` 这一批响应帧；
/// 同时把收到的请求文本按序记录到返回值里（供用例断言「实现真的发了什么」）。
async fn start_ws_mock(batches: Vec<Vec<Message>>) -> (u16, Requests) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let seen: Requests = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    tokio::spawn(async move {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(mut ws) = accept_async(stream).await else {
            return;
        };
        let mut index = 0usize;
        while let Some(Ok(message)) = ws.next().await {
            if !(message.is_text() || message.is_binary()) {
                // Ping/Pong/Close 由 tungstenite 自动处理或已终止会话。
                continue;
            }
            if let Ok(text) = message.to_text() {
                sink.lock().expect("lock").push(text.to_owned());
            }
            let Some(replies) = batches.get(index) else {
                break;
            };
            let request: serde_json::Value =
                serde_json::from_str(message.to_text().expect("请求为文本")).expect("请求为 JSON");
            let req_id = request["args"]["req_id"].as_u64().expect("请求须含 req_id");
            for reply in replies {
                let mut outgoing = reply.clone();
                let payload = match reply {
                    Message::Text(text) => {
                        serde_json::from_str::<serde_json::Value>(text.as_str()).ok()
                    }
                    Message::Binary(bytes) => {
                        serde_json::from_slice::<serde_json::Value>(bytes).ok()
                    }
                    _ => None,
                };
                if let Some(mut payload) = payload {
                    payload["req_id"] = req_id.into();
                    outgoing = match reply {
                        Message::Binary(_) => {
                            Message::Binary(payload.to_string().into_bytes().into())
                        }
                        _ => Message::Text(payload.to_string().into()),
                    };
                }
                if ws.send(outgoing).await.is_err() {
                    break;
                }
            }
            index += 1;
        }
        let _ = ws.close(None).await;
    });
    (port, seen)
}

/// WS 配置（NativeWs + 显式凭据 + 短超时，便于离线 mock）。
///
/// 口令是**测试夹具**（非真实凭据），用于断言「凭据取自配置」且「错误消息不含口令」。
fn ws_config(port: u16) -> TaosConfig {
    TaosConfig {
        host: "127.0.0.1".into(),
        port,
        user: "root".into(),
        password: "fixture-ws-password".into(),
        transport: TransportMode::NativeWs,
        timeout: Duration::from_secs(2),
        ..TaosConfig::default()
    }
}

/// 取出并解析 mock 记录到的请求文本。
fn json_requests(seen: &Requests) -> Vec<serde_json::Value> {
    seen.lock()
        .expect("lock")
        .iter()
        .map(|text| serde_json::from_str(text).expect("客户端请求必须是合法 JSON"))
        .collect()
}

/// ① 握手成功：`conn` `code 0` → `query` `code 0` ⇒ `Ok`，且返回 query 元数据帧；
/// 同时断言实现真的按「conn → query」顺序发送、且凭据取自配置。
#[tokio::test]
async fn conn_handshake_then_query_returns_metadata() {
    let (port, seen) = start_ws_mock(vec![
        vec![conn_ok_frame()],
        vec![query_ok_frame()],
        vec![Message::Text(
            r#"{"code":0,"action":"fetch","id":1,"completed":false,"rows":1,"lengths":[4]}"#.into(),
        )],
        vec![Message::Binary(
            vec![
                0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 42, 0, 0, 0, 1, 0, 0,
                0, 1, 0, 0, 0, 0, 0, 0, 128, 0, 0, 0, 0, 0, 0, 0, 0, 4, 4, 0, 0, 0, 4, 0, 0, 0, 0,
                11, 0, 0, 0,
            ]
            .into(),
        )],
        vec![Message::Text(
            r#"{"code":0,"action":"fetch","id":1,"completed":true}"#.into(),
        )],
    ])
    .await;
    let config = ws_config(port);

    let body = exec_sql_ws(&config, SERVER_VERSION_QUERY)
        .await
        .expect("conn code0 + query code0 必须成功");

    assert!(
        body.contains("\"fields_names\""),
        "返回体必须是 query 元数据帧: {body}"
    );
    assert!(
        body.contains("server_version()"),
        "返回体必须含 query 字段名: {body}"
    );

    let requests = json_requests(&seen);
    assert_eq!(requests.len(), 5, "必须完整读取并结束结果: {requests:?}");
    assert_eq!(requests[0]["action"], "conn", "第一帧必须是 conn 握手");
    assert_eq!(requests[0]["args"]["user"], config.user);
    assert_eq!(
        requests[0]["args"]["password"], config.password,
        "握手凭据必须取自配置"
    );
    assert_eq!(requests[1]["action"], "query", "第二帧必须是 query");
    assert_eq!(requests[1]["args"]["sql"], SERVER_VERSION_QUERY);
    let response: serde_json::Value = serde_json::from_str(&body).expect("完整输出 JSON");
    assert_eq!(response["data"], serde_json::json!([[11]]));
    assert_eq!(
        response["unknown_metadata"],
        serde_json::json!({"source":"原文","values":[true,null,17]})
    );
    assert_eq!(
        requests
            .iter()
            .map(|request| request["action"].as_str().expect("action"))
            .collect::<Vec<_>>(),
        ["conn", "query", "fetch", "fetch_block", "fetch"]
    );
    for request in &requests[2..] {
        assert_eq!(request["args"]["id"], 1);
        assert!(request["args"]["req_id"].as_u64().is_some());
    }
}

/// ② 握手失败：`conn` 回非 0 ⇒ `Err`，且不得继续发 query，错误消息不得含口令。
#[tokio::test]
async fn conn_rejected_maps_to_err_without_leaking_password() {
    let (port, seen) = start_ws_mock(vec![vec![Message::Text(
        r#"{"code":65535,"message":"authentication failed","action":"conn","req_id":0}"#.into(),
    )]])
    .await;
    let config = ws_config(port);

    let error = exec_sql_ws(&config, SERVER_VERSION_QUERY)
        .await
        .expect_err("conn 非 0 code 必须失败");

    assert!(
        matches!(error, TaosError::Unavailable(_)),
        "conn 失败必须映射为 Unavailable: {error:?}"
    );
    let rendered = error.to_string();
    assert!(
        rendered.contains("conn"),
        "错误消息必须点明握手阶段: {rendered}"
    );
    assert!(
        !rendered.contains(&config.password),
        "错误消息不得含口令: {rendered}"
    );
    assert_eq!(json_requests(&seen).len(), 1, "握手失败后不得继续发 query");
}

/// ③ `query` 阶段收到非 0 `code` 的信封 ⇒ 必须 `Err`（两步握手都走了，仍不得误报成功）。
///
/// **先红归因（勿误记）**：本用例在**未修实现**上也是红的，但那条红**不来自**错误信封——
/// 旧实现只发 1 个请求（无 `conn`），mock 按「第 0 批」回的是 `conn_ok_frame()`
/// （`code:0`），旧实现把它当查询结果返回 ⇒ 得到 `Ok`。故本用例先红钉的是
/// 「**必须先 `conn` 握手、不能拿首帧冒充结果**」。
/// **fail-open 本身的必红对照**是 `not_connected_envelope_must_fail`（第 0 批即 65535
/// 信封 ⇒ 旧实现返回 `Ok(信封)`），以及 `non_json_frame_fails_closed` /
/// `frame_without_code_field_fails_closed` / `non_integer_code_fails_closed`
/// （畸形状态字段被当作成功）。
#[tokio::test]
async fn query_nonzero_code_is_error_not_success() {
    let (port, seen) =
        start_ws_mock(vec![vec![conn_ok_frame()], vec![not_connected_frame()]]).await;
    let config = ws_config(port);

    let error = exec_sql_ws(&config, SERVER_VERSION_QUERY)
        .await
        .expect_err("query 非 0 code 必须失败（不得返回 Ok）");

    assert_eq!(json_requests(&seen).len(), 2, "必须确实到达 query");
    assert_eq!(json_requests(&seen)[1]["action"], "query");
    assert!(
        matches!(error, TaosError::Unavailable(_)),
        "非 0 code 必须映射为 Unavailable: {error:?}"
    );
    assert!(
        error.to_string().contains("65535"),
        "错误消息必须含状态码: {error}"
    );
}

/// ④-a **fail-open 必红对照**：模拟「未握手」的服务端行为（第 0 批即 65535 信封）。
///
/// 未修实现把该错误信封原样当成功返回（实测得到 `Ok({"code":65535,"message":"server
/// not connected",…})`）⇒ 用例红。修复后必须 `Err`，且首帧即失败时不得继续发 `query`。
#[tokio::test]
async fn not_connected_envelope_must_fail() {
    let (port, seen) = start_ws_mock(vec![
        vec![not_connected_frame()],
        vec![not_connected_frame()],
    ])
    .await;

    let error = exec_sql_ws(&ws_config(port), SERVER_VERSION_QUERY)
        .await
        .expect_err("P5 信封（server not connected）必须失败，不得当作成功");

    assert!(
        matches!(error, TaosError::Unavailable(_)),
        "P5 信封必须映射为 Unavailable: {error:?}"
    );
    assert_eq!(
        json_requests(&seen).len(),
        1,
        "首帧即失败后不得继续发 query"
    );
}

/// ④-b 非 JSON 帧 ⇒ `Err`（不得把任意文本当成功返回）。
#[tokio::test]
async fn non_json_frame_fails_closed() {
    let (port, _seen) = start_ws_mock(vec![vec![Message::Text("not json at all".into())]]).await;

    let error = exec_sql_ws(&ws_config(port), SERVER_VERSION_QUERY)
        .await
        .expect_err("非 JSON 帧必须失败");

    assert!(
        matches!(error, TaosError::Unavailable(_)),
        "非 JSON 帧必须映射为 Unavailable: {error:?}"
    );
}

/// ④-c JSON 合法但缺 `code` 字段 ⇒ `Err`（不得因「无错误码」而默认成功）。
#[tokio::test]
async fn frame_without_code_field_fails_closed() {
    let (port, _seen) = start_ws_mock(vec![vec![Message::Text(
        r#"{"action":"conn","req_id":0,"timing":2576500}"#.into(),
    )]])
    .await;

    let error = exec_sql_ws(&ws_config(port), SERVER_VERSION_QUERY)
        .await
        .expect_err("缺 code 字段必须失败");

    assert!(
        matches!(error, TaosError::Unavailable(_)),
        "缺 code 字段必须映射为 Unavailable: {error:?}"
    );
    assert!(
        error.to_string().contains("code"),
        "错误消息必须点明缺 code: {error}"
    );
}

/// ④-d `code` 存在但非整数（字符串 `"0"`）⇒ `Err`。
#[tokio::test]
async fn non_integer_code_fails_closed() {
    let (port, _seen) = start_ws_mock(vec![vec![Message::Text(
        r#"{"code":"0","action":"conn"}"#.into(),
    )]])
    .await;

    let error = exec_sql_ws(&ws_config(port), SERVER_VERSION_QUERY)
        .await
        .expect_err("code 非整数必须失败");

    assert!(
        matches!(error, TaosError::Unavailable(_)),
        "code 非整数必须映射为 Unavailable: {error:?}"
    );
}

/// ④-e query 阶段的元数据帧缺 `code` ⇒ `Err`（缺失判定对两步都生效）。
#[tokio::test]
async fn query_frame_without_code_fails_closed() {
    let (port, seen) = start_ws_mock(vec![
        vec![conn_ok_frame()],
        vec![Message::Text(
            r#"{"action":"query","id":1,"fields_names":["server_version()"]}"#.into(),
        )],
    ])
    .await;

    let error = exec_sql_ws(&ws_config(port), SERVER_VERSION_QUERY)
        .await
        .expect_err("query 帧缺 code 必须失败");

    assert_eq!(json_requests(&seen).len(), 2, "必须确实到达 query");
    assert_eq!(json_requests(&seen)[1]["action"], "query");
    assert!(
        matches!(error, TaosError::Unavailable(_)),
        "query 帧缺 code 必须映射为 Unavailable: {error:?}"
    );
}

/// ④-f query 阶段收到非数据帧（Ping）⇒ `Err`（fail-closed 对两步都生效）。
#[tokio::test]
async fn query_stage_non_data_frame_fails_closed() {
    let (port, seen) = start_ws_mock(vec![
        vec![conn_ok_frame()],
        vec![Message::Ping(Vec::new().into())],
    ])
    .await;

    let error = exec_sql_ws(&ws_config(port), SERVER_VERSION_QUERY)
        .await
        .expect_err("query 阶段非数据帧必须 fail-closed");

    assert_eq!(json_requests(&seen).len(), 2, "必须确实到达 query");
    assert_eq!(json_requests(&seen)[1]["action"], "query");
    assert!(
        matches!(error, TaosError::Unavailable(_)),
        "query 阶段非数据帧必须映射为 Unavailable: {error:?}"
    );
    assert!(
        error.to_string().contains("ws"),
        "错误消息必须含上下文 'ws': {error}"
    );
}
