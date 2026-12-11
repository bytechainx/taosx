//! `exec_sql_ws_rows`：单连接同步读取完整结果集（特性 009 T2 / T4 / T5）。
//!
//! 协议依据 03a §1–§3、§6：`conn` → `query` → 循环 {`fetch` → `fetch_block`} 直到
//! `fetch` 回 `completed:true`。要点：
//!
//! - **`req_id`**：所有请求带客户端自增 `req_id`；`code == 0` 的 JSON 响应必须原样回显，
//!   否则视为配对失败（fail-closed）。`code != 0` 的错误帧先按错误返回，不再核对
//!   `req_id`：结果同为失败，配对与否不改变调用方看到的结论。
//! - **id × `req_id` 路由**：`fetch_block` 成功响应是 Binary 帧，只含 16 字节头
//!   （`timing` u64 LE + 结果集句柄 `id` u64 LE），不含 `req_id`；本连接一次只有一个
//!   在途请求，故按「头内 `id` → 在途 `fetch_block` 的 `req_id`」关联（由 `fetch` 子模块负责）。
//! - **双形态**：`fetch_block` 失败回 Text JSON 错误帧，按错误处理，不当二进制块解析。
//! - **字节通道**（T5）：Binary 帧直接取原始字节交给解码器，不经 `frame_payload`
//!   的 UTF-8 校验。
//! - **释放语义**：`completed:true` 或 `fetch` 出错时服务端已自动释放结果集，不再发
//!   `free_result`；其余中途放弃（本地校验失败、超行数等）发 `free_result` 且**不等待**
//!   响应（服务端本就不回帧）。
//!
//! 不做连接池或跨连接并发；整体超时（`config.timeout`）触发时直接丢弃连接，服务端随
//! 会话断开回收结果集。
// [INPUT]: 依赖 native 的 WebSocket 帧读取与配置，以及 raw_block 的类型化结果。
// [OUTPUT]: 提供端到端结果读取入口，供类型化与字符串接口复用。
// [POS]: native 的结果集会话，调度 fetch 抓取与句柄释放，转出 json 编码入口。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use futures_util::{Sink, SinkExt, Stream};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tracing::debug;

use super::raw_block::{precision_from_code, WsQueryResult};
use super::{build_native_ws_url, ensure_code_zero, frame_payload, read_frame, ws_config_from};
use crate::config::{TaosConfig, TsPrecision};
use crate::error::{TaosError, TaosResult};

mod fetch;
mod json;

pub(super) use self::json::encode_result_json;

/// 带 `req_id` 回显的最小响应模型（`conn` 用）。
#[derive(Deserialize)]
struct EchoReply {
    req_id: Option<u64>,
}

/// `query` 成功响应中本模块用到的字段（未知字段忽略）。
/// `req_id` 配对已在 [`RowsSession::read_json`] 经 `EchoReply` 校验，此处不重复解析。
#[derive(Deserialize)]
struct QueryReply {
    id: Option<u64>,
    #[serde(default)]
    is_update: bool,
    fields_count: Option<usize>,
    fields_names: Option<Vec<String>>,
    fields_types: Option<Vec<u8>>,
    precision: Option<i64>,
}

/// 服务端结果集句柄及其释放状态。
struct ResultHandle {
    id: u64,
    /// `true` 表示服务端已自动释放（`completed:true` 或 `fetch` 出错），不得再 `free_result`。
    server_released: bool,
}

/// 读取所需的结果集元数据（来自 `query` 响应）。
struct ResultMeta {
    fields_names: Vec<String>,
    fields_types: Vec<u8>,
    precision: TsPrecision,
}

/// 单连接同步会话：持有 socket 与 `req_id` 计数器。
struct RowsSession<'s, S> {
    socket: &'s mut S,
    last_req_id: u64,
}

/// 完整结果读取：连接 `/rest/ws`，`conn` → `query` → `fetch` / `fetch_block` 直到
/// `completed:true`，返回列名、类型码、精度与全部行值。
///
/// 与 [`crate::exec_sql_ws`] 复用同次读取；本入口只取类型化结果，不增加 JSON 转换。
///
/// - 非查询语句（`query` 响应 `is_update:true`）不发 `fetch`，返回零行结果。
/// - 累计行数受 `config.max_query_rows` 约束；累计块字节与变长值物化字节分别受
///   `config.max_response_bytes` 约束；超限返回 [`TaosError::Unavailable`] 并发
///   `free_result`（不等待）。
/// - 协议异常 / 服务端非 0 `code` / `req_id` 不配对 → [`TaosError::Unavailable`]；
///   raw block 结构非法 → [`TaosError::Serialization`]；DECIMAL / BLOB 等未确认布局的类型
///   → [`TaosError::Unsupported`]；空 SQL → [`TaosError::Invalid`]；超时 →
///   [`TaosError::Timeout`]。
/// - 服务端 `message` 与凭据不入错误消息。
///
/// # Errors
///
/// 配置非法返回 [`TaosError::Config`]；空 SQL 返回 [`TaosError::Invalid`]；协议/限额/远端错误返回
/// [`TaosError::Unavailable`]；raw block 结构异常返回 [`TaosError::Serialization`]；未支持列类型返回
/// [`TaosError::Unsupported`]；超时返回 [`TaosError::Timeout`]。
pub async fn exec_sql_ws_rows(config: &TaosConfig, sql: &str) -> TaosResult<WsQueryResult> {
    config.validate()?;
    if sql.trim().is_empty() {
        return Err(TaosError::Invalid("exec_sql_ws_rows: 空 SQL".to_owned()));
    }
    let url = build_native_ws_url(config);
    let ws_config = ws_config_from(config);
    let attempt = async {
        let (mut socket, _response) = connect_async_with_config(&url, Some(ws_config), false)
            .await
            .map_err(|error| TaosError::Unavailable(format!("ws 连接失败: {error}")))?;
        let result = read_result_set(&mut socket, config, sql).await;
        if let Err(error) = socket.close(None).await {
            debug!(target: "taosx", %error, "ws 关闭失败（不覆盖读取结果）");
        }
        result.map(|(_, rows)| rows)
    };
    if let Ok(result) = tokio::time::timeout(config.timeout, attempt).await {
        // 与 exec_sql_ws 同口径：计入 ws_probe 成功/失败计数。
        crate::metrics::record_ws_probe_result(&result);
        result
    } else {
        crate::metrics::record_ws_probe_err();
        Err(TaosError::Timeout(format!("ws sql 超时: {url}")))
    }
}

/// 会话主流程；与连接建立/关闭解耦，便于对任意 Sink + Stream 驱动。
pub(super) async fn read_result_set<S>(
    socket: &mut S,
    config: &TaosConfig,
    sql: &str,
) -> TaosResult<(serde_json::Map<String, serde_json::Value>, WsQueryResult)>
where
    S: Sink<Message, Error = WsError> + Stream<Item = Result<Message, WsError>> + Unpin,
{
    let mut session = RowsSession {
        socket,
        last_req_id: 0,
    };
    session.conn(config).await?;
    let metadata = session.query(sql).await?;
    let query: QueryReply = serde_json::from_value(serde_json::Value::Object(metadata.clone()))
        .map_err(|_| TaosError::Unavailable("ws query 响应结构非法".to_owned()))?;
    if query.is_update {
        // 写入 / DDL 无结果集：服务端不保留句柄，无需 fetch 或 free_result。
        let precision = match query.precision {
            Some(code) => precision_from_code(code)?,
            None => TsPrecision::Ms,
        };
        return Ok((
            metadata,
            WsQueryResult {
                fields_names: Vec::new(),
                fields_types: Vec::new(),
                precision,
                rows: Vec::new(),
            },
        ));
    }
    let (id, meta) = result_meta(query)?;
    let mut handle = ResultHandle {
        id,
        server_released: false,
    };
    match session.fetch_all(&mut handle, &meta, config).await {
        Ok(rows) => Ok((
            metadata,
            WsQueryResult {
                fields_names: meta.fields_names,
                fields_types: meta.fields_types,
                precision: meta.precision,
                rows,
            },
        )),
        Err(error) => {
            if !handle.server_released {
                session.free_result(handle.id).await;
            }
            Err(error)
        }
    }
}

/// 校验 `query` 响应并提取句柄与列元数据。
fn result_meta(query: QueryReply) -> TaosResult<(u64, ResultMeta)> {
    let id = match query.id {
        Some(id) if id != 0 => id,
        _ => {
            return Err(TaosError::Unavailable(
                "ws query 响应缺少结果集 id".to_owned(),
            ))
        }
    };
    let fields_names = query.fields_names.unwrap_or_default();
    let fields_types = query.fields_types.unwrap_or_default();
    if fields_types.is_empty()
        || fields_names.len() != fields_types.len()
        || query.fields_count != Some(fields_types.len())
    {
        return Err(TaosError::Unavailable(
            "ws query 响应列元数据不一致".to_owned(),
        ));
    }
    let precision = precision_from_code(
        query
            .precision
            .ok_or_else(|| TaosError::Unavailable("ws query 响应缺少 precision".to_owned()))?,
    )?;
    Ok((
        id,
        ResultMeta {
            fields_names,
            fields_types,
            precision,
        },
    ))
}

impl<S> RowsSession<'_, S>
where
    S: Sink<Message, Error = WsError> + Stream<Item = Result<Message, WsError>> + Unpin,
{
    /// 发送一条带新 `req_id` 的 Text JSON 请求，返回该 `req_id`。
    async fn send(
        &mut self,
        action: &str,
        mut args: serde_json::Map<String, serde_json::Value>,
    ) -> TaosResult<u64> {
        self.last_req_id += 1;
        let req_id = self.last_req_id;
        args.insert("req_id".to_owned(), req_id.into());
        let payload = serde_json::json!({ "action": action, "args": args }).to_string();
        self.socket
            .send(Message::Text(payload.into()))
            .await
            .map_err(|error| TaosError::Unavailable(format!("ws 发送 {action} 失败: {error}")))?;
        Ok(req_id)
    }

    /// 读下一帧作为 JSON 响应：`code` 必须为 0，且 `req_id` 回显必须配对。
    async fn read_json<T>(&mut self, action: &str, req_id: u64) -> TaosResult<T>
    where
        T: DeserializeOwned,
    {
        let payload = frame_payload(read_frame(&mut *self.socket).await?)?;
        ensure_code_zero(&payload, action)?;
        let echo: EchoReply = parse_reply(&payload, action)?;
        ensure_req_id(echo.req_id, req_id, action)?;
        parse_reply(&payload, action)
    }

    async fn conn(&mut self, config: &TaosConfig) -> TaosResult<()> {
        let mut args = serde_json::Map::new();
        args.insert("user".to_owned(), config.user.clone().into());
        args.insert("password".to_owned(), config.password.clone().into());
        let req_id = self.send("conn", args).await?;
        let _reply: EchoReply = self.read_json("conn", req_id).await?;
        Ok(())
    }

    async fn query(&mut self, sql: &str) -> TaosResult<serde_json::Map<String, serde_json::Value>> {
        let mut args = serde_json::Map::new();
        args.insert("sql".to_owned(), sql.into());
        let req_id = self.send("query", args).await?;
        self.read_json("query", req_id).await
    }

    /// fire-and-forget：服务端对 `free_result` 不回任何帧（03a §3），故只发送不读取。
    /// 发送失败只记日志，不覆盖调用方已取得的业务错误。
    async fn free_result(&mut self, id: u64) {
        if let Err(error) = self.send("free_result", handle_args(id)).await {
            debug!(target: "taosx", %error, "ws free_result 发送失败（连接即将关闭）");
        }
    }
}

/// `fetch` / `fetch_block` / `free_result` 共用参数 `{"id": 句柄}`（`req_id` 由 `send` 补）。
fn handle_args(id: u64) -> serde_json::Map<String, serde_json::Value> {
    let mut args = serde_json::Map::new();
    args.insert("id".to_owned(), id.into());
    args
}

fn parse_reply<T: DeserializeOwned>(payload: &str, action: &str) -> TaosResult<T> {
    serde_json::from_str(payload)
        .map_err(|_| TaosError::Unavailable(format!("ws {action} 响应结构非法")))
}

fn ensure_req_id(echo: Option<u64>, sent: u64, action: &str) -> TaosResult<()> {
    if echo == Some(sent) {
        return Ok(());
    }
    Err(TaosError::Unavailable(format!(
        "ws {action} 响应 req_id 与请求不配对"
    )))
}

#[cfg(test)]
mod tests {
    use super::{encode_result_json, read_result_set};
    use crate::config::TaosConfig;
    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use std::time::{Duration, Instant};
    use tokio_tungstenite::tungstenite::{protocol::Role, Message};
    use tokio_tungstenite::WebSocketStream;

    #[tokio::test]
    async fn ddl_keeps_unknown_metadata_and_never_fetches() {
        let (client, server) = tokio::io::duplex(4096);
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut mock = tokio::spawn(async move {
            let mut actions = Vec::new();
            for stage in ["conn", "query"] {
                let message = server.next().await.expect("请求存在").expect("请求可读");
                let request: serde_json::Value =
                    serde_json::from_str(message.to_text().expect("Text")).expect("JSON");
                actions.push(request["action"].as_str().expect("action").to_owned());
                assert_eq!(request["action"], stage);
                let response = if stage == "query" {
                    json!({"code": 0, "req_id": request["args"]["req_id"], "is_update": true, "affected_rows": 7, "unknown": "保留"})
                } else {
                    json!({"code": 0, "req_id": request["args"]["req_id"]})
                };
                server
                    .send(Message::Text(response.to_string().into()))
                    .await
                    .expect("发送响应");
            }
            let close = server.next().await.expect("关闭帧").expect("关闭可读");
            assert!(close.is_close(), "不得 fetch 或 free_result");
            actions
        });
        let read = tokio::time::timeout(
            Duration::from_secs(2),
            read_result_set(
                &mut client,
                &TaosConfig::default(),
                "CREATE TABLE synthetic_table (value INT)",
            ),
        )
        .await;
        let _ = client.close(None).await;
        let joined = tokio::time::timeout(Duration::from_secs(2), &mut mock).await;
        if joined.is_err() {
            mock.abort();
            let _ = mock.await;
            panic!("DDL mock 超时，句柄已收回");
        }
        let actions = joined.expect("mock 未超时").expect("mock 正常结束");
        let (metadata, result) = read.expect("读取未超时").expect("DDL 成功");
        assert!(result.rows.is_empty(), "DDL 不应返回行数据");
        let body = encode_result_json(
            &metadata,
            &result,
            4096,
            Instant::now() + Duration::from_secs(2),
        )
        .expect("DDL 编码");
        let output: serde_json::Value = serde_json::from_str(&body).expect("JSON");
        assert_eq!(
            output,
            json!({"code": 0, "req_id": 2, "is_update": true, "affected_rows": 7, "unknown": "保留", "data": []})
        );
        assert_eq!(actions, ["conn", "query"]);
    }
}
