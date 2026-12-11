//! 请求并校验 WebSocket 结果集的数据块。
// [INPUT]: 依赖 RowsSession 的请求序号、结果集句柄和 raw_block 解码器。
// [OUTPUT]: 提供有界块抓取，返回聚合行值并记录服务端释放状态。
// [POS]: rows 的 fetch 协议边界，校验元数据、帧路由和资源限额。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use futures_util::{Sink, Stream};
use serde::Deserialize;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

use super::{
    ensure_req_id, handle_args, parse_reply, EchoReply, ResultHandle, ResultMeta, RowsSession,
};
use crate::config::TaosConfig;
use crate::error::{TaosError, TaosResult};
use crate::native::raw_block::{decode_raw_block, WsValue};
use crate::native::{frame_kind, frame_payload, parse_status_code, read_frame};

/// `fetch_block` 二进制帧头长度：`timing` u64 LE + `id` u64 LE（03a §2，3.x 格式）。
const BLOCK_FRAME_HEADER_LEN: usize = 16;

/// `fetch` 成功响应（03a §1）；`completed:true` 时无 `lengths` / `rows`。
#[derive(Deserialize)]
struct FetchReply {
    req_id: Option<u64>,
    id: Option<u64>,
    #[serde(default)]
    completed: bool,
    lengths: Option<Vec<u32>>,
    rows: Option<usize>,
}

/// 在途 `fetch_block`：二进制帧只带 `id`，靠它映射回发出该请求的 `req_id`。
struct InFlightBlock {
    req_id: u64,
    result_id: u64,
}

impl<S> RowsSession<'_, S>
where
    S: Sink<Message, Error = WsError> + Stream<Item = Result<Message, WsError>> + Unpin,
{
    /// 循环 `fetch` / `fetch_block` 直到 `completed:true`。
    ///
    /// 返回 `Err` 时由调用方依据 `handle.server_released` 决定是否 `free_result`。
    pub(super) async fn fetch_all(
        &mut self,
        handle: &mut ResultHandle,
        meta: &ResultMeta,
        config: &TaosConfig,
    ) -> TaosResult<Vec<Vec<WsValue>>> {
        let mut rows: Vec<Vec<WsValue>> = Vec::new();
        let mut block_budget = config.max_response_bytes;
        let mut text_budget = config.max_response_bytes;
        loop {
            let fetch_req_id = self.send("fetch", handle_args(handle.id)).await?;
            let payload = frame_payload(read_frame(&mut *self.socket).await?)?;
            let code = parse_status_code(&payload)?;
            if code != 0 {
                // fetch 出错：服务端已自动释放结果集（03a §1），不得再 free_result。
                handle.server_released = true;
                return Err(TaosError::Unavailable(format!(
                    "ws fetch 被服务端拒绝: code={code}"
                )));
            }
            let reply: FetchReply = parse_reply(&payload, "fetch")?;
            ensure_req_id(reply.req_id, fetch_req_id, "fetch")?;
            if reply.id != Some(handle.id) {
                return Err(TaosError::Unavailable(
                    "ws fetch 响应 id 与结果集句柄不符".to_owned(),
                ));
            }
            if reply.completed {
                // 取完：服务端已自动释放，free_result 非必需。
                handle.server_released = true;
                return Ok(rows);
            }
            let block_rows = match reply.rows {
                Some(count) if count > 0 => count,
                _ => return Err(TaosError::Unavailable("ws fetch 未完成却无行数".to_owned())),
            };
            let lengths = reply
                .lengths
                .filter(|lengths| lengths.len() == meta.fields_types.len())
                .ok_or_else(|| {
                    TaosError::Unavailable("ws fetch 响应 lengths 与列数不符".to_owned())
                })?;
            if rows.len().saturating_add(block_rows) > config.max_query_rows {
                return Err(TaosError::Unavailable(format!(
                    "ws 结果超过 max_query_rows={}",
                    config.max_query_rows
                )));
            }

            let block_req_id = self.send("fetch_block", handle_args(handle.id)).await?;
            let in_flight = InFlightBlock {
                req_id: block_req_id,
                result_id: handle.id,
            };
            let frame = match read_frame(&mut *self.socket).await? {
                Message::Binary(bytes) => bytes,
                Message::Text(text) => {
                    return Err(fetch_block_text_error(text.as_str(), &in_flight))
                }
                other => {
                    return Err(TaosError::Unavailable(format!(
                        "ws fetch_block 响应帧类型非法: {}",
                        frame_kind(&other)
                    )))
                }
            };
            let block = route_block_frame(&frame, &in_flight)?;
            block_budget = block_budget.checked_sub(block.len()).ok_or_else(|| {
                TaosError::Unavailable(format!(
                    "ws 累计块字节超过 max_response_bytes={}",
                    config.max_response_bytes
                ))
            })?;
            let decoded =
                decode_raw_block(block, &meta.fields_types, meta.precision, &mut text_budget)?;
            if decoded.rows.len() != block_rows || decoded.col_lengths != lengths {
                return Err(TaosError::Serialization(
                    "raw block 解码失败: nrows / 列长与 fetch 响应不符".to_owned(),
                ));
            }
            rows.extend(decoded.rows);
        }
    }
}

/// 按头内 `id` 把二进制帧路由到在途 `fetch_block`，返回 raw block 载荷（`[16..)`）。
///
/// `timing` 只是服务端耗时（纳秒），不参与判定。
fn route_block_frame<'f>(frame: &'f [u8], in_flight: &InFlightBlock) -> TaosResult<&'f [u8]> {
    let (header, block) = frame
        .split_at_checked(BLOCK_FRAME_HEADER_LEN)
        .ok_or_else(|| {
            TaosError::Unavailable("ws fetch_block 二进制帧短于 16 字节头".to_owned())
        })?;
    let mut id_bytes = [0u8; 8];
    id_bytes.copy_from_slice(&header[8..16]);
    let id = u64::from_le_bytes(id_bytes);
    if id != in_flight.result_id {
        return Err(TaosError::Unavailable(format!(
            "ws 二进制帧 id={id} 无对应在途 fetch_block（req_id={}）",
            in_flight.req_id
        )));
    }
    Ok(block)
}

/// `fetch_block` 收到 Text 帧：按 JSON 错误帧处理（双形态），绝不当二进制块解析。
fn fetch_block_text_error(text: &str, in_flight: &InFlightBlock) -> TaosError {
    match parse_status_code(text) {
        Ok(0) => TaosError::Unavailable(
            "ws fetch_block 期望 Binary 块，收到 code=0 的 Text 帧".to_owned(),
        ),
        Ok(code) => {
            // 错误帧只带 req_id 不带 id；不配对时仍是错误，只在消息里区分。
            let paired = parse_reply::<EchoReply>(text, "fetch_block")
                .is_ok_and(|echo| echo.req_id == Some(in_flight.req_id));
            let suffix = if paired { "" } else { "（req_id 不配对）" };
            TaosError::Unavailable(format!("ws fetch_block 被服务端拒绝: code={code}{suffix}"))
        }
        Err(error) => error,
    }
}
