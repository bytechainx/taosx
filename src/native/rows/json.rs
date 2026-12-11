//! 将类型化 WebSocket 结果集编码成有界 JSON。
// [INPUT]: 依赖 raw_block 的类型化结果以及 query 元数据。
// [OUTPUT]: 提供受字节上限和截止时间约束的 JSON 编码。
// [POS]: rows 的输出边界，为 native 的字符串入口合并元数据和行值。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::io::Write;
use std::time::Instant;

use crate::error::{TaosError, TaosResult};
use crate::native::raw_block::{WsQueryResult, WsValue};

/// 私有编码缓冲只接收限额内的实际 JSON 字节，逐次写入及结束时核 deadline。
struct JsonOutput {
    bytes: Vec<u8>,
    limit: usize,
    deadline: Instant,
    limit_exceeded: bool,
}

impl JsonOutput {
    fn failure(&self) -> TaosError {
        if Instant::now() >= self.deadline {
            TaosError::Timeout("ws JSON 转换超时".to_owned())
        } else if self.limit_exceeded {
            TaosError::Unavailable("ws JSON 输出超过 max_response_bytes".to_owned())
        } else {
            TaosError::Serialization("ws JSON 输出编码失败".to_owned())
        }
    }

    fn append(&mut self, bytes: &[u8]) -> TaosResult<()> {
        self.write_all(bytes).map_err(|_| self.failure())
    }

    fn finish(self) -> TaosResult<String> {
        if Instant::now() >= self.deadline {
            return Err(self.failure());
        }
        let deadline = self.deadline;
        let text = String::from_utf8(self.bytes)
            .map_err(|_| TaosError::Serialization("ws JSON 输出不是 UTF-8".to_owned()))?;
        if Instant::now() >= deadline {
            return Err(TaosError::Timeout("ws JSON 转换超时".to_owned()));
        }
        Ok(text)
    }
}

impl Write for JsonOutput {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if Instant::now() >= self.deadline {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "JSON 转换超时",
            ));
        }
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            self.limit_exceeded = true;
            return Err(std::io::Error::other("JSON 输出超过字节上限"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// 原 String 入口的本地表示；保留未知 query 元数据，仅替换 data 为完整结果行。
pub(in crate::native) fn encode_result_json(
    metadata: &serde_json::Map<String, serde_json::Value>,
    result: &WsQueryResult,
    limit: usize,
    deadline: Instant,
) -> TaosResult<String> {
    let mut output = JsonOutput {
        bytes: Vec::new(),
        limit,
        deadline,
        limit_exceeded: false,
    };
    output.append(b"{")?;
    for (name, value) in metadata {
        if name == "data" {
            continue;
        }
        serde_json::to_writer(&mut output, name).map_err(|_| output.failure())?;
        output.append(b":")?;
        serde_json::to_writer(&mut output, value).map_err(|_| output.failure())?;
        output.append(b",")?;
    }
    output.append(b"\"data\":[")?;
    for (row_index, row) in result.rows.iter().enumerate() {
        if row_index != 0 {
            output.append(b",")?;
        }
        output.append(b"[")?;
        for (column_index, value) in row.iter().enumerate() {
            if column_index != 0 {
                output.append(b",")?;
            }
            let encoded = match value {
                WsValue::Null => serde_json::to_writer(&mut output, &serde_json::Value::Null),
                WsValue::Bool(value) => serde_json::to_writer(&mut output, value),
                WsValue::Int(value) | WsValue::Timestamp { value, .. } => {
                    serde_json::to_writer(&mut output, value)
                }
                WsValue::UInt(value) => serde_json::to_writer(&mut output, value),
                WsValue::Text(value) => serde_json::to_writer(&mut output, value),
                WsValue::Bytes(value) => serde_json::to_writer(&mut output, value),
                WsValue::Decimal(decimal) => {
                    decimal.validate()?;
                    let canonical = decimal.to_canonical_string();
                    serde_json::to_writer(&mut output, &canonical)
                }
                WsValue::Float(value) => {
                    if !value.is_finite() {
                        return Err(TaosError::Serialization(
                            "ws JSON 不接受非有限浮点数".to_owned(),
                        ));
                    }
                    serde_json::to_writer(&mut output, value)
                }
                WsValue::Double(value) => {
                    if !value.is_finite() {
                        return Err(TaosError::Serialization(
                            "ws JSON 不接受非有限浮点数".to_owned(),
                        ));
                    }
                    serde_json::to_writer(&mut output, value)
                }
            };
            encoded.map_err(|_| output.failure())?;
        }
        output.append(b"]")?;
    }
    output.append(b"]}")?;
    output.finish()
}

#[cfg(test)]
mod tests {
    use super::{encode_result_json, JsonOutput};
    use crate::config::TsPrecision;
    use crate::error::TaosError;
    use crate::native::raw_block::{WsQueryResult, WsValue};
    use serde_json::json;
    use std::time::{Duration, Instant};

    fn result(rows: Vec<Vec<WsValue>>) -> WsQueryResult {
        WsQueryResult {
            fields_names: Vec::new(),
            fields_types: Vec::new(),
            precision: TsPrecision::Ns,
            rows,
        }
    }

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(5)
    }

    #[test]
    fn json_output_maps_all_values_without_integer_rounding() {
        let metadata = json!({"precision": 2, "unknown": {"kept": true}, "data": ["old"]})
            .as_object()
            .expect("对象")
            .clone();
        let values = result(vec![vec![
            WsValue::Null,
            WsValue::Bool(true),
            WsValue::Int(i64::MIN),
            WsValue::UInt(u64::MAX),
            WsValue::Float(1.5),
            WsValue::Double(-2.25),
            WsValue::Timestamp {
                value: i64::MAX,
                precision: TsPrecision::Ns,
            },
            WsValue::Text("中\"\n".into()),
            WsValue::Bytes(vec![0, 128, 255]),
        ]]);
        let body = encode_result_json(&metadata, &values, 4096, deadline()).expect("完整编码");
        let decoded: serde_json::Value = serde_json::from_str(&body).expect("JSON");
        assert_eq!(
            decoded,
            json!({
                "precision": 2, "unknown": {"kept": true},
                "data": [[null, true, i64::MIN, u64::MAX, 1.5, -2.25, i64::MAX, "中\"\n", [0, 128, 255]]]
            })
        );
        assert_eq!(metadata["data"], json!(["old"]));
    }

    #[test]
    fn json_output_keeps_unknown_integer_beyond_u64() {
        let metadata: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(r#"{"extra":18446744073709551617}"#)
                .expect("超出 u64 的 JSON 整数");
        let output = encode_result_json(&metadata, &result(Vec::new()), 1024, deadline())
            .expect("保留整数原值");
        assert_eq!(output, r#"{"extra":18446744073709551617,"data":[]}"#);
        assert!(metadata["extra"].is_number());
        assert_eq!(metadata["extra"].to_string(), "18446744073709551617");
    }

    #[test]
    fn json_output_budget_counts_metadata_escaping_and_bytes() {
        let metadata = json!({"unknown": "\"\n中"})
            .as_object()
            .expect("对象")
            .clone();
        let values = result(vec![vec![
            WsValue::Text("\"\n中".into()),
            WsValue::Bytes(vec![255, 128, 0]),
        ]]);
        let full = encode_result_json(&metadata, &values, 4096, deadline()).expect("参考输出");
        assert_eq!(
            full,
            "{\"unknown\":\"\\\"\\n中\",\"data\":[[\"\\\"\\n中\",[255,128,0]]]}"
        );
        assert_eq!(
            encode_result_json(&metadata, &values, full.len(), deadline()).expect("恰好上限"),
            full
        );
        assert!(matches!(
            encode_result_json(&metadata, &values, full.len() - 1, deadline()),
            Err(TaosError::Unavailable(_))
        ));
        assert!(matches!(
            encode_result_json(&metadata, &values, 0, deadline()),
            Err(TaosError::Unavailable(_))
        ));
    }

    #[test]
    fn json_output_rejects_non_finite_values() {
        for value in [
            WsValue::Float(f32::NAN),
            WsValue::Float(f32::INFINITY),
            WsValue::Float(f32::NEG_INFINITY),
            WsValue::Double(f64::NAN),
            WsValue::Double(f64::INFINITY),
            WsValue::Double(f64::NEG_INFINITY),
        ] {
            assert!(matches!(
                encode_result_json(
                    &serde_json::Map::new(),
                    &result(vec![vec![value]]),
                    4096,
                    deadline()
                ),
                Err(TaosError::Serialization(_))
            ));
        }
    }

    #[test]
    fn json_output_checks_expiry_before_writes_and_at_finish() {
        assert!(matches!(
            encode_result_json(
                &serde_json::Map::new(),
                &result(Vec::new()),
                4096,
                Instant::now()
            ),
            Err(TaosError::Timeout(_))
        ));
        let mut output = JsonOutput {
            bytes: Vec::new(),
            limit: 4096,
            deadline: deadline(),
            limit_exceeded: false,
        };
        output.append(b"{}").expect("期限内写入");
        output.deadline = Instant::now();
        assert!(matches!(output.finish(), Err(TaosError::Timeout(_))));
    }

    #[test]
    fn json_output_encodes_decimal_as_canonical_string_and_rejects_bad_scale() {
        let valid = crate::wire::RawDecimal::new(-98_765_432_109_876_543_210_i128, 6)
            .expect("合法 RawDecimal");
        let body = encode_result_json(
            &serde_json::Map::new(),
            &result(vec![vec![WsValue::Decimal(valid)]]),
            4096,
            deadline(),
        )
        .expect("Decimal 编码");
        let decoded: serde_json::Value = serde_json::from_str(&body).expect("JSON");
        assert_eq!(decoded["data"], json!([["-98765432109876.543210"]]));

        let invalid = crate::wire::RawDecimal {
            mantissa: 1,
            scale: 19,
        };
        assert!(matches!(
            encode_result_json(
                &serde_json::Map::new(),
                &result(vec![vec![WsValue::Decimal(invalid)]]),
                4096,
                deadline()
            ),
            Err(TaosError::Invalid(_))
        ));
    }
}
