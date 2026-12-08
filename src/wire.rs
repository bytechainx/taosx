//! `TDengine` 协议线格式（wire）数值与时间键安全原语。
//!
//! 保持零内部依赖（严禁依赖 `type/*` 领域仓），仅提供协议层无损承载与碰撞防护辅助：
//! - [`RawDecimal`]：定点数原始载体（`mantissa × 10^-scale`，约束 `scale <= 18`）；
//! - [`format_i64_safe_json_str`]：64 位整数安全转十进制字符串，规避下游 JSON/JS 浮点 53 位精度截断；
//! - [`check_same_ns_collision`]：同序列键下的同纳秒多事件碰撞检测，避免 `TDengine` 主键静默覆盖。

use std::collections::BTreeSet;
use std::fmt;

use crate::error::{TaosError, TaosResult};

/// [`RawDecimal`] 允许的最大小数位数（`scale <= 18`）。
pub const MAX_RAW_DECIMAL_SCALE: u8 = 18;

/// `TDengine` 定点数原始线格式载体（数值等于 `mantissa × 10^-scale`）。
///
/// 保持无损整型尾数与小数位分离，供消费仓无损转换为领域定点数类型；
/// `scale` 上限为 [`Self::MAX_SCALE`]（18）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RawDecimal {
    /// 缩放后的整数尾数（含符号）。
    pub mantissa: i128,
    /// 十进制小数位数（合法范围 `0..=18`）。
    pub scale: u8,
}

impl RawDecimal {
    /// 允许的最大小数位数（`18`）。
    pub const MAX_SCALE: u8 = MAX_RAW_DECIMAL_SCALE;

    /// 构造受检的 [`RawDecimal`]。
    ///
    /// # Errors
    ///
    /// `scale > 18` 时返回 [`TaosError::Invalid`]。
    pub fn new(mantissa: i128, scale: u8) -> TaosResult<Self> {
        let value = Self { mantissa, scale };
        value.validate()?;
        Ok(value)
    }

    /// 校验 `scale` 是否落在合法范围内（`<= 18`）。
    ///
    /// # Errors
    ///
    /// `self.scale > 18` 时返回 [`TaosError::Invalid`]。
    pub fn validate(&self) -> TaosResult<()> {
        if self.scale > Self::MAX_SCALE {
            return Err(TaosError::Invalid(format!(
                "RawDecimal scale={} 超过上限 {}",
                self.scale,
                Self::MAX_SCALE
            )));
        }
        Ok(())
    }

    /// 格式化为规范十进制字符串（无浮点转换、无科学计数法、支持 `i128::MIN`）。
    #[must_use]
    pub fn to_canonical_string(&self) -> String {
        if self.scale == 0 {
            return self.mantissa.to_string();
        }
        let negative = self.mantissa < 0;
        let digits = self.mantissa.unsigned_abs().to_string();
        let scale = usize::from(self.scale);
        let sign = if negative { "-" } else { "" };
        if digits.len() <= scale {
            let leading_zeros = "0".repeat(scale - digits.len());
            format!("{sign}0.{leading_zeros}{digits}")
        } else {
            let split_at = digits.len() - scale;
            let (int_part, frac_part) = digits.split_at(split_at);
            format!("{sign}{int_part}.{frac_part}")
        }
    }
}

impl fmt::Display for RawDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_canonical_string())
    }
}

/// 将 `i64` 格式化为十进制字符串以便经 JSON 安全透传。
///
/// IEEE-754 `f64` 安全整数上限为 `2^53 - 1`（`9_007_199_254_740_991`），
/// 纳秒时间戳（约 `1.7e18`）与大整型 ID 经 JSON 字符串传递可避免下游浮点舍入。
#[must_use]
pub fn format_i64_safe_json_str(v: i64) -> String {
    v.to_string()
}

/// 检测同序列键下是否存在同纳秒时间戳碰撞。
///
/// `TDengine` 单张子表以 `ts` 作为唯一主键，相同 `(series_key, timestamp_ns)`
/// 写入会按库 `UPDATE` 策略静默覆盖或丢弃。本函数在写入前检查给定批次中的
/// `(series_key, timestamp_ns)` 二元组：同一 `series_key` 出现重复纳秒时间戳时
/// 立即返回 [`TaosError::Invalid`]；不同 `series_key` 共享同一纳秒允许通过。
///
/// # Errors
///
/// 检测到同 `series_key` + 同 `timestamp_ns` 重复时返回 [`TaosError::Invalid`]。
pub fn check_same_ns_collision<'a, I>(entries: I) -> TaosResult<()>
where
    I: IntoIterator<Item = (&'a str, i64)>,
{
    let mut seen: BTreeSet<(&'a str, i64)> = BTreeSet::new();
    for (series_key, timestamp_ns) in entries {
        if !seen.insert((series_key, timestamp_ns)) {
            return Err(TaosError::Invalid(format!(
                "检测到同纳秒时间戳碰撞: key={series_key}, timestamp_ns={timestamp_ns}"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_decimal_constructs_and_formats_canonically() {
        assert_eq!(
            RawDecimal::new(0, 0).expect("zero").to_canonical_string(),
            "0"
        );
        assert_eq!(
            RawDecimal::new(0, 2)
                .expect("zero scale 2")
                .to_canonical_string(),
            "0.00"
        );
        assert_eq!(
            RawDecimal::new(123_456, 3)
                .expect("positive")
                .to_canonical_string(),
            "123.456"
        );
        assert_eq!(
            RawDecimal::new(-5, 4)
                .expect("neg frac")
                .to_canonical_string(),
            "-0.0005"
        );
        assert_eq!(
            RawDecimal::new(1, 18)
                .expect("max scale 18")
                .to_canonical_string(),
            "0.000000000000000001"
        );
        assert_eq!(
            RawDecimal::new(i128::MIN, 0)
                .expect("i128 min")
                .to_canonical_string(),
            "-170141183460469231731687303715884105728"
        );
        assert_eq!(
            RawDecimal::new(i128::MIN, 18)
                .expect("i128 min scale 18")
                .to_canonical_string(),
            "-170141183460469231731.687303715884105728"
        );
        assert_eq!(
            RawDecimal::new(4_250, 2).expect("display").to_string(),
            "42.50"
        );
    }

    #[test]
    fn raw_decimal_rejects_scale_over_18() {
        for bad_scale in [19u8, 20, 38, u8::MAX] {
            let err = RawDecimal::new(123, bad_scale).expect_err("scale > 18 必须拒绝");
            assert!(
                matches!(err, TaosError::Invalid(_)),
                "scale={bad_scale}: {err:?}"
            );
            let manual = RawDecimal {
                mantissa: 123,
                scale: bad_scale,
            };
            assert!(matches!(manual.validate(), Err(TaosError::Invalid(_))));
        }
    }

    #[test]
    fn format_i64_safe_json_str_preserves_full_64bit_precision() {
        assert_eq!(format_i64_safe_json_str(0), "0");
        assert_eq!(
            format_i64_safe_json_str(9_007_199_254_740_993),
            "9007199254740993"
        );
        assert_eq!(format_i64_safe_json_str(i64::MAX), "9223372036854775807");
        assert_eq!(format_i64_safe_json_str(i64::MIN), "-9223372036854775808");
    }

    #[test]
    fn check_same_ns_collision_detects_duplicates_per_series_only() {
        // 空集合通过
        check_same_ns_collision(std::iter::empty()).expect("空集合通过");

        // 同序列不同时间戳 + 不同序列同时间戳均通过
        let ok_batch = [
            ("BTC/USDT", 1_700_000_000_000_000_001),
            ("BTC/USDT", 1_700_000_000_000_000_002),
            ("ETH/USDT", 1_700_000_000_000_000_001),
        ];
        check_same_ns_collision(ok_batch).expect("无同序列同 ns 碰撞必须通过");

        // 同序列同时间戳必拒
        let colliding = [
            ("BTC/USDT", 1_700_000_000_000_000_001),
            ("ETH/USDT", 1_700_000_000_000_000_001),
            ("BTC/USDT", 1_700_000_000_000_000_001),
        ];
        let err = check_same_ns_collision(colliding).expect_err("同序列同 ns 碰撞必须拒绝");
        assert!(matches!(err, TaosError::Invalid(_)));
        assert!(err.to_string().contains("BTC/USDT"));
        assert!(err.to_string().contains("1700000000000000001"));
    }
}
