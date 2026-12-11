//! 建立连接前校验资源上限、超时、端点和认证要求。
// [INPUT]: 依赖 TaosConfig 的字段、硬上限以及 parse 和 endpoint 的校验能力。
// [OUTPUT]: 提供 TaosConfig::validate，按字段顺序返回首个配置错误。
// [POS]: config 的有效性边界，由配置载入、构建器与客户端共用。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use super::parse::{host_is_loopback, valid_host, valid_ident};
use super::{
    TaosConfig, HARD_MAX_BATCH_BYTES, HARD_MAX_BATCH_ROWS, HARD_MAX_CLOSE_TIMEOUT,
    HARD_MAX_IN_FLIGHT, HARD_MAX_QUERY_ROWS, HARD_MAX_RESPONSE_BYTES, HARD_MAX_TIMEOUT,
    HARD_MAX_WRITE_MAX_ATTEMPTS,
};
use crate::error::{TaosError, TaosResult};

impl TaosConfig {
    /// 校验配置合法性（建立连接前 fail-fast）。
    ///
    /// 覆盖硬上限（[`HARD_MAX_IN_FLIGHT`] 等）、超时、主机/端口、备用主机、
    /// 库名标识符、TLS 与远程认证要求。
    ///
    /// # Errors
    ///
    /// 任一字段越界、格式非法或违反远程安全约束时返回 [`TaosError::Config`]。
    pub fn validate(&self) -> TaosResult<()> {
        if self.max_in_flight < 1 || self.max_in_flight > HARD_MAX_IN_FLIGHT {
            return Err(TaosError::Config(format!(
                "max_in_flight 必须为 1..={HARD_MAX_IN_FLIGHT}"
            )));
        }
        if self.batch_max_rows < 1 || self.batch_max_rows > HARD_MAX_BATCH_ROWS {
            return Err(TaosError::Config(format!(
                "batch_max_rows 必须为 1..={HARD_MAX_BATCH_ROWS}"
            )));
        }
        if self.batch_max_bytes < 1 || self.batch_max_bytes > HARD_MAX_BATCH_BYTES {
            return Err(TaosError::Config(format!(
                "batch_max_bytes 必须为 1..={HARD_MAX_BATCH_BYTES}"
            )));
        }
        if self.max_response_bytes < 1 || self.max_response_bytes > HARD_MAX_RESPONSE_BYTES {
            return Err(TaosError::Config(format!(
                "max_response_bytes 必须为 1..={HARD_MAX_RESPONSE_BYTES}"
            )));
        }
        if self.max_query_rows < 1 || self.max_query_rows > HARD_MAX_QUERY_ROWS {
            return Err(TaosError::Config(format!(
                "max_query_rows 必须为 1..={HARD_MAX_QUERY_ROWS}"
            )));
        }
        validate_timeouts(self)?;
        if !valid_host(&self.host) || self.port == 0 {
            return Err(TaosError::Config("host/port 非法".to_owned()));
        }
        for host in &self.hosts {
            if !valid_host(host) {
                return Err(TaosError::Config(format!("备用 host 非法: {host}")));
            }
        }
        if self.write_max_attempts == 0 {
            return Err(TaosError::Config("write_max_attempts 必须 ≥ 1".to_owned()));
        }
        if self.write_max_attempts > HARD_MAX_WRITE_MAX_ATTEMPTS {
            return Err(TaosError::Config(format!(
                "write_max_attempts 必须为 1..={HARD_MAX_WRITE_MAX_ATTEMPTS}（当前 {}）",
                self.write_max_attempts
            )));
        }
        if !self.database.is_empty() && !valid_ident(&self.database) {
            return Err(TaosError::Config("database 标识符非法".to_owned()));
        }
        if self.user.trim().is_empty() {
            return Err(TaosError::Config("user 不能为空".to_owned()));
        }
        if self.tls_ca_file.is_some() && !self.tls {
            return Err(TaosError::Config(
                "配置 tls_ca_file 时必须启用 tls".to_owned(),
            ));
        }
        if !host_is_loopback(&self.host) {
            if !self.tls {
                return Err(TaosError::Config("远程 TDengine 必须使用 TLS".to_owned()));
            }
            if self.password.trim().is_empty() {
                return Err(TaosError::Config(
                    "远程 TDengine 必须配置认证密码".to_owned(),
                ));
            }
        }
        // 结构化解析最终端点：拒绝无法构成合法 URL 的 host/port 组合。
        self.rest_sql_endpoint()?;
        self.native_ws_endpoint()?;
        Ok(())
    }
}

fn validate_timeouts(config: &TaosConfig) -> TaosResult<()> {
    if config.timeout.is_zero() {
        return Err(TaosError::Config(format!(
            "timeout 必须大于 0（当前 {:.0?}）",
            config.timeout
        )));
    }
    if config.acquire_timeout.is_zero() {
        return Err(TaosError::Config(format!(
            "acquire_timeout 必须大于 0（当前 {:.0?}）",
            config.acquire_timeout
        )));
    }
    if config.close_timeout.is_zero() {
        return Err(TaosError::Config(format!(
            "close_timeout 必须大于 0（当前 {:.0?}）",
            config.close_timeout
        )));
    }
    if config.close_timeout > HARD_MAX_CLOSE_TIMEOUT {
        return Err(TaosError::Config(format!(
            "close_timeout 超过上限 {:.0?}（当前 {:.0?}）",
            HARD_MAX_CLOSE_TIMEOUT, config.close_timeout
        )));
    }
    if config.timeout > HARD_MAX_TIMEOUT {
        return Err(TaosError::Config(format!(
            "timeout 超过上限 {:.0?}（当前 {:.0?}）",
            HARD_MAX_TIMEOUT, config.timeout
        )));
    }
    if config.acquire_timeout > HARD_MAX_TIMEOUT {
        return Err(TaosError::Config(format!(
            "acquire_timeout 超过上限 {:.0?}（当前 {:.0?}）",
            HARD_MAX_TIMEOUT, config.acquire_timeout
        )));
    }
    Ok(())
}
