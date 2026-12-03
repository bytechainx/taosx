//! 有界异步读批处理器：`query` 请求累积 → 按请求数 / 时间窗口合并下发 → 逐项返回。
//!
//! 与 [`crate::WriteBatcher`] 对称但语义不同：读请求自带等待方（oneshot），
//! 合并下发只是把同一窗口内的多张表查询打包成一次
//! [`crate::TaosPool::query_series_batch`],**不改变单请求的读语义**。
//!
//! ## 触发与时延
//!
//! - 累积达到 `max_requests` 或最老请求已等待超过 `flush_interval` 时立即下发;
//! - 每个 `query` future 自身以 `flush_interval` 为周期尝试下发,保证孤立请求
//!   也不会无限等待(无需后台任务);
//! - 显式 [`ReadBatcher::flush`] / [`ReadBatcher::close`] 立即排空。
//!
//! ## 失败语义
//!
//! - 下发按项隔离:单表失败只回给该请求的 `Err`,不影响同批其他请求;
//! - `close()` 前的在途与待发请求都会完成下发;`close()` 后新 `query` 返回
//!   [`crate::TaosError::Closed`];
//! - 取消:调用方丢弃 `query` future 后,请求仍会随窗口下发,结果发送失败被忽略
//!   (读无副作用,重发安全)。

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{oneshot, Mutex, Notify};

use crate::client::{SeriesQuery, TaosPool};
use crate::error::{TaosError, TaosResult};
use crate::point::TaosPoint;

/// 读批处理器配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadBatcherConfig {
    /// 触发合并下发的待发请求数上限。
    pub max_requests: usize,
    /// 合并窗口:最老请求等待超过该时长后,下一次调度机会立即下发。
    pub flush_interval: Duration,
}

impl Default for ReadBatcherConfig {
    fn default() -> Self {
        Self {
            max_requests: 64,
            flush_interval: Duration::from_millis(20),
        }
    }
}

/// 一次合并下发的结构化报告。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReadBatchReport {
    /// 本次下发包含的请求数。
    pub requests: usize,
    /// 成功返回的请求数。
    pub ok: usize,
    /// 返回 `Err` 的请求数。
    pub failed: usize,
}

/// 待发读请求(含结果回送通道)。
struct PendingRead {
    table: String,
    start_ns: i64,
    end_ns: i64,
    enqueued: Instant,
    reply: oneshot::Sender<TaosResult<Vec<TaosPoint>>>,
}

/// `run_flush` 的内部结果。
enum FlushStep {
    /// 实际完成一次下发。
    Done(ReadBatchReport),
    /// 另一刷写正在进行。
    Busy,
    /// 无待发请求。
    Empty,
}

/// 读批处理器可变状态。
struct Inner {
    pending: VecDeque<PendingRead>,
    /// 刷写进行中(防止并发下发)。
    flushing: bool,
    /// `close()` 已开始:拒绝新 `query`,允许在途排空。
    closing: bool,
    /// `close()` 完成:全部入口拒绝。
    closed: bool,
    config: ReadBatcherConfig,
    total_ok: usize,
    total_failed: usize,
}

/// 异步读批处理器。
pub struct ReadBatcher {
    pool: TaosPool,
    inner: Arc<Mutex<Inner>>,
    /// 刷写完成通知(供 `flush` / `close` 等待在途刷写)。
    flushed: Notify,
}

impl ReadBatcher {
    /// 绑定池与合并窗口配置。
    #[must_use]
    pub fn new(pool: TaosPool, config: ReadBatcherConfig) -> Self {
        Self {
            pool,
            inner: Arc::new(Mutex::new(Inner {
                pending: VecDeque::with_capacity(config.max_requests.min(256)),
                flushing: false,
                closing: false,
                closed: false,
                config,
                total_ok: 0,
                total_failed: 0,
            })),
            flushed: Notify::new(),
        }
    }

    /// 提交单表区间读;按窗口与阈值自动合并下发,返回该表的技术行。
    ///
    /// # Cancellation
    ///
    /// 调用方取消本 future 后,请求仍会留在待发队列并随窗口下发;结果发送失败
    /// 被静默忽略(读无副作用)。需要「取消即撤单」语义的调用方应直接使用
    /// [`crate::TaosPool::query_series`]。
    pub async fn query(
        &self,
        table: &str,
        start_ns: i64,
        end_ns: i64,
    ) -> TaosResult<Vec<TaosPoint>> {
        let (reply, mut received) = oneshot::channel();
        let (should_flush, interval) = {
            let mut guard = self.inner.lock().await;
            if guard.closed || guard.closing {
                return Err(TaosError::Closed("ReadBatcher 已关闭".to_owned()));
            }
            guard.pending.push_back(PendingRead {
                table: table.to_owned(),
                start_ns,
                end_ns,
                enqueued: Instant::now(),
                reply,
            });
            let count = guard.pending.len();
            let stale = guard
                .pending
                .front()
                .map(|pending| pending.enqueued.elapsed() >= guard.config.flush_interval)
                .unwrap_or(false);
            let threshold = guard.config.max_requests.max(1);
            (count >= threshold || stale, guard.config.flush_interval)
        };
        if should_flush {
            let _ = self.run_flush().await;
        }
        let poll_interval = interval.max(Duration::from_millis(1));
        loop {
            tokio::select! {
                result = &mut received => {
                    return result.unwrap_or_else(|_| {
                        Err(TaosError::Closed("ReadBatcher 已关闭(结果通道断开)".to_owned()))
                    });
                }
                _ = tokio::time::sleep(poll_interval) => {
                    let _ = self.run_flush().await;
                }
            }
        }
    }

    /// 立即排空待发队列;无待发返回空报告,另一刷写进行中时等待其完成后重试。
    ///
    /// `close()` 进行中(尚未置 `closed`)仍允许排空;`closed` 后返回 `Closed`。
    pub async fn flush(&self) -> TaosResult<ReadBatchReport> {
        loop {
            match self.run_flush().await? {
                FlushStep::Done(report) => return Ok(report),
                FlushStep::Empty => return Ok(ReadBatchReport::default()),
                FlushStep::Busy => {
                    // 先注册等待再复查标志，避免在检查与注册之间错过唤醒。
                    let notified = self.flushed.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self.inner.lock().await.flushing {
                        notified.await;
                    }
                }
            }
        }
    }

    /// 排空并关闭:在途刷写完成后对剩余待发做最后一次下发,随后拒绝新 `query`。
    ///
    /// 已 `close` 时重复调用返回空报告。
    pub async fn close(&self) -> TaosResult<ReadBatchReport> {
        {
            let mut guard = self.inner.lock().await;
            if guard.closed {
                return Ok(ReadBatchReport::default());
            }
            guard.closing = true;
        }
        // 等在途刷写落地;closing 不阻止 run_flush,只阻止新 query 注册。
        // 先注册等待再复查标志,避免错过唤醒(与 pool.close 的 drained 同款模式)。
        loop {
            let notified = self.flushed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.inner.lock().await.flushing {
                break;
            }
            notified.await;
        }
        let report = match self.run_flush().await? {
            FlushStep::Done(report) => report,
            FlushStep::Empty | FlushStep::Busy => ReadBatchReport::default(),
        };
        self.inner.lock().await.closed = true;
        Ok(report)
    }

    /// 当前待发请求数。
    pub async fn pending_len(&self) -> usize {
        self.inner.lock().await.pending.len()
    }

    /// 会话累计 `(ok, failed)` 请求数。
    pub async fn totals(&self) -> (usize, usize) {
        let guard = self.inner.lock().await;
        (guard.total_ok, guard.total_failed)
    }

    /// 尝试执行一次合并下发。
    ///
    /// `closed` 时拒绝;`closing` 不阻止——关闭路径依赖它完成最后排空。
    async fn run_flush(&self) -> TaosResult<FlushStep> {
        let taken = {
            let mut guard = self.inner.lock().await;
            if guard.closed {
                return Err(TaosError::Closed("ReadBatcher 已关闭".to_owned()));
            }
            if guard.flushing {
                return Ok(FlushStep::Busy);
            }
            if guard.pending.is_empty() {
                return Ok(FlushStep::Empty);
            }
            guard.flushing = true;
            guard.pending.drain(..).collect::<Vec<_>>()
        };

        let queries: Vec<SeriesQuery> = taken
            .iter()
            .map(|pending| {
                SeriesQuery::new(pending.table.clone(), pending.start_ns, pending.end_ns)
            })
            .collect();
        let outcomes = self.pool.query_series_batch(&queries).await;

        let mut report = ReadBatchReport {
            requests: taken.len(),
            ok: 0,
            failed: 0,
        };
        {
            let mut guard = self.inner.lock().await;
            guard.flushing = false;
            for (pending, outcome) in taken.into_iter().zip(outcomes) {
                match outcome.result {
                    Ok(points) => {
                        report.ok += 1;
                        guard.total_ok = guard.total_ok.saturating_add(1);
                        let _ = pending.reply.send(Ok(points));
                    }
                    Err(error) => {
                        report.failed += 1;
                        guard.total_failed = guard.total_failed.saturating_add(1);
                        let _ = pending.reply.send(Err(error));
                    }
                }
            }
        }
        self.flushed.notify_waiters();
        Ok(FlushStep::Done(report))
    }
}
