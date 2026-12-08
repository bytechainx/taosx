//! 有界异步读批处理器：`query` 请求累积 → 按请求数 / 时间窗口合并下发 → 逐项返回。
//!
//! 与 [`crate::WriteBatcher`] 对称但语义不同：读请求自带等待方（oneshot），
//! 合并下发只是把同一窗口内的多张表查询打包成一次
//! [`crate::TaosPool::query_series_batch`],**不改变单请求的读语义**。
//!
//! ## 触发与时延
//!
//! - 累积达到 `max_requests` 或最老请求已等待超过 `flush_interval` 时立即下发;
//! - 每批首项启动独立窗口任务。窗口到期时等待刷写锁并下发;
//! - 每次已开始的刷写由独立任务完成;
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
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::sync::{oneshot, watch, Mutex as AsyncMutex, OwnedMutexGuard};
use tokio::time::Instant;

use crate::client::{SeriesQuery, SeriesQueryOutcome, TaosPool};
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
    reply: oneshot::Sender<TaosResult<Vec<TaosPoint>>>,
}

type CloseCompletion = watch::Receiver<Option<Result<ReadBatchReport, ()>>>;

/// 读批处理器可变状态。
struct Inner {
    pending: VecDeque<PendingRead>,
    window: Option<oneshot::Sender<()>>,
    closing: Option<CloseCompletion>,
    /// `close()` 完成:全部入口拒绝。
    closed: bool,
    config: ReadBatcherConfig,
    total_ok: usize,
    total_failed: usize,
    #[cfg(test)]
    panic_on_flush: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FlushMode {
    Normal,
    Close,
}

/// 异步读批处理器。
///
/// `query()`、`flush()` 和 `close()` 需要启用了时间驱动的 Tokio 运行时上下文。
/// 运行时整体关闭会中止托管后台任务。
pub struct ReadBatcher {
    pool: TaosPool,
    inner: Arc<Mutex<Inner>>,
    flushing: Arc<AsyncMutex<()>>,
}

impl std::fmt::Debug for ReadBatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadBatcher")
            .field("pool", &self.pool)
            .finish_non_exhaustive()
    }
}

impl ReadBatcher {
    /// 绑定池与合并窗口配置。
    #[must_use]
    pub fn new(pool: TaosPool, config: ReadBatcherConfig) -> Self {
        Self {
            pool,
            inner: Arc::new(Mutex::new(Inner {
                pending: VecDeque::with_capacity(config.max_requests.min(256)),
                window: None,
                closing: None,
                closed: false,
                config,
                total_ok: 0,
                total_failed: 0,
                #[cfg(test)]
                panic_on_flush: false,
            })),
            flushing: Arc::new(AsyncMutex::new(())),
        }
    }

    /// 提交单表区间读;按窗口与阈值自动合并下发,返回该表的技术行。
    ///
    /// # Cancellation
    ///
    /// 取消后,待发请求仍会随窗口下发,已开始的刷写会继续完成。
    /// 结果发送失败被静默忽略。需要「取消即撤单」语义的调用方应直接使用
    /// [`crate::TaosPool::query_series`]。
    /// # Errors
    ///
    /// 缺少 Tokio 运行时返回 [`TaosError::Unavailable`]；批处理器已关闭/关闭中返回
    /// [`TaosError::Closed`]；底层查询失败时透传对应的 [`TaosError`]。
    pub async fn query(
        &self,
        table: &str,
        start_ns: i64,
        end_ns: i64,
    ) -> TaosResult<Vec<TaosPoint>> {
        let handle = runtime_handle()?;
        let (reply, received) = oneshot::channel();
        let flush =
            {
                let mut guard = lock_inner(&self.inner);
                if guard.closing.is_some() {
                    return Err(closed_error());
                }
                guard.pending.push_back(PendingRead {
                    table: table.to_owned(),
                    start_ns,
                    end_ns,
                    reply,
                });
                let flush = if guard.pending.len() >= guard.config.max_requests.max(1) {
                    Arc::clone(&self.flushing).try_lock_owned().ok()
                } else {
                    None
                };
                if flush.is_none() && guard.window.is_none() {
                    let started = Instant::now();
                    let interval = guard.config.flush_interval.max(Duration::from_millis(1));
                    let (cancel, mut cancelled) = oneshot::channel();
                    guard.window = Some(cancel);
                    let batcher = self.task_context();
                    let timer_handle = handle.clone();
                    handle.spawn(async move {
                    let flush = tokio::select! {
                        biased;
                        _ = &mut cancelled => return,
                        flush = async {
                            tokio::time::sleep(interval.saturating_sub(started.elapsed())).await;
                            Arc::clone(&batcher.flushing).lock_owned().await
                        } => flush,
                    };
                    // 前一刷写可能在取消信号与获取锁的两次轮询之间排空旧批次。
                    if matches!(cancelled.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
                        let _ = batcher.run_flush(&timer_handle, flush, FlushMode::Normal).await;
                    }
                });
                }
                flush
            };
        if let Some(flush) = flush {
            let _ = self.run_flush(&handle, flush, FlushMode::Normal).await;
        }
        received
            .await
            .unwrap_or_else(|_| Err(TaosError::Closed("ReadBatcher 已关闭(结果通道断开)".into())))
    }

    /// 立即排空待发队列;无待发返回空报告,另一刷写进行中时等待其完成后重试。
    ///
    /// `close()` 进行中(尚未置 `closed`)仍允许排空;`closed` 后返回 `Closed`。
    ///
    /// # Errors
    ///
    /// 缺少 Tokio 运行时或刷写任务中止返回 [`TaosError::Unavailable`]；已关闭返回 [`TaosError::Closed`]。
    pub async fn flush(&self) -> TaosResult<ReadBatchReport> {
        let handle = runtime_handle()?;
        let flush = Arc::clone(&self.flushing).lock_owned().await;
        self.run_flush(&handle, flush, FlushMode::Normal).await
    }

    /// 排空并关闭:在途刷写完成后对剩余待发做最后一次下发,随后拒绝新 `query`。
    ///
    /// 取消等待不会中止排空。关闭进行中的调用共享同一结果，关闭完成后返回空报告。
    ///
    /// # Errors
    ///
    /// 缺少 Tokio 运行时或关闭排空任务异常中止返回 [`TaosError::Unavailable`]。
    pub async fn close(&self) -> TaosResult<ReadBatchReport> {
        let handle = runtime_handle()?;
        let mut completion = {
            let mut guard = lock_inner(&self.inner);
            if guard.closed {
                return Ok(ReadBatchReport::default());
            }
            guard
                .closing
                .get_or_insert_with(|| {
                    let (done, completion) = watch::channel(None);
                    let batcher = self.task_context();
                    let close_handle = handle.clone();
                    handle.spawn(async move {
                        let flush = Arc::clone(&batcher.flushing).lock_owned().await;
                        let result = batcher
                            .run_flush(&close_handle, flush, FlushMode::Close)
                            .await;
                        done.send_replace(Some(result.map_err(|_| ())));
                    });
                    completion
                })
                .clone()
        };
        let result = *completion
            .wait_for(Option::is_some)
            .await
            .map_err(|_| interrupted_error())?;
        result
            .ok_or_else(interrupted_error)?
            .map_err(|()| interrupted_error())
    }

    /// 当前待发请求数。
    pub async fn pending_len(&self) -> usize {
        let len = lock_inner(&self.inner).pending.len();
        std::future::ready(len).await
    }

    /// 会话累计 `(ok, failed)` 请求数。
    pub async fn totals(&self) -> (usize, usize) {
        let totals = {
            let guard = lock_inner(&self.inner);
            (guard.total_ok, guard.total_failed)
        };
        std::future::ready(totals).await
    }

    fn task_context(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            inner: Arc::clone(&self.inner),
            flushing: Arc::clone(&self.flushing),
        }
    }

    async fn run_flush(
        &self,
        handle: &Handle,
        flush: OwnedMutexGuard<()>,
        mode: FlushMode,
    ) -> TaosResult<ReadBatchReport> {
        let should_close = mode == FlushMode::Close;
        let taken = {
            let mut guard = lock_inner(&self.inner);
            if guard.closed {
                return Err(closed_error());
            }
            if guard.pending.is_empty() {
                guard.closed |= should_close;
                return Ok(ReadBatchReport::default());
            }
            // 丢弃发送端，取消旧批次的窗口，包含还在等待刷写锁的窗口任务。
            guard.window = None;
            guard.pending.drain(..).collect()
        };

        let settlement = BatchSettlementGuard {
            inner: Arc::clone(&self.inner),
            taken: Some(taken),
            close: should_close,
        };
        let pool = self.pool.clone();
        let task = async move {
            let _flush = flush;
            let settlement = settlement;
            let queries = settlement
                .taken
                .iter()
                .flatten()
                .map(|pending| {
                    SeriesQuery::new(pending.table.clone(), pending.start_ns, pending.end_ns)
                })
                .collect::<Vec<_>>();
            #[cfg(test)]
            assert!(
                !std::mem::take(&mut lock_inner(&settlement.inner).panic_on_flush),
                "注入 run_flush 后端异常"
            );
            let outcomes = pool.query_series_batch(&queries).await;
            settlement.settle(outcomes)
        };
        handle.spawn(task).await.map_err(|_| interrupted_error())
    }
}

fn lock_inner(inner: &Mutex<Inner>) -> MutexGuard<'_, Inner> {
    inner.lock().unwrap_or_else(PoisonError::into_inner)
}

fn runtime_handle() -> TaosResult<Handle> {
    Handle::try_current()
        .map_err(|_| TaosError::Unavailable("ReadBatcher 需要在 Tokio 运行时上下文中执行".into()))
}

fn closed_error() -> TaosError {
    TaosError::Closed("ReadBatcher 已关闭".into())
}

fn interrupted_error() -> TaosError {
    TaosError::Unavailable("ReadBatcher 刷写任务异常中止".into())
}

struct BatchSettlementGuard {
    inner: Arc<Mutex<Inner>>,
    taken: Option<Vec<PendingRead>>,
    close: bool,
}

impl BatchSettlementGuard {
    fn settle(mut self, outcomes: Vec<SeriesQueryOutcome>) -> ReadBatchReport {
        let taken = self.taken.take().unwrap_or_default();
        let ok = outcomes
            .iter()
            .take(taken.len())
            .filter(|outcome| outcome.result.is_ok())
            .count();
        let report = ReadBatchReport {
            requests: taken.len(),
            ok,
            failed: taken.len() - ok,
        };
        let mut guard = lock_inner(&self.inner);
        guard.total_ok = guard.total_ok.saturating_add(report.ok);
        guard.total_failed = guard.total_failed.saturating_add(report.failed);
        guard.closed |= self.close;
        // 回包可能在当前线程同步唤醒接收方，接收方可以再次读取统计。
        drop(guard);
        let mut outcomes = outcomes.into_iter();
        for pending in taken {
            let result = outcomes
                .next()
                .map_or_else(|| Err(interrupted_error()), |outcome| outcome.result);
            let _ = pending.reply.send(result);
        }
        report
    }
}

impl Drop for BatchSettlementGuard {
    fn drop(&mut self) {
        if let Some(taken) = self.taken.take() {
            let mut guard = lock_inner(&self.inner);
            guard.total_failed = guard.total_failed.saturating_add(taken.len());
            guard.closed |= self.close;
            drop(guard);
            for pending in taken {
                let _ = pending.reply.send(Err(interrupted_error()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TaosConfig;

    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Wake, Waker};

    struct TotalsWaker {
        batcher: Arc<ReadBatcher>,
        observed: Mutex<Vec<Option<(usize, usize)>>>,
    }

    impl Wake for TotalsWaker {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            // 锁内回包回归时记录失败，让测试退出并报告断言。
            let observed = if self.batcher.inner.try_lock().is_ok() {
                let mut cx = Context::from_waker(Waker::noop());
                match pin!(self.batcher.totals()).poll(&mut cx) {
                    Poll::Ready(totals) => Some(totals),
                    Poll::Pending => None,
                }
            } else {
                None
            };
            self.observed.lock().expect("唤醒记录").push(observed);
        }
    }

    fn reentrant_reader() -> (Arc<ReadBatcher>, Arc<TotalsWaker>) {
        let batcher = Arc::new(ReadBatcher::new(
            TaosPool::new(TaosConfig::default()).expect("连接池"),
            ReadBatcherConfig {
                max_requests: 3,
                flush_interval: Duration::from_secs(60),
            },
        ));
        let reader = Arc::new(TotalsWaker {
            batcher: Arc::clone(&batcher),
            observed: Mutex::new(Vec::new()),
        });
        (batcher, reader)
    }

    #[tokio::test]
    async fn settle_releases_state_lock_before_waking_query() {
        let (batcher, reader) = reentrant_reader();
        let waker = Waker::from(Arc::clone(&reader));
        let mut query = pin!(batcher.query("btc", 2, 1));
        assert!(query
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending());

        let report = batcher.flush().await.expect("正常结算");
        assert_eq!((report.requests, report.ok, report.failed), (1, 0, 1));
        assert!(matches!(query.await, Err(TaosError::Invalid(_))));
        assert_eq!(*reader.observed.lock().expect("唤醒记录"), [Some((0, 1))]);
    }

    #[tokio::test]
    async fn run_flush_panic_settles_queries_and_releases_locks() {
        let (batcher, reader) = reentrant_reader();
        let waker = Waker::from(Arc::clone(&reader));
        let mut first = pin!(batcher.query("btc", 0, 1));
        let mut second = pin!(batcher.query("eth", 0, 1));
        let mut cx = Context::from_waker(&waker);
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert_eq!(batcher.pending_len().await, 2);
        lock_inner(&batcher.inner).panic_on_flush = true;

        let flushed = batcher.flush().await;
        for result in [
            flushed.map(|_| ()),
            first.await.map(|_| ()),
            second.await.map(|_| ()),
        ] {
            assert!(matches!(
                result,
                Err(TaosError::Unavailable(message)) if message == "ReadBatcher 刷写任务异常中止"
            ));
        }
        assert_eq!(batcher.totals().await, (0, 2));
        assert_eq!(
            *reader.observed.lock().expect("唤醒记录"),
            [Some((0, 2)); 2]
        );
        assert_eq!(batcher.pending_len().await, 0);
        let report = tokio::time::timeout(Duration::from_secs(2), batcher.close())
            .await
            .expect("刷写锁应已释放")
            .expect("关闭成功");
        assert_eq!(report, ReadBatchReport::default());
    }

    #[test]
    fn operations_without_runtime_do_not_change_state() {
        fn check<T>(result: Poll<TaosResult<T>>) {
            assert!(matches!(
                result,
                Poll::Ready(Err(TaosError::Unavailable(message)))
                    if message == "ReadBatcher 需要在 Tokio 运行时上下文中执行"
            ));
        }

        let batcher = ReadBatcher::new(
            TaosPool::new(TaosConfig::default()).expect("连接池"),
            ReadBatcherConfig::default(),
        );
        let (reply, _received) = oneshot::channel();
        lock_inner(&batcher.inner).pending.push_back(PendingRead {
            table: "btc".into(),
            start_ns: 0,
            end_ns: 1,
            reply,
        });

        let mut cx = Context::from_waker(Waker::noop());
        check(std::pin::pin!(batcher.query("btc", 0, 1)).poll(&mut cx));
        check(std::pin::pin!(batcher.flush()).poll(&mut cx));
        check(std::pin::pin!(batcher.close()).poll(&mut cx));
        let guard = lock_inner(&batcher.inner);
        assert_eq!(guard.pending.len(), 1);
        assert!(guard.window.is_none() && guard.closing.is_none() && !guard.closed);
        assert_eq!((guard.total_ok, guard.total_failed), (0, 0));
    }
}
