# taosx v1.1.0 产品验收记录（2026-12-04）

- `origin/main` 基线为 `2bf6640bb2235bc44e410d34475844bc70d2f573`。本轮代码冻结提交为 `76e6d8878a2974dd11c4d28eb8d199c0bb03cb9b`，分支为 `release/v1.1.0-acceptance-20261204`。
- 最终 HEAD 为最后一次提交本记录的提交，可用 `git log -1 --format=%H -- docs/goal-acceptance-2026-12-04.md` 获取。执行 `git diff --stat 76e6d8878a2974dd11c4d28eb8d199c0bb03cb9b..HEAD` 仅列出 `docs/goal-acceptance-2026-12-04.md`。
- `CHANGELOG.md` 的 `[1.1.0] - 2026-12-04` 是验收候选登记。本次没有发布或创建 tag。记录不授予整仓 GO、生产发布、新一轮 scoped `INTERNAL_PRODUCTION_RELEASED`、package stable、`cargo publish` 或合入权。

## 1. 离线门禁与稳定性

候选、MSRV、覆盖率与变异使用四个独立 Cargo target，分别为 `/var/tmp/bytechainx/taosx-item31-r1-clean`、`taosx-item31-r1-msrv`、`taosx-item31-r1-cov`、`taosx-item31-r1-mut`。

修改前 `cargo +1.88.0 clippy --workspace --all-targets --all-features --locked --offline --keep-going -- -D warnings` 退出 101，全量诊断为 `tests/e2e_taos.rs:409` 的 `const_is_empty`，以及 `src/config.rs:873、890` 的 `uninlined_format_args`。修复后以相同 `--keep-going` 命令复跑，退出 0。后两行属于 `#[cfg(test)]`（477 行）下的 `mod tests`（478–964 行）。A2 首轮未通过由 MSRV Clippy 引起。额外加固记录项 `--document-private-items` 的 `write` 歧义本轮也已修复。

| 运行 | 命令 | 退出码 | 实测 |
| --- | --- | ---: | --- |
| `fmt` | `cargo fmt --all -- --check` | 0 | 通过 |
| `clippy` | `cargo clippy --workspace --all-targets --all-features --locked --offline -- -D warnings` | 0 | 通过 |
| `msrv_clippy` | `cargo +1.88.0 clippy --workspace --all-targets --all-features --locked --offline -- -D warnings` | 0 | 通过 |
| `msrv_check` | `cargo +1.88.0 check --workspace --all-targets --all-features --locked --offline` | 0 | 通过 |
| `doctest` | `cargo test --doc --all-features --locked --offline` | 0 | 2 通过 / 0 失败 / 0 忽略 |
| `doc` | `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked --offline` | 0 | 通过 |
| `private` | `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked --offline --document-private-items` | 0 | 通过 |
| `package` | `cargo package --no-verify --locked --offline` | 0 | Packaged 62 files, 759.4KiB (203.1KiB compressed)。pin-project-lite v0.2.17 已 yanked |
| `deny` | `cargo deny check` | 0 | advisories、bans、licenses、sources 通过，有许可证白名单与重复版本告警 |
| `bench` | `cargo bench --bench hot_path --locked --offline -- --quick` | 0 | bench_taosx_hot_path: iters=1000 total=89.687021ms per_iter=89.687µs |

**稳定性**。独立目录复测通过次数为离线全套 3/3、批量读集成 5/5、TDD 5/5。首轮全套退出 101，出现批量读反序断言失败。首轮 doctest 退出 101，报告 rlib 缺失。首轮候选与变异曾共用 target，具体失败机制未验证。本轮重复结果只反映所运行样本。

| 运行 | 命令 | 退出码 | 实测 |
| --- | --- | ---: | --- |
| `test_1` | `cargo test --workspace --all-features --locked --offline` | 0 | 239 通过 / 0 失败 / 3 忽略 |
| `test_2` | `cargo test --workspace --all-features --locked --offline` | 0 | 239 通过 / 0 失败 / 3 忽略 |
| `test_3` | `cargo test --workspace --all-features --locked --offline` | 0 | 239 通过 / 0 失败 / 3 忽略 |
| `batch_read_1` | `cargo test --locked --offline --test batch_read` | 0 | 8 通过 / 0 失败 / 0 忽略 |
| `batch_read_2` | `cargo test --locked --offline --test batch_read` | 0 | 8 通过 / 0 失败 / 0 忽略 |
| `batch_read_3` | `cargo test --locked --offline --test batch_read` | 0 | 8 通过 / 0 失败 / 0 忽略 |
| `batch_read_4` | `cargo test --locked --offline --test batch_read` | 0 | 8 通过 / 0 失败 / 0 忽略 |
| `batch_read_5` | `cargo test --locked --offline --test batch_read` | 0 | 8 通过 / 0 失败 / 0 忽略 |
| `tdd_contracts_1` | `cargo test --locked --offline --test tdd_contracts` | 0 | 14 通过 / 0 失败 / 0 忽略 |
| `tdd_contracts_2` | `cargo test --locked --offline --test tdd_contracts` | 0 | 14 通过 / 0 失败 / 0 忽略 |
| `tdd_contracts_3` | `cargo test --locked --offline --test tdd_contracts` | 0 | 14 通过 / 0 失败 / 0 忽略 |
| `tdd_contracts_4` | `cargo test --locked --offline --test tdd_contracts` | 0 | 14 通过 / 0 失败 / 0 忽略 |
| `tdd_contracts_5` | `cargo test --locked --offline --test tdd_contracts` | 0 | 14 通过 / 0 失败 / 0 忽略 |

本组重复验证没有失败。

## 2. 六层测试与公开契约

| 层 | 本轮证据 |
| --- | --- |
| TDD | 14 条 `TDD-PROBE`，三形态变异见 §4。 |
| SDD | 六条 `SPEC-MAP` 对应标准六章，批量读断言使用独立离线池。 |
| Unit | 库单测及 `aidd_boundary`、`api_surface`、`pure_functions`、`config_env` 随全量套件执行。 |
| Integration | `batch_read`、HTTP、WS 桩、不可达和故障转移随全量套件执行。 |
| Benchmark | `hot_path` quick 见 §1。 |
| E2E | 两套 live 配置、E2E 和 LLVM 真执行见 §3。 |

`tests/tdd_contracts.rs::query_series_batch_preserves_order` 检验本地校验失败按项隔离。`tests/batch_read.rs::query_series_batch_orders_and_isolates` 检验并发多表请求的结果顺序和服务端失败隔离。该并发夹具没有控制实际完成先后，因此未单独证明固定的乱序完成序列。

`tests/tdd_contracts.rs::query_stable_series_groups_by_tbname` 使用含同组逆序时间戳的输入夹具，桩先模拟 TDengine 升序响应。测试验证请求包含 `ORDER BY ts ASC`，以及分组后同组两行仍按时间戳升序。实现依赖服务端的 SQL 排序。

### API.md 批量读条目与源码符号

| API.md 条目 | 源码符号与语义 |
| --- | --- |
| `SeriesQuery` | `src/client/types.rs::SeriesQuery::{table,start_ns,end_ns}` 表示表名与纳秒闭区间。 |
| `SeriesQueryOutcome` | `src/client/types.rs::SeriesQueryOutcome::{table,result}` 逐项返回表名与独立结果。 |
| `StableSeriesGroup` | `src/client/types.rs::StableSeriesGroup::{table,points}` 为 TBNAME 和组内时间戳升序的行。 |
| `query_series_batch` | `src/client/write.rs::TaosPool::query_series_batch` 按请求顺序归集各项结果。 |
| `query_stable_series` | `src/client/write.rs::TaosPool::query_stable_series` 按子表名分组排序，反向区间返回 `TaosError::Invalid`。 |
| `ReadBatcherConfig` | `src/read_batch.rs::ReadBatcherConfig::{max_requests,flush_interval}` 定义触发阈值和窗口。 |
| `ReadBatchReport` | `src/read_batch.rs::ReadBatchReport::{requests,ok,failed}` 为请求、成功、失败数。 |
| `ReadBatcher` | `src/read_batch.rs::ReadBatcher::{query,flush,close,pending_len,totals}` 提交、排空、关闭、读取待处理数、读取累计成功和失败数。关闭后 `query` 返回 `TaosError::Closed`。 |

`tests/aidd_boundary.rs` 的九条既有人工登记与基线逐字相同。各条具备来源、复核者与日期、依据及结论。本轮未新增人工签署。

## 3. 真连与公开面

| 运行 | 命令 | 退出码 | 实测 |
| --- | --- | ---: | --- |
| `live_ws` | 注入 `taosx.env` 后执行 `cargo test --locked --offline --test live_taos -- --ignored --test-threads=1` | 0 | 2 通过 / 0 失败 / 0 忽略 |
| `live_rest` | 注入 `taosx-rest.env` 后执行 `cargo test --locked --offline --test live_taos -- --ignored --test-threads=1` | 0 | 2 通过 / 0 失败 / 0 忽略 |
| `static` | `node /home/workspace/bytechainx/scripts/verify-e2e-coverage.mjs taosx --crate-dir /home/workspace/bytechainx/.worktrees/taosx/release-v1.1.0-acceptance-20261204 --target-dir /var/tmp/bytechainx/taosx-item31-r1-cov --no-coverage --json` | 0 | 见 JSON |
| `coverage` | 注入 `taosx.env` 后执行 `node /home/workspace/bytechainx/scripts/verify-e2e-coverage.mjs taosx --crate-dir /home/workspace/bytechainx/.worktrees/taosx/release-v1.1.0-acceptance-20261204 --target-dir /var/tmp/bytechainx/taosx-item31-r1-cov --json` | 0 | 见 JSON |
| `e2e_1` | 注入 `taosx.env` 后执行 `cargo test --locked --offline --test e2e_taos -- --include-ignored --test-threads=1` | 0 | 1 通过 / 0 失败 / 0 忽略 |
| `e2e_2` | 注入 `taosx.env` 后执行 `cargo test --locked --offline --test e2e_taos -- --include-ignored --test-threads=1` | 0 | 1 通过 / 0 失败 / 0 忽略 |
| `e2e_3` | 注入 `taosx.env` 后执行 `cargo test --locked --offline --test e2e_taos -- --include-ignored --test-threads=1` | 0 | 1 通过 / 0 失败 / 0 忽略 |

**稳定性**。本轮 E2E 通过 3/3。首轮 E2E 退出 101，随后重跑通过。首轮原始失败细节不足，原因未定。本轮失败日志按用例名、断言位置、错误变体与 TDengine code 脱敏保留。

本组重复验证没有失败。

覆盖率口径分别为 295 个权威公开面登记项、123 个公开 `fn`、533 个 LLVM 符号。静态命令额外传入 `--target-dir` 以隔离构建产物。

### 静态公开面

```json
{
  "crate": "taosx",
  "test_file": ".worktrees/taosx/release-v1.1.0-acceptance-20261204/tests/e2e_taos.rs",
  "test_file_sha256": "80b66c3e7d731c965ab14c05e1787835a45c4063149a8f57545636e4a90a123f",
  "head_sha": "76e6d8878a2974dd11c4d28eb8d199c0bb03cb9b",
  "generated_at": "2026-12-04T12:54:11.468Z",
  "entries": {
    "authoritative": 295,
    "declared": 295,
    "missing": [],
    "ghost": [],
    "duplicates": []
  },
  "fn_coverage": {
    "skipped": true,
    "total": 123
  },
  "tools": {
    "cargo_llvm_cov": null
  },
  "ok": true
}
```

### LLVM 函数执行覆盖

```json
{
  "crate": "taosx",
  "test_file": ".worktrees/taosx/release-v1.1.0-acceptance-20261204/tests/e2e_taos.rs",
  "test_file_sha256": "80b66c3e7d731c965ab14c05e1787835a45c4063149a8f57545636e4a90a123f",
  "head_sha": "76e6d8878a2974dd11c4d28eb8d199c0bb03cb9b",
  "generated_at": "2026-12-04T12:56:20.227Z",
  "entries": {
    "authoritative": 295,
    "declared": 295,
    "missing": [],
    "ghost": [],
    "duplicates": []
  },
  "fn_coverage": {
    "total": 123,
    "covered": 123,
    "uncovered": [],
    "symbol_total": 533,
    "cleaned_profiles": 0
  },
  "tools": {
    "cargo_llvm_cov": "cargo-llvm-cov 0.9.1"
  },
  "ok": true
}
```

## 4. 批量读最小语义变异

变异从本轮冻结提交导出到 `/var/tmp/bytechainx/mut-taosx-item31`，构建使用独立变异 target。每次只改一处，红测后恢复源码并重跑同一断言。

| 入口 | 最小变异 | 红测证据 |
| --- | --- | --- |
| `query_series_batch` | 反转请求迭代顺序 | 首项表名与原请求顺序不符 |
| `query_stable_series` | 反转 TBNAME 分组迭代顺序 | 首组表名与字典序预期不符 |
| `query_stable_series` | 将 ORDER BY ts ASC 改为 DESC | 请求 SQL 不含 ORDER BY ts ASC |
| `ReadBatcher` | 触发阈值比较从 >= 改为 > | 窗口之前未下发，断言超时 |

| 运行 | 命令 | 退出码 | 实测 |
| --- | --- | ---: | --- |
| `mut_batch_red` | `cargo test --locked --offline --test tdd_contracts query_series_batch_preserves_order -- --exact` | 101 | 0 通过 / 1 失败 / 0 忽略 |
| `mut_batch_green` | `cargo test --locked --offline --test tdd_contracts query_series_batch_preserves_order -- --exact` | 0 | 1 通过 / 0 失败 / 0 忽略 |
| `mut_stable_groups_red` | `cargo test --locked --offline --test tdd_contracts query_stable_series_groups_by_tbname -- --exact` | 101 | 0 通过 / 1 失败 / 0 忽略 |
| `mut_stable_groups_green` | `cargo test --locked --offline --test tdd_contracts query_stable_series_groups_by_tbname -- --exact` | 0 | 1 通过 / 0 失败 / 0 忽略 |
| `mut_stable_order_red` | `cargo test --locked --offline --test tdd_contracts query_stable_series_groups_by_tbname -- --exact` | 101 | 0 通过 / 1 失败 / 0 忽略 |
| `mut_stable_order_green` | `cargo test --locked --offline --test tdd_contracts query_stable_series_groups_by_tbname -- --exact` | 0 | 1 通过 / 0 失败 / 0 忽略 |
| `mut_batcher_red` | `cargo test --locked --offline --test tdd_contracts read_batcher_flushes_at_request_threshold -- --exact` | 101 | 0 通过 / 1 失败 / 0 忽略 |
| `mut_batcher_green` | `cargo test --locked --offline --test tdd_contracts read_batcher_flushes_at_request_threshold -- --exact` | 0 | 1 通过 / 0 失败 / 0 忽略 |
| `mut_green_all` | `cargo test --locked --offline --test tdd_contracts` | 0 | 14 通过 / 0 失败 / 0 忽略 |

变异副本删除后复核不存在，退出 0。

## 5. 治理与遗留

- 按方案 A 恢复 `AGENTS.md` 基线 P0 门禁段，保留 doc 暂缓原文，仅更新 deny 本地实测。保留基线 GitHub 工作流引用是该方案的明确裁定，未以此确认远端 CI 执行。
- 版本残留命令为 `git grep -nE '1\.0\.0|"1\.0"' -- ':!Cargo.lock' ':!CHANGELOG.md' ':!docs/goal-acceptance-2026-12-03.md'`。返工前 README 有一处当前版本陈述，已更新至 v1.1.0。冻结态退出 0，其余 27 处命中均为测试数据中的字符串数值，保留原样。CHANGELOG、旧验收记录和本节的历史检查命令有各自的历史用途。
- P1 观察为 `pin-project-lite v0.2.17` yanked，以及批量读 AIDD 候选待人工复核。候选场景包括单项失败与关闭并行、超级表行数上限和读请求取消后仍下发。

## 2026-12-05 补充收口（事项 #42）

代码冻结提交为 `e390fac7cc2b35b7ccf90f070f6f91a7b51bf110`。GitLab CI 作业以本仓 `.gitlab-ci.yml` 和中央模板 `governance-v1.0.1` 为准。`Cargo.lock` 仅将 `pin-project-lite` 从 `0.2.17` 更新为 `0.2.19`。本节记录事项 #42 的实测结果，上面保留原验收记录。

`ReadBatcher` 将已开始的批次交给独立 Tokio 任务。任务持有刷写锁，退出时由锁守卫释放并唤醒等待者。取消触发请求后，同批请求仍取得数据，`close()` 等待在途刷写排空后返回原有的 `ReadBatchReport`。Owner 于 2026-12-05 复核保留 AIDD-10、AIDD-11、AIDD-12，登记为 `ZoneCNH/2026-12-05`。

### 离线与 MSRV

在独立的 `taosx-item42-clean`、`taosx-item42-msrv`、`taosx-item42-cov` 和 `taosx-item42-mut` 目标目录运行。默认工具链为 Rust 1.99.0，MSRV 为 Rust 1.88.0。以下各项连续三轮退出码均为 `0 / 0 / 0`。

| 命令 | 三轮结果 |
| --- | --- |
| `cargo fmt --check` | 通过 |
| `cargo clippy --workspace --all-targets --all-features --locked --offline -- -D warnings` | 通过 |
| `cargo +1.88.0 clippy --workspace --all-targets --all-features --locked --offline -- -D warnings` | 通过 |
| `cargo +1.88.0 check --workspace --all-features --locked --offline` | 通过 |
| `cargo test --workspace --all-features --locked --offline` | 每轮 243 通过、0 失败、3 个真连用例依原设置忽略 |
| `cargo test --doc --all-features --locked --offline` | 每轮 2 通过 |
| `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked --offline` | 通过 |
| `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --document-private-items --all-features --locked --offline` | 通过 |
| `cargo package --no-verify --locked --offline` | 每轮 0 条 yanked 告警 |
| `cargo deny check` | 通告、依赖、许可证和来源均通过 |
| `cargo bench --locked --offline --bench hot_path -- --quick` | 每轮完成 1000 次迭代 |
| `CARGO_NET_OFFLINE=true node scripts/verify-e2e-coverage.mjs taosx --crate-dir <隔离树> --target-dir <独立覆盖率目录> --no-coverage --json` | 权威公开条目和清单均为 295，`ok=true` |

### 稳定性、真连与 LLVM 覆盖率

| 命令与配置 | 结果 |
| --- | --- |
| `cargo test --locked --offline --test batch_read` | 连续 5 轮退出 0 |
| `cargo test --locked --offline --test tdd_contracts` | 连续 5 轮退出 0 |
| `cargo test --locked --offline --test aidd_boundary` | 连续 5 轮各 12 通过、0 失败、0 忽略，退出码全为 0 |
| 注入本机 `taosx.env` 后执行 `cargo test --locked --offline --test live_taos -- --ignored --test-threads=1` | WS 配置 2 通过、0 失败，退出 0 |
| 注入本机 `taosx-rest.env` 后执行同一 `live_taos` 命令 | REST 配置 2 通过、0 失败，退出 0 |
| 注入本机 `taosx.env` 后执行 `cargo test --locked --offline --test e2e_taos -- --include-ignored --test-threads=1` | 连续 3 轮各 1 通过、0 失败，退出码全为 0 |
| 注入本机 `taosx.env` 后执行 `CARGO_NET_OFFLINE=true node scripts/verify-e2e-coverage.mjs taosx --crate-dir <隔离树> --target-dir <独立覆盖率目录> --json` | 退出 0，公开条目 295 = 295，公开函数执行覆盖 123/123，`uncovered=[]`，`ok=true` |

### 取消安全最小语义变异

在副本中仅将 `tokio::spawn(task).await` 托管边界改为直接等待 `task`。运行 `cargo test --locked --offline --test aidd_boundary aidd_12_cancel_flush_driver_does_not_strand_close`。变异后退出 `101`，同批等待者收到结果通道断开的 `Closed`，触发正常结果断言。恢复后相同命令退出 `0`，再执行完整 `aidd_boundary` 退出 `0`，12 个用例全部通过。

本记录覆盖本地离线检查、指定真连环境和公开函数执行。服务凭据只在测试进程内注入。本步冻结为本地候选提交，发布、远端 CI 执行和合入仍按后续流程处理。

## 2026-12-05 盲审返工复验（事项 #42）

本轮代码冻结提交为 `496788db5074a5091cf620ac1bbf06720b284865`。首次关闭在同步临界区登记关闭并启动独立排空任务。每批首项安排独立窗口，普通刷写提前排空时会取消对应窗口。结算守卫在刷写任务异常退出时向已出队请求返回 `Unavailable` 并计入失败。三个操作入口在改动状态前检查 Tokio 运行时上下文。

### 回归与故障注入

| 场景 | 冻结提交实测 |
| --- | --- |
| 取消正在等待刷写锁的关闭 | `dropped_close_finishes_after_inflight_flush` 通过。桩收到剩余请求的 SQL。后续 `flush()` 返回 `Closed`，累计成功 2 项，待发为 0。 |
| 托管刷写展开 panic | `panic_settles_taken_reads_and_releases_flush_lock` 通过。等待者收到 `Unavailable`，失败累计 1 项，后续关闭完成。 |
| 丢弃唯一窗口等待者 | `dropped_only_waiter_is_flushed_by_window` 通过。50 ms 窗口驱动独立下发，桩收到 `SELECT`，累计成功 1 项，待发为 0。 |
| 缺少 Tokio 运行时 | `operations_without_runtime_do_not_change_state` 通过。三个入口均返回 `Unavailable`，队列、窗口、关闭和统计状态保持原值。 |
| 取消阈值刷写驱动者 | AIDD-12 持有最后一个 `SELECT` 响应。取消后单独轮询关闭仍为 `Pending`。响应放行后，幸存请求取得 BTC，累计成功 2 项，待发和连接池在途均为 0。 |

### 门禁及稳定性

以下命令的 Cargo 依赖解析使用锁定文件。默认 Rust 为 1.99.0，MSRV 为 1.88.0。离线、MSRV、覆盖率和变异各使用独立目标目录。

| 命令 | 实测 |
| --- | --- |
| `cargo fmt --all -- --check` | 退出 0 |
| `cargo clippy --workspace --all-targets --all-features --locked --offline -- -D warnings` 及相同参数的 `cargo +1.88.0 clippy` | 各退出 0 |
| `cargo check --workspace --all-features --locked --offline` 及相同参数的 `cargo +1.88.0 check` | 各退出 0 |
| `cargo test --workspace --all-features --locked --offline` | 三轮各退出 0，247 通过、0 失败、3 个需真连的用例按设置忽略 |
| `cargo test --doc --all-features --locked --offline` | 退出 0，2 通过 |
| `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked --offline` 及追加 `--document-private-items` 的同一命令 | 各退出 0 |
| `cargo package --no-verify --locked --offline` | 退出 0，0 条 yanked 告警 |
| `cargo deny check` | 退出 0，通告、依赖、许可证和来源通过 |
| `cargo bench --locked --offline --bench hot_path -- --quick` | 退出 0 |
| `CARGO_NET_OFFLINE=true node scripts/verify-e2e-coverage.mjs taosx --crate-dir <隔离树> --target-dir <覆盖率目录> --no-coverage --json` | 退出 0，公开项 295 = 295、公开函数 123 项，`ok=true` |

`cargo test --locked --offline --test <套件>` 的结果为 `batch_read` 五轮各通过 10 项，`tdd_contracts` 五轮各通过 14 项，`aidd_boundary` 五轮各通过 12 项。各轮均退出 0，0 失败、0 忽略。

在测试进程内分别注入 WS 和 REST 配置后，运行 `cargo test --locked --offline --test live_taos -- --ignored --test-threads=1`，两个协议各通过 2 项并退出 0。注入 WS 配置后运行 `cargo test --locked --offline --test e2e_taos -- --include-ignored --test-threads=1`，三轮各通过 1 项并退出 0。注入 WS 配置后移除静态检查命令的 `--no-coverage`，完整 LLVM 测量退出 0，公开面 295 = 295，公开函数 123/123，`uncovered=[]`，`ok=true`。

### 最小语义变异

独立副本将刷写任务由 `handle.spawn(task).await` 改为直接 `task.await`。目标 AIDD-12 用例退出 101，失败断言为「取消刷写驱动者后，关闭仍应等待最后一个 SELECT 响应」。恢复源码后，目标用例退出 0，1 项通过。随后完整 `aidd_boundary` 退出 0，12 项通过。

旧登记 9 条、本轮前已复核的登记 3 条均保留。相对基线的锁定文件差异仍仅涉及 `pin-project-lite 0.2.19`。本记录的验证绑定本地候选提交。

## 2026-12-05 第二轮盲审返工复验（事项 #42）

代码冻结提交为 `28742decc359ad1e86db99fe1e0af6a54365cd9c`。

### 回归与故障注入

- `settle_releases_state_lock_before_waking_query` 通过。正常结算提交统计并释放状态锁后回包。自定义 `Waker` 在唤醒时同步调用 `totals()`，读到 `(0, 1)`，等待者收到该次无效区间查询的 `Invalid`。
- `run_flush_panic_settles_queries_and_releases_locks` 通过。两项真实 `query()` 入队后由显式 `flush()` 启动真实托管任务。仅测试构建在出队并安装守卫后注入 panic。显式 `flush()` 和两名等待者均收到 `Unavailable`，两次唤醒同步读到 `(0, 2)`，待发数为 0，后续关闭成功。
- `cargo test --locked --offline --lib read_batch::tests -- --nocapture` 退出 0，3 通过、0 失败。测试用 `Waker` 先探测状态锁，在持锁回包回归时记录失败，让测试能通过断言退出。

### 门禁、稳定性与真连

沿用上一节的命令参数，在独立 `clean`、`msrv`、`cov`、`mut` 目标目录复验。默认 Rust 1.99.0，MSRV 1.88.0。12 项门禁均退出 0。

| 检查 | 实测 |
| --- | --- |
| fmt，双工具链 Clippy 与 check | 5 项均通过 |
| doctest，公开及私有 rustdoc | doctest 2 通过，两个 rustdoc 均启用 `-D warnings` |
| 离线打包、deny、热路径基准 | 打包 0 条 yanked 告警。deny 四类检查均通过，基准完成 1000 次迭代 |
| 静态公开面 | 权威与清单均为 295，公开函数 123 项，`ok=true` |
| 离线全套 ×3 | 每轮 248 通过、0 失败，3 个真连用例依设置忽略 |
| `batch_read`、`tdd_contracts`、`aidd_boundary` 各 ×5 | 每轮分别 10、14、12 通过，0 失败、0 忽略 |
| `live_taos` WS、REST 与 `e2e_taos` | WS 与 REST 各 2/2，E2E 三轮各 1/1 |
| 完整 LLVM 覆盖 | 123/123，`uncovered=[]`，`ok=true` |

### 独立语义变异

独立副本取消刷写任务托管后，AIDD-12 退出 101，命中最后一个 `SELECT` 响应放行前的关闭等待断言。恢复后目标用例和 AIDD 全集均退出 0。移除两处回包前的锁释放后，正常结算和 panic 结算两个同步回读测试均按预期失败，退出 101。恢复后三个读批处理单元测试全部通过，退出 0。
