# taosx 产品验收记录（2026-12-03）

> 性质：对规格根 `specs/repos/infra/taosx` 现行口径的产品验收登记。该根 `goal.md` 为指针页、
> 无逐条 Acceptance 清单，验收对象按根内 `AGENTS.md` 读规链确定为：仓内 `docs/标准.md` §5
> 四门禁 + `docs/标准.md` §5 覆盖声明 + 规格根 `specs/01-overview.md` 成功标准 + 测试分层边界。
> 本记录不产生 GO、生产发布、package stable、Owner 采纳或合入权；不翻转
> `production_decision=NO-GO`，不替代 scoped RELEASED 签署（`H″=d3b47a619`）。
> 机器全绿不代替已登记的人审。

## 1 验收对象与基线

| 项 | 值 |
| --- | --- |
| 验收对象 | `docs/标准.md` §5 验收四门禁 + 覆盖声明；`specs/01-overview.md`（规格根）成功标准四条；测试分层不越级 |
| 实现基线 | 本仓 `main` @ `eecf6e03b446411b7d300e0e1ac942d11c7240c1`（2026-12-03 隔离树核验，与 `origin/main` 一致；Cargo `version = "1.0.0"`） |
| 规格流水线 | 规格根 `state.json` run `71a6b96a-a7be-4e18-8210-8d754d60c146`，phase 5 `SIGNED`；`gates/phase5_gate_v2.md` 重跑 pass 100/100；`check-spec-pipeline-review.mjs` 2026-12-03 rc=0、findings=0 |
| scoped 签署 | `H″=d3b47a619cf71abe140f240df582ba60bf2ed5e9`（2026-11-18，`authorization_ref=devin-user-taosx-resign-20261118`，规格根 `validation/release-signoff-2026-11-18.md`） |
| 锚漂移 | `H″..eecf6e0` 仅 3 个 commit：`e4b36de`（DDR-045 删除 GitHub Actions）、`8373f2c`（`url` 2.5.9 / RUSTSEC-2026-0592）、`eecf6e0`（合入）。无功能变更；scoped RELEASED 仍绑定 `H″` 字节，本记录不构成新签署 |
| 本轮实测 | worktree `docs-taosx-acceptance-20261203` 内逐字执行 `docs/标准.md` §5 命令，全部退出码 0（明细见 §2） |

## 2 门禁实测（`docs/标准.md` §5）

| 命令 | 结果 |
| --- | --- |
| `cargo fmt --all -- --check` | 通过（exit 0，无 diff） |
| `cargo clippy --workspace --all-targets --all-features -- -D warnings` | 通过（exit 0，`Finished dev profile`，无 warning） |
| `cargo test --workspace --all-features` | 通过：全部测试套件合计 **228 passed / 0 failed / 3 ignored**（`live_taos` 2 项、`e2e_taos` 1 项按设计 `#[ignore]`）；lib 135、aidd_boundary 8、api_surface 9、config_env 9、failover_success 2、http_roundtrip 5、ping_unreachable 6、pure_functions 8、sdd_spec 6、tdd_contracts 11、ws_conn_handshake 9、ws_metadata_precision 1、ws_native_mock 7、ws_original_metrics 1、ws_result_reading 1、ws_rows_mock 8、doc-test 2 |
| `cargo package --no-verify` | 通过（Packaged 58 files，698.2KiB）；信息级警告：`Cargo.lock` 中 `pin-project-lite v0.2.17` 被 crates.io 标记 yanked，建议后续择期升级 |
| `cargo bench --bench hot_path -- --quick` | 通过：iters=1000，total=147.25ms，per_iter=147.25µs（离线，无 TDengine 依赖） |

补充：`cargo test --all-targets` 形态下 bench 目标亦被执行（iters=50000，total=23.52s），未挂死。

## 3 覆盖声明逐项核对（`docs/标准.md` §5）

| 覆盖项 | 结论 | 证据（本轮实测通过的用例） |
| --- | --- | --- |
| 标识符白名单与转义边界 | 通过 | `pure_functions.rs::insert_sql_escapes_literals_and_hex_encodes_subtable`、`insert_sql_rejects_unaligned_or_oversized_input`；`aidd_boundary.rs::illegal_table_names_are_rejected_before_sql_is_built`（config_env）、`tag_hex_encoding_is_collision_resistant` |
| 分块 SQL 构造（行数/字节上限切分） | 通过 | `client::tests::insert_sql_chunks_partition_and_escape`、`pure_functions.rs::insert_sql_chunks_partition_by_rows`、`custom_chunk_rows_cannot_bypass_config_limits`、`single_row_over_byte_cap_is_rejected` |
| 配置越界 fail-fast | 通过 | `config_env.rs` 9 项全过（`env_variables_are_honored_and_fail_closed`、`hard_limits_fail_closed`、`remote_requires_tls_and_password`）；`config::tests::hard_limits_fail_closed`、`timeout_over_hard_max_reports_upper_bound`、`write_max_attempts_over_hard_max_reports_upper_bound` |
| 错误路径类型断言 | 通过 | `error::tests`（`retryable_matrix_is_exhaustive`、`http_status_mapping_is_classified`、`taos_codes_keep_source_semantics`、`with_message_*` 系列）；`ping_unreachable.rs` 6 项全过 |
| 池统计一致性 | 通过 | `api_surface.rs::defaults_and_helpers_behave`、`client::tests`（`closed_pool_rejects_requests`、`acquire_timeout_when_saturated`、`close_deadline_waits_for_in_flight`） |
| 重试可重试/不可重试分类 | 通过 | `retry::tests`（`no_retry_on_permanent_error`、`retries_transient_then_ok`、`deadline_exhaustion_reports_timeout`、`jitter_stays_within_ratio_and_cap`）；`tdd_contracts.rs::is_retryable_classifies_taos_codes`；`http_roundtrip.rs::write_batch_idempotent_retries_retryable_error_then_succeeds` |

## 4 `specs/01-overview.md` 成功标准逐项核对

| 成功标准 | 结论 | 证据 |
| --- | --- | --- |
| 公开面与仓内 `标准.md` / `API.md` 一致 | 通过 | `api_surface.rs` 9 项、`sdd_spec.rs` 6 项（`assert_positioning` / `assert_data_conventions` / `assert_security_conventions` / `assert_acceptance` / `assert_resource_governance` / `assert_gate_constraints`）全过；E2E 公开面对齐在 `H″` 锚由 `verify-e2e-coverage.mjs` rc=0 取证（规格根 `validation/e2e-coverage-taosx-2026-11-18-final.json`，权威 268 / 声明 268）；`H″..HEAD` 仅 chore 差量，公开面未变 |
| 写入 SQL 只经 `build_insert_sql_chunks` | 通过 | `pure_functions.rs` / `tdd_contracts.rs` / `http_roundtrip.rs` 的 `insert_sql_*` 与 `write_batch_*` 用例全过；`docs/标准.md` §4 红线由 `sdd_spec.rs::assert_data_conventions` 机器断言 |
| 资源上界构建期校验并受 `HARD_MAX_*` 约束 | 通过 | §3 配置 fail-fast 各用例；`api_surface.rs::hard_limits_are_documented_and_ordered`；禁止静默 clamp 由 `custom_chunk_rows_cannot_bypass_config_limits` 等覆盖 |
| 不把 `PACK_ALIGNED`、迁入 COMPLETE 或离线绿测写成整仓 GO | 通过（本记录遵守） | 本记录仅登记离线门禁与覆盖核对；`PACK_ALIGNED` ≠ 整仓 GO、scoped RELEASED ≠ 仓库级 `production_decision` 的口径原样保留 |

## 5 测试分层边界（规格根 `specs/04-verification.md` / `12-test-tiers.md`）

- 本轮实测全部为**离线层**：单测 / 集成（mock HTTP、mock WS、本地 TCP）/ doc-test。按分层规则，离线绿测**不能**证明真 TDengine 语义或生产集群资格，本记录不作此声明。
- `tests/live_taos.rs`（2 项）与 `tests/e2e_taos.rs`（1 项）默认 `#[ignore]`，需真实 TDengine 与 `FOUNDATIONX_TAOSX_*` / `.config/taosx*.env` 注入；用例自带 `owner: g0-trust-runner; 期限: 2026-12 复查`。最近 live 证据锚在 `H″`（规格根 `validation/live-taosx-2026-11-18-final.txt`、`e2e-taosx-2026-11-18-final.txt`），本轮未复跑 live。
- 特性 009 `exec_sql_ws` 完整结果行读取已交付并获 Owner 接受（2026-10-13，元仓 `docs/evidence/009-owner-acceptance-20261013/`）；`ws_result_reading.rs` / `ws_rows_mock.rs` 等离线用例在本轮全过。

## 6 已知差额与不外推

- **签署锚漂移**：scoped RELEASED 绑定 `H″=d3b47a619`；当前 `main` 领先 3 个 chore commit（CI 退役、依赖安全 bump）。本记录验证的是 `eecf6e0`，不溯及改写 `H″` 签署效力，也不构成对新锚的 scoped 裁定。
- **规格根版本观察过期**：规格根 `STATUS.md` / `goal.md` 记「现行 crate 0.1.5」，实际 `Cargo.toml` 为 `1.0.0`（feature 009 阶段 2 `fd9d237` 升版，早于 `H″`）。属导航观察漂移，是否回写规格根由规格根侧另行处置；本记录不改规格根冻结字节。
- **门禁暂缓项**：仓 `AGENTS.md` 声明 `cargo doc` 与 `cargo deny check` 暂缓（无 `deny.toml`，供应链审计计划 2026-12 前建立）。本记录不把二者计为已过项；`cargo package` 的 yanked 警告已如实登记。
- **live 复查期限**：`live_taos` / `e2e_taos` 用例标注「期限: 2026-12 复查」，当前已进入 2026-12，live 资格复查属 `g0-trust-runner` 职责，本记录不代行。
- **生产裁定**：仓库级 `production_decision=NO-GO` 按规格根阶段 5 披露项原样保留；scoped `INTERNAL_PRODUCTION_RELEASED` 仅限 `H″` 锚与本模块内部消费轴。

## 7 结论

`docs/标准.md` §5 四门禁 + 覆盖声明、`specs/01-overview.md` 成功标准四条、测试分层边界在 `main` @ `eecf6e0` 上全部核对通过，离线口径验收**通过**。

本记录是验收登记，不是合入批准；合入仍走本仓 PR review 流程。规格根版本观察回写与 `H″` 锚之后的 scoped 延续裁定均不在本记录范围。

## 8 补充实测：live 复跑（2026-12-03）

§5 登记的「live 复查期限 2026-12」项已于本日复跑，结果如下。运行基线为 `main` @ `8d0456d`（代码与验收基线 `eecf6e0` 相同，仅多本验收记录文档）。凭据按 `docs/code-standards/dev-rules.md` §十一 从工作区根 `.config/` 注入，未回显取值。

| 命令 | env | 结果 |
| --- | --- | --- |
| `cargo test --test live_taos -- --ignored --test-threads=1` | `.config/taosx.env`（NativeWs / 原生 6030） | `live_taos_native_ws_roundtrip`、`live_taos_rest_roundtrip` 各 ok，2 passed / 0 failed |
| `cargo test --test live_taos -- --ignored --test-threads=1` | `.config/taosx-rest.env`（REST / taosAdapter 6041） | 同上 2 项 ok，2 passed / 0 failed |
| `cargo test --test e2e_taos -- --ignored --test-threads=1` | `.config/taosx.env` | `e2e_taos_all_public_api` ok，1 passed / 0 failed |

边界不变：live 复跑证明当前 `main` 对本机 TDengine 的连通与公开面往返可用；它**不**构成集群 / 生产级 live 资格裁定——`live_taos` 用例的「期限复查」判定权仍属 `g0-trust-runner`，仓库级 `production_decision=NO-GO` 与 `H″` scoped RELEASED 边界原样保留。
