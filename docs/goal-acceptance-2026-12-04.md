# taosx v1.1.0 产品验收记录（2026-12-04）

- 基线为 `origin/main` 的 `2bf6640bb2235bc44e410d34475844bc70d2f573`。
- 代码冻结提交为 `3cb5d0e9a813093ceeb7ef3d57fe8323862e258a`，验收分支为 `release/v1.1.0-acceptance-20261204`。
- 最终 HEAD 是首次提交本记录的验收提交。Git 以文件内容计算提交哈希，在该分支执行 `git log -1 --format=%H -- docs/goal-acceptance-2026-12-04.md` 可取该值。外部回执记录实际 SHA 和提交后复核结果。
- 本记录只登记实测。它不产生整仓 GO、新的 scoped `INTERNAL_PRODUCTION_RELEASED`、生产发布、package stable、`cargo publish` 或合入权。真连只使用子进程环境，记录中没有凭据明文。

## 1. 离线与 MSRV

以下命令在冻结代码上执行。默认工具链为 Rust 1.99.0，MSRV 交叉核验显式使用 1.88.0。

| 命令 | 退出码 | 实测 |
| --- | ---: | --- |
| `cargo fmt --all -- --check` | 0 | 通过 |
| `cargo clippy --workspace --all-targets --all-features --locked --offline -- -D warnings` | 0 | 通过 |
| `cargo +1.88.0 clippy --workspace --all-targets --all-features --locked --offline -- -D warnings` | 101 | `tests/e2e_taos.rs:409` 触发 `const_is_empty`，`src/config.rs:873、890` 触发 `uninlined_format_args` |
| `cargo +1.88.0 check --workspace --all-targets --all-features --locked --offline` | 0 | 通过 |
| `cargo test --workspace --all-features --locked --offline` | 0 | 239 通过／0 失败／3 忽略 |
| `cargo test --doc --all-features --locked --offline` | 0 | 2 通过／0 失败／0 忽略 |
| `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked --offline` | 0 | 生成公开文档 |
| `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked --offline --document-private-items` | 101 | `src/client.rs:13` 的 `write` 同时匹配模块与宏 |
| `cargo package --no-verify --locked --offline` | 0 | pin-project-lite v0.2.17 已 yanked；打包 61 个文件，749.6 KiB，压缩后 199.8 KiB |
| `cargo deny check` | 0 | advisories / bans / licenses / sources 均通过，有许可证白名单与重复版本告警 |
| `cargo bench --bench hot_path --locked --offline -- --quick` | 0 | bench_taosx_hot_path: iters=1000 total=123.539427ms per_iter=123.539µs |

Rust 1.88.0 的 Clippy 与带私有项的 rustdoc 失败点均在基线上。逐字核对 `2bf6640` 的相应源行。修复需扩展授权到 `tests/e2e_taos.rs`、`src/config.rs` 的测试和 `src/client.rs` 的注释。

首轮 `cargo test --workspace --all-features --locked --offline`、`cargo test --doc --all-features --locked --offline` 均退出 101。首轮 E2E 也退出 101，紧接的复测退出 0。首轮变异副本与候选共用了 Cargo 构建目录，前两项分别出现反序结果和缺失 rlib。正式结果采用独立 target 重跑的读数。

## 2. 六层测试与既有人工复核

| 层 | 本轮证据 |
| --- | --- |
| TDD | `tests/tdd_contracts.rs` 登记 14 个 `TDD-PROBE`，三种批量读语义的红绿证据见 §4。 |
| SDD | `tests/sdd_spec.rs` 的六个 `SPEC-MAP` 与标准六章逐一对应。S-3 验证空批次、反向区间、读批处理器关闭，S-6 对六个公开批量读类型做编译约束。 |
| Unit | 全套输出包含库单测与 `aidd_boundary`、`api_surface`、`pure_functions`、`config_env`。 |
| Integration | 全套输出包含 `batch_read`、`http_roundtrip`、WS 桩、不可达与故障转移。批量读覆盖顺序、失败隔离、分组、阈值和显式排空。 |
| Benchmark | `hot_path` quick 实测见 §1。 |
| E2E | 两套配置分别执行完整 live 套件，另用 NativeWs 配置运行 E2E 及独立 LLVM 测量，见 §3。 |

`tests/aidd_boundary.rs:11–19` 九条既有登记逐行核对。每条均有 AI 来源、`ZoneCNH/2026-09-22` 复核栏、标准条款和保留结论，符合记录格式。七条分别对应七个测试，第八、九条为同一测试的两个响应分支。文件逐字保留，本轮未新增或重新签署人工复核。

## 3. 真连与公开面

| 命令 | 退出码 | 实测 |
| --- | ---: | --- |
| `子 shell 注入 taosx.env 后执行 cargo test --locked --offline --test live_taos -- --ignored --test-threads=1` | 0 | 2 通过／0 失败／0 忽略 |
| `子 shell 注入 taosx-rest.env 后执行 cargo test --locked --offline --test live_taos -- --ignored --test-threads=1` | 0 | 2 通过／0 失败／0 忽略 |
| `子 shell 注入 taosx.env 后执行 cargo test --locked --offline --test e2e_taos -- --include-ignored --test-threads=1` | 0 | 1 通过／0 失败／0 忽略 |
| `node /home/workspace/bytechainx/scripts/verify-e2e-coverage.mjs taosx --crate-dir /home/workspace/bytechainx/.worktrees/taosx/release-v1.1.0-acceptance-20261204 --target-dir /var/tmp/bytechainx/taosx-item31-cov-target --no-coverage --json` | 0 | 见覆盖率 JSON |
| `子 shell 注入 taosx.env 后执行 node /home/workspace/bytechainx/scripts/verify-e2e-coverage.mjs taosx --crate-dir /home/workspace/bytechainx/.worktrees/taosx/release-v1.1.0-acceptance-20261204 --target-dir /var/tmp/bytechainx/taosx-item31-cov-target --json` | 0 | 见覆盖率 JSON |

两轮 live 均执行 `live_taos_native_ws_roundtrip` 与 `live_taos_rest_roundtrip`。E2E 路径包括多表区间读、超级表分组与 `ReadBatcher`。静态覆盖和 LLVM 报告绑定同一冻结代码与同一测试文件指纹。

### 静态公开面

```json
{
  "crate": "taosx",
  "test_file": ".worktrees/taosx/release-v1.1.0-acceptance-20261204/tests/e2e_taos.rs",
  "test_file_sha256": "4490a2c4bc47a5e3b93ba2e880c8382cfc047508735b0e072d196b7c41b5db33",
  "head_sha": "3cb5d0e9a813093ceeb7ef3d57fe8323862e258a",
  "generated_at": "2026-12-04T12:32:23.158Z",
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
  "test_file_sha256": "4490a2c4bc47a5e3b93ba2e880c8382cfc047508735b0e072d196b7c41b5db33",
  "head_sha": "3cb5d0e9a813093ceeb7ef3d57fe8323862e258a",
  "generated_at": "2026-12-04T12:35:57.144Z",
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

从冻结提交导出到 `/var/tmp/bytechainx/mut-taosx-item31`。每轮仅改一处，红测后立即恢复并复测原断言。

| 入口 | 最小变异 | 红测证据 |
| --- | --- | --- |
| `query_series_batch` | `queries.iter()` 后加 `.rev()` | 首项得到 `invalid table`，预期 `ticks`。 |
| `query_stable_series` | `BTreeMap::into_iter()` 后加 `.rev()` | 首组得到 `ticks_s02`，预期 `ticks_s01`。 |
| `ReadBatcher` | 阈值条件 `>=` 改为 `>` | 5 秒内未达到原断言要求的阈值下发。 |

| 命令 | 退出码 | 实测 |
| --- | ---: | --- |
| `cargo test --locked --offline --test tdd_contracts query_series_batch_preserves_order -- --exact` | 101 | 0 通过／1 失败／0 忽略 |
| `cargo test --locked --offline --test tdd_contracts query_series_batch_preserves_order -- --exact` | 0 | 1 通过／0 失败／0 忽略 |
| `cargo test --locked --offline --test tdd_contracts query_stable_series_groups_by_tbname -- --exact` | 101 | 0 通过／1 失败／0 忽略 |
| `cargo test --locked --offline --test tdd_contracts query_stable_series_groups_by_tbname -- --exact` | 0 | 1 通过／0 失败／0 忽略 |
| `cargo test --locked --offline --test tdd_contracts read_batcher_flushes_at_request_threshold -- --exact` | 101 | 0 通过／1 失败／0 忽略 |
| `cargo test --locked --offline --test tdd_contracts read_batcher_flushes_at_request_threshold -- --exact` | 0 | 1 通过／0 失败／0 忽略 |
| `cargo test --locked --offline --test tdd_contracts` | 0 | 14 通过／0 失败／0 忽略 |

副本已删除，`test ! -e /var/tmp/bytechainx/mut-taosx-item31` 退出 0。

## 5. 验收范围与遗留

- 版本、公开面描述、锁文件自身条目和指定的公开 rustdoc 链接已收口。MSRV Clippy 与私有 rustdoc 的失败保留在本记录。
- P1：`pin-project-lite v0.2.17` 已 yanked。保持当前第三方依赖锁定，另行安排依赖升级与复验。
- P1：请人工评审批量读的单项失败与池关闭交错、超级表结果行数上限取等及越界、读批处理器取消后仍下发与并发关闭。候选须经人工复核后才写入 AIDD 登记。
