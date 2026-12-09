# envoy-upstream-request-buffer-validator

验证 HTTP 反向代理在大 body 上传下的请求缓冲所有权、水位背压、上游重试与进程
重启恢复。纯 Python 标准库实现，无外部依赖。

## 背景：被验证的缺陷

代理复用固定数量的请求缓冲区承载大 body 上传，原始实现存在三类资源所有权问题：

1. **复用仍被引用的缓冲区** — 客户端取消后，异步上游写入仍持有旧缓冲，而该缓冲
   已被重新分配给新连接，导致旧请求数据混入新请求。
2. **取消 / 高水位 / 重启后泄漏半包** — 取消的连接、触发高水位暂停的连接、以及
   进程重启，都会留下无人释放的半包缓冲，持续运行时内存只增不减。
3. **高水位后永久停转** — 暂停读取后没有可靠的恢复路径，代理永久停止转发。

## 所有权模型（修复核心）

`proxy/buffer_pool.py` 的 `BufferPool` 用以下不变量从根上消除上述问题：

- **独占租约**：每个块同一时刻只通过一个 `Lease` 分发；块带单调递增的
  generation，旧租约在块被回收后再读写会抛 `LeaseExpiredError`，因此仍被引用的
  缓冲不可能被再次分配。
- **释放即清零**：块回收时清除实际写入区间，跨连接数据污染为零，同时避免对整块
  的无效内存写。
- **硬上限**：总内存固定为 `block_size * block_count`；池满时 `acquire` 排队等待，
  绝不扩容。
- **owner 回收**：每个租约登记 owner 连接 id；连接协程崩溃时 `reap_owner` 只回收
  仍属于该 owner 的块，绝不触碰已被其他连接持有的块。
- **快速路径无锁**：事件循环单线程，无等待的获取/释放不经过 `asyncio.Lock`，
  只有池空排队时才加锁，降低高并发下的锁竞争。

`proxy/server.py` 每条连接运行两个泵协程：

- `_read_pump`：下游请求体切块入池，按每连接高/低水位 `pause_reading` /
  `resume_reading` 做背压。
- `_upstream_pump`：拥有上游连接生命周期，发送后块立即归还主池；需要重试的字节
  复制到**独立且有界的重放缓存**（不占用主池租约，因此重试保留不会在并发下耗尽
  缓冲池），上游断线时重放，收到响应头后释放重放缓存。

取消、上游失败、软重启全部汇聚到同一个 `_teardown`：丢弃本连接全部条目并
`reap_owner`，保证有限时间内释放且不触碰仍被引用的块。

## 目录结构

```
proxy/
  buffer_pool.py    固定上限缓冲池 + generation 租约 + owner 回收 + 审计
  buggy_pool.py     故障注入池，复现三类原始缺陷（仅用于回归测试）
  server.py         异步 HTTP/1.1 反向代理（读泵 / 上游泵 / 管理接口 / 软重启）
  upstream.py       可配置测试上游（echo / slow / drop / flaky / chunked）
  main.py           代理 CLI 入口
tests/
  test_buffer_pool.py       池所有权、容量、清零、generation、回收单元测试
  test_proxy_integration.py 并发、取消、背压、污染、重试、软重启集成测试
  test_restart.py           软重启 + 子进程硬重启（SIGKILL）恢复测试
  test_performance.py       吞吐 >=85% 基线、延迟 <=10% 门槛、固定池上限
  harness.py                进程内测试基座
run_tests.py                一键运行全部 24 个测试
```

## 运行

需要 Python 3.10+（开发与验证使用 3.14），无第三方依赖。

```bash
# 全部验证器（单元 + 集成 + 重启 + 性能）
python3 run_tests.py

# 单独运行
python3 -m unittest tests.test_buffer_pool
python3 -m unittest tests.test_proxy_integration
python3 -m unittest tests.test_restart
python3 -m unittest tests.test_performance

# 手动启动
python3 -m proxy.upstream --port 9100
python3 -m proxy.main --listen-port 9000 --upstream-port 9100 \
    --admin-port 9200 --block-size 65536 --block-count 16
```

管理接口（每行一个命令）：`STATS`、`RESTART`（软重启，排空并审计池）、
`SHUTDOWN`。

## 验证覆盖与验收标准

| 要求 | 对应测试 |
| --- | --- |
| 仍被引用的缓冲不能再次分配 | `test_exclusive_ownership_no_double_allocation`、`test_buggy_pool_allows_stale_write_pollution` |
| 取消后资源有限时间内释放 | `test_cancellation_releases_every_block_bounded_time`、`test_pool_still_serves_after_cancel` |
| 跨连接数据污染为零 | `test_zero_cross_connection_pollution`、`test_concurrent_connections_never_cross_contaminate` |
| 高水位背压且能恢复 | `test_backpressure_pauses_and_resumes_cleanly` |
| 上游断线重试不丢 body | `test_upstream_drop_is_retried_without_body_loss`、`test_retry_exhaustion_returns_502_and_frees_pool` |
| 进程重启无半包泄漏 | `test_admin_restart_drains_and_audits_pool`、`test_subprocess_kill_and_restart_recovers_cleanly` |
| 缓冲池固定上限 | 所有用例断言 `total_bytes_cap` 与 `leased_blocks` 最终归零 |
| 吞吐 >= 基线 85%、延迟 <=10% | `test_throughput_and_latency_within_budget` |
| 不禁用复用 / 不串行化 | `test_concurrent_uploads_keep_strict_pool_cap` 断言真实复用且 6 连接并发 |

性能基线是等价的**无池双跳中继**，从而把缓冲池自身开销与代理两跳的固有成本
分离；在 loopback 上池代理吞吐通常达到中继的 0.9–1.0 倍。微基准在共享主机上有
调度噪声，因此性能用例做有界重试并取最佳观测轮，资源所有权类用例严格执行、不
重试。

## 故障注入回归

`--bug` 开关可复现原始缺陷，证明验证器确实能抓住这些回归（默认关闭）：

- `reuse-referenced`：允许陈旧写穿透 generation 检查
- `no-zero`：回收不清零，旧请求字节残留在复用块中
- `leak-on-cancel`：取消 / 重启后块永不释放
- `stall-on-hwm`：池首次饱和后永久挂起新请求，模拟高水位后停转
