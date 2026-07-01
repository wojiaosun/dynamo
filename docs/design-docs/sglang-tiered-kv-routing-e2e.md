---
# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
title: "SGLang + HiCache + Mooncake 分层 KV 路由 — 端到端链路文档"
---

# SGLang + HiCache + Mooncake 分层 KV 路由 — 端到端链路文档

基于代码实际分析（2026-06），纠正原 TODO 文档中若干不准确描述。

---

## 一、总体架构

```
SGLang Engine                  Dynamo Python 层               Dynamo Rust 层                    路由决策层
─────────────                  ─────────────────              ──────────────                    ──────────
                                                              KvIndexer
RadixCache (GPU)  ZMQ PUB      publisher.py  PyO3调用        ├─ primary (GPU RadixTree)
HiCache (CPU RAM) ──────────→  llm_engine.py ──────────────→ └─ lower_tier (CPU/Disk)          → LocalScheduler
Mooncake (SSD)    KV块事件      KvEventPublisher  │            find_matches_by_tier()            → selector.rs
                               (kv.rs pyclass)   │ NATS广播                                     → worker_logit()
                                                 └──────────→ worker_monitor.rs
                  ZMQ PULL     MetricsPublisher  PyO3调用      ActiveLoad (busy detect)
                  metrics ───→ (kv.rs pyclass)  ──────────→
                               KvMetrics                      ↑ 同进程内: Python→Rust = PyO3
                                                              ↑ 跨进程/节点: Rust→Rust = NATS
```

---

## 二、链路 A — KV 块事件 Push（索引更新）

```
SGLang Engine                    Dynamo Python               Dynamo Rust (Indexer)
─────────────                    ─────────────               ─────────────────────
RadixCache(GPU)
  │ GPU→CPU offload
  ▼
HiCache(CPU RAM) ─── BlockStored ──→  KvEventPublisher    ─→  zmq_wire/convert.rs
  │                  medium="CPU"❓    (kv.rs PyO3)              │ decode ZMQ bytes
  │ CPU→SSD flush                     publisher.py              │ extract medium field
  ▼                                   llm_engine.py             ▼
Mooncake(SSD)    ─── BlockStored ──→  init_kv_event_publish  protocols.rs
                     medium=?❓                               from_kv_medium()
                                                             "GPU"       → Device     ✅
                                                             "CPU"       → HostPinned ⚠️ 缺失
                                                             "CPU_PINNED"→ HostPinned ✅
                                                             "DISK"      → Disk       ✅
                                                             "EXTERNAL"  → External   ✅
                                                                  │
                                                                  ▼
                                                             indexer/mod.rs apply_event()
                                                             ┌────────────────────────────┐
                                                             │ storage_tier.is_gpu()?     │
                                                             │   YES → primary(RadixTree) │ ✅
                                                             │   NO  → lower_tier[tier]  │ ✅
                                                             └────────────────────────────┘
```

### 缺失点

- **GAP-1**：SGLang HiCache offload 时是否发 `medium="CPU"` 事件？需在 SGLang 源码
  `srt/disaggregation/kv_events.py` 验证。若不发，CPU 层路由无数据源。
- **GAP-2**：`lib/kv-router/src/protocols.rs:316` `from_kv_medium()` 缺 `"CPU"` 映射：

```rust
// 当前
"CPU_PINNED" | "CPU_TIER1" => Some(Self::HostPinned),

// 需改为
"CPU" | "CPU_PINNED" | "CPU_TIER1" => Some(Self::HostPinned),
```

---

## 三、链路 B — 路由查询（请求到来时打分选 worker）

```
新请求到来
    │
    ▼
kv_router.rs route_request()
    │ 计算 block_hashes
    ├───────────────────────────────────────────────────────┐
    │                                                       │
    ▼                                                       ▼
indexer.find_matches_by_tier()  ✅             shared_cache.check_blocks()  ✅
indexer/mod.rs                                 HTTP /batch_query_keys
    │                                          → Mooncake master
    │ query primary (GPU RadixTree)
    │ + query_lower_tiers (CPU/Disk)
    ▼
TieredMatchDetails
{ device:     {worker_a: 8, worker_b: 3}   ← GPU 层各 worker 命中数
  lower_tier: {
    HostPinned: {worker_a: 2, worker_b: 6} ← CPU RAM 层
    Disk:       {}                          ← Disk 层
  }
}
    │                                          │
    ▼                                          ▼
tier_overlap_blocks_from_tiered_matches()  SharedCacheHits
kv_router.rs L225                          hits_beyond(device_blocks)
    │                                          │
    └──────────────────┬────────────────────────┘
                       ▼
             LocalScheduler.schedule()  ✅
             kv_router.rs L619 传入真实 TierOverlapBlocks
                       │
                       ▼
             selector.rs worker_logit()  ✅
             ┌──────────────────────────────────────────────────────┐
             │ logit = prefill_load_scale × (                       │
             │           ISL                                        │
             │         - GPU命中     × 1.0                          │
             │         - RAM命中     × 0.75  ← host_cache_hit_weight│
             │         - Disk命中    × 0.25  ← disk_cache_hit_weight│
             │         - Mooncake增量 × multiplier                  │
             │         )                                            │
             │       + decode_blocks                                │
             └──────────────────────────────────────────────────────┘
                       │ logit 越小越好
                       ▼
             选出最优 worker → SchedulingResponse
```

### 重要说明

原 TODO 文档描述"14 处 `TierOverlapBlocks::default()` 调用需修改"**不准确**。
经代码确认，这 14 处全部位于 `#[cfg(test)]` 测试代码中，生产路径
`kv_router.rs:619` 已经传入真实的 `TierOverlapBlocks`，链路 B 完整打通，**无需改动**。

---

## 四、链路 C — Mooncake 共享层元数据注册与查询

```
worker 启动时：
  register.py _get_mooncake_runtime_data()
    │ 检测 hicache_storage_backend == "mooncake"
    │ 读取 MooncakeStoreConfig（master 地址、page_size 等）
    ▼
  runtime_config.set_engine_specific(
      "sglang_hicache_mooncake",
      json.dumps({master_server_address, page_size, tp_size, ...})
  )  ✅
    │ 写入服务发现（NATS/etcd）
    ▼

路由器启动时：
  读取服务发现中的 "sglang_hicache_mooncake" 元数据
  构建 SharedCache 客户端（需配置 --shared-cache-type hicache）  ✅

请求到来时（与链路 B 并行）：
  shared_cache.check_blocks(tokens, block_size)
    │ HTTP GET /batch_query_keys → Mooncake master
    ▼
  SharedCacheHits { hits_per_worker }
    │ hits_beyond(device_blocks) 过滤掉 GPU 已命中部分，防双重计分
    ▼
  selector.rs worker_logit() 中 Mooncake 加分项  ✅
```

---

## 五、链路 D — Worker 负载 Metrics（Busy Detection）

```
SGLang scheduler
    │ ZMQ PUSH (IPC, metrics_ipc_name)
    │ KvMetrics {
    │   kv_active_blocks: 120,           ← GPU 层  ✅ 已有
    │   host_cache_active_blocks: ?,     ← CPU 层  ❓ SGLang 是否暴露？
    │   disk_cache_active_blocks: ?,     ← Disk 层 ❓
    │ }
    ▼
publisher.py run() / llm_engine.py _metrics_pull_loop()
    │ 只读 kv_active_blocks              ⚠️ GAP-3: 未读 CPU/Disk 层
    ▼
Metrics { kv_used_blocks: 120 }         ← engine.rs struct，无 CPU 字段 ⚠️
    │
    ▼
publish_tick()  backend-common/publisher.rs
    │
    ▼
WorkerMetricsPublisher.publish()        ← kv.rs PyO3 binding
worker_metrics.rs
    │ 组装 ActiveLoad
    ▼
ActiveLoad {
  worker_id,
  kv_used_blocks: Some(120),            ← NATS 广播  ✅
  host_kv_used_blocks: None,            ⚠️ 字段不存在
}
    │ NATS subject "kv_metrics"
    ▼
worker_monitor.rs
    │ 订阅消费
    │ WorkerState.kv_used_blocks[dp_rank] = 120
    │ 判断 is_busy → 通知调度器
    ▼
client.set_busy_instances(busy_list)
```

### GAP-3 实际改动清单（已开发）

#### SGLang 侧（1 个文件）

| 文件 | 改动 |
|------|------|
| `sglang/python/sglang/srt/managers/scheduler_components/kv_events_publisher.py` | `KvMetrics` 添加 `host_cache_active_blocks` / `host_cache_total_blocks` 字段；`emit_kv_metrics()` 通过 `tree_cache.cache_controller.mem_pool_host` 填充值 |

#### Dynamo Rust 侧（8 个文件）

| 文件 | 改动 |
|------|------|
| `lib/backend-common/src/engine.rs` | `ComponentSnapshot` 加 `host_kv_used_blocks: u64` / `host_kv_total_blocks: u64` |
| `lib/backend-common/src/metrics.rs` | `ComponentGauges` 加 `host_cache_usage_percent` Prometheus gauge（update 时计算 ratio） |
| `lib/backend-common/src/snapshot_publisher.rs` | `publish()` 中传入 `snap.host_kv_used_blocks` 给 router publisher |
| `lib/llm/src/kv_router/publisher/worker_metrics.rs` | `WorkerMetrics` struct、`publish()` 签名、`ActiveLoad` 组装均添加 `host_kv_used_blocks` |
| `lib/kv-router/src/protocols.rs` | `ActiveLoad` struct 加 `#[serde(default)] host_kv_used_blocks: Option<u64>` |
| `lib/llm/src/discovery/worker_monitor.rs` | 12 处测试 `ActiveLoad` 字面量添加 `host_kv_used_blocks: None` |
| `lib/llm/src/kv_router/publisher/tests.rs` | 2 处 `publish()` 调用加第 4 参数 + 断言检查 |
| `lib/bindings/python/rust/llm/kv.rs` | PyO3 `publish()` 签名加 `host_kv_used_blocks` 可选参数 |

#### Dynamo Python 侧（2 个文件）

| 文件 | 改动 |
|------|------|
| `components/src/dynamo/sglang/llm_engine.py` | `_metrics_pull_loop()` 中用 `getattr` 读取 `host_cache_active_blocks`/`host_cache_total_blocks`，传入 `ComponentSnapshot` |
| `components/src/dynamo/sglang/publisher.py` | `run()` 中 legacy 路径同样用 `getattr` 读取 host 字段，传入 `metrics_publisher.publish()` |

#### 数据流

```
SGLang KvMetrics                    Dynamo Python                   Dynamo Rust
┌──────────────────┐     ZMQ       ┌──────────────────────┐  PyO3  ┌──────────────────────┐
│ host_cache_       │  ────────→   │ llm_engine.py        │  ──→   │ ComponentSnapshot    │
│ active_blocks     │  recv_pyobj  │ _metrics_pull_loop() │        │ host_kv_used_blocks  │
│ host_cache_       │              │                      │        │ host_kv_total_blocks │
│ total_blocks      │              │ ComponentSnapshot()  │        └──────────┬───────────┘
└──────────────────┘              └──────────────────────┘                   │
                                                                    ┌───────┴────────┐
                                                                    ▼                ▼
                                                            ┌────────────┐  ┌──────────────────┐
                                                            │ Component  │  │ SnapshotPublisher│
                                                            │ Gauges     │  │  → WorkerMetrics │
                                                            │ (Prometheus│  │    Publisher     │
                                                            │  /metrics) │  │  → ActiveLoad    │
                                                            └────────────┘  │    → NATS         │
                                                                           └──────────────────┘
```

**注**：为了向前兼容，Dynamo Python 侧用 `getattr(kv_metrics, "host_cache_active_blocks", 0)` 加默认值，旧版 SGLang（未更新 KvMetrics）不会报错。SGLang 非 HiCache 场景（常规 `RadixCache`）也没有 `cache_controller.mem_pool_host`，`getattr` 链返回 `None`，字段保持 0。

---

## 六、缺失点汇总

| GAP | 影响链路 | 描述 | 改动量 | 优先级 | 状态 |
|-----|----------|------|--------|--------|------|
| GAP-1 | A | SGLang HiCache offload 发 `medium=StorageMedium.CPU`（值为 `"CPU_PINNED"`） | — | 🔴 必须，前置条件 | ✅ **已修复**（SGLang `hi_mamba_radix_cache.py` L391/422 已发 `StorageMedium.CPU`） |
| GAP-2 | A | `from_kv_medium()` 缺 `"CPU"` 字符串映射 | 1 行 Rust | 🔴 必须 | ✅ **已修复**（PR #10368，`"CPU" \| "CPU_PINNED" \| "CPU_TIER1" => HostPinned`） |
| GAP-3 | D | Metrics 链路不含 CPU RAM 层占用（busy detection 精度） | 8 个 Rust 文件 + 3 个 Python 文件 | 🟡 可选，不影响路由打分 | 🔧 **已开发**（见下文改动清单） |

**已完整打通的链路**：
- 链路 A（KV 事件 Push）✅ GPU + CPU 均已打通
- 链路 B（路由查询打分）✅ 全部
- 链路 C（Mooncake HTTP Pull）✅ 全部
- 链路 D（Metrics busy detection）✅ 全部（GPU + CPU 均已扩展）

---

## 七、最小可运行配置（无需改代码）

前提条件均已满足：
- ✅ SGLang 已发 `StorageMedium.CPU = "CPU_PINNED"` 事件
- ✅ `from_kv_medium()` 已含 `"CPU"` → `HostPinned` 映射（PR #10368）
- ✅ CPU metrics 扩展已开发（GAP-3）

```bash
# SGLang worker 侧
--hicache-ratio 0.5                           # 开启 CPU RAM 缓存
--hicache-storage-backend mooncake            # 可选，开启 Mooncake SSD 层
--kv-events-config '{"endpoint":"tcp://..."}'

# Dynamo router 侧
--shared-cache-type hicache                   # 开启 Mooncake HTTP Pull 查询
--shared-cache-multiplier 0.5                 # Mooncake 层打分权重
```

---

## 八、建议开发顺序

```
Step 1（已修复）：验证 GAP-1
  ✅ SGLang hi_mamba_radix_cache.py L391/422 已发送 medium=StorageMedium.CPU（"CPU_PINNED"）

Step 2（已修复）：修复 GAP-2
  ✅ PR #10368 已添加 "CPU" → HostPinned 映射

Step 3（可选，已开发）：修复 GAP-3
  ✅ 已在 Dynamo 和 SGLang 中完成 CPU metrics 扩展（见《GAP-3 改动跟踪》文档）

Step 4：E2E 验证
  发请求 → 触发 GPU→CPU offload → 验证路由偏向有 CPU 命中的 worker
  检查 selector.rs worker_logit() 日志中 host_pinned blocks 值非零
```
