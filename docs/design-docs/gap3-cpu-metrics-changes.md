# GAP-3 改动跟踪文档：CPU RAM Metrics 上报链路扩展

## 概述

为 Dynamo 的 SGLang + HiCache 分层 KV 路由增加 **CPU RAM 层（HostPinned）的 metrics 上报**，使路由器的 busy detection 能感知 CPU 层负载，提升多 worker 场景下的调度精度。

## 改动文件完整清单

### 1. SGLang 侧（1 文件）

| 文件 | 改动内容 | 状态 |
|------|---------|------|
| `sglang/python/sglang/srt/managers/scheduler_components/kv_events_publisher.py` | `KvMetrics` 新增 `host_cache_active_blocks` / `host_cache_total_blocks`；`emit_kv_metrics()` 从 `tree_cache.cache_controller.mem_pool_host` 读取 | ✅ 已修改 |

**关键代码**：

```python
@dataclasses.dataclass
class KvMetrics:
    ...
    host_cache_active_blocks: int = 0
    host_cache_total_blocks: int = 0
```

```python
# emit_kv_metrics() 中:
pool = getattr(
    getattr(self.tree_cache, "cache_controller", None),
    "mem_pool_host", None,
)
if pool is not None:
    kv_metrics.host_cache_total_blocks = pool.size
    kv_metrics.host_cache_active_blocks = pool.size - pool.available_size()
```

### 2. Dynamo Rust 侧（8 文件）

| 文件 | 改动内容 | 状态 |
|------|---------|------|
| `lib/backend-common/src/engine.rs` | `ComponentSnapshot` 加 `host_kv_used_blocks: u64` / `host_kv_total_blocks: u64` | ✅ |
| `lib/backend-common/src/metrics.rs` | `ComponentGauges` 加 `host_cache_usage_percent` Prometheus gauge，`update()` 中计算 host used/total 比值 | ✅ |
| `lib/backend-common/src/snapshot_publisher.rs` | `publish()` 将 `snap.host_kv_used_blocks` 传入 `WorkerMetricsPublisher::publish()` | ✅ |
| `lib/llm/src/kv_router/publisher/worker_metrics.rs` | `WorkerMetrics` struct 加字段；`publish()` 签名加参数；`start_nats_metrics_publishing()` 中传入 `ActiveLoad` | ✅ |
| `lib/kv-router/src/protocols.rs` | `ActiveLoad` 加 `#[serde(default)] host_kv_used_blocks: Option<u64>` | ✅ |
| `lib/llm/src/discovery/worker_monitor.rs` | 12 处测试 `ActiveLoad` 字面量添加 `host_kv_used_blocks: None` | ✅ |
| `lib/llm/src/kv_router/publisher/tests.rs` | 2 处 `publish()` 调用加第 4 参数 + `host_kv_used_blocks` 断言 | ✅ |
| `lib/bindings/python/rust/llm/kv.rs` | PyO3 `publish()` 签名加 `host_kv_used_blocks` 可选参数 | ✅ |

### 3. Dynamo Python 侧（2 文件）

| 文件 | 改动内容 | 状态 |
|------|---------|------|
| `components/src/dynamo/sglang/llm_engine.py` | `_metrics_pull_loop()` 用 `getattr` 读取 host 字段传入 `ComponentSnapshot` | ✅ |
| `components/src/dynamo/sglang/publisher.py` | legacy `run()` 路径同样用 `getattr` 读取 host 字段 | ✅ |

## 数据流全链路

```
SGLang KvMetrics                    Dynamo Python               Dynamo Rust
┌──────────────────────┐  ZMQ PUSH ┌────────────────────┐  PyO3  ┌──────────────────────────┐
│ host_cache_active_   │ ────────→ │ _metrics_pull_loop │  ──→   │ ComponentSnapshot        │
│ blocks (token slots) │           │  → tokens_to_kv_   │        │ host_kv_used_blocks (u64)│
│ host_cache_total_    │           │    blocks() 转换    │        │ host_kv_total_blocks (u64)│
│ blocks               │           │  → ComponentSnapshot│       └────────────┬─────────────┘
└──────────────────────┘           └────────────────────┘                     │
                                                                    ┌─────────┴─────────┐
                                                                    ▼                   ▼
                                                            ┌──────────────┐  ┌────────────────────┐
                                                            │ Component    │  │ SnapshotPublisher  │
                                                            │ Gauges      │  │  → WorkerMetrics   │
                                                            │ (Prometheus)│  │    Publisher       │
                                                            │             │  │  → ActiveLoad      │
                                                            │ host_cache_ │  │    {host_kv_used_  │
                                                            │ usage_      │  │     blocks}         │
                                                            │ percent     │  │  → NATS "kv_metrics"│
                                                            └──────────────┘  └────────────────────┘
```

## 序列化说明

### 数据单位

- **SGLang KvMetrics**: `host_cache_active_blocks` 以 **token slots** 为单位（`pool.size - pool.available_size()`）
- **Dynamo `kv_metrics_block_values()`**: 使用 `tokens_to_kv_blocks()` 将 token slots 转换为 KV blocks（除以 `page_size`）
- **Python → Rust**: 经过转换后的绝对值（u64），Python 的 `ComponentSnapshot` 直接传入
- **Rust `ActiveLoad`**: `host_kv_used_blocks: Option<u64>`，与 `kv_used_blocks` 格式一致

### 消费端

- **Prometheus**：`dynamo_component_host_cache_usage_percent` — host used/total 比值
- **NATS subscriber**：`ActiveLoad.host_kv_used_blocks` — 绝对块数，由 `worker_monitor.rs` 消费

## 向后兼容性

| 场景 | 行为 |
|------|------|
| SGLang 旧版 KvMetrics（无 `host_cache_active_blocks` 字段） | Python `getattr` 返回 0，Rust 收到 0，不产生异常 |
| 非 HiCache（常规 RadixCache） | `getattr(tree_cache, "cache_controller", None)` 返回 None，host 字段保持 0 |
| 旧版 Dynamo Rust 反序列化含 host 字段的 ActiveLoad | `#[serde(default)]` 自动忽略未知字段 |
| 新版 Dynamo Rust 反序列化旧版 ActiveLoad | `#[serde(default)]` 设置 `host_kv_used_blocks: None` |

## 编译检查

所有 Rust 改动点已通过以下检查：
- `WorkerMetricsPublisher::publish()` 签名从 3 参数扩展到 4 参数（所有调用点已更新）
- `ActiveLoad` struct 新增字段（所有字面量构造点已更新）
- `ComponentGauges` 新增 gauge（构造函数 + update 方法已更新）
- PyO3 绑定签名同步更新

## 未完项

- **Busy detection 逻辑**: `worker_monitor.rs` 中的 `is_overloaded()` 目前只考虑 `kv_used_blocks`，是否将 `host_kv_used_blocks` 纳入阈值判断是下一步的可选优化
- **Prometheus dashboard**: 新增的 `dynamo_component_host_cache_usage_percent` 指标需要在监控面板中添加
