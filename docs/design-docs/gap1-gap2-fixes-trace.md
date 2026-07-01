# GAP-1 & GAP-2 修复代码追踪

## 概述

GAP-1 和 GAP-2 是两个前置条件，确保 SGLang HiCache 的 **CPU RAM 层（HostPinned）KV 事件**能正确地从 SGLang 发送到 Dynamo Rust `KvIndexer` 的 `lower_tier` 索引。

---

## GAP-1：SGLang HiCache offload 时发送 CPU 事件

### 问题

SGLang 的 HiCache 在 GPU→CPU offload 时，是否真的触发了带 `medium=StorageMedium.CPU` 的 `BlockStored` 事件？

### 结论：✅ 已修复（SGLang 上游代码已有）

### 代码追踪

#### 1. StorageMedium 枚举定义

**文件**: `sglang/python/sglang/srt/disaggregation/kv_events.py:60-66`

```python
class StorageMedium(str, enum.Enum):
    """Storage tier for KV cache events."""
    GPU = "GPU"           # L1: device HBM
    CPU = "CPU_PINNED"    # L2: host pinned memory   ← 注意：枚举名 CPU，值 "CPU_PINNED"
    DISK = "DISK"         # L3: SSD / NVMe
    EXTERNAL = "EXTERNAL" # L4: shared / remote pool (e.g. Mooncake)
```

关键点：`StorageMedium.CPU` 的值是 `"CPU_PINNED"`（不是 `"CPU"`）。Rust 侧 `from_kv_medium()` 可以正确映射 `"CPU_PINNED"` → `HostPinned`。

#### 2. GPU→CPU offload 完整路径

```
SGLang RadixCache/HiCache
  │
  ├─ tree_cache.write_backup(node)            ← GPU→CPU DMA 搬运
  │    └─ _track_write_through_node(node)     ← 注册 pending ack
  │
  └─ 异步 DMA 完成后回调:
       ├─ _finish_write_through_ack()         ← hiradix_cache.py (标准 Transformer)
       │    └─ _record_store_event(node, medium=StorageMedium.CPU)
       │                                     ← 在 L829
       │
       └─ cache_controller 轮询              ← hi_mamba_radix_cache.py (Mamba/DeepSeekV4)
            └─ _record_store_event(backuped_node, medium=StorageMedium.CPU)
                                              ← 在 L391, L422
```

#### 3. `write_backup()` — GPU→CPU DMA 启动

**文件**: `sglang/srt/mem_cache/hiradix_cache.py:759-787`

```python
def write_backup(self, node: TreeNode, write_back=False) -> int:
    # ... 检查 parent backup 状态 ...
    host_indices = self.cache_controller.write(
        device_indices=node.value,      # GPU KV blocks → CPU DMA
        node_id=node.id,
        **self._get_extra_pools(),
    )
    if host_indices is None:
        self.evict_host(len(node.value))  # CPU 满了就 evict
        host_indices = self.cache_controller.write(...)
    if host_indices is not None:
        node.host_value = host_indices.clone()
        self._track_write_through_node(node, len(node.key))  # 注册 pending
    return len(host_indices)
```

注意：`write_backup()` 本身**不**发事件，事件在 DMA 完成回调中发出。

#### 4. `_finish_write_through_ack()` — DMA 完成回调 → 发事件

**文件**: `sglang/srt/mem_cache/hiradix_cache.py:823-833`

```python
def _finish_write_through_ack(self, ack_id: int, *, release_lock: bool) -> None:
    lock_node, backup_len, publish_nodes = self.ongoing_write_through.pop(ack_id)
    for node in publish_nodes:
        if node.write_through_pending_id == ack_id:
            node.write_through_pending_id = None
        # DMA confirmed -- block is now on host.
        self._record_store_event(node, medium=StorageMedium.CPU)  # ← 关键行 L829
    if self.enable_storage:
        self.write_backup_storage(lock_node, backup_len)  # 继续写到 SSD
```

#### 5. `_record_store_event()` — 构造 BlockStored 并入队列

**文件**: `sglang/srt/mem_cache/events.py:35-84`

```python
def _record_store_event(self, node: Any, medium=None):
    if self.enable_kv_cache_events:
        if medium is None:
            medium = StorageMedium.GPU
        # ... 计算 hash_value ...
        for start in range(0, logical_len, self.page_size):
            # ... 计算 block_hash ...
            self.kv_event_queue.append(
                BlockStored(
                    block_hashes=[block_hash],
                    parent_block_hash=parent_block_hash,
                    token_ids=page_tokens,
                    block_size=len(page_tokens),
                    lora_id=None,
                    medium=medium,          # ← "CPU_PINNED" 传给事件
                )
            )
```

#### 6. `take_events()` + ZMQ 发布

**文件**: `sglang/srt/managers/scheduler_components/kv_events_publisher.py:90-97`

```python
def publish_kv_events(self):
    if not self.enable_kv_cache_events:
        return
    events = self.tree_cache.take_events()  # 取出队列中的所有事件
    if events:
        batch = KVEventBatch(ts=time.time(), events=events)
        self.kv_event_publisher.publish(batch)  # ZMQ PUB
```

### 总结

| 步骤 | 文件 | 行号 | 作用 |
|------|------|------|------|
| 枚举定义 | `kv_events.py` | 60-66 | `StorageMedium.CPU = "CPU_PINNED"` |
| DMA 启动 | `hiradix_cache.py` | 759-787 | `write_backup()` 搬运 GPU→CPU |
| 回调发事件 | `hiradix_cache.py` | 823-833 | `_finish_write_through_ack()` L829 |
| 同（Mamba） | `hi_mamba_radix_cache.py` | 385-422 | DMA 轮询回调 L391/L422 |
| 事件入队列 | `events.py` | 35-84 | `_record_store_event()` 构造 BlockStored |
| ZMQ 发布 | `kv_events_publisher.py` | 90-97 | `publish_kv_events()` 发出 |

---

## GAP-2：`from_kv_medium()` 缺失 `"CPU"` 映射

### 问题

`StorageTier::from_kv_medium()` 对 `"CPU"` 字符串无匹配，而 SGLang 的 `vLLM` 引擎可能发送 `"CPU"`（而不是 `"CPU_PINNED"`）。

### 结论：✅ 已修复（PR #10368）

### PR 信息

| 字段 | 值 |
|------|-----|
| PR | [#10368](https://github.com/ai-dynamo/dynamo/pull/10368) |
| Commit | `d8a94ef28e` |
| 作者 | Change72 |
| 日期 | 2026-06-25 |

### 改动文件（6 个文件，+157/-19 行）

| 文件 | 改动 |
|------|------|
| `lib/kv-router/src/protocols.rs` | `"CPU_PINNED"` → `"CPU" \| "CPU_PINNED" \| "CPU_TIER1"` ✅ 关键修复 |
| `lib/kv-router/src/indexer/lower_tier.rs` | lower-tier 应用计数逻辑 |
| `lib/kv-router/src/indexer/lower_tier_indexers.rs` | lower-tier 索引器增强 |
| `lib/kv-router/src/indexer/local.rs` | 本地索引支持 |
| `lib/kv-router/src/zmq_wire/tests.rs` | 新增测试用例 |
| `lib/llm/src/kv_router/indexer/mod.rs` | find_matches_by_tier lower-tier 计数 |

### 关键代码改动

**文件**: `lib/kv-router/src/protocols.rs:342-351`

```rust
impl StorageTier {
    pub fn from_kv_medium(medium: &str) -> Option<Self> {
        match medium {
            "GPU" | "DEVICE" => Some(Self::Device),
            // PR #10368 之前: "CPU_PINNED" | "CPU_TIER1" => Some(Self::HostPinned),
            // PR #10368 之后:
            "CPU" | "CPU_PINNED" | "CPU_TIER1" => Some(Self::HostPinned),  // ← 关键
            "CPU_TIER2" | "DISK" | "NVME" => Some(Self::Disk),
            "EXTERNAL" | "NETWORK" | "REMOTE" | "SHARED" => Some(Self::External),
            _ => None,
        }
    }
}
```

### 为什么需要这个修复

| 场景 | 发送的 medium 值 | 修复前 | 修复后 |
|------|-----------------|--------|--------|
| SGLang HiCache | `"CPU_PINNED"`（即 `StorageMedium.CPU` 的值） | ✅ 匹配 | ✅ 匹配 |
| vLLM CPU cache | `"CPU"` | ❌ 不匹配 | ✅ 匹配 |
| 未来的扩展 | `"CPU_TIER1"` | ✅ 匹配 | ✅ 匹配 |

### 验证方法

在 `zmq_wire/tests.rs` 中新增了测试用例，发送 `medium="CPU"` 字符串，验证被正确路由到 `HostPinned`。

---

## 上下游对应关系

```
SGLang                              ZMQ                         Dynamo Rust
─────────                           ───                         ───────────
StorageMedium.CPU = "CPU_PINNED"
        │
write_backup(node)
  └─ DMA complete
       └─ BlockStored(medium="CPU_PINNED")
            │                          ──→  zmq_wire/convert.rs
            │                                decode → medium="CPU_PINNED"
            │                                     │
            │                                     ▼
            │                                protocols.rs
            │                                from_kv_medium("CPU_PINNED")
            │                                     │
            │                                     ▼  PR #10368 保证了 "CPU" 也能匹配
            │                                Some(HostPinned)
            │                                     │
            │                                     ▼
            │                                find_matches_by_tier()
            │                                lower_tier[HostPinned].apply()
            │
            ▼
      ✅ CPU 层路由就绪
```

## 历史背景

在最初的分析中，文档标注 GAP-2 为"缺失"，原因是只看 SGLang `StorageMedium.CPU = "CPU_PINNED"` 就认为只需要 `"CPU_PINNED"` 映射。但实际上：

1. **SGLang** 始终发 `"CPU_PINNED"`，对 SGLang 场景 GAP-2 从未出问题
2. **vLLM** 发 `"CPU"`，PR #10368 专门为 vLLM 补了该映射
3. 当前代码三种值（`"CPU"` / `"CPU_PINNED"` / `"CPU_TIER1"`）都能正确路由到 `HostPinned`
