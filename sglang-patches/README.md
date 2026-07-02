# SGLang Patches

| Patch | 适用版本 | 说明 |
|-------|---------|------|
| `0001` | 0.5.12+ | mooncake_store.py master_metrics_port 默认 9003→9004 |
| `0002` | 0.5.13+ only | kv_events_publisher.py DYN_HOST_CACHE_METRICS 控制 |

注意: 0.5.12 的 kv metrics 链路在 scheduler_metrics_mixin.py 中**原生支持**，
`KvMetrics` 自带 `host_cache_active_blocks` 字段，无需 patch。
