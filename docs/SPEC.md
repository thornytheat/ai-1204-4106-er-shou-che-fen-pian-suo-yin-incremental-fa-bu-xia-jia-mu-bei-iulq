# car_listing_shard 契约与架构规范

## 1. 系统边界与数据流

`car_listing_shard` 面向全国二手车搜索召回链路，负责把多渠道车源增量报文转化为按 `region_bucket__price_band` 切分的不可变属性分片世代，并围绕 SQLite WAL 账本提供以下确定性保证：

1. **输入校验与冲突仲裁（M1 `vehicle_feed_parser`）**
   - 校验 17 位标准 VIN（排除 `I/O/Q`）、城市到全国大区映射、价格与里程范围及半开时间窗 `[effective_from_ms, effective_until_ms)`。
   - 同一 VIN 出现多渠道报文时，按 `(source_priority, event_ts_ms, delist_flag, revision_seq, dealer_id)` 确定性选主并输出冲突决策记录。
2. **属性分片构建与无泄露索引（M2 `attr_shard_builder`）**
   - 分片键为 `{region_bucket}__{price_band}`，支持从当前活跃分片继承存量车源并应用增量更新与下架列表。
   - 严格过滤 `batch_seq > target_batch_seq` 的未来批次文档，平滑 IDF 公式为 $\ln\left(\frac{N+1}{df+1}\right)+1$，仅基于当前快照计算。
   - 清单文件以临时文件 `fsync + os.replace` 原子写盘，并在 `shard_generations` 表登记 canonical SHA-256 校验和。
3. **墓碑账本与物理压缩清理（M3 `tombstone_sweeper`）**
   - 已售或召回车源写入 `tombstone_ledger`（状态 `active_tombstone`）并递增 `cache_epoch`，检索端在物理清理前即刻隐藏该车源。
   - 执行 `sweep_active_shards` 后，物理剔除僵尸车源、重算倒排索引与 IDF、原子切换至压缩世代并将墓碑标记为 `swept`。
4. **分片指针注册与乐观锁（M4 `generation_pointer`）**
   - `active_pointers` 保存每个分片的活跃 `generation_id`、`pointer_version` 与 `manifest_checksum`。
   - 所有批量提交在 `BEGIN IMMEDIATE` 事务内校验 `expected_version`，任一分片版本陈旧则整批回滚并抛出 `StalePointerVersionError`（HTTP `409 Conflict`）。
5. **原子回滚与缓存失效（M5 `rollback_coordinator`）**
   - 回滚前预校验全部目标分片清单的磁盘存在性与 SHA-256 校验和，任一校验失败则零修改退出。
   - 若回滚目标世代包含历史上已售且已清理的 VIN，自动重新激活其 `active_tombstone` 记录，杜绝已售车源复活。
   - 事务内同步递增 `cache_control.cache_epoch` 并写入 `policy_digest`，生成 `RollbackTicket`。
6. **分面异构融合检索（M6 `facet_retriever`）**
   - 按 `cache_epoch` + `policy_digest` 校验本地查询缓存，并在候选过滤阶段实时剔除 `active_tombstone` VIN。
   - 文本 BM25 与价格、里程、车龄信号经分通道归一化 RRF（$k=24$）和有界指数邻近度融合，输出 `[0, 1]` 可比得分。
   - 零命中或空桶场景安全输出 `is_empty_result=True`、`coverage_ratio=0.0` 及 `None` 条件均值。
7. **跨模块一致性审计（M7 `shard_audit_trail`）**
   - 联动 M3、M4、M5、M6 交叉核验：磁盘清单校验和、注册文档数 vs 清单文档数 vs 实际可检索文档数、物理僵尸数为 0、指针版本单调递增及回滚工单完整，落盘至 `audit_records`。
   - **回滚单审计签发（`rollback_audit.RollbackAuditIssuer`）**：以回滚恢复记录（`pointer_transitions` 中同一 `ticket_id` 的 rollback 行）为锚，每条审计绑定精确的 `(shard_key, from_generation→to_generation, from_version→to_version, manifest_checksum)` 版本对，并快照 `tombstone_ledger` 全量下架记录与单调水位（`tombstone_write_journal.seq` + 账本内容摘要）。
   - **并发裁决协议**：默认 `auto/quiesce` 策略轮询下架水位，要求其在 `settle_ms` 窗口内稳定；水位每次推进都重置稳定计时并计入 `observed_journal_events`，签发事务 `BEGIN IMMEDIATE` 内再次重验水位并吸收探针→加锁间隙提交的晚到下架记录，确保晚到记录进入已签发结果。写入持续不收敛时抛出 `AuditQuiescenceTimeoutError`（HTTP `409 audit_quiescence_timeout`，可重试）且不落任何有效证书——系统按"结果能否代表最终生效状态"裁决并在 `adjudication.basis_codes/basis_messages` 中说明依据。`snapshot` 快发模式固定审计起点边界，裁决为 `bound_snapshot` 且 `represents_final_state=false`，不冒充最终状态。
   - **一单一份有效结果**：`rollback_audit_issuances` 以 `order_id` 为主键、`certificate_id` 唯一；证书标识 `rbau-<canonical-sha256[:12]>` 由口径 `rollback_order_audit_v1` + 版本绑定 + 下架水位/记录 + 核验结果确定性派生。同一回滚单（`order_id` 或 `ticket_id`）重试或并发调用均回放首份证书（`replayed=true`，同一 `certificate_id/checksum`），绝不新增第二份口径不同的结果；证书同时镜像写入 `audit_records`。

## 2. 模块依赖拓扑（无环 DAG）

```text
vehicle_feed_parser (M1)
        │
        ▼
attr_shard_builder (M2)
   ┌────┴────┐
   ▼         ▼
tombstone_sweeper (M3)   generation_pointer (M4)
   │         │
   └────┬────┘
        ▼
rollback_coordinator (M5)
        │
        ▼
facet_retriever (M6)
        │
        ▼
shard_audit_trail (M7)
```

跨模块导入严格限制在 `__init__`、`contracts`、`service` 公开边界，不穿透兄弟模块私有算法文件。

## 3. SQLite WAL 数据字典

| 表名 | 主键 | 关键字段 | 用途 |
|---|---|---|---|
| `shard_generations` | `(shard_key, generation_id)` | `batch_seq, doc_count, manifest_path, manifest_checksum` | 不可变分片世代元数据与磁盘清单索引 |
| `active_pointers` | `shard_key` | `generation_id, pointer_version, manifest_checksum, policy_tag` | 当前线上活跃分片指针与乐观锁版本号 |
| `pointer_transitions` | `transition_id` | `shard_key, from_generation_id, to_generation_id, from_version, to_version, action, ticket_id` | 追加式发布、压缩与回滚变更血缘 |
| `tombstone_ledger` | `(vin, shard_key)` | `reason, sold_at_ms, swept_generation_id, status` | 已售/下架车源逻辑墓碑与清理状态 |
| `cache_control` | `scope_key` | `cache_epoch, policy_digest, updated_at_ms, last_reason` | 全局缓存失效纪元与策略摘要 |
| `audit_records` | `audit_id` | `active_shard_count, zombie_count, mismatch_count, passed, checksum, report_json` | 跨模块审计证书持久化台账（含 `rbau-*` 回滚单证书镜像） |
| `tombstone_write_journal` | `seq` | `batch_key, vin, shard_key, reason, sold_at_ms, marked_at_ms, created_at_ms` | 下架写入追加日志，为审计并发静止判定提供单调水位 |
| `rollback_orders` | `order_id` | `ticket_id, target_generation_id, shard_keys_json, actor, reason, ticket_json, created_at_ms` | 稳定回滚单 ID → 回滚工单的幂等绑定 |
| `rollback_audit_issuances` | `order_id` | `ticket_id, certificate_id(UNIQUE), caliber, mode, verdict, represents_final_state, watermark_json, boundary_json, report_checksum, passed, report_json` | 每个回滚单唯一的审计签发台账（重试回放） |

## 4. HTTP JSON API 契约

- `GET /healthz`：服务存活状态、活跃分片数与当前 `cache_epoch`。
- `GET /routes`：返回全部注册路由清单。
- `POST /api/publish`：输入 `{generation_id, batch_seq, evaluation_ts_ms, records, expected_versions?}`，返回解析报告、构建结果与指针提交结果；版本冲突返回 `409`。
- `POST /api/delist`：输入 `{items: [{vin, reason, sold_at_ms, shard_key?}]}`，写入墓碑并刷新缓存纪元。
- `POST /api/sweep`：输入 `{shard_keys?, min_zombie_ratio?, actor?}`，执行物理压缩清理并返回清除统计。
- `POST /api/rollback`：输入 `{target_generation_id?, shard_keys?, actor?, reason?}`，执行多分片原子回滚并返回 `RollbackTicket`。
- `POST /api/search` / `GET /api/search`：执行分面过滤与异构融合排序，返回命中列表、分面计数与安全评估指标。
- `GET /api/audit`：默认执行实时跨模块审计并落盘；传 `?mode=history` 查询历史审计单。
- `POST /api/audit/rollback`（别名 `POST /api/rollback/audit`）：为指定回滚单签发审计证书，入参 `{order_id?, ticket_id?, mode?: "auto"|"quiesce"|"snapshot", settle_ms?, poll_interval_ms?, max_wait_ms?}`；返回 `RollbackAuditCertificate`（含 `adjudication` 裁决与依据、`version_bindings`、`tombstone_records`、`tombstone_watermark`、`replayed`）。写入持续不收敛返回 `409 audit_quiescence_timeout`（`retryable=true`）。
- `GET /api/audit/rollback`（别名 `GET /api/rollback/audit`）：按 `?order_id=`/`?ticket_id=` 回放已签发证书；不带参数返回全部回滚审计证书；未签发返回 `404 rollback_audit_not_found`。
- `POST /api/rollback` 支持可选 `order_id`：同一回滚单重试回放原 `RollbackTicket`，不产生第二组指针跃迁。
