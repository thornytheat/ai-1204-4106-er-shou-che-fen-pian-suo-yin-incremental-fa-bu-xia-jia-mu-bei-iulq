# car_listing_shard 深度与模块架构登记

- 项目：`car_listing_shard`（二手车全国车源属性分片索引增量发布、下架车源墓碑清理与多版本回滚服务）
- 领域：AI/ML - 搜索与推荐
- 运行形态：纯后端（Python 3.11 标准库 CLI + HTTP JSON API，零第三方依赖）
- 核心业务对象：二手车车源档案增量报文与属性分片世代
- 核心业务产出：无僵尸车源的分片发布指针与回滚审计单

## 功能模块

| 模块 | 子包名 | 职责说明 | 核心源码 | 独立测试 |
|---|---|---|---|---|
| M1 | `vehicle_feed_parser` | VIN/里程/价格/城市校验、半开上架有效期判定与多车商冲突仲裁 | `src/car_listing_shard/vehicle_feed_parser/contracts.py` `src/car_listing_shard/vehicle_feed_parser/delta_arbitrator.py` `src/car_listing_shard/vehicle_feed_parser/service.py` | `tests/test_vehicle_feed_parser.py` |
| M2 | `attr_shard_builder` | 按区域与价格带构建属性分片倒排索引，严格按批次上限计算无未来泄露 IDF 与数值分布 | `src/car_listing_shard/attr_shard_builder/contracts.py` `src/car_listing_shard/attr_shard_builder/shard_idf_indexer.py` `src/car_listing_shard/attr_shard_builder/service.py` | `tests/test_attr_shard_builder.py` |
| M3 | `tombstone_sweeper` | 已售/下架车源墓碑账本写入与物理分片压缩清理，彻底消除僵尸车源 | `src/car_listing_shard/tombstone_sweeper/contracts.py` `src/car_listing_shard/tombstone_sweeper/zombie_compactor.py` `src/car_listing_shard/tombstone_sweeper/service.py` | `tests/test_tombstone_sweeper.py` |
| M4 | `generation_pointer` | 基于 SQLite WAL 的分片世代活跃指针注册表与乐观版本并发锁 | `src/car_listing_shard/generation_pointer/contracts.py` `src/car_listing_shard/generation_pointer/pointer_registry.py` `src/car_listing_shard/generation_pointer/service.py` | `tests/test_generation_pointer.py` |
| M5 | `rollback_coordinator` | 多分片原子回滚协调、已售墓碑防复活守卫与查询缓存世代失效 | `src/car_listing_shard/rollback_coordinator/contracts.py` `src/car_listing_shard/rollback_coordinator/atomic_reverter.py` `src/car_listing_shard/rollback_coordinator/service.py` | `tests/test_rollback_coordinator.py` |
| M6 | `facet_retriever` | 文本 BM25 与价格/里程/车龄数值邻近度异构融合排序及零命中安全评估 | `src/car_listing_shard/facet_retriever/contracts.py` `src/car_listing_shard/facet_retriever/hybrid_ranker.py` `src/car_listing_shard/facet_retriever/service.py` | `tests/test_facet_retriever.py` |
| M7 | `shard_audit_trail` | 跨指针/墓碑/检索/回滚四层校验零僵尸、文档数与校验和并落盘 WAL 审计单；回滚单审计签发的并发静止裁决与一单一份幂等证书 | `src/car_listing_shard/shard_audit_trail/contracts.py` `src/car_listing_shard/shard_audit_trail/ledger_verifier.py` `src/car_listing_shard/shard_audit_trail/rollback_audit.py` `src/car_listing_shard/shard_audit_trail/service.py` | `tests/test_shard_audit_trail.py` `tests/test_rollback_audit_issuance.py` |

## 深度登记表（TRAP）

| 编号 | 工程陷阱与防护策略 | 处理位置 | 验证测试 |
|---|---|---|---|
| TRAP-19 | 同一 VIN 来自不同渠道的冲突更新（如车商聚合低价引流覆盖官方检测档案），按渠道权威优先级 `certified_inspection > official_4s > direct_franchise > broker_agg`、事件时间戳与修订号确定性仲裁并留痕 | `src/car_listing_shard/vehicle_feed_parser/delta_arbitrator.py:191` | `tests/test_vehicle_feed_parser.py::TestVehicleFeedParser::test_trap19_dealer_priority_beats_newer_low_tier_broker` |
| TRAP-23 | 车源上架有效时间窗严格采用半开区间 `[effective_from_ms, effective_until_ms)`，在右边界时刻精确排除旧班次，拒绝 `start >= end` 畸形区间，防止相邻窗口重复计入同一 VIN | `src/car_listing_shard/vehicle_feed_parser/delta_arbitrator.py:50` | `tests/test_vehicle_feed_parser.py::TestVehicleFeedParser::test_trap23_half_open_interval_excludes_exact_end_boundary` |
| TRAP-26 | 多分片世代指针提交在 SQLite `BEGIN IMMEDIATE` 事务内校验 `expected_version`，乐观锁拦截过时版本写入并整批回滚，避免并发构建互相覆盖 | `src/car_listing_shard/generation_pointer/pointer_registry.py:45` | `tests/test_generation_pointer.py::TestGenerationPointer::test_trap26_optimistic_lock_rejects_stale_expected_version` |
| TRAP-42 | 属性分片构建按 `batch_seq <= target_batch_seq` 隔离候选记录，倒排索引 IDF 与价格/里程分布统计严禁窥视未来批次，确保时点可复现与零未来泄露 | `src/car_listing_shard/attr_shard_builder/shard_idf_indexer.py:83` | `tests/test_attr_shard_builder.py::TestAttrShardBuilder::test_trap42_no_future_batch_leakage_into_idf_or_numeric_stats` |
| TRAP-43 | 零命中过滤条件或分片内车源被墓碑全部清空时，安全返回 `is_empty_result=True`、`coverage_ratio=0.0` 及 `None` 均值并给出结构化原因，杜绝除零异常与 `NaN` | `src/car_listing_shard/facet_retriever/hybrid_ranker.py:199` | `tests/test_facet_retriever.py::TestFacetRetriever::test_trap43_zero_hit_query_returns_safe_empty_metrics_without_nan_or_division_error` |
| TRAP-50 | 文本 BM25 得分与里程（公里）、报价（万元）、车龄（年）属于异构量纲，采用候选集内分通道归一化 RRF 与有界指数邻近度融合，避免公里数量级吞没文本相关性 | `src/car_listing_shard/facet_retriever/hybrid_ranker.py:83` | `tests/test_facet_retriever.py::TestFacetRetriever::test_trap50_heterogeneous_rank_fusion_stays_unit_calibrated_and_bounded` |
| TRAP-54 | 多分片回滚或排序策略切换在同一事务中单调递增 `cache_control.cache_epoch` 并更新 `policy_digest`，下游分面检索器即时驱逐旧世代缓存，避免返回回滚前残余车源 | `src/car_listing_shard/rollback_coordinator/atomic_reverter.py:84` | `tests/test_rollback_coordinator.py::TestRollbackCoordinator::test_trap54_rollback_immediately_invalidates_stale_query_cache` |
| TRAP-55 | 回滚后墓碑并发写入时，审计起点快照虽快但会让晚到下架记录从结果消失；纯等停稳又推迟签发。防护：追加式 `tombstone_write_journal` 单调水位 + 全量账本摘要，轮询要求水位在 settle 窗口稳定（推进即重置计时并计数），签发 `BEGIN IMMEDIATE` 事务内重验水位并吸收锁间隙提交；不收敛则抛 `AuditQuiescenceTimeoutError`  deferred 不落证书；`snapshot` 模式显式裁决 `bound_snapshot/represents_final_state=false`。证书以 `order_id` 主键 + 确定性 `rbau-<digest>` 标识，同单重试/并发只回放首份，杜绝第二份口径不同结果 | `src/car_listing_shard/shard_audit_trail/rollback_audit.py` | `tests/test_rollback_audit_issuance.py::TestConcurrentTombstoneWrites::test_real_thread_late_delist_burst_is_fully_covered_and_retry_is_stable`、`...::test_quiescence_timeout_defers_issuance_without_persisting_result`、`...::TestRollbackAuditIssuance::test_retry_same_order_returns_one_identical_certificate` |
