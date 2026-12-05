> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# car_listing_shard

二手车全国车源属性分片索引增量发布、下架车源墓碑清理与多版本回滚服务（纯 Python 3.11 标准库，零第三方依赖）。

## 核心能力

- **增量报文校验与多车商仲裁（`vehicle_feed_parser`）**：校验 17 位 VIN、城市区域映射、价格与里程边界，严格执行半开有效时间窗 `[start, end)` 与渠道优先级仲裁。
- **属性分片构建与无未来泄露 IDF（`attr_shard_builder`）**：按 `region_bucket__price_band` 构建倒排索引与平滑 IDF，严格隔离 `batch_seq > target_batch_seq` 未来批次记录，清单文件原子落盘并附带 SHA-256 校验和。
- **已售墓碑账本与物理压缩清理（`tombstone_sweeper`）**：在 SQLite WAL 写入下架墓碑并即时在检索层隐藏，通过物理压缩清理彻底消除僵尸车源并重算干净索引。
- **乐观锁世代指针管理（`generation_pointer`）**：基于 SQLite `BEGIN IMMEDIATE` 事务与 `expected_version` 校验拒绝过时并发提交，保证多分片切换的原子性。
- **多分片原子回滚与缓存失效（`rollback_coordinator`）**：预校验目标世代清单完整性、防止已售车源在旧世代复活，并同步递增 `cache_epoch` 即时驱逐过期查询缓存。
- **异构融合分面检索（`facet_retriever`）**：采用分通道归一化 RRF 与有界指数邻近度融合文本 BM25 及价格/里程/车龄信号，并在零命中或空桶场景下安全返回结构化指标。
- **跨模块审计台账（`shard_audit_trail`）**：联动校验活跃指针、磁盘清单校验和、文档数一致性、零物理僵尸约束与回滚血缘，生成持久化审计单；并面向单个回滚单签发带并发裁决的审计证书——基于下架写入水位的静止检测吸收晚到墓碑、按结果能否代表最终生效状态给出裁决依据，且同一回滚单重试只回放同一份确定性证书。

## 快速运行

### 1. 运行完整演示与退化诊断 CLI

```bash
PYTHONPATH=src python3 -m car_listing_shard.cli demo
PYTHONPATH=src python3 -m car_listing_shard.cli degraded
```

### 2. 运行单步分片管理命令

```bash
PYTHONPATH=src python3 -m car_listing_shard.cli --data-dir ./runtime_data publish \
  --feed sample_data/national_listings_gen1.jsonl --generation-id gen_01 --batch-seq 1 --eval-ts-ms 1765000000000

PYTHONPATH=src python3 -m car_listing_shard.cli --data-dir ./runtime_data delist \
  --file sample_data/sold_delist_tombstones.jsonl

PYTHONPATH=src python3 -m car_listing_shard.cli --data-dir ./runtime_data sweep

PYTHONPATH=src python3 -m car_listing_shard.cli --data-dir ./runtime_data search \
  --query "tesla battery" --region east --target-price 22 --target-mileage 12000

PYTHONPATH=src python3 -m car_listing_shard.cli --data-dir ./runtime_data rollback \
  --target-generation gen_01 --shard-key north__midrange --order-id rollback_order_001

PYTHONPATH=src python3 -m car_listing_shard.cli --data-dir ./runtime_data audit-rollback \
  --order-id rollback_order_001 --mode auto
```

`audit-rollback`（HTTP：`POST /api/audit/rollback`，别名 `/api/rollback/audit`）为指定回滚单签发审计证书：默认等待下架墓碑写入停稳并在签发事务内重验水位，确保并发晚到下架记录不丢失；写入持续不收敛时返回 `409 audit_quiescence_timeout` 供重试；同一 `--order-id`/`--ticket-id` 的重复调用回放同一份 `rbau-*` 证书，不会产生第二份口径不同的结果。

### 3. 启动 HTTP JSON API 服务

```bash
PYTHONPATH=src python3 -m car_listing_shard.api --host 0.0.0.0 --port 8000
```

或使用容器编排（默认宿主机端口 `18206`）：

```bash
docker compose up --build
curl -s http://127.0.0.1:18206/healthz
curl -s http://127.0.0.1:18206/routes
```

### 4. 运行单元测试与端到端测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

## 目录结构

- `src/car_listing_shard/core/`：SQLite WAL 账本、原子 JSON 读写、拓扑配置加载与领域异常
- `src/car_listing_shard/<module>/`：7 个物理隔离的业务子包（各自包含 `__init__.py`、`contracts.py`、核心算法模块与 `service.py`）
- `src/car_listing_shard/cli.py`：命令行入口
- `src/car_listing_shard/api.py`：标准库 `ThreadingHTTPServer` 与无副作用 `dispatch_call` 路由层
- `configs/shard_topology.json`：全国大区、价格带、里程分级、渠道权重与排序参数配置
- `sample_data/`：全国车源两代增量样本、下架墓碑样本、冲突退化报文与回滚演练配置
- `tests/`：每模块独立 `unittest` 测试套件与端到端集成测试
- `docs/DEPTH.md` 与 `docs/SPEC.md`：模块架构、工程陷阱登记与契约规范
