# 跨机房 TCP 字节到达核对服务

跨机房 TCP 传输卡住时，基于**同一条连接两端的单向抓包摘要**，核对网管指定观察时段内
发送侧发出的字节哪些没有到达对侧，并按序号区间给出结论。

- 输入：分批提交的抓包摘要 —— **对齐后的时间** `t_ms`、**展开后的 TCP 序号** `seq`、
  **载荷长度** `payload_len`；接收侧另附**无漏采时段** `coverage_periods`。
- 输出：按序号半开区间 `[seq_start, seq_end)` 返回三态结论
  - `arrived`（已到）
  - `not_arrived`（未到）
  - `insufficient_evidence`（证据不足）
- 支持**补交**（新批次随时追加）和**更正**（整批原子替换包记录与覆盖时段，失败保留原批）。

## 判定规则

1. **核查范围**：只核查观察窗 `[start_ms, end_ms)` 内发送侧首次发出的字节。
   发送包满足 `start_ms <= t_ms < end_ms` 才计入；核查从窗内最早出现的发送序号开始，
   窗外已发字节不在结果内。
2. **已到**：截止前（接收包 `t_ms < end_ms`），只要接收侧任一包的载荷覆盖该序号即算已到。
   接收覆盖按实际序号区间取并集，因此**重分段**也能逐字节对上（例如对端把 300B 重切成
   120B+180B 两个包）。
3. **未到 vs 证据不足**：没看到接收时，只有从该字节**最早发出时刻到截止**的整段时间都被
   接收侧无漏采时段完整覆盖，才判 `not_arrived`；中间存在漏采窗口则判 `insufficient_evidence`。
4. **重传**：发送侧重传包与首发包的载荷区间取并集；某字节的「最早发出时刻」取覆盖它的
   所有发送包（含重传）中最早的 `t_ms`，避免用重传时刻错误缩短无漏采检查区间。
5. 纯 ACK（`payload_len = 0`）可登记但不参与序号覆盖；相邻且结论相同的区间会合并。

## 目录结构

```
app/
  intervals.py   # 半开区间并/差/交
  db.py          # SQLite 持久化，批次原子替换
  verdict.py     # 核对算法
  schemas.py     # Pydantic 模型与入参校验
  main.py        # FastAPI 路由
tests/test_api.py
scripts/demo.py  # 纯标准库的端到端 API 示例
examples/        # curl 用的示例报文
Dockerfile, docker-compose.yml
```

## 用 Docker Compose 启动

```bash
docker compose up --build -d
curl http://localhost:8000/health
# {"status":"ok","version":"1.0.0"}
```

数据存放在命名卷 `tcp_audit_data` 的 `/data/tcp_audit.db`（SQLite，WAL 模式）。

本地不用 Docker 时：

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
# 数据库路径可用环境变量 TCP_AUDIT_DB 覆盖，默认 /data/tcp_audit.db，
# 无 /data 写权限时回退到系统临时目录。
```

## API 示例

### 1. 网管指定观察时段

```bash
curl -X PUT http://localhost:8000/api/v1/connections/demo-conn-1/window \
  -H 'Content-Type: application/json' -d @examples/window.json
```

### 2. 发送侧分批提交（同连接单向抓包摘要）

```bash
curl -X POST http://localhost:8000/api/v1/batches \
  -H 'Content-Type: application/json' -d @examples/sender_batch.json
```

### 3. 接收侧提交（附无漏采时段）

```bash
curl -X POST http://localhost:8000/api/v1/batches \
  -H 'Content-Type: application/json' -d @examples/receiver_batch.json
```

### 4. 查询核对结论（按序号区间）

```bash
curl http://localhost:8000/api/v1/connections/demo-conn-1/verdict
```

响应示例：

```json
{
  "connection_id": "demo-conn-1",
  "window": {"start_ms": 1000, "end_ms": 2000},
  "summary": {
    "total_bytes_checked": 300,
    "arrived_bytes": 100,
    "not_arrived_bytes": 200,
    "insufficient_evidence_bytes": 0
  },
  "sender_coverage": [{"seq_start": 9000, "seq_end": 9300}],
  "receiver_coverage_observed": [{"seq_start": 9000, "seq_end": 9100}],
  "gap_free_coverage": [{"start_ms": 1000, "end_ms": 2000}],
  "results": [
    {"seq_start": 9000, "seq_end": 9100, "verdict": "arrived", "verdict_zh": "已到"},
    {"seq_start": 9100, "seq_end": 9300, "verdict": "not_arrived", "verdict_zh": "未到"}
  ]
}
```

### 5. 补交：追加新批次，结论随之刷新

补交/更正期间接口始终可查，结论由当前全部批次实时计算：

```bash
curl -X POST http://localhost:8000/api/v1/batches \
  -H 'Content-Type: application/json' -d @examples/receiver_batch_late.json
# 原 [9100,9300) 从未到翻转为已到
```

### 6. 更正：整批替换包记录和覆盖时段

```bash
curl -X PUT http://localhost:8000/api/v1/batches/R1 \
  -H 'Content-Type: application/json' -d @examples/correction_r1.json
```

更正只接受新的 `packets` 与 `coverage_periods`，批次身份、连接和方向不变。
删除旧记录与写入新记录在**同一个 SQLite 事务**内完成；任何校验/写入失败都会回滚，
原批完整保留（`GET /api/v1/batches/R1` 还能看到历次更正前后的快照）。
例如 sender 批次不允许携带无漏采时段，该更正会返回 `422` 且原批不动。

### 其它接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/api/v1/connections/{id}/window` | 查看观察时段 |
| GET | `/api/v1/batches?connection_id=...` | 批次清单（可按连接过滤） |
| GET | `/api/v1/batches/{batch_id}` | 批次详情 + 更正历史 |

也可以直接跑完整交互演示（纯标准库）：

```bash
python scripts/demo.py
```

## 字段约定

- `t_ms`：两端时钟对齐后的毫秒时间戳（整数）。时钟对齐由抓包平台在提交前完成。
- `seq`：已展开（wrap-around 归一化）的 TCP 载荷起始序号，非负整数。
- `payload_len`：该包载荷字节数，序号覆盖为 `[seq, seq + payload_len)`。
- `retransmission`：标记重传包；算法不依赖该标记做特殊处理，重传按实际序号覆盖核对，
  标记仅用于溯源。
- `coverage_periods`：接收侧无漏采时段（半开），只允许出现在 receiver 批次。

## 自测

```bash
pip install -r requirements-dev.txt
pytest -q
```

9 个用例覆盖：

1. 已到 / 证据不足 / 未到三态判定与字节汇总；
2. 无漏采时段存在缺口时只能判证据不足，补齐后转未到；
3. 补交接收批次使「未到」翻转为「已到」；
4. 更正成功后结论翻转且留有更正快照；
5. 更正失败（sender 带覆盖时段、批次不存在）时原批保留；
6. 重传 + 接收侧重分段按实际覆盖核对；
7. 观察窗边界（窗外发送不核查、`t == end_ms` 的接收不算截止前到达）；
8. 纯 ACK 忽略、相邻同结论区间合并；
9. 入参校验、重复批次 409、批次清单等。

## 未完成 / 已知限制

- 本环境未安装 Docker，Dockerfile 与 compose 文件仅做了 YAML 语法校验，
  未在真实 daemon 上构建运行；逻辑路径已用本地 uvicorn + 全量 pytest 验证。
- 时钟对齐、TCP 序号回绕展开（PAWS）假定由上游抓包平台完成，服务只接收展开后的整数序号。
- 未实现鉴权/多租户与分页；当前定位为内网运维工具。
- 单实例 + 进程内锁 + SQLite，适合中小规模分批数据；超大规模需换 PostgreSQL 等。
- 结论是实时全量计算，未做增量缓存；数据量很大时可增加物化结果。
