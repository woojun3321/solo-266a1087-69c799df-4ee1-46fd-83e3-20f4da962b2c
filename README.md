# 跨机房 TCP 字节到达核对服务

跨机房 TCP 传输卡住时，基于**同一条连接两端的单向抓包摘要**，核对网管指定观察时段内
发送侧发出的字节哪些没有到达对侧，并按序号区间给出结论。

- 输入：分批提交的抓包摘要 —— **对齐后的时间** `t_ms`、**批内展开后的 TCP 序号** `seq`、
  **载荷长度** `payload_len`；接收侧另附**无漏采时段** `coverage_periods`。
- 输出：按序号半开区间 `[seq_start, seq_end)` 返回三态结论
  - `arrived`（已到）
  - `not_arrived`（未到）
  - `insufficient_evidence`（证据不足）
- 支持**补交**（新批次随时追加）和**更正**（整批原子替换包记录与覆盖时段，失败保留原批）。
- 支持**多探针接力对齐**：多台探针的接收批各自展开序号、批间可能差若干整圈，
  网管给少量共见报文加**同包标记** `packet_tag`，服务以已对齐批为基准沿标记接续求出
  每批的整圈偏移；接不上基准的批次列为**待对齐**，其包与无漏采时段暂不采用。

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

## 多探针接力对齐（同包标记）

多台探针接力抓同一条 TCP 连接时，每台探针的批次内部序号虽已展开，但探针各自的展开
零点可能差若干圈，因此**批次之间**的同一报文序号可能相差 `2^32` 的整数倍。服务在
接收侧批次上提供两种对齐模式：

- `alignment="aligned"`（默认，兼容旧接口）：已对齐批，序号直接采用，作为对齐**基准**。
- `alignment="auto"`：待对齐批。网管给其中少量**共见报文**加同包标记 `packet_tag`
  （同一标记在不同批次里代表同一个报文，同批内标记唯一）；服务以连接内的已对齐批为
  基准根，沿标记构成的约束图做多跳 BFS 接续求解。

求解与处置规则（实现见 `app/alignment.py`）：

1. 标记出现在批 A、B 时，同包含义为 `seq_A + offset_A = seq_B + offset_B`；
   因此两批的序号差必须是 `2^32` 的整数倍，否则判定**对照冲突**。
2. 多个标记推出的偏移必须一致；任一矛盾（含对齐后出现负序号）都抛冲突，
   **整次提交或更正被拒绝**，事务回滚，此前证据完整保留（HTTP 409）。
   连接里可以有多个已对齐基准根（全部固定偏移 0、不可被传播改写）；
   若不同根经不同标记给同一批推出不同偏移，同样判冲突。
3. 偏移可以为负；但每个批套用偏移后**全部包序号必须非负**，否则同样按冲突拒绝。
4. 找不到通往任一基准批的标记路径时，该批保持 **pending（待对齐）**，其包和
   无漏采时段暂不采用，不出现在核对证据里。
5. 更正会触发整条连接重新求解：更正切断某条唯一对照路径时，受影响的下游批次
   自动回到 pending；之后补回标记可重新接续。
6. 每次成功的提交/更正/观察窗变更都使连接的**证据版本号** `evidence_revision` +1；
   核对结论里的缺口区间与 `pending_batches` 在同一把锁、同一次读取内产出，必然来自
   同一版证据。补交/更正期间查询接口始终可用。

## 目录结构

```
app/
  intervals.py   # 半开区间并/差/交
  db.py          # SQLite 持久化，批次原子替换、对齐状态与证据版本
  alignment.py   # 同包标记约束图与整圈偏移求解
  verdict.py     # 核对算法
  schemas.py     # Pydantic 模型与入参校验
  main.py        # FastAPI 路由
tests/test_api.py        # 原有核对/补交/更正用例
tests/test_alignment.py  # 多批接续、冲突、待对齐与断链用例
scripts/demo.py            # 纯标准库的端到端 API 示例
scripts/demo_alignment.py  # 同包标记对齐端到端示例
examples/                  # curl 用的示例报文
Dockerfile, docker-compose.yml
```

## 用 Docker Compose 启动

```bash
docker compose up --build -d
curl http://localhost:8000/health
# {"status":"ok","version":"1.1.0"}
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

### 7. 多探针接力对齐（待对齐批 → 基准补交 → 两跳接续 → 更正断链）

另一条连接 `demo-conn-2`，观察窗同为 `[1000,2000)`，发送侧序号 `[1000,1200)`：

```bash
# 观察窗与发送批
curl -X PUT http://localhost:8000/api/v1/connections/demo-conn-2/window \
  -H 'Content-Type: application/json' -d @examples/window.json
curl -X POST http://localhost:8000/api/v1/batches \
  -H 'Content-Type: application/json' -d @examples/sender_batch_chain.json

# (a) 探针 B 先交待对齐批：内部零点比基准高一整圈，带共见标记 g1/g2。
#     此刻连接里还没有已对齐基准 -> 该批列为 pending，证据暂不采用。
curl -X POST http://localhost:8000/api/v1/batches \
  -H 'Content-Type: application/json' -d @examples/receiver_batch_pending.json
curl http://localhost:8000/api/v1/connections/demo-conn-2/alignment
# pending_batches = ["RB1"]

# (b) 探针 A 补交已对齐基准批，与 RB1 共见 g1 -> RB1 求出偏移 -2^32 自动对齐
curl -X POST http://localhost:8000/api/v1/batches \
  -H 'Content-Type: application/json' -d @examples/receiver_batch_baseline.json

# (c) 探针 C 只与 RB1 共见 g2，沿两跳标记接续，偏移 -2*2^32
curl -X POST http://localhost:8000/api/v1/batches \
  -H 'Content-Type: application/json' -d @examples/receiver_batch_chain.json
curl http://localhost:8000/api/v1/connections/demo-conn-2/verdict
# 200B 全部 arrived，pending_batches = []，结论带 evidence_revision

# (d) 更正 RB1 拿掉 g1：唯一对照被切断，RB1 与下游 RC1 同时回到待对齐
curl -X PUT http://localhost:8000/api/v1/batches/RB1 \
  -H 'Content-Type: application/json' -d @examples/correction_rb1_break_bridge.json
curl http://localhost:8000/api/v1/connections/demo-conn-2/alignment
# pending_batches = ["RB1", "RC1"]；两批的包与无漏采时段停用，基准批证据不变
```

若同包标记推出的序号差不是 `2^32` 整数倍、不同标记推出不同偏移，或对齐后出现负序号，
提交/更正返回 `409` 并在 `detail` 中说明冲突原因，整次操作回滚、旧证据保留。

### 其它接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/api/v1/connections/{id}/window` | 查看观察时段 |
| GET | `/api/v1/batches?connection_id=...` | 批次清单（可按连接过滤） |
| GET | `/api/v1/batches/{batch_id}` | 批次详情 + 对齐状态 + 更正历史 |
| GET | `/api/v1/connections/{id}/alignment` | 各接收批模式/状态/偏移、待对齐批号、证据版本 |
| GET | `/api/v1/connections/{id}/verdict` | 核对结论（只采用已对齐批，附同版 pending 批号） |

也可以直接跑完整交互演示（纯标准库）：

```bash
python scripts/demo.py             # 原始补交/更正流程
python scripts/demo_alignment.py   # 多探针同包标记接力与断链流程
```

## 字段约定

- `t_ms`：两端时钟对齐后的毫秒时间戳（整数）。时钟对齐由抓包平台在提交前完成。
- `seq`：**本批内**已展开（wrap-around 归一化）的 TCP 载荷起始序号，非负整数；
  待对齐批的 `seq` 是探针本地展开值，服务求出 `seq_offset` 后平移，核对只使用
  平移后的非负序号。
- `payload_len`：该包载荷字节数，序号覆盖为 `[seq, seq + payload_len)`。
- `retransmission`：标记重传包；算法不依赖该标记做特殊处理，重传按实际序号覆盖核对，
  标记仅用于溯源。
- `coverage_periods`：接收侧无漏采时段（半开），只允许出现在 receiver 批次。
- `alignment`：批次提交模式，`aligned`（默认，基准批）或 `auto`（待对齐，仅 receiver，
  且至少一个包带 `packet_tag`）。
- `packet_tag`：同包标记，非空字符串；同一标记在不同批次中代表同一个报文，
  同一批次内唯一，仅 receiver 批次可携带。
- 批次详情中的 `seq_offset`：求出的整圈偏移（`2^32` 整数倍，可负）；
  `aligned_packets` 给出平移后的包，便于直接核对，原始包仍在 `packets` 中。

## 自测

```bash
pip install -r requirements-dev.txt
pytest -q
```

`tests/test_api.py` 的 10 个用例覆盖：

1. 已到 / 证据不足 / 未到三态判定与字节汇总；
2. 无漏采时段存在缺口时只能判证据不足，补齐后转未到；
3. 补交接收批次使「未到」翻转为「已到」；
4. 更正成功后结论翻转且留有更正快照；
5. 更正失败（sender 带覆盖时段、批次不存在）时原批保留；
6. 重传 + 接收侧重分段按实际覆盖核对；
7. 观察窗边界（窗外发送不核查、`t == end_ms` 的接收不算截止前到达）；
8. 纯 ACK 忽略、相邻同结论区间合并；
9. 入参校验、重复批次 409、批次清单等。

`tests/test_alignment.py` 的 14 个用例覆盖：

1. 待对齐批无基准时保持 pending，其包与无漏采时段不参与核对；基准补交后自动对齐；
2. 正/负整圈偏移与对齐后序号平移；
3. 多批次沿同包标记两跳接续（基准 → 桥批 → 下游批）；
4. 非整圈差、同批多标记推出不同偏移、对齐后负序号三类冲突整次拒绝且旧证据保留；
5. 更正切断唯一对照后桥批与下游批同时回到 pending，恢复标记后重新对齐；
6. auto 仅 receiver、auto 必须带标记、sender 禁带标记、同批标记唯一等入参校验；
7. 证据版本号随提交/更改进，verdict 的缺口结论与 pending 批号同源；
8. 求解器纯单元测试（多跳、孤立批 pending、冲突与重复标记）。

## 未完成 / 已知限制

- 本环境未安装 Docker 且无 root/用户命名空间权限，Dockerfile 与 compose 文件
  仅做了 YAML 语法与构建上下文校验，未在真实 daemon 上构建运行；容器内启动路径
  （`uvicorn app.main:app`、`TCP_AUDIT_DB`、`/data` 卷）已在本地等价实测。
- 时钟对齐、TCP 序号回绕展开（PAWS）假定由上游抓包平台完成，服务只接收批内展开后的
  非负整数序号，再按同包标记解决批间整圈差。
- 未实现鉴权/多租户与分页；当前定位为内网运维工具。
- 单实例 + 进程内锁 + SQLite，适合中小规模分批数据；超大规模需换 PostgreSQL 等。
- 结论是实时全量计算，未做增量缓存；数据量很大时可增加物化结果。
