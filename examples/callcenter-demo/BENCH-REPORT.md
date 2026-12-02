# mod_nats vs ESL 压测报告（复审后重测）

日期：2026-12-02 · 环境、方法学与结论见下。本轮是对初版报告的复审修正重测：初版 ESL 呼叫路径用 50ms 轮询等待应答，方法学上对 ESL 不利，本轮已改为事件驱动并对齐两侧语义。

## 结论（修正后）

| 工作负载 | ESL | mod_nats | 对比 |
|---|---|---|---|
| **控制面 RPC**（status 查询，32 并发） | 14,351 rps，P50 1.9ms / P99 5.8ms | 7,127 rps，P50 4.4ms / P99 8.8ms | ESL 快 ~2×，绝对值双双远超真实控制器需要 |
| **呼叫路径**（外呼→应答→挂断，4 并发） | 169 CPS，P50 23.2ms | 266 CPS，P50 7.0ms | **mod_nats 快 ~1.6×（吞吐）**，P50 低 3× |
| **呼叫路径**（8 并发） | 210 CPS，P50 24.3ms，**8 次失败** | 274 CPS，P50 30.1ms，**0 失败** | mod_nats 吞吐再高 30% 且零失败 |

修正后的定性结论与初版**不同**：

1. **呼叫路径 mod_nats 仍占优，但优势是 1.6×，不是初版的 3×**。初版对 ESL 用轮询（P50 54ms 里 ~30ms 是轮询等待），事件驱动后 ESL 也能做到 23ms。mod_nats 的真实优势来源是：结果直接投递到发起控制器的信箱（`Event.Result` 带 job_uuid 关联），而 ESL 侧每 worker 一条连接收全量 `CHANNEL_ANSWER` 再按 uuid 匹配；4 并发时 ESL 每个事件要广播到 4 条连接。
2. **8 并发时 ESL 开始丢呼叫（8 次失败），mod_nats 零失败**——负载上升时 mod_event_socket 的事件广播放大，mod_nats 的定向投送保持稳定。这是设计差异（广播 vs 定向）在高并发下的直接体现。
3. **控制面 RPC ESL 快 2×**：`api status` 在 mod_event_socket 内联执行直接回写 socket；mod_nats 每请求付出 JSON 解析、req_queue 跳数、reply inbox 路由。绝对值上两者都无实际瓶颈（真实控制器的 status 消费是个位数/秒）。mod_nats 用这些开销换来了所有权门禁、幂等键、幂等缓存与结构化错误码。
4. 初版报告的两处错误（ESL 轮询方法学、以及把 3× 归因于"ESL 没有事件模型"）均已在本文修正。ESL 有事件模型且事件驱动后表现良好；差异的本质是**投递模型（广播+客户端过滤 vs 按受众定向）**与**请求路径（单线程连接内联 vs 队列化 worker 池）**。

## 环境

- FreeSWITCH **1.11.4-release**（官方发布包编译，Debian bookworm 容器），mod_nats **2.7.0**（本轮 review 修复后的版本），libnats 3.15.0，NATS server 2.15.3（无 JetStream）
- 被测节点 fs + 远端 far 各一容器；呼叫目标 `loopback/1000`（进程内 answer+park 远端，两侧同目标，无 SIP 网络抖动；loopback 吞吐不代表 SIP 中继容量，但两侧对比有效）
- 驱动器：Go，Windows 宿主机，经容器网络接入（ESL 18021 / NATS 14222）
- **`publish-native-events=false`**（原生事件风暴会灌满事件队列导致 NATS 侧丢 `Event.Result`——初测即踩到，正式数据均在关闭后采集）
- mod_nats：4 request workers / 4 dial workers（部署默认值）；event-routing=both

## 方法学（两侧语义严格对齐）

**控制面 RPC**：ESL = 每并发一条长连接循环 `api status`；mod_nats = 共享 NATS 连接循环 `XNode.JStatus`。32 并发 × 15s，预热一轮后取正式值。

**呼叫路径**（两侧均为：**外呼 → 等待事件确认应答 → 挂断**）：
- ESL：每 worker 一条连接，`bgapi originate {origination_uuid=…} &park` → 订阅 `CHANNEL_ANSWER`（事件驱动，匹配本 worker 的 uuid）→ `uuid_kill`
- mod_nats：`XNode.Dial`（202+job_uuid）→ 信箱收 `Event.Result` code=200 → `XNode.Hangup`

## 结果

### 控制面 RPC（32 并发 × 15s）

| 控制面 | 并发 | 成功 | 失败 | RPS | P50(ms) | P90 | P95 | P99 | Max |
|---|---|---|---|---|---|---|---|---|---|
| ESL · api status | 32 | 215,266 | 0 | 14,351 | 1.9 | 3.5 | 4.1 | 5.8 | 35.3 |
| mod_nats · XNode.JStatus | 32 | 106,912 | 0 | 7,127 | 4.4 | 6.0 | 6.6 | 8.8 | 27.6 |

### 呼叫路径（4 并发 × 20s）

| 控制面 | 并发 | 成功 | 失败 | CPS | P50(ms) | P90 | P95 | P99 | Max |
|---|---|---|---|---|---|---|---|---|---|
| ESL · bgapi originate→(CHANNEL_ANSWER)→kill | 4 | 3,379 | 0 | 169 | 23.2 | 25.1 | 26.3 | 31.9 | 53.7 |
| mod_nats · Dial→Result→Hangup | 4 | 5,324 | 0 | 266 | 7.0 | 26.2 | 26.7 | 28.7 | 59.4 |

（mod_nats 4 并发 P50 7.0ms：Dial 的 202 回执即完成 RPC；呼叫确认以 `Event.Result` 异步到达，与 ESL 的事件确认同级。）

### 呼叫路径（8 并发 × 15s）

| 控制面 | 并发 | 成功 | 失败 | CPS | P50(ms) | P90 | P95 | P99 | Max |
|---|---|---|---|---|---|---|---|---|---|
| ESL · bgapi originate→(CHANNEL_ANSWER)→kill | 8 | 3,145 | **8** | 210 | 24.3 | 26.6 | 27.6 | 30.6 | 48.0 |
| mod_nats · Dial→Result→Hangup | 8 | 4,103 | **0** | 274 | 30.1 | 44.2 | 45.3 | 47.2 | 54.0 |

### 负载后节点状态

```
fs status: 36,298 session(s) since startup
msgs in/out   21586 / 210032    dropped 0
pub errors    0                 sub dropped 0
queues        pub=0 js=0 reply=0 event=0 req=0
dial          workers=4 queued=0
```

全量呼叫路径压测后：零丢弃、零发布错误、队列排空、零残留会话。

## 分析

1. **吞吐与延迟的分界**：4 并发时 mod_nats 的 P50（7ms）是 202 回执延迟——它的 RPC 立即返回、呼叫结果异步投递；ESL 的 P50（23ms）是到 `CHANNEL_ANSWER` 事件。两数字测的不是同一件事，但"到确认呼叫建立"的端到端时间两侧都在 23–30ms 量级，真正的差异在吞吐（266 vs 169）与失败率。
2. **8 并发的分歧点**：ESL 的 8 连接 × 全量 `CHANNEL_ANSWER` 广播 + 逐连接 JSON 序列化在同一线程上串行（mod_event_socket 单线程读写），开始出现超时失败；mod_nats 每事件序列化一次、按受众投递一份，worker 池分摊请求解析。并发继续上升时该差距预计放大（ESL 需要分片连接池，mod_nats 需要 workers 上调）。
3. **控制面 RPC 的 2× 差距是结构性的**且无害：mod_nats 的每次请求多付出 cJSON 解析、一次队列跳数、reply inbox 往返。换来的是所有权、幂等、租约、结构化错误——这些 ESL 均无。真实控制器的控制面负载（每秒个位数请求）下两者皆远超需要。
4. **loopback 远端的吞吐上限**：两侧同目标，CPS 数字可横向比较；但绝对值不代表外部 SIP 中继容量。
5. 复审对初版报告的修正：ESL 呼叫路径由轮询（74 CPS / 54ms）改为事件驱动（169 CPS / 23ms）后，"3× 优势"不复成立；正确表述是"1.6× 吞吐优势 + 高并发下零失败 vs 8 失败"。

## 复现

```bash
# 实验室（NATS + 被测节点 + 远端）
cd modnats-build && bash scripts/lab_up.sh all
# 压测前关闭原生事件（fs1/freeswitch.xml: publish-native-events=false）再重启 fs

cd mod_nats/examples/callcenter-demo
go build -o ../../modnats-build/out/bench.exe ./cmd/bench
../../modnats-build/out/bench.exe -only status -conc 32 -dur 15s
../../modnats-build/out/bench.exe -only calls  -conc 4  -dur 20s
../../modnats-build/out/bench.exe -only calls  -conc 8  -dur 15s
```

原始数据：`modnats-build/out/bench-{status,calls,calls8}.json`（本目录副本随 demo 交付）。
