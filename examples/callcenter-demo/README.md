# mod_nats 呼叫中心 demo（callcenter-demo）

用 NATS 控制面驱动 FreeSWITCH 的完整演示与自测：外呼、呼入、保持/恢复、
盲转接、录音启停、DTMF 收集、所有权租约与坐席接管——每个场景都断言
RPC 结果码、总线事件，录音场景还会对录下的音频做频谱校验（Goertzel 检测
远端签名音），证明媒体真的走通了。

配套：[压测报告](BENCH-REPORT.md)（ESL vs mod_nats）。

## 目录

| 路径 | 内容 |
|---|---|
| `lab/` | 实验室：两台 FreeSWITCH 容器配置（被测节点 fs1 + 远端对端 fs2）、音频素材生成器、录音/日志目录 |
| `controller.go` / `scenarios.go` / `scenario.go` / `audio.go` / `main.go` | demo 控制器（Go） |
| `cmd/bench/` | ESL vs mod_nats 压测驱动器 |
| `internal/esl/` | 极简 ESL 客户端（demo 的远端驱动 + 压测 ESL 侧共用） |

## 为什么需要第二台 FreeSWITCH（far）

保持/恢复（Hold/UNHOLD）在核心里要求 callstate 达到 `HELD`，只有真实 SIP
终端（sofia 收到 re-INVITE）会驱动它——`mod_loopback` 不处理 HOLD 指示。
所以实验室里有一台 far：它是“对端 PBX/话机”，自动应答、按分机播放签名
音（1000=440Hz、1001=480Hz、1002=620Hz）、应答 re-INVITE。录音场景靠签名
音区分“录到了谁的声音”。

## 跑一遍

前置两步（仓库不进二进制）：

```bash
# 1. 生成音频素材（远端签名音与 IVR 提示音）
cd examples/callcenter-demo/lab && python gen_sounds.py

# 2. 起实验室（NATS + fs + far，见 modnats-build/scripts/lab_up.sh，
#    镜像 modnats-fs:1.11.4 由构建脚本产出）
bash /path/to/modnats-build/scripts/lab_up.sh all
```

```bash
cd examples/callcenter-demo
go build -o demo.exe .

# 全场景自测（输出报告，失败退出码非 0）
MODNATS_URL=nats://127.0.0.1:14222 \
MODNATS_ESL_FAR=127.0.0.1:18022 \
MODNATS_NODE_SIP=fs:5060 \
./demo.exe selftest -out report.md

# 循环跑（demo 服务形态，失败落盘 round 报告）
./demo.exe serve
```

环境变量（默认值即实验室布局）：`MODNATS_URL`、`MODNATS_NODE`、
`MODNATS_ESL_FAR`（far 的 ESL）、`MODNATS_ESL_PASS`、`MODNATS_FAR_SIP`
（far:5080）、`MODNATS_NODE_SIP`（fs:5060）。

## 场景与覆盖（55 项断言）

1. **外呼**：`XNode.Dial` → 202+job_uuid → `Event.Result`(200) → ANSWERED →
   **Hold/UNHOLD（真实 re-INVITE，断言 callstate HELD↔UNHELD 与
   CHANNEL_HOLD 原生事件）** → **录音启停（断言 RECORD_START/STOP 上总线）**
   → 放音/停止 → 挂断 → DESTROY → **CDR 字段**。
2. **呼入**：far 发起 → Accept 前控制被拒（400）→ `Accept`（200）→ 他方
   抢占 419 → 观察者信箱收到事件 → `read` 应用收 **DTMF 1234**（Event.Detected
   逐位断言）→ 远端挂断 DESTROY。
3. **保持语义**：重复 Hold 拒绝（400）→ UNHOLD → **租约 8s 到期 →
   `Event.OwnerLost` → 原 owner 失权（400）→ standby 重新 Accept 接管 →
   Hangup**。这是“坐席进程死了呼叫可救”的兜底链路。
4. **转接**：`XNode.Transfer` 到 park 分机 3000 → 轮询 `transfer_landed=3000`
   落位 → 转接后仍可控、挂断。

当前结果：**55/55 通过**（连续三轮全绿；三轮后节点零残留会话、
`nats status` 零丢弃零错误）。

## 已验证的 1.11.4 兼容性事实（写进场景实现里）

- `mod_event_socket` 的 ACL 参数名是 `apply-inbound-acl`（不是旧文档的
  `apply-intra-acl`），列表定义在 `acl.conf`。
- 被测模块（mod_nats）需一处源码修复：`nats_events.c` 对数组传参
  `switch_str_nil(per_ch)` 触发 1.11 稳定版模块编译的 `-Werror=address`
  （已在仓库修复）。
- park 中的腿 state 为 `CS_PARK`；UNHOLD 后 callstate 停留 `UNHELD`
  （下一次状态变化才回 ACTIVE）——断言按此写。
- `answer_epoch` 不作为通道变量导出，ESL 侧等应答用
  `endpoint_disposition=ANSWER`（压测驱动器如此实现）。
- `sofia status profile <name>` 的单表已无 State 行，就绪探测用总表。
- DTMF 事件在通道**消费**按键时才产生（park 不读就没有）——收号先排队
  `read` 应用，这是 IVR 的标准做法。
