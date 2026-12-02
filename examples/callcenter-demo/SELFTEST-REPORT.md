# mod_nats 呼叫中心 demo — 场景自测报告

时间：2026-12-02 13:40:50

**汇总：55/55 项通过 ✅ 全部通过**

## 场景 1 · 外呼（Dial→Answer→保持/恢复→录音启停→放音→挂断→CDR） — 19/19 通过

- [PASS] XNode.Dial → 202 + job_uuid (code=202 want=202 accepted)
- [PASS] Event.Channel START (uuid=e8d177e5)
- [PASS] Event.Result code=200 (answered) (took 24ms code=200 cause=OK)
- [PASS] Event.Channel ANSWERED
- [PASS] owner can read state (GetState after answer)
- [PASS] XNode.Hold → 200 (code=200 OK)
- [PASS] CHANNEL_HOLD native event on the bus
- [PASS] held channel callstate=HELD (answer_state=HELD)
- [PASS] XNode.Hold(UNHOLD) → 200 (code=200 OK)
- [PASS] unheld channel callstate UNHELD/ACTIVE (FS semantics) (answer_state=UNHELD)
- [PASS] XNode.Record(RECORD) → 200 (code=200 OK)
- [PASS] RECORD_START native event on the bus
- [PASS] XNode.Record(STOP) → 200 (code=200 OK)
- [PASS] RECORD_STOP native event on the bus
- [PASS] XNode.Play(prompt) → 200 (code=200 OK)
- [PASS] XNode.Stop → 200 (code=200 OK)
- [PASS] XNode.Hangup → 200 (code=200 OK)
- [PASS] Event.Channel DESTROY (hangup_cause=NORMAL_CLEARING)
- [PASS] Event.CDR published (duration=4 billsec=4 cause=NORMAL_CLEARING)

## 场景 2 · 呼入（Accept→接管互斥→观察者→放音→DTMF→远端挂断） — 14/14 通过

- [PASS] remote PBX places the call (bgapi originate) (+OK Job-UUID: aa785dda-72a0-4b1e-88bf-ab9f7797beda)
- [PASS] Event.Channel START (direction=inbound) (took 4ms)
- [PASS] START carries the caller id (caller_id_number=3500)
- [PASS] GetState before Accept → 400 channel not accepted (code=400 channel not accepted)
- [PASS] XNode.Accept → 200 (code=200 OK)
- [PASS] second controller Accept → 419 (code=419 channel already controlled by another controller)
- [PASS] fs.channel.observe → 200 (code=200 OK)
- [PASS] XNode.Answer → 200 (code=200 OK)
- [PASS] Event.Channel ANSWERED
- [PASS] XNode.NativeApp(read) → 200 (code=200 OK)
- [PASS] far end sends Dtmf 1234 (uuid_send_dtmf) (+OK 99add768-0528-4d83-cd7e-d44500ba02f0 sent DTMF 1 2 3 4.)
- [PASS] Event.Detected carries DTMF 1,2,3,4 (got=1234)
- [PASS] observer mailbox receives channel events (count=2 sources=[pub ctrl ctrl-demo-ctrl-observer-copy ctrl-demo-ctrl-observer ctrl-copy])
- [PASS] Event.Channel DESTROY (far hangup) (hangup_cause=NORMAL_CLEARING)

## 场景 3 · 保持语义（重复保持拒绝、恢复、租约到期与坐席接管） — 13/13 通过

- [PASS] XNode.Dial → 202 + job_uuid (code=202 want=202 accepted)
- [PASS] Event.Channel START (uuid=d3c72885)
- [PASS] Event.Result code=200 (answered) (took 64ms code=200 cause=OK)
- [PASS] Event.Channel ANSWERED
- [PASS] owner can read state (GetState after answer)
- [PASS] XNode.Hold → 200 (code=200 OK)
- [PASS] second XNode.Hold → 400 (already on hold) (code=400 request refused)
- [PASS] XNode.Hold(UNHOLD) → 200 (code=200 OK)
- [PASS] callstate after unhold UNHELD/ACTIVE (answer_state=UNHELD)
- [PASS] Event.OwnerLost after lease TTL (after 8s, owner=demo-ctrl-main)
- [PASS] old owner after OwnerLost → 400 (code=400 channel not accepted)
- [PASS] standby controller re-Accept → 200 (code=200 OK)
- [PASS] standby XNode.Hangup → 200 (code=200 OK)

## 场景 4 · 转接（盲转移到 park 分机并保持可控） — 9/9 通过

- [PASS] XNode.Dial → 202 + job_uuid (code=202 want=202 accepted)
- [PASS] Event.Channel START (uuid=246352e7)
- [PASS] Event.Result code=200 (answered) (took 23ms code=200 cause=OK)
- [PASS] Event.Channel ANSWERED
- [PASS] owner can read state (GetState after answer)
- [PASS] XNode.Transfer(3000) → 200 (code=200 OK)
- [PASS] channel answered in the transfer target
- [PASS] transfer really landed in extension 3000 (transfer_landed=3000)
- [PASS] XNode.Hangup after transfer → 200 (code=200 OK)

