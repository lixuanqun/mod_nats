#!/usr/bin/env python3
"""
mod_nats full self-test: every XNode.* method, error codes, and every event
type. Drives FreeSWITCH channels via the NATS bus only (no ESL involved).

Usage: python3 selftest.py   (expects FS + nats-server already running)
"""
import asyncio
import json
import os
import sys
import time
import uuid as uuidlib

NATS_URL = os.environ.get("MODNATS_URL", "nats://127.0.0.1:4222")
# park destination: an extension that answers and stays up. fs-minimal maps
# 1000 to answer+park; the docker-lab image maps 1000 to a LiveKit bridge, so
# point MODNATS_DEST at its echo extension (9196) there.
DEST = os.environ.get("MODNATS_DEST", "loopback/1000")
# dialplan extension for XNode.Transfer/UnBridge2 (fs-minimal: 1000 = park;
# lab: 9001 = echo). Channels must survive the transfer for the assertions.
DEST_EXT = os.environ.get("MODNATS_DEST_EXT", "1000")
PREFIX = os.environ.get("MODNATS_PREFIX", "nats.fs.")
NODE = os.environ.get("MODNATS_NODE", "test-node-01")
CTRL = "test-ctrl-01"
NODE_SUBJECT = f"{PREFIX}node.{NODE}"
CTRL_SUBJECT = f"{PREFIX}ctrl.{CTRL}"

results = []          # (name, ok, detail)
metrics_msgs = []     # Event.Metrics heartbeats
events = []           # every notification seen on nats.fs.>
ctrl_msgs = []        # messages on the controller mailbox


def check(name, ok, detail=""):
    results.append((name, bool(ok), detail))
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")


def find_event(method, **conds):
    """first event matching method + field conditions"""
    for subj, msg in events:
        if msg.get("method") != method:
            continue
        p = msg.get("params", {})
        if all(str(p.get(k)) == str(v) for k, v in conds.items()):
            return subj, msg
    return None


class Client:
    def __init__(self, nc):
        self.nc = nc
        self.rid = 0

    async def req(self, method, params=None, expect=None, timeout=8):
        self.rid += 1
        rid = f"t{self.rid}"
        p = dict(params or {})
        # xctrl SDKs stamp ctrl_uuid on every request; owner-gated methods
        # 419 without it since v0.3
        p.setdefault("ctrl_uuid", CTRL)
        env = {"jsonrpc": "2.0", "id": rid, "method": method, "params": p}
        try:
            reply = await self.nc.request(NODE_SUBJECT, json.dumps(env).encode(), timeout=timeout)
            out = json.loads(reply.data.decode())
        except Exception as e:
            check(f"{method} request", False, f"no reply: {e}")
            return None
        return out

    async def req_code(self, method, params, expect_code, name=None):
        out = await self.req(method, params)
        if out is None:
            return None
        code = out.get("result", {}).get("code")
        check(name or f"{method} -> {expect_code}", code == expect_code,
              f"code={code} msg={out.get('result', {}).get('message')}")
        return out


async def originate_parked(cli, tag):
    """create a parked channel via XNode.NativeAPI originate; returns uuid"""
    u = str(uuidlib.uuid4())
    out = await cli.req("XNode.NativeAPI", {
        "cmd": "originate",
        "args": f"{{origination_uuid={u},ignore_early_media=true}}{DEST} &park",
    })
    if out is None:
        return None
    data = out.get("result", {}).get("data", "")
    ok = isinstance(data, str) and "+OK" in data
    check(f"originate parked channel ({tag})", ok, data[:80] if isinstance(data, str) else data)
    return u if ok else None


async def wait_for(pred, timeout=5.0, step=0.1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        await asyncio.sleep(step)
    return False


async def main():
    import nats

    nc = await nats.connect(NATS_URL)

    async def collector(msg):
        try:
            data = json.loads(msg.data.decode())
        except Exception:
            return
        if msg.subject.startswith(f"{PREFIX}event."):
            events.append((msg.subject, data))
        if msg.subject == CTRL_SUBJECT:
            ctrl_msgs.append((msg.subject, data))
        if msg.subject == f"{PREFIX}metrics":
            metrics_msgs.append(data)

    await nc.subscribe(f"{PREFIX}event.>", cb=collector)
    await nc.subscribe(CTRL_SUBJECT, cb=collector)
    await nc.subscribe(f"{PREFIX}metrics", cb=collector)
    cli = Client(nc)
    await asyncio.sleep(0.3)

    print("== metrics heartbeat ==")
    await asyncio.sleep(2.5)
    ok = len(metrics_msgs) >= 1 and "sessions" in metrics_msgs[0].get("params", {})
    m1 = metrics_msgs[0].get("params", {}) if metrics_msgs else {}
    # system fields (cpu/mem) are linux-only and the cpu delta needs a prior
    # sample; the lab heartbeat is 10s so a short window may only see the
    # first beat - either beat proves the metrics path
    m2 = metrics_msgs[1].get("params", {}) if len(metrics_msgs) > 1 else {}
    m = m2 or m1
    check("Metrics carry system fields (cpu/mem)",
          bool(m) and "cpu_count" in m and "mem_total_mb" in m,
          f"count={len(metrics_msgs)} keys={sorted(m.keys())[:14] if m else None}")
    check("Event.Metrics heartbeat received with fields", ok,
          f"count={len(metrics_msgs)} sample={str(metrics_msgs[0])[:120] if metrics_msgs else None}")

    print("== v0.2 protocol: hello / dual namespace / header echo ==")
    out = await cli.req("fs.node.hello", {})
    if out:
        caps = out.get("result", {}).get("data", {})
        cl = caps.get("capabilities", [])
        check("fs.node.hello -> 200 with capabilities", out.get("result", {}).get("code") == 200 and "fs.channel.answer" in cl and "XNode.Answer" in cl,
              f"count={len(cl)} compat={caps.get('compat_xcc')}")
        check("proto_version == 2.7.0", caps.get("proto_version") == "2.7.0",
              f"proto={caps.get('proto_version')}")

    out = await cli.req("fs.node.status", {})
    check("canonical fs.node.status -> 200", out is not None and out.get("result", {}).get("code") == 200,
          f"code={out.get('result', {}).get('code') if out else None}")
    out = await cli.req("XNode.JStatus", {})
    check("alias XNode.JStatus -> 200 (compat on)", out is not None and out.get("result", {}).get("code") == 200,
          f"code={out.get('result', {}).get('code') if out else None}")

    # X-Request-Id NATS header echoed on the reply
    try:
        rid = "selftest-rid-42"
        reply = await nc.request(NODE_SUBJECT, json.dumps({"jsonrpc": "2.0", "id": "hdr1", "method": "fs.node.hello", "params": {}}).encode(),
                                 timeout=5, headers={"X-Request-Id": rid})
        got = (reply.headers or {}).get("X-Request-Id")
        check("X-Request-Id header echoed", got == rid, f"got={got}")
    except Exception as e:
        check("X-Request-Id header echoed", False, f"ex={e}")

    # v2.6.0: numeric rpc ids beyond 2^31 must echo exactly (long long path)
    try:
        reply = await nc.request(NODE_SUBJECT, json.dumps(
            {"jsonrpc": "2.0", "id": 9876543210123, "method": "fs.node.hello", "params": {}}).encode(), timeout=5)
        out = json.loads(reply.data.decode())
        check("numeric rpc id echoed exactly (>2^31)", out.get("id") == 9876543210123, f"id={out.get('id')!r}")
    except Exception as e:
        check("numeric rpc id echoed exactly (>2^31)", False, f"ex={e}")

    print("== basic node methods ==")
    out = await cli.req_code("XNode.JStatus", {}, 200, "XNode.JStatus -> 200")
    if out:
        d = out.get("result", {}).get("data", {})
        check("JStatus fields", isinstance(d, dict) and "sessions" in d and "version" in d,
              f"sessions={d.get('sessions')} version={d.get('version')}")

    out = await cli.req_code("XNode.NativeAPI", {"cmd": "status"}, 200, "XNode.NativeAPI(status) -> 200")
    if out:
        check("NativeAPI status data", "session" in str(out.get("result", {}).get("data", "")), "")

    out = await cli.req_code("XNode.NativeJSAPI", {"cmd": "status"}, 200, "XNode.NativeJSAPI(status) -> 200")

    # v2.6.0: nats status exposes the JetStream worker count. The api is
    # registered under the name "nats" with "status" as its argument.
    out = await cli.req("XNode.NativeAPI", {"cmd": "nats", "args": "status"})
    if out:
        data = str(out.get("result", {}).get("data", ""))
        check("nats status exposes js workers line", "workers=" in data, data[:160].replace("\n", " | "))

    print("== channel A lifecycle ==")
    ua = await originate_parked(cli, "A")
    if not ua:
        await finish(1)
    await asyncio.sleep(0.5)
    check("Event.Channel START(A)", find_event("Event.Channel", uuid=ua, state="START") is not None, ua[:12])

    await cli.req_code("XNode.Accept", {"uuid": ua, "ctrl_uuid": CTRL}, 200, "XNode.Accept(A) -> 200")
    out = await cli.req_code("XNode.Accept", {"uuid": ua, "ctrl_uuid": "other-ctrl"}, 419,
                             "XNode.Accept(A,2nd ctrl) -> 419")

    out = await cli.req_code("fs.channel.getstate", {"uuid": ua}, 200, "fs.channel.getstate(A) -> 200 (canonical)")
    await cli.req_code("XNode.GetState", {"uuid": ua}, 200, "XNode.GetState(A) -> 200 (alias)")
    await cli.req_code("XNode.SetVar", {"uuid": ua, "data": {"test_var": "hello-nats"}}, 200,
                       "XNode.SetVar(A,test_var) -> 200")
    out = await cli.req_code("XNode.GetVar", {"uuid": ua, "data": ["test_var"]}, 200, "XNode.GetVar(A) -> 200")
    if out:
        val = out.get("result", {}).get("data", {}).get("test_var")
        check("GetVar value roundtrip", val == "hello-nats", f"test_var={val}")
    out = await cli.req_code("XNode.GetChannelData", {"uuid": ua}, 200, "XNode.GetChannelData(A) -> 200")
    if out:
        check("GetChannelData uuid", out.get("result", {}).get("data", {}).get("uuid") == ua, "")

    # hardening: dangerous variables refused at SetVar, shell apps at NativeApp
    await cli.req_code("XNode.SetVar", {"uuid": ua, "data": {"execute_on_answer": "echo pwned"}}, 400,
                       "XNode.SetVar(forbidden var) -> 400")
    # review fix: the `set` app writing a hook variable is the same bypass
    await cli.req_code("XNode.NativeApp", {"uuid": ua, "cmd": "set",
                                            "args": "execute_on_answer=system::true"}, 400,
                       "XNode.NativeApp(set execute_on_answer=system) -> 400 (hook bypass closed)")
    await cli.req_code("XNode.XferExt", {"uuid": ua, "apps": ["set execute_on_answer=lua::x"]}, 400,
                       "XNode.XferExt(set hook) -> 400 (hook bypass closed)")
    # allowed writes still pass through the same apps
    await cli.req_code("XNode.NativeApp", {"uuid": ua, "cmd": "set", "args": "plain_var=1"}, 200,
                       "XNode.NativeApp(set plain var) -> 200")
    await cli.req_code("XNode.NativeApp", {"uuid": ua, "cmd": "system", "args": "true"}, 403,
                       "XNode.NativeApp(system) -> 403 (shell apps refused)")
    # v2.6.0: interpreter apps refused too (expand runs an API string, lua is code exec)
    await cli.req_code("XNode.NativeApp", {"uuid": ua, "cmd": "expand", "args": "status"}, 403,
                       "XNode.NativeApp(expand) -> 403 (interpreter apps refused)")
    # v2.6.0: app::args injection through media paths refused
    await cli.req_code("XNode.Play", {"uuid": ua, "media": {"file": "system::id"}}, 400,
                       "XNode.Play(app::args) -> 400 (injection refused)")
    await cli.req_code("XNode.Broadcast", {"uuid": ua, "file": "lua::x", "option": "ALEG"}, 400,
                       "XNode.Broadcast(app::args) -> 400 (injection refused)")

    print("== v2.7.0: ESL-parity methods ==")
    # SendDTMF: valid digits accepted, garbage refused
    await cli.req_code("XNode.SendDTMF", {"uuid": ua, "dtmf": "12#"}, 200,
                       "XNode.SendDTMF(12#) -> 200")
    await cli.req_code("XNode.SendDTMF", {"uuid": ua, "dtmf": "1;rm -rf"}, 400,
                       "XNode.SendDTMF(invalid chars) -> 400")
    # BgAPI: 202 + job_uuid, output arrives on the ctrl mailbox as Event.Result
    out = await cli.req("XNode.BgAPI", {"cmd": "status"})
    if out:
        r = out.get("result", {})
        ok = r.get("code") == 202 and r.get("job_uuid")
        check("XNode.BgAPI -> 202 + job_uuid", ok, f"code={r.get('code')}")
        if ok:
            got = None
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and not got:
                got = next((m for _, m in ctrl_msgs
                            if m.get("method") == "Event.Result" and m.get("params", {}).get("job_uuid") == r.get("job_uuid")), None)
                if not got:
                    await asyncio.sleep(0.3)
            data = (got or {}).get("params", {}).get("data", "")
            check("BgAPI Event.Result carries output", got is not None and "session" in str(data),
                  str(data)[:80])
    # XferExt: transfer to an app list, channel stays controllable
    await cli.req_code("XNode.XferExt", {"uuid": ua, "apps": ["park"]}, 200,
                       "XNode.XferExt([park]) -> 200")
    await asyncio.sleep(0.5)
    await cli.req_code("XNode.SetVar", {"uuid": ua, "data": {"xferext_alive": "1"}}, 200,
                       "channel controllable after XferExt -> 200")
    # XferExt refuses shell apps like NativeApp
    await cli.req_code("XNode.XferExt", {"uuid": ua, "apps": ["system true"]}, 403,
                       "XNode.XferExt(system) -> 403 (denied app)")
    # Nomedia + Unicast on a live leg: RPC accepted, channel survives
    await cli.req_code("XNode.Nomedia", {"uuid": ua}, 200,
                       "XNode.Nomedia -> 200")
    await cli.req_code("XNode.Unicast", {"uuid": ua, "local_port": 9300, "remote_port": 9301}, 200,
                       "XNode.Unicast -> 200")
    await cli.req_code("fs.channel.getstate", {"uuid": ua}, 200,
                       "channel alive after nomedia/unicast -> 200")
    # the BgAPI wait above can eat most of A's owner lease (ttl=8 in the lab
    # config); renew it so the remaining scenarios own the channel
    await cli.req_code("XNode.Touch", {"uuid": ua}, 200, "XNode.Touch(A, renew) -> 200")

    # force state transitions via the escape hatch
    await cli.req_code("XNode.NativeApp", {"uuid": ua, "cmd": "ring_ready"}, 200,
                       "XNode.NativeApp(A,ring_ready) -> 200")
    print(f"  info: RINGING(A) observed: {find_event('Event.Channel', uuid=ua, state='RINGING') is not None} (loopback: optional)")
    await cli.req_code("XNode.NativeApp", {"uuid": ua, "cmd": "pre_answer"}, 200,
                       "XNode.NativeApp(A,pre_answer) -> 200")
    print(f"  info: MEDIA(A) observed: {find_event('Event.Channel', uuid=ua, state='MEDIA') is not None} (loopback: optional)")

    await cli.req_code("XNode.Answer", {"uuid": ua}, 200, "XNode.Answer(A) -> 200")
    check("Event ANSWERED(A)", await wait_for(lambda: find_event("Event.Channel", uuid=ua, state="ANSWERED")), "")

    # v2.6.0: Play/Broadcast queue the app for real (SMF_ECHO_ALEG, same as
    # uuid_broadcast); Stop sets CF_BREAK (uuid_break semantics). The genuine
    # execution proof is the DTMF test below: its `read` app must actually
    # run on the peer for SWITCH_EVENT_DTMF to fire on dequeue.
    tone = "tone_stream://%(2000,0,440,480)"
    await cli.req_code("XNode.Play", {"uuid": ua, "media": {"type": "FILE", "file": tone}}, 200,
                       "XNode.Play(A,tone) -> 200")
    await asyncio.sleep(0.5)
    await cli.req_code("XNode.Stop", {"uuid": ua}, 200, "XNode.Stop(A) -> 200")
    await cli.req_code("XNode.Broadcast", {"uuid": ua, "option": "ALEG", "file": tone}, 200,
                       "XNode.Broadcast(A) -> 200")
    await asyncio.sleep(0.5)
    await cli.req_code("XNode.Stop", {"uuid": ua}, 200, "XNode.Stop(A) after broadcast -> 200")

    print("== DTMF detect + record ==")
    # loopback send_dtmf lands on the PEER channel's queue, and SWITCH_EVENT_
    # DTMF fires on dequeue - so run mod_dptools' read on the peer leg, then
    # send digits from A. '#' terminates read immediately. The peer is the
    # loopback's dialplan leg: A is the first channel of this run, so the
    # only other START event at this point belongs to it (peer_uuid only
    # appears on bridged channels).
    peer = None
    for _, msg in events:
        p = msg.get("params", {})
        if msg.get("method") == "Event.Channel" and p.get("state") == "START" and p.get("uuid") != ua:
            peer = p.get("uuid")
            break
    check("A peer_uuid discovered", peer is not None, str(peer)[:12])
    if peer:
        await cli.req_code("XNode.Accept", {"uuid": peer}, 200, "XNode.Accept(peer) -> 200")
        await cli.req_code("XNode.NativeApp", {"uuid": peer, "cmd": "read",
                                                "args": "1 4 silence_stream://200 nats_digits 8000 #"}, 200,
                           "XNode.NativeApp(peer,read) -> 200")
        await asyncio.sleep(0.3)
        await cli.req_code("XNode.NativeAPI", {"cmd": "uuid_send_dtmf", "args": f"{ua} 12#"}, 200,
                           "uuid_send_dtmf(A,'12#') -> 200")
        check("Event.Detected dtmf=1", await wait_for(
            lambda: find_event("Event.Detected", uuid=peer, dtmf="1") is not None), "")
        check("Event.Detected dtmf=2", await wait_for(
            lambda: find_event("Event.Detected", uuid=peer, dtmf="2") is not None), "")
        check("Event.Detected routed to ctrl mailbox", any(
            m.get("method") == "Event.Detected" and m.get("params", {}).get("uuid") == peer for _, m in ctrl_msgs), "")
    # the peer read + DTMF waits can outlast the lease ttl; renew A
    await cli.req_code("XNode.Touch", {"uuid": ua}, 200, "XNode.Touch(A, post-dtmf renew) -> 200")
    rec = "/tmp/modnats-selftest.wav"
    await cli.req_code("XNode.Record", {"uuid": ua, "action": "RECORD", "file": rec}, 200,
                       "XNode.Record(A,RECORD) -> 200")
    await asyncio.sleep(1)
    await cli.req_code("XNode.Record", {"uuid": ua, "action": "STOP", "file": rec}, 200,
                       "XNode.Record(A,STOP) -> 200")
    await cli.req_code("XNode.Record", {"uuid": ua, "action": "RECORD", "file": "/tmp/../etc/x.wav"}, 400,
                       "XNode.Record path traversal -> 400")

    print("== ASR detect (mod_test engine, no-input path) ==")
    await cli.req_code("XNode.DetectSpeech", {"uuid": ua, "engine": "nosuch", "grammar": "g"}, 400,
                       "XNode.DetectSpeech(unknown engine) -> 400")
    out = await cli.req("XNode.DetectSpeech", {"uuid": ua, "engine": "test", "grammar": "g1"})
    check("XNode.DetectSpeech(test,g1) -> 200",
          out is not None and out.get("result", {}).get("code") == 200,
          f"result={str(out)[:140] if out else None}")
    if out and out.get("result", {}).get("code") == 200:
        # mod_test fires no-input after 5s of silence; a real controller
        # keeps renewing the lease while waiting, so do the same
        got = None
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and not got:
            await cli.req("XNode.Touch", {"uuid": ua})
            # begin-speaking carries no engine result; the JSON arrives with
            # the detected-speech event
            got = next(((subj, m) for subj, m in events
                        if m.get("method") == "Event.Detected"
                        and m.get("params", {}).get("uuid") == ua
                        and m.get("params", {}).get("type") == "asr"
                        and m.get("params", {}).get("speech_type") == "detected-speech"
                        and m.get("params", {}).get("speech")), None)
            if not got:
                await asyncio.sleep(1.5)
        check("Event.Detected type=asr", got is not None,
              json.dumps(got[1].get("params", {}))[:180] if got else "timeout 15s")
        if got:
            sp = got[1].get("params", {}).get("speech", {})
            check("ASR result is engine JSON", isinstance(sp, dict) and (sp.get("error") or sp.get("text")),
                  f"speech={str(sp)[:140]}")
        await cli.req_code("XNode.DetectSpeech", {"uuid": ua, "action": "STOP"}, 200,
                           "XNode.DetectSpeech(STOP) -> 200")

    # the ASR no-input wait is 15s on its own; renew before the next blocks
    await cli.req_code("XNode.Touch", {"uuid": ua}, 200, "XNode.Touch(A, post-asr renew) -> 200")
    print("== idempotency keys ==")
    tone2 = "tone_stream://%(200,0,600,800)"
    pkey = {"uuid": ua, "media": {"file": tone2}, "idempotency_key": "play-1"}
    out1 = await cli.req("XNode.Play", pkey)
    out2 = await cli.req("XNode.Play", pkey)
    check("Play with key -> 200", out1 is not None and out1.get("result", {}).get("code") == 200,
          f"code={out1.get('result', {}).get('code') if out1 else None}")
    check("Play retry replays cached result",
          out2 is not None and out2.get("result", {}).get("code") == 200
          and out2["result"].get("idempotent_replay") is True,
          f"replay={out2.get('result', {}).get('idempotent_replay') if out2 else None}")
    out3 = await cli.req("XNode.Play", {"uuid": ua, "media": {"file": tone2}, "idempotency_key": "play-2"})
    check("new key executes fresh (no replay flag)",
          out3 is not None and out3.get("result", {}).get("code") == 200
          and out3["result"].get("idempotent_replay") is None,
          f"replay={out3.get('result', {}).get('idempotent_replay') if out3 else None}")
    # scope is (uuid|node, ctrl_uuid): same key under another ctrl must not hit
    sk = "scope-" + uuidlib.uuid4().hex[:8]
    await cli.req("fs.node.status", {"idempotency_key": sk, "ctrl_uuid": "other-ctrl"})
    out5 = await cli.req("fs.node.status", {"idempotency_key": sk})
    check("same key other ctrl executes (no replay)",
          out5 is not None and out5["result"].get("idempotent_replay") is None,
          f"replay={out5.get('result', {}).get('idempotent_replay') if out5 else None}")
    out6 = await cli.req("fs.node.status", {"idempotency_key": sk})
    check("same key same ctrl replays",
          out6 is not None and out6["result"].get("idempotent_replay") is True,
          f"replay={out6.get('result', {}).get('idempotent_replay') if out6 else None}")
    # failures are never cached: the retry re-executes
    await cli.req_code("XNode.DetectSpeech", {"uuid": ua, "engine": "nosuch", "grammar": "g",
                                               "idempotency_key": "fail-1"}, 400,
                       "DetectSpeech(bad engine, key) -> 400")
    out7 = await cli.req("XNode.DetectSpeech", {"uuid": ua, "engine": "nosuch", "grammar": "g",
                                                 "idempotency_key": "fail-1"})
    check("failure not cached (no replay on retry)",
          out7 is not None and out7.get("result", {}).get("code") == 400
          and out7["result"].get("idempotent_replay") is None,
          f"code={out7.get('result', {}).get('code') if out7 else None}")
    await cli.req_code("fs.node.status", {"idempotency_key": "x" * 200}, 400, "overlong key -> 400")
    # v2.6.0: concurrent duplicates with one key - the in-flight reservation
    # must keep exactly one execution; the losers get 409 or a cached replay
    conc_key = "conc-" + uuidlib.uuid4().hex[:8]

    async def keyed(i):
        env = {"jsonrpc": "2.0", "id": f"conc-{i}", "method": "fs.node.status",
               "params": {"ctrl_uuid": CTRL, "idempotency_key": conc_key}}
        r = await nc.request(NODE_SUBJECT, json.dumps(env).encode(), timeout=5)
        return json.loads(r.data.decode())
    try:
        outs = await asyncio.gather(*[keyed(i) for i in range(3)])
        codes = [o.get("result", {}).get("code") for o in outs]
        replays = [bool(o.get("result", {}).get("idempotent_replay")) for o in outs]
        fresh = sum(1 for c, r in zip(codes, replays) if c == 200 and not r)
        check("concurrent same key: exactly one execution",
              fresh == 1 and all(c in (200, 409) for c in codes),
              f"codes={codes} replays={replays}")
    except Exception as e:
        check("concurrent same key: exactly one execution", False, f"ex={e}")
    await cli.req_code("XNode.Touch", {"uuid": ua}, 200, "XNode.Touch(A, post-idem renew) -> 200")
    # review fix: an in-flight bgapi job is joined across reload - the 202
    # job must still deliver its Event.Result afterwards
    out = await cli.req("XNode.BgAPI", {"cmd": "show channels"})
    if out and out.get("result", {}).get("code") == 202:
        ju = out["result"].get("job_uuid")
        got = await wait_for(lambda: any(m.get("params", {}).get("job_uuid") == ju
                                         and m.get("params", {}).get("data") is not None
                                         for _, m in ctrl_msgs), 10)
        check("BgAPI Event.Result delivered", got, f"job={str(ju)[:8]}")

    # dial retry: the cached 202 carries the original job_uuid
    ue = str(uuidlib.uuid4())
    dparams = {"idempotency_key": "dial-1",
               "destination": {"call_params": [{"uuid": ue, "dial_string": DEST}]}}
    d1 = await cli.req("XNode.Dial", dparams)
    d2 = await cli.req("XNode.Dial", dparams)
    check("Dial retry replays 202 with same job_uuid",
          d1 is not None and d2 is not None
          and d1["result"].get("code") == 202 and d2["result"].get("code") == 202
          and d1["result"].get("job_uuid") == d2["result"].get("job_uuid")
          and d2["result"].get("idempotent_replay") is True,
          f"job1={str(d1.get('result', {}).get('job_uuid'))[:8] if d1 else None} "
          f"job2={str(d2.get('result', {}).get('job_uuid'))[:8] if d2 else None} "
          f"replay={d2.get('result', {}).get('idempotent_replay') if d2 else None}")
    if d1 and d1["result"].get("code") == 202:
        # the replay answered from the cache: the origination was NOT run
        # twice, so no second START can (or should) arrive for the same uuid
        n_starts = sum(1 for _, m in events
                       if m.get("method") == "Event.Channel"
                       and m.get("params", {}).get("uuid") == ue
                       and m.get("params", {}).get("state") == "START")
        check("dial replay does not double-execute", n_starts <= 1,
              f"START events for {ue[:12]}: {n_starts}")
        out = await cli.req("XNode.Hangup", {"uuid": ue})
        check("XNode.Hangup(E) [ok if 200/400/404]",
              out is not None and out.get("result", {}).get("code") in (200, 400, 404),
              f"code={out.get('result', {}).get('code') if out else None}")

    await cli.req_code("XNode.Touch", {"uuid": ua}, 200, "XNode.Touch(A, pre-bridge renew) -> 200")
    print("== bridge A<->B ==")
    ub = await originate_parked(cli, "B")
    if ub:
        # both legs must be owned by this ctrl before Bridge; the originate
        # above may have eaten most of A's lease, so touch it too
        await cli.req_code("XNode.Touch", {"uuid": ua}, 200, "XNode.Touch(A, renew) -> 200")
        await cli.req_code("XNode.Accept", {"uuid": ub}, 200, "XNode.Accept(B) -> 200")
        await cli.req_code("XNode.Answer", {"uuid": ub}, 200, "XNode.Answer(B) -> 200")
        await cli.req_code("XNode.Bridge", {"uuid": ua, "peer_uuid": ub}, 200, "XNode.Bridge(A,B) -> 200")
        check("Event BRIDGE", await wait_for(lambda: find_event("Event.Channel", uuid=ua, state="BRIDGE")
                                             or find_event("Event.Channel", uuid=ub, state="BRIDGE")), "")

        await cli.req_code("XNode.Hangup", {"uuid": ua, "cause": "NORMAL_CLEARING"}, 200,
                           "XNode.Hangup(A) -> 200")
        check("Event UNBRIDGE (either leg)", await wait_for(lambda: find_event("Event.Channel", state="UNBRIDGE")), "")
        check("Event DESTROY(A)", await wait_for(lambda: find_event("Event.Channel", uuid=ua, state="DESTROY")), "")
        check("Event CDR(A)", await wait_for(lambda: find_event("Event.CDR", uuid=ua)), "")
        out = await cli.req("XNode.Hangup", {"uuid": ub})
        check("XNode.Hangup(B) [ok if 200/400/404: the unbridge may tear B down first]",
              out is not None and out.get("result", {}).get("code") in (200, 400, 404),
              f"code={out.get('result', {}).get('code') if out else None}")
        await asyncio.sleep(0.5)
        check("Event CDR(B)", find_event("Event.CDR", uuid=ub) is not None, "")

    print("== leg operations: mute / hold / transfer / threeway / unbridge2 ==")
    # three fresh channels: F (controller), G (first peer), H (third leg)
    uf = await originate_parked(cli, "F")
    ug = await originate_parked(cli, "G")
    uh = await originate_parked(cli, "H")
    if uf and ug and uh:
        await cli.req_code("XNode.Accept", {"uuid": uf}, 200, "XNode.Accept(F) -> 200")
        await cli.req_code("XNode.Accept", {"uuid": ug}, 200, "XNode.Accept(G) -> 200")
        await cli.req_code("XNode.Accept", {"uuid": uh}, 200, "XNode.Accept(H) -> 200")
        # G's park app is consumed by Bridge(F,G); keep G alive when threeway
        # unbridges it (production controllers do the same)
        await cli.req_code("XNode.SetVar", {"uuid": ug, "data": {"park_after_bridge": "true"}}, 200,
                           "XNode.SetVar(G,park_after_bridge) -> 200")
        await cli.req_code("XNode.Mute", {"uuid": uf, "level": "write"}, 200, "XNode.Mute(F,write) -> 200")
        await cli.req_code("XNode.Mute", {"uuid": uf, "mute": False, "level": "both"}, 200,
                           "XNode.Mute(F,unmute) -> 200")
        await cli.req_code("XNode.Mute", {"uuid": uf, "level": "sideways"}, 400,
                           "XNode.Mute(F,bad level) -> 400")
        await cli.req_code("XNode.Transfer", {"uuid": uf, "dest": DEST_EXT}, 200,
                           "XNode.Transfer(F,park ext) -> 200")
        await cli.req_code("fs.channel.getstate", {"uuid": uf}, 200,
                           "F alive after transfer -> 200")
        await cli.req_code("XNode.Bridge", {"uuid": uf, "peer_uuid": ug}, 200, "XNode.Bridge(F,G) -> 200")
        check("Bridge(F,G) BRIDGE event", await wait_for(
            lambda: find_event("Event.Channel", uuid=uf, state="BRIDGE")
            or find_event("Event.Channel", uuid=ug, state="BRIDGE")), "")
        await cli.req_code("XNode.ThreeWay", {"uuid": uf, "b_uuid": uh}, 200, "XNode.ThreeWay(F,H) -> 200")
        check("ThreeWay re-bridge F<->H", await wait_for(
            lambda: find_event("Event.Channel", uuid=uh, state="BRIDGE")
            or find_event("Event.Channel", uuid=uf, state="BRIDGE")), "")
        # G was held silently (moh=FALSE): it must NOT have been torn down by
        # the MOH broadcast the loud hold would fire into its session
        await cli.req_code("fs.channel.getstate", {"uuid": ug}, 200,
                           "G alive after ThreeWay silent hold -> 200")
        await cli.req_code("XNode.UnBridge2", {"uuid": uf, "b_uuid": uh, "dest": DEST_EXT}, 200,
                           "XNode.UnBridge2(F,H) -> 200")
        await cli.req_code("fs.channel.getstate", {"uuid": ug}, 200,
                           "G still controllable after UnBridge2 -> 200")
        # v2.6.0: b_uuid must belong to this controller - a foreign-owned
        # peer is 419, same as bridge/threeway. Touch F first: the originate
        # below may eat most of its lease (ttl=4 in the test config).
        await cli.req_code("XNode.Touch", {"uuid": uf}, 200, "XNode.Touch(F, renew) -> 200")
        ux = await originate_parked(cli, "X")
        if ux:
            await cli.req_code("XNode.Accept", {"uuid": ux, "ctrl_uuid": "other-ctrl"}, 200,
                               "XNode.Accept(X,other-ctrl) -> 200")
            await cli.req_code("XNode.UnBridge2", {"uuid": uf, "b_uuid": ux, "dest": DEST_EXT}, 419,
                               "XNode.UnBridge2(foreign b_uuid) -> 419")
            out = await cli.req("XNode.Hangup", {"uuid": ux, "ctrl_uuid": "other-ctrl"})
            check("XNode.Hangup(X,other-ctrl) [ok if 200/400/404]",
                  out is not None and out.get("result", {}).get("code") in (200, 400, 404),
                  f"code={out.get('result', {}).get('code') if out else None}")
        # hold last: on loopback the core never drives callstate to HELD, so
        # UNHOLD's guard refuses and CF_HOLD/CF_SUSPEND stay set - keep that
        # residue away from the media operations above
        await cli.req_code("XNode.Hold", {"uuid": uf}, 200, "XNode.Hold(F) -> 200")
        await asyncio.sleep(0.5)
        out = await cli.req("XNode.Hold", {"uuid": uf, "action": "UNHOLD"})
        check("XNode.Hold(F,UNHOLD) [200, or 400 on loopback: callstate never HELD]",
              out is not None and out.get("result", {}).get("code") in (200, 400),
              f"code={out.get('result', {}).get('code') if out else None}")
        for u, tag in ((uf, "F"), (ug, "G"), (uh, "H")):
            out = await cli.req("XNode.Hangup", {"uuid": u})
            check(f"XNode.Hangup({tag}) [ok if 200/400/404]",
                  out is not None and out.get("result", {}).get("code") in (200, 400, 404),
                  f"code={out.get('result', {}).get('code') if out else None}")

    print("== XNode.Dial (async originate) ==")
    uc = str(uuidlib.uuid4())
    out = await cli.req("XNode.Dial", {
        "ctrl_uuid": CTRL,
        "destination": {"call_params": [{
            "uuid": uc,
            "dial_string": DEST,
            "cid_number": "10000210",
            "cid_name": "SelfTest",
        }]},
    })
    check("XNode.Dial -> accepted", out is not None and out.get("result", {}).get("code") in (200, 202),
          f"result={str(out)[:200] if out else None}")
    if out:
        r = out.get("result", {})
        check("Dial returns 202 + job_uuid", r.get("code") == 202 and r.get("job_uuid"),
              f"code={r.get('code')} job_uuid={str(r.get('job_uuid'))[:12]}")
        check("Event START(C)", await wait_for(lambda: find_event("Event.Channel", uuid=uc, state="START"), 10), uc[:12])
        check("Event.Result on ctrl mailbox", await wait_for(
            lambda: any(m.get("method") == "Event.Result" and m.get("params", {}).get("job_uuid") == r.get("job_uuid")
                        for _, m in ctrl_msgs), 10), "")
        for _, m in ctrl_msgs:
            if m.get("method") == "Event.Result" and m.get("params", {}).get("job_uuid") == r.get("job_uuid"):
                print("    Event.Result params:", json.dumps(m.get("params"))[:300])
        out = await cli.req("XNode.Hangup", {"uuid": uc})
        check("XNode.Hangup(C) [ok if 200 or 404]",
              out is not None and out.get("result", {}).get("code") in (200, 404),
              f"code={out.get('result', {}).get('code') if out else None}")

    print("== owner lease (owner-lease-ttl=4 in the test config) ==")
    ud = await originate_parked(cli, "D")
    if ud:
        await cli.req_code("XNode.Accept", {"uuid": ud}, 200, "XNode.Accept(D) -> 200")
        out = await cli.req_code("XNode.Touch", {"uuid": ud}, 200, "XNode.Touch(D) -> 200 (renews lease)")
        if out:
            ttl = out.get("result", {}).get("lease_ttl")
            check("Touch reports lease_ttl", isinstance(ttl, int) and ttl > 0,
                  f"lease_ttl={ttl}")
        # no further owner requests: the lease must elapse and release D
        check("Event.OwnerLost(D) on event.ownerlost", await wait_for(
            lambda: find_event("Event.OwnerLost", uuid=ud, ctrl_uuid=CTRL) is not None, 15), "ttl=4s")
        out = await cli.req("fs.channel.getstate", {"uuid": ud})
        check("old owner after expiry -> 400 (unclaimed)",
              out is not None and out.get("result", {}).get("code") == 400,
              f"code={out.get('result', {}).get('code') if out else None} msg={out.get('result', {}).get('message') if out else None}")
        await cli.req_code("XNode.Accept", {"uuid": ud, "ctrl_uuid": "standby-ctrl"}, 200,
                           "standby controller re-Accept(D) -> 200")
        await cli.req_code("XNode.Touch", {"uuid": ud, "ctrl_uuid": "standby-ctrl"}, 200,
                           "standby XNode.Touch(D) -> 200")
        await cli.req_code("XNode.Hangup", {"uuid": ud, "ctrl_uuid": "standby-ctrl"}, 200,
                           "standby XNode.Hangup(D) -> 200")

    print("== ctrl mailbox routing ==")
    check("A events routed to ctrl mailbox", any(
        m.get("method") == "Event.Channel" and m.get("params", {}).get("uuid") == ua for _, m in ctrl_msgs), "")

    print("== error paths ==")
    bogus = str(uuidlib.uuid4())
    # v0.3 semantics: the ownership gate fires before the session lookup,
    # so an unknown uuid reports 400 "channel not accepted", not 404
    await cli.req_code("XNode.GetState", {"uuid": bogus}, 400, "bogus uuid -> 400 (not accepted)")
    await cli.req_code("XNode.Answer", {}, 400, "missing uuid -> 400")
    out = await cli.req("XNode.NoSuchMethod", {})
    if out:
        check("unknown method -> 501", out.get("result", {}).get("code") == 501, str(out.get("result")))

    await finish(0)


async def finish(code):
    print("\n================ SUMMARY ================")
    passed = sum(1 for _, ok, _ in results if ok)
    for name, ok, detail in results:
        print(f"  {'PASS' if ok else 'FAIL':4}  {name}")
    print(f"\n{passed}/{len(results)} checks passed")
    # observed event states
    states = sorted({m.get("params", {}).get("state") for _, m in events if m.get("method") == "Event.Channel"})
    methods = sorted({m.get("method") for _, m in events})
    print(f"observed Event.Channel states: {states}")
    print(f"observed notification methods: {methods}")
    fails = [n for n, ok, _ in results if not ok]
    sys.exit(0 if not fails and code == 0 else 1)


if __name__ == "__main__":
    asyncio.run(main())
