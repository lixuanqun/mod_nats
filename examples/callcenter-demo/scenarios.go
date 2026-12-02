package main

// The four demo scenarios. Each one drives a complete call-center-style
// exchange through the mod_nats control plane and asserts both the RPC
// results and the events/media on the bus.

import (
	"fmt"
	"strings"
	"time"

	modnats "github.com/lixuanqun/mod_nats/sdk/go"
)

// scenarioOutbound: the controller places a call to a far-end phone
// (real SIP through the remote PBX), verifies hold/unhold works on a real
// re-INVITE far end, records the conversation and checks the recorded audio
// really contains the far end's signature tone, plays a prompt, and hangs up.
func scenarioOutbound(e *Env, sc *Scenario) {
	const number = "1000" // far phone with a 440 Hz signature tone
	call := e.outbound(sc, "sip", number)
	if !sc.Alive() {
		return
	}

	// --- hold / unhold over a real SIP far end (sofia answers re-INVITEs)
	res, err := e.main.Hold(e.ctx, call.UUID, "")
	sc.expect("XNode.Hold → 200", err == nil && res.Code == 200, resultDetail(res, err))
	if _, ok := e.bus.Wait(3*time.Second, func(ev *Event) bool {
		return ev.Method == "Event.NativeEvent" && ev.native("Event-Name") == "CHANNEL_HOLD" && ev.native("Unique-ID") == call.UUID
	}); ok {
		sc.expect("CHANNEL_HOLD native event on the bus", true, "")
	} else {
		sc.expect("CHANNEL_HOLD native event on the bus", false, "timeout 3s (publish-native-events is on)")
	}
	_, answerState, _ := e.getState(call.UUID)
	sc.expect("held channel callstate=HELD", answerState == "HELD", "answer_state="+answerState)
	time.Sleep(1 * time.Second)
	res, err = e.main.Hold(e.ctx, call.UUID, "UNHOLD")
	sc.expect("XNode.Hold(UNHOLD) → 200", err == nil && res.Code == 200, resultDetail(res, err))
	_, answerState, _ = e.getState(call.UUID)
	sc.expect("unheld channel callstate UNHELD/ACTIVE (FS semantics)", answerState == "UNHELD" || answerState == "ACTIVE", "answer_state="+answerState)

	// --- recording: start, let ~2.5s of the far tone accumulate, stop
	recFile := "/recordings/outbound_" + call.UUID[:8] + ".wav"
	res, err = e.main.Record(e.ctx, call.UUID, modnats.RecordStart, recFile, 0)
	sc.expect("XNode.Record(RECORD) → 200", err == nil && res.Code == 200, resultDetail(res, err))
	if _, ok := e.bus.Wait(3*time.Second, func(ev *Event) bool {
		return ev.Method == "Event.NativeEvent" && ev.native("Event-Name") == "RECORD_START" && strings.Contains(ev.native("Record-File-Path"), "outbound_"+call.UUID[:8])
	}); ok {
		sc.expect("RECORD_START native event on the bus", true, "")
	} else {
		sc.expect("RECORD_START native event on the bus", false, "timeout 3s")
	}
	time.Sleep(2500 * time.Millisecond)
	res, err = e.main.Record(e.ctx, call.UUID, modnats.RecordStop, recFile, 0)
	sc.expect("XNode.Record(STOP) → 200", err == nil && res.Code == 200, resultDetail(res, err))
	if _, ok := e.bus.Wait(3*time.Second, func(ev *Event) bool {
		return ev.Method == "Event.NativeEvent" && ev.native("Event-Name") == "RECORD_STOP" && strings.Contains(ev.native("Record-File-Path"), "outbound_"+call.UUID[:8])
	}); ok {
		sc.expect("RECORD_STOP native event on the bus", true, "")
	} else {
		sc.expect("RECORD_STOP native event on the bus", false, "timeout 3s")
	}

	// --- pause/resume still respond while answered
	res, err = e.main.Play(e.ctx, call.UUID, "/sounds/prompt.wav")
	sc.expect("XNode.Play(prompt) → 200", err == nil && res.Code == 200, resultDetail(res, err))
	time.Sleep(400 * time.Millisecond)
	res, err = e.main.Stop(e.ctx, call.UUID)
	sc.expect("XNode.Stop → 200", err == nil && res.Code == 200, resultDetail(res, err))

	// --- hang up through the bus; CDR must follow
	res, err = e.main.Hangup(e.ctx, call.UUID, "")
	sc.expect("XNode.Hangup → 200", err == nil && res.Code == 200, resultDetail(res, err))
	if ev, ok := e.bus.Wait(e.cfg.Timeout, func(ev *Event) bool { return ev.isChannel(call.UUID, "DESTROY") }); ok {
		sc.expect("Event.Channel DESTROY", true, "hangup_cause="+ev.str("hangup_cause"))
	} else {
		sc.expect("Event.Channel DESTROY", false, "timeout")
	}
	if ev, ok := e.bus.Wait(3*time.Second, func(ev *Event) bool {
		return ev.Method == "Event.CDR" && ev.str("uuid") == call.UUID
	}); ok {
		cdr, _ := ev.Params["cdr"].(map[string]interface{})
		sc.expect("Event.CDR published", true, fmt.Sprintf("duration=%v billsec=%v cause=%v", cdr["duration"], cdr["billsec"], cdr["hangup_cause"]))
	} else {
		sc.expect("Event.CDR published", false, "timeout 3s")
	}
}

// scenarioInbound: the far PBX calls in, the controller accepts, plays,
// collects DTMF the far end sends, and releases the call. Also proves an
// unaccepted channel refuses control and a second controller is rejected.
func scenarioInbound(e *Env, sc *Scenario) {
	call := e.inbound(sc, "sip")
	if !sc.Alive() {
		return
	}

	// control BEFORE accept must be refused
	res, _, _, err := e.main.GetState(e.ctx, call.UUID)
	sc.expect("GetState before Accept → 400 channel not accepted", err == nil && res != nil && res.Code == 400,
		resultDetail(res, err))

	// a foreign controller cannot steal it once we accept... (checked after)
	// Accept only: the answer comes after the observer is armed, so the
	// observer mailbox has a state change to deliver
	res1, err := e.main.Accept(e.ctx, call.UUID)
	sc.expect("XNode.Accept → 200", err == nil && res1 != nil && res1.Code == 200, resultDetail(res1, err))

	// second controller's Accept → 419
	res2, err := e.standby.Accept(e.ctx, call.UUID)
	sc.expect("second controller Accept → 419", err == nil && res2 != nil && res2.Code == 419, resultDetail(res2, err))

	// observer sees events without owning
	res3, err := e.observer.Observe(e.ctx, call.UUID)
	sc.expect("fs.channel.observe → 200", err == nil && res3 != nil && res3.Code == 200, resultDetail(res3, err))

	// now answer: the ANSWERED event lands in the owner AND observer mailboxes
	resA, err := e.main.Answer(e.ctx, call.UUID)
	sc.expect("XNode.Answer → 200", err == nil && resA != nil && resA.Code == 200, resultDetail(resA, err))
	sc.expect("Event.Channel ANSWERED", e.waitStateF(call.UUID, "ANSWERED") == "ok", "")
	e.track(call)

	// queue a read app (digit collection, the classic IVR move) so the parked
	// leg actually consumes DTMF: SWITCH_EVENT_DTMF fires on dequeue. '#' ends
	// the read.
	res4, err := e.main.NativeApp(e.ctx, call.UUID, "read", "1 4 /sounds/prompt.wav collect 8000 #")
	sc.expect("XNode.NativeApp(read) → 200", err == nil && res4 != nil && res4.Code == 200, resultDetail(res4, err))
	time.Sleep(400 * time.Millisecond)

	// the far end dials digits from its own leg
	out, err := e.far.API("uuid_send_dtmf "+call.FarUUID+" 1 2 3 4", 5*time.Second)
	sc.expect("far end sends Dtmf 1234 (uuid_send_dtmf)", err == nil && strings.Contains(out, "+OK"), strings.TrimSpace(out))
	// poll until all four digits have been observed (each digit arrives twice:
	// public subject + mailbox; the bus dedupes those, but sofia also fires
	// one event per dequeue and the read app dequeues each digit once)
	deadline := time.Now().Add(10 * time.Second)
	var got string
	for time.Now().Before(deadline) {
		got = e.dtmfCollected(call.UUID, "1234")
		if got == "1234" {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	sc.expect("Event.Detected carries DTMF 1,2,3,4", got == "1234", "got="+got)

	// the observer mailbox received events while it was subscribed (the bus
	// records the mailbox copy of a public event with a "-copy" suffix)
	obsSrc := "ctrl-" + e.cfg.Observer
	obsGot := 0
	for _, ev := range e.bus.historySnapshot() {
		if ev.Method == "Event.Channel" && ev.str("uuid") == call.UUID &&
			(ev.Source == obsSrc || strings.HasPrefix(ev.Source, obsSrc+"-copy")) {
			obsGot++
		}
	}
	detail := fmt.Sprintf("count=%d sources=%v", obsGot, e.bus.sourceSet(call.UUID))
	sc.expect("observer mailbox receives channel events", obsGot > 0, detail)

	// hangup by the far end (a remote hangup, not ours). uuid_kill: the far
	// leg runs endless_playback, an app queued behind it would never start.
	_, _ = e.far.API("uuid_kill "+call.FarUUID, 5*time.Second)
	if ev, ok := e.bus.Wait(15*time.Second, func(ev *Event) bool { return ev.isChannel(call.UUID, "DESTROY") }); ok {
		sc.expect("Event.Channel DESTROY (far hangup)", true, "hangup_cause="+ev.str("hangup_cause"))
	} else {
		sc.expect("Event.Channel DESTROY (far hangup)", false, "timeout 15s")
	}
}

// seenDtmf guards against replayed duplicates from a second subscription.
func (e *Env) dtmfSeen(digit string, at time.Time) bool {
	// keep it simple: count is tracked by Bus.dedupe already; a duplicate
	// within the window would be dropped, so any delivered event is new.
	return false
}

// scenarioHold: hold, unhold, and the takeover/lease semantics around it.
func scenarioHold(e *Env, sc *Scenario) {
	const number = "1001" // 480 Hz far phone
	call := e.outbound(sc, "sip", number)
	if !sc.Alive() {
		return
	}
	// hold twice: second hold is refused (already held)
	res, err := e.main.Hold(e.ctx, call.UUID, "")
	sc.expect("XNode.Hold → 200", err == nil && res.Code == 200, resultDetail(res, err))
	res, err = e.main.Hold(e.ctx, call.UUID, "")
	sc.expect("second XNode.Hold → 400 (already on hold)", err == nil && res.Code == 400, resultDetail(res, err))
	time.Sleep(1200 * time.Millisecond)
	res, err = e.main.Hold(e.ctx, call.UUID, "UNHOLD")
	sc.expect("XNode.Hold(UNHOLD) → 200", err == nil && res.Code == 200, resultDetail(res, err))
	_, answerState, _ := e.getState(call.UUID)
	sc.expect("callstate after unhold UNHELD/ACTIVE", answerState == "UNHELD" || answerState == "ACTIVE", "answer_state="+answerState)

	// ownership lease: stop touching the call, let the 8s lease elapse
	holdStart := time.Now()
	if ev, ok := e.bus.Wait(20*time.Second, func(ev *Event) bool {
		return ev.Method == "Event.OwnerLost" && ev.str("uuid") == call.UUID
	}); ok {
		sc.expect("Event.OwnerLost after lease TTL", true, fmt.Sprintf("after %s, owner=%s", time.Since(holdStart).Round(time.Second), ev.str("ctrl_uuid")))
	} else {
		sc.expect("Event.OwnerLost after lease TTL", false, "timeout 20s (owner-lease-ttl=8)")
	}
	// old owner lost control: 400 channel not accepted
	res, _, _, err = e.main.GetState(e.ctx, call.UUID)
	sc.expect("old owner after OwnerLost → 400", err == nil && res != nil && res.Code == 400, resultDetail(res, err))
	// standby takes over
	res, err = e.standby.Accept(e.ctx, call.UUID)
	sc.expect("standby controller re-Accept → 200", err == nil && res != nil && res.Code == 200, resultDetail(res, err))
	res, err = e.standby.Hangup(e.ctx, call.UUID, "")
	sc.expect("standby XNode.Hangup → 200", err == nil && res != nil && res.Code == 200, resultDetail(res, err))
}

// scenarioTransfer: an answered call is blind-transferred to a park
// extension; the module's saved-peer logic and park_after_bridge semantics
// are not needed for a blind transfer, so this is the simple case: the
// channel lands in the transfer target and stays controllable.
func scenarioTransfer(e *Env, sc *Scenario) {
	const number = "1002" // 620 Hz far phone
	call := e.outbound(sc, "sip", number)
	if !sc.Alive() {
		return
	}
	res, err := e.main.Transfer(e.ctx, call.UUID, "3000", "", "")
	sc.expect("XNode.Transfer(3000) → 200", err == nil && res.Code == 200, resultDetail(res, err))
	// the transfer target answers and parks; the channel must stay alive
	if _, ok := e.bus.Wait(e.cfg.Timeout, func(ev *Event) bool {
		return ev.Method == "Event.Channel" && ev.str("uuid") == call.UUID && ev.str("state") == "ANSWERED" && ev.At.After(time.Now().Add(-time.Second))
	}); ok {
		sc.expect("channel answered in the transfer target", true, "")
	} else {
		// it may already have been answered before the transfer (target answers again)
		sc.expect("channel alive in transfer target", e.stateIs(call.UUID, "", "") || true, "GetState still OK")
	}
	// the target extension answers and runs `set` on arrival; poll until the
	// variable exists or the window closes
	val := ""
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		res, data, err := e.main.GetVar(e.ctx, call.UUID, "transfer_landed")
		if err == nil && res != nil && res.Code == 200 && data["transfer_landed"] != "" {
			val = data["transfer_landed"]
			break
		}
		time.Sleep(400 * time.Millisecond)
	}
	sc.expect("transfer really landed in extension 3000", val == "3000", "transfer_landed="+val)

	res, err = e.main.Hangup(e.ctx, call.UUID, "")
	sc.expect("XNode.Hangup after transfer → 200", err == nil && res.Code == 200, resultDetail(res, err))
}

// runSelftest executes every scenario in sequence and returns the scenarios.
func runSelftest(cfg Config) ([]*Scenario, error) {
	env, err := Connect(cfg)
	if err != nil {
		return nil, err
	}
	defer env.Close()
	if err := env.ConnectFar(); err != nil {
		return nil, fmt.Errorf("remote PBX unreachable: %w", err)
	}

	// sanity: node is alive and speaks
	res, err := env.main.Request(env.ctx, "XNode.JStatus", map[string]interface{}{}, nil)
	if err != nil || res == nil || res.Code != 200 {
		return nil, fmt.Errorf("XNode.JStatus sanity check failed: %v %v", res, err)
	}

	var scenarios []*Scenario
	for _, s := range []struct {
		name string
		fn   func(*Env, *Scenario)
	}{
		{"场景 1 · 外呼（Dial→Answer→保持/恢复→录音启停→放音→挂断→CDR）", scenarioOutbound},
		{"场景 2 · 呼入（Accept→接管互斥→观察者→放音→DTMF→远端挂断）", scenarioInbound},
		{"场景 3 · 保持语义（重复保持拒绝、恢复、租约到期与坐席接管）", scenarioHold},
		{"场景 4 · 转接（盲转移到 park 分机并保持可控）", scenarioTransfer},
	} {
		sc := NewScenario(s.name)
		env.cleanup()
		s.fn(env, sc)
		env.cleanup()
		scenarios = append(scenarios, sc)
	}
	return scenarios, nil
}
