package main

// Controller core shared by `demo serve` and `demo selftest`: the event bus,
// the controllers (owner, standby, observer), the remote-PBX driver and the
// call / recording / hold step helpers the scenarios are written with.

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	modnats "github.com/lixuanqun/mod_nats/sdk/go"

	"github.com/lixuanqun/mod_nats/examples/callcenter-demo/internal/esl"
)

// Config is the lab wiring, filled from flags / environment.
type Config struct {
	NATSURL       string        // NATS endpoint
	Prefix        string        // mod_nats subject-prefix
	Node          string        // node-uuid of the FreeSWITCH under test
	Ctrl          string        // controller id (ctrl_uuid) of the owner
	Standby       string        // controller id of the standby
	Observer      string        // controller id of the observer
	ESLFar        string        // remote PBX ESL host:port (nil-safe when unused)
	ESLPass       string        // remote PBX ESL password
	FarSIP        string        // host:port of the remote PBX SIP profile as dialed from the node
	NodeSIP       string        // host:port of the node's SIP profile as reached from the remote PBX
	SofiaProfile  string        // name of the node's outbound SIP profile
	RecordingsDir string        // host dir mounted as /recordings on the node; "" skips file checks
	Timeout       time.Duration // default wait per step
}

// Event is one notification seen on the bus (public subject or mailbox).
type Event struct {
	Subject string
	Source  string // "ctrl" = our own mailbox, "pub" = public subject
	Method  string
	Params  map[string]interface{}
	Raw     []byte
	At      time.Time
}

func (e *Event) str(key string) string {
	v, _ := e.Params[key].(string)
	return v
}

// num reads a JSON number from the params (float64 after decoding).
func (e *Event) num(key string) float64 {
	v, _ := e.Params[key].(float64)
	return v
}

// native returns a header of an Event.NativeEvent payload.
func (e *Event) native(key string) string {
	if m, ok := e.Params["event"].(map[string]interface{}); ok {
		v, _ := m[key].(string)
		return v
	}
	return ""
}

func (e *Event) isChannel(uuid, state string) bool {
	return e.Method == "Event.Channel" && e.str("uuid") == uuid && e.str("state") == state
}

type waiter struct {
	pred func(*Event) bool
	ch   chan *Event
}

type dedupeEntry struct {
	source string
	at     time.Time
}

// Bus is what the controllers subscribe to. Event.Channel / Event.Detected /
// Event.OwnerLost arrive twice for owned channels (public subject and mailbox
// under event-routing=both); the second copy within a few seconds is dropped.
// History is bounded but long enough for an assertion made after the fact.
type Bus struct {
	mu      sync.Mutex
	history []*Event
	max     int
	waiters map[*waiter]struct{}
	dedupe  map[string]dedupeEntry
	counts  map[string]int
}

func NewBus() *Bus {
	return &Bus{max: 20000, waiters: map[*waiter]struct{}{}, dedupe: map[string]dedupeEntry{}, counts: map[string]int{}}
}

func (b *Bus) feed(subject, source string, ev *modnats.Event) {
	params := map[string]interface{}{}
	_ = json.Unmarshal(ev.Params, &params)
	e := &Event{Subject: subject, Source: source, Method: ev.Method, Params: params, Raw: ev.Params, At: time.Now()}
	b.mu.Lock()
	defer b.mu.Unlock()
	key := e.Method + "|" + e.str("uuid") + "|" + e.str("state") + "|" + e.str("type") + "|" +
		e.str("dtmf") + "|" + e.str("timestamp") + "|" + e.str("job_uuid")
	if prev, ok := b.dedupe[key]; ok && time.Since(prev.at) < 5*time.Second && prev.source != source {
		// the same notification reached a second audience (mailbox vs public
		// subject under event-routing=both): record the copy for audience
		// assertions, but do not wake waiters or count it twice
		if source != "pub" && prev.source != source {
			e.Source = source + "-copy"
			b.history = append(b.history, e)
			if len(b.history) > b.max {
				b.history = b.history[len(b.history)-b.max:]
			}
		}
		return
	}
	b.dedupe[key] = dedupeEntry{source: source, at: e.At}
	if len(b.dedupe) > 4096 {
		for k, v := range b.dedupe {
			if time.Since(v.at) > 10*time.Second {
				delete(b.dedupe, k)
			}
		}
	}
	b.history = append(b.history, e)
	if len(b.history) > b.max {
		b.history = b.history[len(b.history)-b.max:]
	}
	b.counts[e.Method]++
	for w := range b.waiters {
		if w.pred(e) {
			delete(b.waiters, w)
			w.ch <- e
		}
	}
}

// Count returns how many events of a method were seen.
func (b *Bus) Count(method string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.counts[method]
}

// dtmfCollected walks the history in order and returns which prefix of
// wantDigits has already arrived on Event.Detected.
func (e *Env) dtmfCollected(uuid, wantDigits string) string {
	e.bus.mu.Lock()
	hist := append([]*Event(nil), e.bus.history...)
	e.bus.mu.Unlock()
	idx := 0
	for _, ev := range hist {
		if ev.Method != "Event.Detected" || ev.str("uuid") != uuid || ev.str("type") != "dtmf" {
			continue
		}
		if idx < len(wantDigits) && ev.str("dtmf") == string(wantDigits[idx]) {
			idx++
		}
	}
	return wantDigits[:idx]
}

// sourceSet lists the distinct Source tags seen for a uuid's events.
func (b *Bus) sourceSet(uuid string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for _, ev := range b.history {
		if ev.str("uuid") == uuid && !seen[ev.Source] {
			seen[ev.Source] = true
			out = append(out, ev.Source)
		}
	}
	return out
}

// historySnapshot copies the current history (bounded) for post-hoc scans.
func (b *Bus) historySnapshot() []*Event {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]*Event(nil), b.history...)
}

// Find returns the newest event matching pred from the history.
func (b *Bus) Find(pred func(*Event) bool) (*Event, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := len(b.history) - 1; i >= 0; i-- {
		if pred(b.history[i]) {
			return b.history[i], true
		}
	}
	return nil, false
}

// Count matching events in the history.
func (b *Bus) CountMatching(pred func(*Event) bool) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for i := len(b.history) - 1; i >= 0; i-- {
		if pred(b.history[i]) {
			n++
		}
	}
	return n
}

// Wait returns the first event matching pred: from history if it already
// arrived, otherwise the next arrival within timeout.
func (b *Bus) Wait(timeout time.Duration, pred func(*Event) bool) (*Event, bool) {
	b.mu.Lock()
	for i := len(b.history) - 1; i >= 0; i-- {
		if pred(b.history[i]) {
			e := b.history[i]
			b.mu.Unlock()
			return e, true
		}
	}
	w := &waiter{pred: pred, ch: make(chan *Event, 1)}
	b.waiters[w] = struct{}{}
	b.mu.Unlock()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case e := <-w.ch:
		return e, true
	case <-timer.C:
		b.mu.Lock()
		delete(b.waiters, w)
		b.mu.Unlock()
		select { // it may have matched between the timer and the cleanup
		case e := <-w.ch:
			return e, true
		default:
			return nil, false
		}
	}
}

// Call is a leg living on the node under test.
type Call struct {
	UUID     string
	Inbound  bool
	FarUUID  string // remote leg at the far end (SIP mode), when known
	Number   string // dialplan number / far-end phone number
	Freq     float64 // signature tone of the far-end audio, Hz
}

// Env wires the controllers, the bus and the remote PBX.
type Env struct {
	cfg      Config
	nc       *nats.Conn
	bus      *Bus
	main     *modnats.Client
	standby  *modnats.Client
	observer *modnats.Client
	far      *esl.Conn
	ctx      context.Context
	cancel   context.CancelFunc
	tracked  []*Call
}

func newUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func Connect(cfg Config) (*Env, error) {
	nc, err := nats.Connect(cfg.NATSURL, nats.Name("callcenter-demo"), nats.MaxReconnects(60), nats.ReconnectWait(500*time.Millisecond))
	if err != nil {
		return nil, fmt.Errorf("nats %s: %w", cfg.NATSURL, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &Env{cfg: cfg, nc: nc, bus: NewBus(), ctx: ctx, cancel: cancel}
	newClient := func(id string) *modnats.Client {
		return modnats.New(nc, cfg.Node, modnats.WithPrefix(cfg.Prefix), modnats.WithCtrlUUID(id), modnats.WithTimeout(cfg.Timeout))
	}
	e.main, e.standby, e.observer = newClient(cfg.Ctrl), newClient(cfg.Standby), newClient(cfg.Observer)
	mailbox := func(c *modnats.Client, source string) {
		src := source
		if src == "" {
			src = "ctrl-" + strings.TrimPrefix(c.CtrlSubject(), cfg.Prefix+"ctrl.")
		}
		_, _ = c.SubscribeMailbox(func(ev *modnats.Event) { e.bus.feed(ev.Subject, src, ev) })
	}
	_, _ = e.main.SubscribeEvents(func(ev *modnats.Event) { e.bus.feed(ev.Subject, "pub", ev) })
	mailbox(e.main, "ctrl")
	mailbox(e.standby, "")
	mailbox(e.observer, "")
	return e, nil
}

// ConnectFar attaches the remote PBX over ESL and waits for its SIP profile.
func (e *Env) ConnectFar() error {
	if e.cfg.ESLFar == "" {
		return fmt.Errorf("no remote PBX ESL address configured")
	}
	c, err := esl.Dial(e.cfg.ESLFar, e.cfg.ESLPass, nil)
	if err != nil {
		return err
	}
	e.far = c
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		// the per-profile table lost its State row in FS 1.11; the summary
		// table keeps it ("far profile ... RUNNING")
		out, err := c.API("sofia status", 5*time.Second)
		if err == nil && strings.Contains(out, "far") && strings.Contains(out, "RUNNING") {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("remote PBX: SIP profile \"far\" not RUNNING")
}

func (e *Env) Close() {
	e.cancel()
	if e.far != nil {
		_, _ = e.far.API("hupall", 5*time.Second)
		e.far.Close()
	}
	e.nc.Close()
}

// NativeAPI runs an fs_cli api command on the node through the bus.
func (e *Env) NativeAPI(cmd, args string) (string, error) {
	p := map[string]interface{}{"cmd": cmd}
	if args != "" {
		p["args"] = args
	}
	res, err := e.main.Request(e.ctx, "XNode.NativeAPI", p, nil)
	if err != nil {
		return "", err
	}
	data, _ := json.Marshal(res.Extra)
	var extra struct {
		Data string `json:"data"`
	}
	_ = json.Unmarshal(data, &extra)
	return extra.Data, nil
}

// ---------------------------------------------------------------- step helpers

func (e *Env) waitState(uuid, state string, timeout time.Duration) (*Event, bool) {
	return e.bus.Wait(timeout, func(ev *Event) bool { return ev.isChannel(uuid, state) })
}

// dialString is how the node reaches `number` at the given far end.
func (e *Env) dialString(far, number string) string {
	if far == "sip" {
		return fmt.Sprintf("sofia/%s/%s@%s", e.cfg.SofiaProfile, number, e.cfg.FarSIP)
	}
	return fmt.Sprintf("loopback/%s/default", number)
}

// farTone is the signature tone of a far-end phone.
func farTone(number string) float64 {
	switch number {
	case "1000":
		return 440
	case "1001":
		return 480
	case "1002":
		return 620
	default:
		return 350 // the remote caller of an inbound call
	}
}

// outbound dials `number` from the node through mod_nats and waits until the
// call is answered. Every expectation is recorded in the scenario.
func (e *Env) outbound(sc *Scenario, far, number string) *Call {
	return e.outboundAs(sc, e.main, far, number)
}

func (e *Env) outboundAs(sc *Scenario, c *modnats.Client, far, number string) *Call {
	uuid := newUUID()
	call := &Call{UUID: uuid, Number: number, Freq: farTone(number)}
	t0 := time.Now()
	res, err := c.Dial(e.ctx, uuid, e.dialString(far, number), "demo", "Demo", 60, nil)
	if !sc.expectCode("XNode.Dial → 202 + job_uuid", res, err, 202) || res.JobUUID == "" {
		sc.abort("dial not accepted")
		return call
	}
	sc.expect("Event.Channel START", e.waitStateF(uuid, "START") == "ok", "uuid="+uuid[:8])
	ev, ok := e.bus.Wait(e.cfg.Timeout, func(ev *Event) bool {
		return ev.Method == "Event.Result" && ev.str("job_uuid") == res.JobUUID
	})
	code := 0.0
	if ok {
		code = ev.num("code")
	}
	sc.expect("Event.Result code=200 (answered)", ok && code == 200 && ev.str("uuid") == uuid,
		fmt.Sprintf("took %s code=%.0f cause=%s", time.Since(t0).Round(time.Millisecond), code, ev.str("message")))
	if !sc.Alive() {
		return call
	}
	sc.expect("Event.Channel ANSWERED", e.waitStateF(uuid, "ANSWERED") == "ok", "")
	sc.expect("owner can read state", e.stateIs(uuid, "CS_EXECUTE", ""), "GetState after answer")
	e.track(call)
	return call
}

func (e *Env) waitStateF(uuid, state string) string {
	_, ok := e.waitState(uuid, state, e.cfg.Timeout)
	if ok {
		return "ok"
	}
	return "timeout " + e.cfg.Timeout.String()
}

func (e *Env) stateIs(uuid, state, answerState string) bool {
	_, st, ans, err := e.main.GetState(e.ctx, uuid)
	if err != nil {
		return false
	}
	// a parked leg runs in CS_PARK (older FS: CS_SOFT_EXECUTE)
	okState := st == state || (state == "CS_EXECUTE" && (st == "CS_PARK" || st == "CS_SOFT_EXECUTE"))
	if state != "" && !okState {
		return false
	}
	// after unhold FS reports UNHELD (it stays there until the next state
	// change), and the callstate HELD/UNHELD is what hold really moves
	okAns := ans == answerState || (answerState == "ACTIVE" && ans == "UNHELD")
	if answerState != "" && !okAns {
		return false
	}
	return true
}

// getState returns the channel state and call state as seen by mod_nats.
func (e *Env) getState(uuid string) (state, answerState string, err error) {
	_, state, answerState, err = e.main.GetState(e.ctx, uuid)
	return
}

// inbound makes the far end call the node (destination `number` in the node's
// dialplan) and returns the inbound leg once its START event is seen.
func (e *Env) inbound(sc *Scenario, far string) *Call {
	const number = "2000"
	call := &Call{Inbound: true, Number: number, Freq: farTone("caller")}
	t0 := time.Now()
	var farUUID string
	switch far {
	case "sip":
		farUUID = newUUID()
		cmd := fmt.Sprintf("originate {origination_uuid=%s,origination_caller_id_number=3500,origination_caller_id_name=FarCaller}sofia/far/%s@%s &endless_playback(/sounds/tone_caller.wav)",
			farUUID, number, e.cfg.NodeSIP)
		out, err := e.far.API("bgapi "+cmd, 5*time.Second)
		sc.expect("remote PBX places the call (bgapi originate)", err == nil && strings.Contains(out, "+OK Job-UUID"), strings.TrimSpace(out))
	case "loopback":
		farUUID = newUUID()
		cmd := fmt.Sprintf("originate {origination_uuid=%s,origination_caller_id_number=3500}loopback/%s/default &endless_playback(/sounds/tone_caller.wav)", farUUID, number)
		out, err := e.NativeAPI("bgapi", cmd)
		sc.expect("caller leg originated on the node (bgapi loopback)", err == nil && strings.Contains(out, "+OK Job-UUID"), strings.TrimSpace(out))
	default:
		sc.abort("unknown far end " + far)
		return call
	}
	call.FarUUID = farUUID
	ev, ok := e.bus.Wait(e.cfg.Timeout, func(ev *Event) bool {
		return ev.Method == "Event.Channel" && ev.str("state") == "START" && ev.str("direction") == "inbound" &&
			ev.str("destination_number") == number && ev.At.After(t0)
	})
	sc.expect("Event.Channel START (direction=inbound)", ok, fmt.Sprintf("took %s", time.Since(t0).Round(time.Millisecond)))
	if ok {
		call.UUID = ev.str("uuid")
		sc.expect("START carries the caller id", ev.str("caller_id_number") == "3500", "caller_id_number="+ev.str("caller_id_number"))
	} else {
		sc.abort("inbound call never arrived")
	}
	e.track(call)
	return call
}

// accept answers an inbound call as controller c (defaults to the owner).
func (e *Env) accept(sc *Scenario, c *modnats.Client, call *Call) {
	if c == nil {
		c = e.main
	}
	res, err := c.Accept(e.ctx, call.UUID)
	sc.expect("XNode.Accept → 200", err == nil && res != nil && res.Code == 200, resultDetail(res, err))
	res, err = c.Answer(e.ctx, call.UUID)
	sc.expect("XNode.Answer → 200", err == nil && res != nil && res.Code == 200, resultDetail(res, err))
	sc.expect("Event.Channel ANSWERED", e.waitStateF(call.UUID, "ANSWERED") == "ok", "")
}

func resultDetail(res *modnats.Result, err error) string {
	if err != nil {
		return "error: " + err.Error()
	}
	return fmt.Sprintf("code=%d %s", res.Code, res.Message)
}

// play plays a prompt and stops it again.
func (e *Env) play(sc *Scenario, call *Call, file string) {
	res, err := e.main.Play(e.ctx, call.UUID, file)
	sc.expect("XNode.Play → 200", err == nil && res.Code == 200, resultDetail(res, err))
	time.Sleep(600 * time.Millisecond)
	res, err = e.main.Stop(e.ctx, call.UUID)
	sc.expect("XNode.Stop → 200", err == nil && res.Code == 200, resultDetail(res, err))
}

// track remembers a call for the end-of-scenario cleanup.
func (e *Env) track(c *Call) {
	e.tracked = append(e.tracked, c)
}

// cleanup hangs up every tracked call (through the bus) and everything that
// is left on the remote PBX.
func (e *Env) cleanup() {
	for _, c := range e.tracked {
		if c.UUID != "" {
			_, _ = e.main.Hangup(e.ctx, c.UUID, "")
		}
	}
	e.tracked = nil
	if e.far != nil {
		_, _ = e.far.API("hupall", 5*time.Second)
	}
	time.Sleep(700 * time.Millisecond)
	// loopback caller legs and anything an aborted scenario left behind
	_, _ = e.NativeAPI("hupall", "")
	time.Sleep(300 * time.Millisecond)
}

var _ = sync.Mutex{}
