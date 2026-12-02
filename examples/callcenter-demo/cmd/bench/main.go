// Command bench drives the ESL vs mod_nats benchmark.
//
// Two workloads, each run through both control planes against the SAME
// FreeSWITCH node:
//
//  1. control RPC: "status" api queries (ESL: `api status`; NATS: XNode.JStatus)
//     at a fixed concurrency for a fixed duration; latency per round trip.
//  2. call path: originate a call to the far-end park extension, wait for the
//     channel to exist, hang it up (ESL: bgapi originate + uuid_kill through
//     one connection per worker; NATS: XNode.Dial 202 + Event.Result +
//     XNode.Hangup).
//
// Results go to stdout as a markdown table and to -out as JSON.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/lixuanqun/mod_nats/examples/callcenter-demo/internal/esl"
)

type Sample struct {
	OK      bool
	Seconds float64
	Err     string
}

type Result struct {
	Mode        string
	Concurrency int
	Duration    time.Duration
	Total       int
	OK          int
	Failed      int
	RPS         float64
	P50, P90, P95, P99, Max float64
	Errors      map[string]int
}

func summarize(mode string, conc int, dur time.Duration, samples []Sample) Result {
	r := Result{Mode: mode, Concurrency: conc, Duration: dur, Errors: map[string]int{}}
	okLat := make([]float64, 0, len(samples))
	for _, s := range samples {
		r.Total++
		if s.OK {
			r.OK++
			okLat = append(okLat, s.Seconds)
			if s.Err != "" {
				r.Errors[s.Err]++
			}
		} else {
			r.Failed++
			r.Errors[s.Err]++
		}
	}
	r.RPS = float64(r.OK) / dur.Seconds()
	if len(okLat) > 0 {
		sort.Float64s(okLat)
		pct := func(p float64) float64 {
			i := int(float64(len(okLat)-1) * p)
			return okLat[i] * 1000 // ms
		}
		r.P50, r.P90, r.P95, r.P99, r.Max = pct(0.50), pct(0.90), pct(0.95), pct(0.99), okLat[len(okLat)-1]*1000
	}
	return r
}

func (r Result) mdRow() string {
	return fmt.Sprintf("| %s | %d | %d | %d | %.0f | %.1f | %.1f | %.1f | %.1f | %.1f |", r.Mode, r.Concurrency, r.OK, r.Failed, r.RPS, r.P50, r.P90, r.P95, r.P99, r.Max)
}

// ------------------------------------------------------------------ workload

func benchNATSStatus(nc *nats.Conn, prefix, node string, conc int, dur time.Duration) Result {
	var mu sync.Mutex
	samples := make([]Sample, 0, 4096)
	var wg syncgrp
	deadline := time.Now().Add(dur)
	ctx := context.Background()
	subj := prefix + "node." + node
	for i := 0; i < conc; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				t0 := time.Now()
				msg, err := nc.RequestWithContext(ctx, subj, []byte(`{"jsonrpc":"2.0","id":"b","method":"XNode.JStatus","params":{}}`))
				ok := err == nil
				errs := ""
				if ok {
					var env struct {
						Result struct {
							Code int `json:"code"`
						} `json:"result"`
					}
					if err := json.Unmarshal(msg.Data, &env); err != nil || env.Result.Code != 200 {
						ok = false
						errs = "bad reply"
					}
				} else {
					errs = err.Error()
				}
				mu.Lock()
				samples = append(samples, Sample{OK: ok, Seconds: time.Since(t0).Seconds(), Err: errs})
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return summarize("mod_nats · JStatus", conc, dur, samples)
}

func benchESLStatus(addr, pass string, conc int, dur time.Duration) Result {
	var mu sync.Mutex
	samples := make([]Sample, 0, 4096)
	var wg syncgrp
	deadline := time.Now().Add(dur)
	for i := 0; i < conc; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// one long-lived connection per worker: the realistic ESL pattern
			c, err := esl.Dial(addr, pass, nil)
			if err != nil {
				mu.Lock()
				samples = append(samples, Sample{OK: false, Err: "connect: " + err.Error()})
				mu.Unlock()
				return
			}
			defer c.Close()
			for time.Now().Before(deadline) {
				t0 := time.Now()
				_, err := c.API("status", 10*time.Second)
				s := Sample{OK: err == nil, Seconds: time.Since(t0).Seconds()}
				if err != nil {
					s.Err = err.Error()
				}
				mu.Lock()
				samples = append(samples, s)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return summarize("ESL · api status", conc, dur, samples)
}

// benchNATSCalls: XNode.Dial (202) -> wait Event.Result (owner gets it on the
// mailbox) -> XNode.Hangup. One NATS connection, one mailbox subscription
// shared by all workers.
func benchNATSCalls(nc *nats.Conn, prefix, node, ctrl, dialString string, conc int, dur time.Duration) Result {
	var mu sync.Mutex
	samples := make([]Sample, 0, 1024)
	results := map[string]chan int{} // job_uuid -> outcome code
	var resMu sync.Mutex

	// mailbox subscription for Event.Result
	_, _ = nc.Subscribe(prefix+"ctrl."+ctrl, func(m *nats.Msg) {
		var env struct {
			Method string `json:"method"`
			Params struct {
				JobUUID string `json:"job_uuid"`
				Code    int    `json:"code"`
			} `json:"params"`
		}
		if json.Unmarshal(m.Data, &env) == nil && env.Method == "Event.Result" && env.Params.JobUUID != "" {
			resMu.Lock()
			if ch, ok := results[env.Params.JobUUID]; ok {
				delete(results, env.Params.JobUUID)
				resMu.Unlock()
				select {
				case ch <- env.Params.Code:
				default:
				}
				return
			}
			resMu.Unlock()
		}
	})
	_ = nc.Flush()

	subj := prefix + "node." + node
	var wg syncgrp
	deadline := time.Now().Add(dur)
	ctx := context.Background()
	for i := 0; i < conc; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			seq := 0
			for time.Now().Before(deadline) {
				seq++
				uuid := fmt.Sprintf("bench-nats-%d-%d-%d", n, time.Now().UnixNano(), seq)
				t0 := time.Now()
				ok := false
				errs := ""
				body := fmt.Sprintf(`{"jsonrpc":"2.0","id":"c%d","method":"XNode.Dial","params":{"ctrl_uuid":%q,"destination":{"call_params":[{"uuid":%q,"dial_string":%q}]}}}`,
					seq, ctrl, uuid, dialString)
				msg, err := nc.RequestWithContext(ctx, subj, []byte(body))
				if err != nil {
					errs = "dial: " + err.Error()
				} else {
					var env struct {
						Result struct {
							Code    int    `json:"code"`
							JobUUID string `json:"job_uuid"`
						} `json:"result"`
					}
					_ = json.Unmarshal(msg.Data, &env)
					if env.Result.Code != 202 || env.Result.JobUUID == "" {
						errs = fmt.Sprintf("dial code=%d", env.Result.Code)
					} else {
						ch := make(chan int, 1)
						resMu.Lock()
						results[env.Result.JobUUID] = ch
						resMu.Unlock()
						select {
						case code := <-ch:
							if code == 200 {
								ok = true
							} else {
								errs = fmt.Sprintf("call code=%d", code)
							}
						case <-time.After(20 * time.Second):
							errs = "no Event.Result"
							resMu.Lock()
							delete(results, env.Result.JobUUID)
							resMu.Unlock()
						}
					}
				}
				// hang up regardless (ignored error: the call may already be gone)
				_, _ = nc.RequestWithContext(ctx, subj, []byte(fmt.Sprintf(
					`{"jsonrpc":"2.0","id":"h%d","method":"XNode.Hangup","params":{"ctrl_uuid":%q,"uuid":%q}}`, seq, ctrl, uuid)))
				mu.Lock()
				samples = append(samples, Sample{OK: ok, Seconds: time.Since(t0).Seconds(), Err: errs})
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	return summarize("mod_nats · Dial→Result→Hangup", conc, dur, samples)
}

func benchESLCalls(addr, pass, dialString string, conc int, dur time.Duration) Result {
	var mu sync.Mutex
	samples := make([]Sample, 0, 1024)
	var wg syncgrp
	deadline := time.Now().Add(dur)
	for i := 0; i < conc; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			c, err := esl.Dial(addr, pass, nil)
			if err != nil {
				mu.Lock()
				samples = append(samples, Sample{OK: false, Err: "connect: " + err.Error()})
				mu.Unlock()
				return
			}
			// one connection per worker, subscribed to CHANNEL_ANSWER - the
			// realistic ESL controller pattern and the fair counterpart of
			// mod_nats' mailbox delivery (completion is event-driven on both
			// sides; polling uuid_getvar would understate ESL)
			answer := make(chan string, 64)
			cc, err := esl.Dial(addr, pass, func(ev *esl.Event) {
				if ev.Get("Event-Name") == "CHANNEL_ANSWER" {
					select {
					case answer <- ev.Get("Unique-ID"):
					default:
					}
				}
			})
			if err != nil {
				mu.Lock()
				samples = append(samples, Sample{OK: false, Err: "connect: " + err.Error()})
				mu.Unlock()
				return
			}
			c = cc
			defer c.Close()
			_, _ = c.Send("event plain CHANNEL_ANSWER")
			seq := 0
			for time.Now().Before(deadline) {
				seq++
				uuid := fmt.Sprintf("bench-esl-%d-%d-%d", n, time.Now().UnixNano(), seq)
				t0 := time.Now()
				ok := false
				errs := ""
				originate := fmt.Sprintf("{origination_uuid=%s,ignore_early_media=true}%s", uuid, dialString)
				out, err := c.API("bgapi originate "+originate+" &park", 10*time.Second)
				if err != nil {
					errs = "originate: " + err.Error()
				} else if !strings.Contains(out, "+OK") {
					errs = "originate: " + strings.TrimSpace(strings.SplitN(out, "\n", 2)[0])
				} else {
					// event-driven wait for the answer, then kill: same
					// semantics as the NATS side waiting for Event.Result
					timeout := time.After(20 * time.Second)
				waitLoop:
					for {
						select {
						case u := <-answer:
							if u == uuid {
								ok = true
								break waitLoop
							}
						case <-timeout:
							errs = "no CHANNEL_ANSWER within 20s"
							break waitLoop
						}
					}
					_, _ = c.API("uuid_kill "+uuid, 5*time.Second)
				}
				mu.Lock()
				samples = append(samples, Sample{OK: ok, Seconds: time.Since(t0).Seconds(), Err: errs})
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	return summarize("ESL · bgapi originate→kill", conc, dur, samples)
}

// syncgrp is a tiny alias so the file reads cleanly with repeated use.
type syncgrp = sync.WaitGroup

func main() {
	natsURL := flag.String("nats", envOr("MODNATS_URL", "nats://127.0.0.1:14222"), "NATS url")
	prefix := flag.String("prefix", "nats.fs.", "subject prefix")
	node := flag.String("node", "demo-node-01", "node uuid")
	ctrl := flag.String("ctrl", "bench-ctrl", "controller uuid")
	eslAddr := flag.String("esl", envOr("MODNATS_ESL", "127.0.0.1:18021"), "node ESL addr")
	eslPass := flag.String("esl-pass", "ClueCon", "ESL password")
	dialString := flag.String("dial", "loopback/1000/default", "dial string for the call workload (park target)")
	conc := flag.Int("conc", 32, "concurrency")
	dur := flag.Duration("dur", 15*time.Second, "per-benchmark duration")
	only := flag.String("only", "", "run one workload: status | calls | empty=all")
	out := flag.String("out", "", "write JSON results here")
	flag.Parse()

	nc, err := nats.Connect(*natsURL, nats.Name("bench"), nats.MaxReconnects(30))
	if err != nil {
		fmt.Fprintln(os.Stderr, "nats connect:", err)
		os.Exit(1)
	}
	defer nc.Close()

	var results []Result
	switch *only {
	case "", "all", "status":
		fmt.Fprintf(os.Stderr, "== ESL status %d x %s ==\n", *conc, *dur)
		results = append(results, benchESLStatus(*eslAddr, *eslPass, *conc, *dur))
		fmt.Fprintf(os.Stderr, "== NATS JStatus %d x %s ==\n", *conc, *dur)
		results = append(results, benchNATSStatus(nc, *prefix, *node, *conc, *dur))
	}
	switch *only {
	case "", "all", "calls":
		fmt.Fprintf(os.Stderr, "== ESL calls %d x %s ==\n", *conc, *dur)
		results = append(results, benchESLCalls(*eslAddr, *eslPass, *dialString, *conc, *dur))
		fmt.Fprintf(os.Stderr, "== NATS calls %d x %s ==\n", *conc, *dur)
		results = append(results, benchNATSCalls(nc, *prefix, *node, *ctrl, *dialString, *conc, *dur))
	}

	fmt.Println("| 控制面 | 并发 | 成功 | 失败 | RPS | P50(ms) | P90(ms) | P95(ms) | P99(ms) | Max(ms) |")
	fmt.Println("|---|---|---|---|---|---|---|---|---|---|")
	for _, r := range results {
		fmt.Println(r.mdRow())
	}
	if *out != "" {
		b, _ := json.MarshalIndent(results, "", "  ")
		_ = os.WriteFile(*out, b, 0o644)
	}
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
