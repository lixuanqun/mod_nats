package main

// Scenario: a named group of expectations with a pass/fail verdict each.
// The scenarios are written against the helper API in controller.go; this
// file only records what was observed.

import (
	"fmt"
	"strings"
	"sync"
	"time"

	modnats "github.com/lixuanqun/mod_nats/sdk/go"
)

type Check struct {
	Name   string
	OK     bool
	Detail string
	To     time.Duration
}

type Scenario struct {
	mu     sync.Mutex
	name   string
	checks []Check
	dead   bool
	start  time.Time
}

func NewScenario(name string) *Scenario {
	return &Scenario{name: name, start: time.Now()}
}

// expect records one expectation.
func (sc *Scenario) expect(name string, ok bool, detail string) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if detail == "" && !ok {
		detail = "not as expected"
	}
	sc.checks = append(sc.checks, Check{Name: name, OK: ok, Detail: detail, To: time.Since(sc.start)})
	return ok
}

// expectCode records an SDK result expectation with its code.
func (sc *Scenario) expectCode(name string, res *modnats.Result, err error, wantCode int) bool {
	if err != nil {
		return sc.expect(name, false, "error: "+err.Error())
	}
	if res == nil {
		return sc.expect(name, false, "no result")
	}
	return sc.expect(name, res.Code == wantCode, fmt.Sprintf("code=%d want=%d %s", res.Code, wantCode, res.Message))
}

func (sc *Scenario) abort(reason string) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if !sc.dead {
		sc.dead = true
		sc.checks = append(sc.checks, Check{Name: "scenario aborted", OK: false, Detail: reason, To: time.Since(sc.start)})
	}
}

func (sc *Scenario) Alive() bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return !sc.dead
}

// Summary returns pass/total and the failing checks.
func (sc *Scenario) Summary() (int, int, []Check) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	pass := 0
	var fails []Check
	for _, c := range sc.checks {
		if c.OK {
			pass++
		} else {
			fails = append(fails, c)
		}
	}
	return pass, len(sc.checks), fails
}

// Report renders one scenario as text.
func (sc *Scenario) Report() string {
	var b strings.Builder
	pass, total, fails := sc.Summary()
	fmt.Fprintf(&b, "## %s — %d/%d 通过\n\n", sc.name, pass, total)
	for _, c := range sc.scChecks() {
		mark := "PASS"
		if !c.OK {
			mark = "FAIL"
		}
		fmt.Fprintf(&b, "- [%s] %s", mark, c.Name)
		if c.Detail != "" {
			fmt.Fprintf(&b, " (%s)", c.Detail)
		}
		fmt.Fprintf(&b, "\n")
	}
	if len(fails) > 0 {
		fmt.Fprintf(&b, "\n**失败项：**\n")
		for _, c := range fails {
			fmt.Fprintf(&b, "- %s: %s\n", c.Name, c.Detail)
		}
	}
	return b.String()
}

func (sc *Scenario) scChecks() []Check {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return append([]Check(nil), sc.checks...)
}
