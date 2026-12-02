// Command demo is the call-center demo controller for mod_nats.
//
// It talks to one FreeSWITCH node over the NATS bus (mod_nats) and drives the
// classic contact-center exchange: outbound calls, inbound calls, hold and
// resume, blind transfer, start/stop recording, DTMF collection, lease
// takeover - asserting every RPC result, every bus event and (for recordings)
// the audio content itself.
//
// Modes:
//
//	demo selftest [-out report.md]   run all scenarios once, exit non-zero on failure
//	demo serve                       run the scenarios in a loop (demo service)
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func main() {
	cfg := Config{
		NATSURL:       envOr("MODNATS_URL", "nats://127.0.0.1:14222"),
		Prefix:        envOr("MODNATS_PREFIX", "nats.fs."),
		Node:          envOr("MODNATS_NODE", "demo-node-01"),
		Ctrl:          envOr("MODNATS_CTRL", "demo-ctrl-main"),
		Standby:       envOr("MODNATS_STANDBY", "demo-ctrl-standby"),
		Observer:      envOr("MODNATS_OBSERVER", "demo-ctrl-observer"),
		ESLFar:        envOr("MODNATS_ESL_FAR", "127.0.0.1:18022"),
		ESLPass:       envOr("MODNATS_ESL_PASS", "ClueCon"),
		FarSIP:        envOr("MODNATS_FAR_SIP", "far:5080"),
		NodeSIP:       envOr("MODNATS_NODE_SIP", "fs:5060"),
		SofiaProfile:  envOr("MODNATS_SOFIA_PROFILE", "internal"),
		RecordingsDir: envOr("MODNATS_RECORDINGS", ""),
		Timeout:       10 * time.Second,
	}
	// flags must come before the mode argument (Go flag stops at the first
	// non-flag), e.g. `demo -out report.md selftest`
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	out := fs.String("out", "", "selftest: also write the report to this markdown file")
	_ = fs.Parse(os.Args[1:])
	mode := "selftest"
	if fs.NArg() > 0 {
		mode = fs.Arg(0)
	}

	switch mode {
	case "selftest":
		scenarios, err := runSelftest(cfg)
		if err != nil {
			fmt.Fprintln(os.Stderr, "selftest setup failed:", err)
			os.Exit(2)
		}
		report := renderReport(scenarios)
		fmt.Print(report)
		if *out != "" {
			_ = os.WriteFile(*out, []byte(report), 0o644)
		}
		if totalFails(scenarios) > 0 {
			os.Exit(1)
		}
	case "serve":
		round := 0
		for {
			round++
			scenarios, err := runSelftest(cfg)
			if err != nil {
				fmt.Fprintf(os.Stderr, "round %d setup failed: %v\n", round, err)
				time.Sleep(5 * time.Second)
				continue
			}
			for _, sc := range scenarios {
				pass, total, _ := sc.Summary()
				fmt.Printf("round %d  %-40s %d/%d\n", round, sc.name, pass, total)
				_ = total
			}
			if f := totalFails(scenarios); f > 0 {
				name := fmt.Sprintf("demo-report-round-%d.md", round)
				_ = os.WriteFile(name, []byte(renderReport(scenarios)), 0o644)
				fmt.Printf("round %d: %d checks failed, report: %s\n", round, f, name)
			}
			time.Sleep(10 * time.Second)
		}
	default:
		fmt.Fprintln(os.Stderr, "usage: demo [selftest|serve] [-out report.md]")
		os.Exit(2)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func totalFails(scenarios []*Scenario) int {
	n := 0
	for _, sc := range scenarios {
		_, total, fails := sc.Summary()
		n += len(fails)
		_ = total
	}
	return n
}

func renderReport(scenarios []*Scenario) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# mod_nats 呼叫中心 demo — 场景自测报告\n\n")
	fmt.Fprintf(&b, "时间：%s\n\n", time.Now().Format("2006-01-02 15:04:05"))
	totalPass, totalChecks := 0, 0
	for _, sc := range scenarios {
		p, t, _ := sc.Summary()
		totalPass += p
		totalChecks += t
	}
	verdict := "✅ 全部通过"
	if totalPass < totalChecks {
		verdict = "❌ 存在失败项"
	}
	fmt.Fprintf(&b, "**汇总：%d/%d 项通过 %s**\n\n", totalPass, totalChecks, verdict)
	for _, sc := range scenarios {
		b.WriteString(sc.Report())
		b.WriteString("\n")
	}
	return b.String()
}

var _ = filepath.Join
