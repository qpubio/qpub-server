package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// runSummarize reads raw/<scenario>/run-*/harness.json and prints markdown
// tables with the median and range of each metric across runs.
func runSummarize(args []string) {
	dir := "raw"
	if len(args) > 0 {
		dir = args[0]
	}
	paths, err := filepath.Glob(filepath.Join(dir, "*", "run-*", "harness.json"))
	if err != nil || len(paths) == 0 {
		fatal(fmt.Errorf("no harness.json under %s", dir))
	}
	type run struct {
		path string
		raw  map[string]any
	}
	byScenario := map[string][]run{}
	var order []string
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			fatal(fmt.Errorf("%s: %w", p, err))
		}
		s := filepath.Base(filepath.Dir(filepath.Dir(p)))
		if _, ok := byScenario[s]; !ok {
			order = append(order, s)
		}
		byScenario[s] = append(byScenario[s], run{p, m})
	}
	slices.Sort(order)

	cell := func(runs []run, path string, format string) string {
		var vs []float64
		for _, r := range runs {
			vs = append(vs, num(r.raw, path))
		}
		med := median(vs)
		return fmt.Sprintf(format+" ("+format+" to "+format+")", med, vs[0], vs[len(vs)-1])
	}
	complete := func(runs []run) string {
		c := 0
		for _, r := range runs {
			if v, _ := r.raw["complete"].(bool); v {
				c++
			}
		}
		return fmt.Sprintf("%d/%d", c, len(runs))
	}
	link := func(s string) string { return fmt.Sprintf("[%s](%s/%s/)", s, dir, s) }

	var ws, qs []string
	for _, s := range order {
		if byScenario[s][0].raw["kind"] == "ws" {
			ws = append(ws, s)
		} else {
			qs = append(qs, s)
		}
	}
	if len(ws) > 0 {
		fmt.Println("WebSocket fan-out. Each cell is the median (min to max) across runs.")
		fmt.Println()
		fmt.Println("| Scenario | Complete runs | Publishes/s | Deliveries/s | p50 latency ms | p99 latency ms | Lost deliveries |")
		fmt.Println("|---|---|---|---|---|---|---|")
		for _, s := range ws {
			r := byScenario[s]
			fmt.Printf("| %s | %s | %s | %s | %s | %s | %s |\n", link(s), complete(r),
				cell(r, "publishes_per_s", "%.0f"), cell(r, "deliveries_per_s", "%.0f"),
				cell(r, "latency.p50_ms", "%.2f"), cell(r, "latency.p99_ms", "%.2f"), cell(r, "lost", "%.0f"))
		}
		fmt.Println()
		fmt.Println("CPU cores busy during the measured window, median across runs.")
		fmt.Println()
		cpuTable(ws, func(s string) []map[string]any {
			var out []map[string]any
			for _, r := range byScenario[s] {
				out = append(out, r.raw)
			}
			return out
		}, "cpu_cores", link)
	}
	if len(qs) > 0 {
		fmt.Println("REST queue. Each cell is the median (min to max) across runs.")
		fmt.Println()
		fmt.Println("| Scenario | Complete runs | Enqueue ok/s | Enqueue p99 ms | Drain jobs/s (pull+ack) | Pull p99 ms | Ack p99 ms | Enqueue p50 ms | Pull p50 ms | Ack p50 ms |")
		fmt.Println("|---|---|---|---|---|---|---|---|---|---|")
		for _, s := range qs {
			r := byScenario[s]
			fmt.Printf("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", link(s), complete(r),
				cell(r, "enqueue.ok_per_s", "%.0f"), cell(r, "enqueue.latency.p99_ms", "%.2f"),
				cell(r, "drain_jobs_per_s", "%.0f"), cell(r, "pull.latency.p99_ms", "%.2f"), cell(r, "ack.latency.p99_ms", "%.2f"),
				cell(r, "enqueue.latency.p50_ms", "%.2f"), cell(r, "pull.latency.p50_ms", "%.2f"), cell(r, "ack.latency.p50_ms", "%.2f"))
		}
		fmt.Println()
		fmt.Println("CPU cores busy during each queue phase, median across runs.")
		fmt.Println()
		for _, phase := range []string{"cpu_cores_enqueue", "cpu_cores_drain"} {
			cpuTable(qs, func(s string) []map[string]any {
				var out []map[string]any
				for _, r := range byScenario[s] {
					out = append(out, r.raw)
				}
				return out
			}, phase, func(s string) string { return link(s) + " " + strings.TrimPrefix(phase, "cpu_cores_") })
		}
		showPG := false
		for _, s := range qs {
			for _, r := range byScenario[s] {
				if _, ok := r.raw["postgres_enqueue"]; ok {
					showPG = true
				}
				if _, ok := r.raw["postgres_drain"]; ok {
					showPG = true
				}
			}
		}
		if showPG {
			fmt.Println("Postgres work per queue phase from pg_stat_database, median across runs.")
			fmt.Println()
			fmt.Println("| Scenario | Phase | New sessions/s | Avg active backends | Commits/s |")
			fmt.Println("|---|---|---|---|---|")
			for _, s := range qs {
				for _, phase := range []string{"enqueue", "drain"} {
					med := func(k string) float64 {
						var vs []float64
						for _, r := range byScenario[s] {
							vs = append(vs, num(r.raw, "postgres_"+phase+"."+k))
						}
						slices.Sort(vs)
						return vs[len(vs)/2]
					}
					fmt.Printf("| %s | %s | %.0f | %.1f | %.0f |\n", link(s), phase, med("sessions_opened_per_s"), med("avg_active_backends"), med("commits_per_s"))
				}
			}
			fmt.Println()
		}
	}
}

// median sorts vs. For an odd count it is the middle value. For an even count
// it is the mean of the two middle values.
func median(vs []float64) float64 {
	slices.Sort(vs)
	n := len(vs)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return vs[n/2]
	}
	return (vs[n/2-1] + vs[n/2]) / 2
}

func cpuTable(scenarios []string, runs func(string) []map[string]any, field string, label func(string) string) {
	groups := []string{"machine_busy", "qpub-server", "nats-server", "postgres", "redis-server", "harness", "PacketTunnel", "com.apple.Virtualization.VirtualMachine", "other"}
	header := strings.Join(groups, " | ")
	header = strings.NewReplacer("machine_busy", "machine (iostat)", "postgres", "postgres (ps, lower bound)",
		"PacketTunnel", "VPN (PacketTunnel)", "com.apple.Virtualization.VirtualMachine", "Docker VM").Replace(header)
	fmt.Println("| Scenario | " + header + " |")
	fmt.Println("|---|" + strings.Repeat("---|", len(groups)))
	for _, s := range scenarios {
		row := []string{label(s)}
		for _, g := range groups {
			var vs []float64
			for _, r := range runs(s) {
				m, _ := r[field].(map[string]any)
				f, _ := m[g].(float64)
				vs = append(vs, f)
			}
			slices.Sort(vs)
			row = append(row, fmt.Sprintf("%.2f", vs[len(vs)/2]))
		}
		fmt.Println("| " + strings.Join(row, " | ") + " |")
	}
	fmt.Println()
}

func num(m map[string]any, path string) float64 {
	var cur any = m
	for _, k := range strings.Split(path, ".") {
		mm, ok := cur.(map[string]any)
		if !ok {
			return 0
		}
		cur = mm[k]
	}
	f, _ := cur.(float64)
	return f
}
