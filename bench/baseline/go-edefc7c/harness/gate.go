package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

type direction int

const (
	higherBetter direction = iota
	lowerBetter
	zeroOnly
)

type gateCell struct {
	scenario  string
	field     string
	direction direction
}

type gateVerdict struct {
	Scenario string
	Field    string
	Median   float64
	Min      float64
	Max      float64
	Pass     bool
}

type gateExtra struct {
	Scenario string
	Name     string
	Value    float64
}

type loadedRun struct {
	scenario string
	dir      string
	raw      map[string]any
}

func phase0Cells() []gateCell {
	ws := []string{"ws-n100-rate1000", "ws-n100-window16", "ws-n1000-rate100", "ws-n1000-window16"}
	wsFields := []gateCell{
		{field: "publishes_per_s", direction: higherBetter},
		{field: "deliveries_per_s", direction: higherBetter},
		{field: "latency.p50_ms", direction: lowerBetter},
		{field: "latency.p99_ms", direction: lowerBetter},
		{field: "lost", direction: zeroOnly},
	}
	var cells []gateCell
	for _, scenario := range ws {
		for _, f := range wsFields {
			f.scenario = scenario
			cells = append(cells, f)
		}
	}
	queueFields := []gateCell{
		{field: "enqueue.ok_per_s", direction: higherBetter},
		{field: "enqueue.latency.p99_ms", direction: lowerBetter},
		{field: "drain_jobs_per_s", direction: higherBetter},
		{field: "pull.latency.p99_ms", direction: lowerBetter},
		{field: "ack.latency.p99_ms", direction: lowerBetter},
	}
	for _, f := range queueFields {
		f.scenario = "queue-c32-j20000"
		cells = append(cells, f)
	}
	return cells
}

func evaluate(baselineDir, candidateDir string) ([]gateVerdict, []gateExtra, error) {
	base, err := loadRuns(baselineDir)
	if err != nil {
		return nil, nil, err
	}
	cand, err := loadRuns(candidateDir)
	if err != nil {
		return nil, nil, err
	}
	cells := phase0Cells()
	verdicts := make([]gateVerdict, 0, len(cells))
	for _, c := range cells {
		bvals, err := fieldValues(base[c.scenario], c.field)
		if err != nil {
			return nil, nil, fmt.Errorf("baseline %s %s: %w", c.scenario, c.field, err)
		}
		cvals, err := fieldValues(cand[c.scenario], c.field)
		if err != nil {
			return nil, nil, fmt.Errorf("candidate %s %s: %w", c.scenario, c.field, err)
		}
		v := gateVerdict{Scenario: c.scenario, Field: c.field, Median: median(append([]float64{}, cvals...))}
		if len(bvals) > 0 {
			sorted := append([]float64{}, bvals...)
			sort.Float64s(sorted)
			v.Min, v.Max = sorted[0], sorted[len(sorted)-1]
		}
		switch c.direction {
		case higherBetter:
			v.Pass = len(cvals) > 0 && v.Median >= v.Min
		case lowerBetter:
			v.Pass = len(cvals) > 0 && v.Median <= v.Max
		case zeroOnly:
			v.Pass = len(cvals) > 0
			for _, n := range cvals {
				if n != 0 {
					v.Pass = false
				}
			}
		}
		verdicts = append(verdicts, v)
	}
	return verdicts, rule6(cand), nil
}

func fieldValues(runs []loadedRun, field string) ([]float64, error) {
	var vs []float64
	for _, r := range runs {
		n, ok := lookup(r.raw, field)
		if !ok {
			return nil, fmt.Errorf("%s missing %s", r.dir, field)
		}
		vs = append(vs, n)
	}
	return vs, nil
}

func lookup(m map[string]any, path string) (float64, bool) {
	var cur any = m
	for _, k := range strings.Split(path, ".") {
		mm, ok := cur.(map[string]any)
		if !ok {
			return 0, false
		}
		cur, ok = mm[k]
		if !ok {
			return 0, false
		}
	}
	f, ok := cur.(float64)
	return f, ok
}

func loadRuns(dir string) (map[string][]loadedRun, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*", "run-*", "harness.json"))
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("no harness.json under %s", dir)
	}
	sort.Strings(paths)
	out := map[string][]loadedRun{}
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		scenario := filepath.Base(filepath.Dir(filepath.Dir(p)))
		out[scenario] = append(out[scenario], loadedRun{scenario: scenario, dir: filepath.Dir(p), raw: m})
	}
	return out, nil
}

func rule6(byScenario map[string][]loadedRun) []gateExtra {
	var extras []gateExtra
	names := make([]string, 0, len(byScenario))
	for name := range byScenario {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		runs := byScenario[name]
		kind, _ := runs[0].raw["kind"].(string)
		switch kind {
		case "ws":
			extras = append(extras, nonzero(name, "duplicates", sumField(runs, "duplicates"))...)
			extras = append(extras, nonzero(name, "subscribe_retries", sumField(runs, "subscribe_retries"))...)
		case "queue":
			extras = append(extras, nonzero(name, "duplicate_pulls", sumField(runs, "duplicate_pulls"))...)
			extras = append(extras, nonzero(name, "unpulled_jobs", sumField(runs, "unpulled_jobs"))...)
		}
		incomplete := 0.0
		for _, r := range runs {
			ok, _ := r.raw["complete"].(bool)
			if !ok {
				incomplete++
			}
		}
		extras = append(extras, nonzero(name, "incomplete", incomplete)...)
		errLines := 0
		badLog := false
		for _, r := range runs {
			n, err := serverErrorLines(filepath.Join(r.dir, "server-log-summary.txt"))
			if err != nil {
				badLog = true
				break
			}
			errLines += n
		}
		if badLog {
			extras = append(extras, gateExtra{Scenario: name, Name: "server_error_lines", Value: -1})
		} else {
			extras = append(extras, nonzero(name, "server_error_lines", float64(errLines))...)
		}
	}
	return extras
}

func nonzero(scenario, name string, value float64) []gateExtra {
	if value == 0 {
		return nil
	}
	return []gateExtra{{Scenario: scenario, Name: name, Value: value}}
}

func sumField(runs []loadedRun, field string) float64 {
	var sum float64
	for _, r := range runs {
		n, ok := lookup(r.raw, field)
		if ok {
			sum += n
		}
	}
	return sum
}

func serverErrorLines(path string) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		const prefix = "server error lines "
		if strings.HasPrefix(line, prefix) {
			return strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, prefix)))
		}
	}
	return 0, sc.Err()
}

func runGate(args []string) {
	if len(args) != 2 {
		usage()
	}
	verdicts, extras, err := evaluate(args[0], args[1])
	if err != nil {
		fatal(err)
	}
	failed := false
	for _, v := range verdicts {
		status := "PASS"
		if !v.Pass {
			status = "FAIL"
			failed = true
		}
		fmt.Printf("%s %s %s median=%s min=%s max=%s\n", status, v.Scenario, v.Field, formatNum(v.Median), formatNum(v.Min), formatNum(v.Max))
	}
	for _, e := range extras {
		failed = true
		fmt.Printf("FAIL %s %s value=%s limit=0\n", e.Scenario, e.Name, formatNum(e.Value))
	}
	if failed {
		os.Exit(1)
	}
}

func formatNum(f float64) string {
	return strconv.FormatFloat(f, 'f', -1, 64)
}
