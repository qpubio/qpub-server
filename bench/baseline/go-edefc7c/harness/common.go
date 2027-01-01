package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type endpoints struct {
	Control      string `json:"control"`
	REST         string `json:"rest"`
	WS           string `json:"ws"`
	ControlToken string `json:"-"`
}

type tenant struct {
	ID  string `json:"id"`
	Key string `json:"-"`
}

type flexTenantID string

func (id *flexTenantID) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 {
		return fmt.Errorf("empty tenant id")
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*id = flexTenantID(s)
		return nil
	}
	var n json.Number
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&n); err != nil {
		return err
	}
	*id = flexTenantID(n.String())
	return nil
}

func (t tenant) basicAuth() string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(t.Key))
}

var httpClient = &http.Client{Timeout: 30 * time.Second}

func doJSON(c *http.Client, method, url string, hdr map[string]string, in, out any) (int, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, err
	}
	if out != nil && resp.StatusCode < 300 {
		if err := json.Unmarshal(b, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode %s %s: %w: %s", method, url, err, b)
		}
	}
	if resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("%s %s: HTTP %d: %s", method, url, resp.StatusCode, b)
	}
	return resp.StatusCode, nil
}

// provision creates the tenant, sets unlimited rate limits the way the
// production provisioner does, and issues a wildcard API key.
func provision(ep endpoints, tenantID int) (tenant, error) {
	hdr := map[string]string{"Authorization": "Bearer " + ep.ControlToken}
	var tn struct {
		ID flexTenantID `json:"id"`
	}
	if _, err := doJSON(httpClient, "POST", ep.Control+"/control/v1/tenants", hdr, map[string]any{"id": tenantID}, &tn); err != nil {
		return tenant{}, err
	}
	if tn.ID == "" {
		return tenant{}, fmt.Errorf("tenant response missing id")
	}
	limits := map[string]any{"inbound_per_second": -1, "outbound_per_second": -1}
	if _, err := doJSON(httpClient, "PUT", ep.Control+"/control/v1/tenants/"+string(tn.ID)+"/limits", hdr, limits, nil); err != nil {
		return tenant{}, err
	}
	var key struct {
		ID        string `json:"id"`
		SecretKey string `json:"secret_key"`
	}
	keyReq := map[string]any{"name": "bench", "permission": map[string][]string{"*": {"*"}}}
	if _, err := doJSON(httpClient, "POST", ep.Control+"/control/v1/tenants/"+string(tn.ID)+"/keys", hdr, keyReq, &key); err != nil {
		return tenant{}, err
	}
	if key.ID == "" || key.SecretKey == "" {
		return tenant{}, fmt.Errorf("key response missing id or secret_key")
	}
	return tenant{ID: string(tn.ID), Key: key.ID + ":" + key.SecretKey}, nil
}

func serverStats(ep endpoints, t tenant) json.RawMessage {
	var raw json.RawMessage
	hdr := map[string]string{"Authorization": "Bearer " + ep.ControlToken}
	if _, err := doJSON(httpClient, "GET", ep.Control+"/control/v1/tenants/"+t.ID+"/stats", hdr, nil, &raw); err != nil {
		b, _ := json.Marshal(map[string]string{"error": err.Error()})
		return b
	}
	return raw
}

// Dist summarizes latency samples in nanoseconds. Bounds are upper edges in
// microseconds on a 1-2-5 series; Counts[i] holds samples <= Bounds[i] and
// above the previous bound, so the percentiles can be re-derived coarsely.
type Dist struct {
	Count  int       `json:"count"`
	MeanMs float64   `json:"mean_ms"`
	P50Ms  float64   `json:"p50_ms"`
	P90Ms  float64   `json:"p90_ms"`
	P99Ms  float64   `json:"p99_ms"`
	P999Ms float64   `json:"p999_ms"`
	MaxMs  float64   `json:"max_ms"`
	Bounds []float64 `json:"hist_upper_us"`
	Counts []int     `json:"hist_counts"`
}

func summarize(ns []int64) Dist {
	d := Dist{Count: len(ns)}
	if len(ns) == 0 {
		return d
	}
	slices.Sort(ns)
	q := func(p float64) float64 {
		i := int(math.Ceil(p*float64(len(ns)))) - 1
		return float64(ns[max(i, 0)]) / 1e6
	}
	var sum float64
	for _, v := range ns {
		sum += float64(v)
	}
	d.MeanMs = sum / float64(len(ns)) / 1e6
	d.P50Ms, d.P90Ms, d.P99Ms, d.P999Ms = q(0.50), q(0.90), q(0.99), q(0.999)
	d.MaxMs = float64(ns[len(ns)-1]) / 1e6
	for b := 1.0; b <= 1e8; b *= 10 {
		d.Bounds = append(d.Bounds, b, 2*b, 5*b)
	}
	d.Counts = make([]int, len(d.Bounds)+1)
	i := 0
	for _, v := range ns {
		us := float64(v) / 1e3
		for i < len(d.Bounds) && us > d.Bounds[i] {
			i++
		}
		d.Counts[i]++
	}
	return d
}

// cpuSnapshot is accumulated CPU seconds per process group, read from ps so
// the harness can attribute CPU to the server, its dependencies, itself, and
// everything else on the machine during the measured window.
type cpuSnapshot struct {
	at     time.Time
	groups map[string]float64
}

// pgPostmaster is the benchmark Postgres postmaster PID (BENCH_PG_PID). Its
// backends retitle themselves, and other Postgres instances may run on the
// host, so the group is the postmaster and its direct children.
var pgPostmaster = os.Getenv("BENCH_PG_PID")

// cpuGroup maps a ps row to a group. redis-server appends its address to its
// title, which separates the benchmark's Redis (deps.sh port) from others.
func cpuGroup(pid, ppid, cmd, self string) string {
	first, _, _ := strings.Cut(cmd, " ")
	base := filepath.Base(first)
	switch {
	case base == self:
		return "harness"
	case base == "qpub-server", base == "nats-server", base == "PacketTunnel", base == "com.apple.Virtualization.VirtualMachine":
		return base
	case pgPostmaster != "" && (pid == pgPostmaster || ppid == pgPostmaster):
		return "postgres"
	case base == "redis-server" && strings.Contains(cmd, ":56379"):
		return "redis-server"
	}
	return "other"
}

func takeCPU() cpuSnapshot {
	s := cpuSnapshot{at: time.Now(), groups: map[string]float64{}}
	out, err := exec.Command("ps", "-A", "-o", "pid=,ppid=,time=,comm=").Output()
	if err != nil {
		return s
	}
	self := filepath.Base(os.Args[0])
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		f := strings.Fields(line)
		if len(f) < 4 {
			continue
		}
		secs := parseCPUTime(f[2])
		s.groups[cpuGroup(f[0], f[1], strings.Join(f[3:], " "), self)] += secs
		s.groups["total"] += secs
	}
	return s
}

// parseCPUTime parses ps TIME values like "12:34.56" or "1-02:03:04.50".
func parseCPUTime(v string) float64 {
	days := 0.0
	if d, rest, ok := strings.Cut(v, "-"); ok {
		days, _ = strconv.ParseFloat(d, 64)
		v = rest
	}
	total := 0.0
	for p := range strings.SplitSeq(v, ":") {
		f, _ := strconv.ParseFloat(p, 64)
		total = total*60 + f
	}
	return days*86400 + total
}

// coresUsed returns average cores busy per group between two snapshots, plus
// machine-wide busy cores from iostat. ps misses processes that exit inside
// the window (the server churns Postgres connections), so machine_busy is the
// ground truth and the groups are lower bounds.
func coresUsed(a, b cpuSnapshot) map[string]float64 {
	wall := b.at.Sub(a.at).Seconds()
	out := map[string]float64{"wall_s": math.Round(wall*100) / 100}
	for k, v := range b.groups {
		out[k] = math.Round((v-a.groups[k])/wall*100) / 100
	}
	if busy, ok := machine.busyCores(a.at, b.at); ok {
		out["machine_busy"] = math.Round(busy*100) / 100
	}
	return out
}

// machineSampler records machine-wide CPU busy percentage once per second.
type machineSampler struct {
	mu      sync.Mutex
	at      []time.Time
	busyPct []float64
}

var machine *machineSampler

func startMachineSampler() *machineSampler {
	m := &machineSampler{}
	cmd := exec.Command("iostat", "-n", "0", "-w", "1")
	stdout, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		return m
	}
	go func() {
		sc := bufio.NewScanner(stdout)
		for skip := 3; sc.Scan(); skip-- {
			f := strings.Fields(sc.Text())
			if skip > 0 || len(f) < 3 {
				continue
			}
			idle, err := strconv.ParseFloat(f[2], 64)
			if err != nil {
				continue
			}
			m.mu.Lock()
			m.at = append(m.at, time.Now())
			m.busyPct = append(m.busyPct, 100-idle)
			m.mu.Unlock()
		}
	}()
	return m
}

func (m *machineSampler) busyCores(from, to time.Time) (float64, bool) {
	if m == nil {
		return 0, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var sum float64
	n := 0
	for i, t := range m.at {
		if t.After(from) && !t.After(to.Add(500*time.Millisecond)) {
			sum += m.busyPct[i]
			n++
		}
	}
	if n == 0 {
		return 0, false
	}
	return sum / float64(n) / 100 * float64(runtime.NumCPU()), true
}

// pgCounters reads pg_stat_database for the benchmark database when
// BENCH_PG_PORT is set: sessions opened, backend-seconds active, commits.
func pgCounters() map[string]float64 {
	port := os.Getenv("BENCH_PG_PORT")
	if port == "" {
		return nil
	}
	out, err := exec.Command("psql", "-X", "-At", "-F", " ", "-h", "127.0.0.1", "-p", port, "-U", "postgres", "-d", "postgres",
		"-c", "select sessions, active_time, xact_commit from pg_stat_database where datname = 'qpub'").Output()
	if err != nil {
		return nil
	}
	f := strings.Fields(string(out))
	if len(f) != 3 {
		return nil
	}
	v := make([]float64, 3)
	for i := range f {
		v[i], _ = strconv.ParseFloat(f[i], 64)
	}
	return map[string]float64{"sessions": v[0], "active_ms": v[1], "commits": v[2]}
}

// pgDelta reports Postgres work between two pgCounters readings over wall seconds.
func pgDelta(a, b map[string]float64, wall float64) map[string]float64 {
	if a == nil || b == nil {
		return nil
	}
	return map[string]float64{
		"sessions_opened":       b["sessions"] - a["sessions"],
		"avg_active_backends":   round2((b["active_ms"] - a["active_ms"]) / 1000 / wall),
		"commits_per_s":         round2((b["commits"] - a["commits"]) / wall),
		"sessions_opened_per_s": round2((b["sessions"] - a["sessions"]) / wall),
	}
}

func writeJSON(path string, v any) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		fatal(err)
	}
	if path == "" || path == "-" {
		os.Stdout.Write(append(b, '\n'))
		return
	}
	if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
		fatal(err)
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "fatal:", err)
	os.Exit(1)
}
