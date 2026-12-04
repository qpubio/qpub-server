package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func baselineDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Dir(filepath.Dir(file))
}

func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	var buf bytes.Buffer
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(&buf, r)
		close(done)
	}()
	fn()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	os.Stdout = old
	<-done
	_ = r.Close()
	return buf.String()
}

func TestSummarizeMatchesCommittedResults(t *testing.T) {
	dir := baselineDir(t)
	t.Chdir(dir)
	got := captureStdout(t, func() { runSummarize([]string{"raw"}) })
	want, err := os.ReadFile(filepath.Join(dir, "results.md"))
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Fatalf("summarize raw differs from results.md (%d bytes got, %d bytes want)", len(got), len(want))
	}
}

func TestSummarizeOmitsPostgresWithoutCounters(t *testing.T) {
	dir := t.TempDir()
	run := filepath.Join(dir, "queue-c32-j20000", "run-1")
	if err := os.MkdirAll(run, 0o755); err != nil {
		t.Fatal(err)
	}
	body := `{
		"kind": "queue",
		"complete": true,
		"enqueue": {"ok_per_s": 1, "latency": {"p50_ms": 1, "p99_ms": 2}},
		"drain_jobs_per_s": 1,
		"pull": {"latency": {"p50_ms": 1, "p99_ms": 2}},
		"ack": {"latency": {"p50_ms": 1, "p99_ms": 2}}
	}`
	if err := os.WriteFile(filepath.Join(run, "harness.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	got := captureStdout(t, func() { runSummarize([]string{"."}) })
	if strings.Contains(got, "Postgres work") {
		t.Fatalf("postgres table rendered without postgres fields:\n%s", got)
	}
}
