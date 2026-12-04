package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestGatePhase0Passes(t *testing.T) {
	raw := filepath.Join(baselineDir(t), "raw")
	verdicts, extras, err := evaluate(raw, raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(verdicts) != 25 {
		t.Fatalf("verdicts = %d, want 25", len(verdicts))
	}
	if len(extras) != 0 {
		t.Fatalf("extra failures: %+v", extras)
	}
	for _, v := range verdicts {
		if !v.Pass {
			t.Fatalf("FAIL %s %s median=%v min=%v max=%v", v.Scenario, v.Field, v.Median, v.Min, v.Max)
		}
	}
}

func TestGateOneMedianPastFailNumber(t *testing.T) {
	raw := filepath.Join(baselineDir(t), "raw")
	dst := filepath.Join(t.TempDir(), "raw")
	if err := exec.Command("cp", "-R", raw, dst).Run(); err != nil {
		t.Fatal(err)
	}
	matches, err := filepath.Glob(filepath.Join(dst, "ws-n100-rate1000", "run-*", "harness.json"))
	if err != nil || len(matches) != 5 {
		t.Fatalf("runs = %d err=%v", len(matches), err)
	}
	for _, path := range matches {
		if err := setLatencyP50(path, 9); err != nil {
			t.Fatal(err)
		}
	}
	verdicts, extras, err := evaluate(raw, dst)
	if err != nil {
		t.Fatal(err)
	}
	if len(extras) != 0 {
		t.Fatalf("extra failures: %+v", extras)
	}
	var failed []gateVerdict
	for _, v := range verdicts {
		if !v.Pass {
			failed = append(failed, v)
		}
	}
	if len(failed) != 1 {
		t.Fatalf("failures = %d, want 1: %+v", len(failed), failed)
	}
	if failed[0].Scenario != "ws-n100-rate1000" || failed[0].Field != "latency.p50_ms" {
		t.Fatalf("failed cell = %s %s", failed[0].Scenario, failed[0].Field)
	}
}

func setLatencyP50(path string, p50 float64) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(b, &top); err != nil {
		return err
	}
	var lat map[string]json.RawMessage
	if err := json.Unmarshal(top["latency"], &lat); err != nil {
		return err
	}
	encoded, err := json.Marshal(p50)
	if err != nil {
		return err
	}
	lat["p50_ms"] = encoded
	latBytes, err := json.Marshal(lat)
	if err != nil {
		return err
	}
	top["latency"] = latBytes
	out, err := json.Marshal(top)
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(out, '\n'), 0o644)
}
