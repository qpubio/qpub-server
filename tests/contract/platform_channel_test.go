package contract

import (
	"testing"
	"time"
)

func TestPlatformChannelSubscribeAndLogs(t *testing.T) {
	p := p8Provision(t, 83005)

	subOnly := p8CreateKey(t, p.path, "sub-only", map[string][]string{"*": {"subscribe"}})
	conn := dialAuthed(t, subOnly)
	writeJSON(t, conn, map[string]any{"action": 4, "channel": "_stats"})
	errF := readUntil(t, conn, 11, 5*time.Second)
	if errF.Error == nil || errF.Error.Code != 40300 {
		t.Fatalf("subscribe-only _stats: %+v", errF)
	}
	writeJSON(t, conn, map[string]any{"action": 4, "channel": "_logs"})
	errF = readUntil(t, conn, 11, 5*time.Second)
	if errF.Error == nil || errF.Error.Code != 40300 {
		t.Fatalf("subscribe-only _logs: %+v", errF)
	}

	statsAuth := p8CreateKey(t, p.path, "stats-key", map[string][]string{"*": {"stats", "publish"}})
	statsConn := dialAuthed(t, statsAuth)
	writeJSON(t, statsConn, map[string]any{"action": 4, "channel": "_stats"})
	sub := readUntil(t, statsConn, 5, 5*time.Second)
	if sub.Channel != "_stats" {
		t.Fatalf("stats subscribe: %+v", sub)
	}

	logsAuth := p8CreateKey(t, p.path, "logs-key", map[string][]string{"*": {"logs", "subscribe", "publish"}})
	logsConn := dialAuthed(t, logsAuth)
	writeJSON(t, logsConn, map[string]any{"action": 4, "channel": "_logs"})
	sub = readUntil(t, logsConn, 5, 5*time.Second)
	if sub.Channel != "_logs" {
		t.Fatalf("logs subscribe: %+v", sub)
	}

	pub := dialAuthed(t, p.basic)
	writeJSON(t, pub, map[string]any{
		"action":   8,
		"channel":  "_stats",
		"messages": []map[string]any{{"event": "tick", "data": map[string]any{"n": 1}}},
	})
	_ = readUntil(t, pub, 9, 5*time.Second)
	got := readUntil(t, statsConn, 10, 5*time.Second)
	if got.Channel != "_stats" {
		t.Fatalf("_stats delivery: %+v", got)
	}

	writeJSON(t, logsConn, map[string]any{"action": 4, "channel": "after-logs"})
	_ = readUntil(t, logsConn, 5, 5*time.Second)
	deadline := time.Now().Add(5 * time.Second)
	for {
		remain := time.Until(deadline)
		if remain <= 0 {
			t.Fatal("timeout waiting for subscription.created on _logs")
		}
		f := readFrame(t, logsConn, remain)
		if f.Action == 10 && f.Channel == "_logs" && len(f.Messages) > 0 && f.Messages[0].Event == "subscription.created" {
			return
		}
	}
}
