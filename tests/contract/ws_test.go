package contract

import (
	"bufio"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func b64(s string) string {
	return base64.StdEncoding.EncodeToString([]byte(s))
}

type wsFrame struct {
	Action         int    `json:"action"`
	ID             string `json:"id"`
	Timestamp      string `json:"timestamp"`
	Channel        string `json:"channel"`
	SubscriptionID string `json:"subscription_id"`
	ConnectionID   string `json:"connection_id"`
	Messages       []struct {
		Event string          `json:"event"`
		Data  json.RawMessage `json:"data"`
	} `json:"messages"`
	Error *struct {
		Code int    `json:"code"`
		Href string `json:"href"`
	} `json:"error"`
}

const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// wsConn is a minimal client. The contract module stays on the standard library.
type wsConn struct {
	c  net.Conn
	br *bufio.Reader
	w  sync.Mutex
}

func dialWS(auth string, query string) (*wsConn, int, error) {
	conn, err := net.DialTimeout("tcp", "127.0.0.1:8131", 10*time.Second)
	if err != nil {
		return nil, 0, err
	}
	keyRaw := make([]byte, 16)
	if _, err := rand.Read(keyRaw); err != nil {
		conn.Close()
		return nil, 0, err
	}
	key := base64.StdEncoding.EncodeToString(keyRaw)
	var req strings.Builder
	path := "/v1"
	if query != "" {
		path += "?" + query
	}
	req.WriteString("GET " + path + " HTTP/1.1\r\n")
	req.WriteString("Host: 127.0.0.1:8131\r\n")
	req.WriteString("Upgrade: websocket\r\n")
	req.WriteString("Connection: Upgrade\r\n")
	req.WriteString("Sec-WebSocket-Key: " + key + "\r\n")
	req.WriteString("Sec-WebSocket-Version: 13\r\n")
	if auth != "" {
		req.WriteString("Authorization: " + auth + "\r\n")
	}
	req.WriteString("\r\n")
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(conn, req.String()); err != nil {
		conn.Close()
		return nil, 0, err
	}
	br := bufio.NewReaderSize(conn, 1<<20)
	statusLine, err := br.ReadString('\n')
	if err != nil {
		conn.Close()
		return nil, 0, err
	}
	fields := strings.Fields(statusLine)
	if len(fields) < 2 {
		conn.Close()
		return nil, 0, fmt.Errorf("bad status %q", statusLine)
	}
	var status int
	fmt.Sscan(fields[1], &status)
	hdr := map[string]string{}
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			conn.Close()
			return nil, status, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			break
		}
		k, v, ok := strings.Cut(line, ":")
		if ok {
			hdr[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
		}
	}
	if status != 101 {
		conn.Close()
		return nil, status, fmt.Errorf("upgrade status %d", status)
	}
	sum := sha1.Sum([]byte(key + wsGUID))
	want := base64.StdEncoding.EncodeToString(sum[:])
	if hdr["sec-websocket-accept"] != want {
		conn.Close()
		return nil, status, fmt.Errorf("bad accept %q", hdr["sec-websocket-accept"])
	}
	_ = conn.SetDeadline(time.Time{})
	return &wsConn{c: conn, br: br}, status, nil
}

func (w *wsConn) Close() error {
	_ = w.writeFrame(8, []byte{0x03, 0xe8})
	return w.c.Close()
}

func (w *wsConn) WriteText(b []byte) error {
	_ = w.c.SetWriteDeadline(time.Now().Add(10 * time.Second))
	return w.writeFrame(1, b)
}

func (w *wsConn) WritePing(deadline time.Time) error {
	_ = w.c.SetWriteDeadline(deadline)
	return w.writeFrame(9, []byte("z"))
}

func (w *wsConn) writeFrame(op byte, payload []byte) error {
	w.w.Lock()
	defer w.w.Unlock()
	n := len(payload)
	hdr := []byte{0x80 | op}
	switch {
	case n < 126:
		hdr = append(hdr, byte(n)|0x80)
	case n < 65536:
		hdr = append(hdr, 126|0x80, byte(n>>8), byte(n))
	default:
		ext := make([]byte, 8)
		binary.BigEndian.PutUint64(ext, uint64(n))
		hdr = append(hdr, 127|0x80)
		hdr = append(hdr, ext...)
	}
	mask := make([]byte, 4)
	if _, err := rand.Read(mask); err != nil {
		return err
	}
	hdr = append(hdr, mask...)
	masked := make([]byte, n)
	for i := range payload {
		masked[i] = payload[i] ^ mask[i%4]
	}
	if _, err := w.c.Write(hdr); err != nil {
		return err
	}
	_, err := w.c.Write(masked)
	return err
}

func (w *wsConn) ReadMessage(d time.Duration) ([]byte, error) {
	_ = w.c.SetReadDeadline(time.Now().Add(d))
	var acc []byte
	for {
		fin, op, payload, err := w.readFrame()
		if err != nil {
			return nil, err
		}
		switch op {
		case 0, 1, 2:
			acc = append(acc, payload...)
			if fin {
				return acc, nil
			}
		case 8:
			return nil, io.EOF
		case 9:
			if err := w.writeFrame(10, payload); err != nil {
				return nil, err
			}
		case 10:
		default:
			return nil, fmt.Errorf("opcode %d", op)
		}
	}
}

func (w *wsConn) readFrame() (bool, byte, []byte, error) {
	hdr := make([]byte, 2)
	if _, err := io.ReadFull(w.br, hdr); err != nil {
		return false, 0, nil, err
	}
	fin := hdr[0]&0x80 != 0
	op := hdr[0] & 0x0f
	masked := hdr[1]&0x80 != 0
	ln := int(hdr[1] & 0x7f)
	switch ln {
	case 126:
		ext := make([]byte, 2)
		if _, err := io.ReadFull(w.br, ext); err != nil {
			return false, 0, nil, err
		}
		ln = int(binary.BigEndian.Uint16(ext))
	case 127:
		ext := make([]byte, 8)
		if _, err := io.ReadFull(w.br, ext); err != nil {
			return false, 0, nil, err
		}
		ln = int(binary.BigEndian.Uint64(ext))
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(w.br, mask[:]); err != nil {
			return false, 0, nil, err
		}
	}
	if ln < 0 || ln > 8<<20 {
		return false, 0, nil, fmt.Errorf("frame too large: %d", ln)
	}
	payload := make([]byte, ln)
	if _, err := io.ReadFull(w.br, payload); err != nil {
		return false, 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return fin, op, payload, nil
}

func dialAuthed(t *testing.T, basic string) *wsConn {
	t.Helper()
	conn, status, err := dialWS(basic, "")
	if err != nil {
		t.Fatalf("dial: %v status=%d", err, status)
	}
	t.Cleanup(func() { conn.Close() })
	f := readFrame(t, conn, 5*time.Second)
	if f.Action != 1 || f.ConnectionID == "" {
		t.Fatalf("connected frame: %+v", f)
	}
	return conn
}

func readFrame(t *testing.T, conn *wsConn, d time.Duration) wsFrame {
	t.Helper()
	f, err := readFrameErr(conn, d)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func readFrameErr(conn *wsConn, d time.Duration) (wsFrame, error) {
	b, err := conn.ReadMessage(d)
	if err != nil {
		return wsFrame{}, err
	}
	var f wsFrame
	if err := json.Unmarshal(b, &f); err != nil {
		return wsFrame{}, fmt.Errorf("json: %w body=%s", err, b)
	}
	return f, nil
}

func readUntil(t *testing.T, conn *wsConn, action int, d time.Duration) wsFrame {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		remain := time.Until(deadline)
		if remain <= 0 {
			t.Fatalf("timeout waiting for action %d", action)
		}
		f := readFrame(t, conn, remain)
		if f.Action == action {
			return f
		}
	}
}

func writeJSON(t *testing.T, conn *wsConn, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteText(b); err != nil {
		t.Fatal(err)
	}
}

func TestWebSocketPublish(t *testing.T) {
	p := provisionTenant(t, 42011)
	sub := dialAuthed(t, p.basic)
	pub := dialAuthed(t, p.basic)

	writeJSON(t, sub, map[string]any{"action": 4, "channel": "bench"})
	subscribed := readUntil(t, sub, 5, 5*time.Second)
	if subscribed.Channel != "bench" || subscribed.SubscriptionID == "" {
		t.Fatalf("subscribed: %+v", subscribed)
	}

	payload := map[string]any{"n": 7, "s": "probe"}
	writeJSON(t, pub, map[string]any{
		"action":  8,
		"channel": "bench",
		"messages": []any{
			map[string]any{"event": "tick", "data": payload},
		},
	})

	published := readUntil(t, pub, 9, 5*time.Second)
	delivered := readUntil(t, sub, 10, 5*time.Second)

	if published.ID == "" || published.ID != delivered.ID {
		t.Fatalf("ids published=%q delivered=%q", published.ID, delivered.ID)
	}
	if published.Timestamp == "" || published.Timestamp != delivered.Timestamp {
		t.Fatalf("timestamps published=%q delivered=%q", published.Timestamp, delivered.Timestamp)
	}
	parseTime(t, published.Timestamp)
	if delivered.Channel != "bench" || len(delivered.Messages) != 1 || delivered.Messages[0].Event != "tick" {
		t.Fatalf("delivered: %+v", delivered)
	}
	var got map[string]any
	if err := json.Unmarshal(delivered.Messages[0].Data, &got); err != nil {
		t.Fatal(err)
	}
	if got["s"] != "probe" || got["n"] != float64(7) {
		t.Fatalf("data = %#v", got)
	}
}

// TestFooStarReceivesFooBar records the Go probe result: a subscriber on foo.*
// receives a publish to foo.bar. Go forwards the channel to NATS, where * is
// one token, and the broker callback is invoked with the subscription subject,
// so the wildcard subscriber is in the local fan-out. The delivered frame keeps
// the published channel name foo.bar.
func TestFooStarReceivesFooBar(t *testing.T) {
	p := provisionTenant(t, 42012)
	sub := dialAuthed(t, p.basic)
	pub := dialAuthed(t, p.basic)

	writeJSON(t, sub, map[string]any{"action": 4, "channel": "foo.*"})
	subscribed := readUntil(t, sub, 5, 5*time.Second)
	if subscribed.Channel != "foo.*" {
		t.Fatalf("subscribed channel = %q", subscribed.Channel)
	}

	writeJSON(t, pub, map[string]any{
		"action":  8,
		"channel": "foo.bar",
		"messages": []any{
			map[string]any{"event": "wild", "data": map[string]any{"ok": true}},
		},
	})
	_ = readUntil(t, pub, 9, 5*time.Second)
	delivered := readUntil(t, sub, 10, 5*time.Second)
	if delivered.Channel != "foo.bar" {
		t.Fatalf("delivered channel = %q, want foo.bar", delivered.Channel)
	}
	if len(delivered.Messages) != 1 || delivered.Messages[0].Event != "wild" {
		t.Fatalf("delivered: %+v", delivered)
	}
}

func TestManySubscribersOneChannel(t *testing.T) {
	if os.Getenv("ENGINE") == "go" {
		t.Skip("go bug: Go returns 500 Failed to get or create channel (internal/application/service/messaging/subscription/service.go around the get-or-create error)")
	}
	p := provisionTenant(t, 42013)
	const n = 1000
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	sem := make(chan struct{}, 80)
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			conn, _, err := dialWS(p.basic, "")
			if err != nil {
				errCh <- err
				return
			}
			defer conn.Close()
			f, err := readFrameErr(conn, 10*time.Second)
			if err != nil {
				errCh <- err
				return
			}
			if f.Action != 1 {
				errCh <- fmt.Errorf("action %d, want 1", f.Action)
				return
			}
			b, _ := json.Marshal(map[string]any{"action": 4, "channel": "burst"})
			if err := conn.WriteText(b); err != nil {
				errCh <- err
				return
			}
			deadline := time.Now().Add(10 * time.Second)
			for {
				remain := time.Until(deadline)
				if remain <= 0 {
					errCh <- fmt.Errorf("timeout waiting for action 5")
					return
				}
				f, err = readFrameErr(conn, remain)
				if err != nil {
					errCh <- err
					return
				}
				if f.Action == 5 {
					if f.Channel != "burst" || f.SubscriptionID == "" {
						errCh <- fmt.Errorf("subscribed frame %+v", f)
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

func TestSubscribeThenPublishSameSocket(t *testing.T) {
	if os.Getenv("ENGINE") == "go" {
		t.Skip("go bug: Go handles each frame in a new goroutine (internal/api/websocket/handler/handler.go line 280) and can reorder")
	}
	p := provisionTenant(t, 42014)
	conn := dialAuthed(t, p.basic)
	for i := 0; i < 1000; i++ {
		ch := fmt.Sprintf("own.%d", i)
		writeJSON(t, conn, map[string]any{"action": 4, "channel": ch})
		writeJSON(t, conn, map[string]any{
			"action":  8,
			"channel": ch,
			"messages": []any{
				map[string]any{"event": "self", "data": map[string]any{"i": i}},
			},
		})
		deadline := time.Now().Add(5 * time.Second)
		saw := false
		for !saw {
			remain := time.Until(deadline)
			if remain <= 0 {
				t.Fatalf("trial %d: no action 10", i)
			}
			f := readFrame(t, conn, remain)
			if f.Action != 10 {
				continue
			}
			if f.Channel != ch || len(f.Messages) != 1 {
				t.Fatalf("trial %d: %+v", i, f)
			}
			var data map[string]any
			if err := json.Unmarshal(f.Messages[0].Data, &data); err != nil {
				t.Fatal(err)
			}
			if data["i"] != float64(i) {
				t.Fatalf("trial %d data = %#v", i, data)
			}
			saw = true
		}
	}
}

func TestSlowConsumerDisconnectsWithoutLoss(t *testing.T) {
	p := provisionTenant(t, 42015)
	const subscribers = 100
	conns := make([]*wsConn, subscribers)
	for i := 0; i < subscribers; i++ {
		conn, _, err := dialWS(p.basic, "")
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = conn
		f := readFrame(t, conn, 5*time.Second)
		if f.Action != 1 {
			t.Fatalf("subscriber %d action %d", i, f.Action)
		}
		writeJSON(t, conn, map[string]any{"action": 4, "channel": "slow"})
		got := readUntil(t, conn, 5, 5*time.Second)
		if got.Channel != "slow" {
			t.Fatalf("subscriber %d channel %q", i, got.Channel)
		}
	}
	t.Cleanup(func() {
		for _, c := range conns {
			if c != nil {
				c.Close()
			}
		}
	})

	pub := dialAuthed(t, p.basic)
	go func() {
		for {
			if _, err := readFrameErr(pub, 30*time.Second); err != nil {
				return
			}
		}
	}()

	type tally struct {
		mu sync.Mutex
		n  map[int]struct{}
	}
	got := make([]tally, subscribers-1)
	for i := range got {
		got[i].n = map[int]struct{}{}
	}
	var readers sync.WaitGroup
	for i := 0; i < subscribers-1; i++ {
		readers.Add(1)
		go func(i int) {
			defer readers.Done()
			conn := conns[i]
			for {
				f, err := readFrameErr(conn, 30*time.Second)
				if err != nil {
					return
				}
				if f.Action != 10 || len(f.Messages) != 1 {
					continue
				}
				var data struct {
					S int `json:"s"`
				}
				if err := json.Unmarshal(f.Messages[0].Data, &data); err != nil {
					continue
				}
				got[i].mu.Lock()
				got[i].n[data.S] = struct{}{}
				got[i].mu.Unlock()
			}
		}(i)
	}

	slow := conns[subscribers-1]
	pad := strings.Repeat("x", 64*1024)
	published := 0
	disconnected := false
	var problems []string
	deadline := time.Now().Add(20 * time.Second)
	for seq := 1; time.Now().Before(deadline) && seq <= 800; seq++ {
		b, err := json.Marshal(map[string]any{
			"action":  8,
			"channel": "slow",
			"messages": []any{
				map[string]any{"event": "m", "data": map[string]any{"s": seq, "pad": pad}},
			},
		})
		if err != nil {
			problems = append(problems, err.Error())
			break
		}
		if err := pub.WriteText(b); err != nil {
			problems = append(problems, "publisher write: "+err.Error())
			break
		}
		published = seq
		err = slow.WritePing(time.Now().Add(50 * time.Millisecond))
		if err != nil && !isTimeout(err) {
			disconnected = true
			break
		}
	}
	if !disconnected {
		// Observed on Go: the socket stays open. Close unregisters the connection
		// and drops outbound messages, but it does not close the websocket, so
		// the peer never sees a disconnect and the other subscribers do not
		// observe a clean end of the publish loop.
		if os.Getenv("ENGINE") == "go" {
			t.Skip("go bug: slow consumer socket stayed connected; Close unregisters the connection but does not close the websocket")
		}
		problems = append(problems, "slow consumer stayed connected")
	}

	waitDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(waitDeadline) && len(problems) == 0 {
		ready := true
		for i := range got {
			got[i].mu.Lock()
			n := len(got[i].n)
			got[i].mu.Unlock()
			if n < published {
				ready = false
				break
			}
		}
		if ready {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := range got {
		got[i].mu.Lock()
		missing := 0
		for seq := 1; seq <= published; seq++ {
			if _, ok := got[i].n[seq]; !ok {
				missing++
			}
		}
		n := len(got[i].n)
		got[i].mu.Unlock()
		if missing != 0 || n != published {
			problems = append(problems, fmt.Sprintf("subscriber %d has %d of %d (%d missing)", i, n, published, missing))
		}
	}
	for _, c := range conns[:subscribers-1] {
		c.Close()
	}
	readers.Wait()
	if len(problems) > 0 {
		msg := strings.Join(problems, "; ")
		if os.Getenv("ENGINE") == "go" {
			t.Skip("go bug: " + msg)
		}
		t.Fatal(msg)
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
