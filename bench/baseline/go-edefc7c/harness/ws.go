package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type wsConfig struct {
	Subscribers int     `json:"subscribers"`
	Mode        string  `json:"mode"`
	RatePerSec  float64 `json:"rate_per_s,omitempty"`
	Window      int     `json:"window,omitempty"`
	Warmup      string  `json:"warmup"`
	Duration    string  `json:"duration"`
	Drain       string  `json:"drain"`
	Settle      string  `json:"settle"`
	PayloadB    int     `json:"payload_bytes"`
	Channel     string  `json:"channel"`
	TenantID    int     `json:"tenant_id"`
}

type wsResult struct {
	Scenario           string             `json:"scenario"`
	Kind               string             `json:"kind"`
	StartedAt          time.Time          `json:"started_at"`
	Config             wsConfig           `json:"config"`
	Endpoints          endpoints          `json:"endpoints"`
	ConnectSeconds     float64            `json:"connect_s"`
	SubscribeRetries   int64              `json:"subscribe_retries"`
	WindowSeconds      float64            `json:"window_s"`
	PublishedTotal     int64              `json:"published_total"`
	PublishedInWindow  int64              `json:"published_in_window"`
	PublishesPerSec    float64            `json:"publishes_per_s"`
	DeliveriesPerSec   float64            `json:"deliveries_per_s"`
	ExpectedDeliveries int64              `json:"expected_deliveries"`
	Deliveries         int64              `json:"deliveries"`
	Lost               int64              `json:"lost"`
	Duplicates         int64              `json:"duplicates"`
	PublisherAcks      int64              `json:"publisher_acks"`
	Errors             map[string]int64   `json:"errors"`
	WindowStalls       int64              `json:"window_stalls"`
	PublisherLag       *Dist              `json:"publisher_lag,omitempty"`
	Latency            Dist               `json:"latency"`
	CPUCores           map[string]float64 `json:"cpu_cores"`
	ServerStats        json.RawMessage    `json:"server_stats"`
	Complete           bool               `json:"complete"`
}

type subscriber struct {
	conn    *websocket.Conn
	samples []int64
	errFrm  int64
	readErr error
}

type wsFrame struct {
	Action   int `json:"action"`
	Messages []struct {
		Data struct {
			S int64  `json:"s"`
			T string `json:"t"`
		} `json:"data"`
	} `json:"messages"`
}

func runWS(args []string) {
	fs := flag.NewFlagSet("ws", flag.ExitOnError)
	var cfg wsConfig
	var ep endpoints
	var scenario, out string
	fs.StringVar(&scenario, "scenario", "ws", "scenario label written to the result")
	fs.StringVar(&out, "out", "-", "result JSON path")
	fs.IntVar(&cfg.Subscribers, "subs", 100, "subscriber connections on one channel")
	fs.StringVar(&cfg.Mode, "mode", "rate", "rate: open loop at -rate publishes/s; window: closed loop with -window publishes awaiting full delivery")
	fs.Float64Var(&cfg.RatePerSec, "rate", 1000, "publishes per second (rate mode)")
	fs.IntVar(&cfg.Window, "window", 16, "max publishes not yet delivered to every subscriber (window mode)")
	fs.StringVar(&cfg.Warmup, "warmup", "5s", "unmeasured publishing before the window")
	fs.StringVar(&cfg.Duration, "duration", "30s", "measured window")
	fs.StringVar(&cfg.Drain, "drain", "5s", "max wait for in-flight deliveries after the window")
	fs.StringVar(&cfg.Settle, "settle", "2s", "idle time after the last subscribe, before publishing")
	fs.IntVar(&cfg.PayloadB, "payload", 64, "padding bytes in each message's data")
	fs.StringVar(&cfg.Channel, "channel", "bench", "channel name")
	fs.IntVar(&cfg.TenantID, "tenant", 1001, "tenant id to provision")
	fs.StringVar(&ep.Control, "control", "http://127.0.0.1:8091", "control API base URL")
	fs.StringVar(&ep.WS, "ws", "ws://127.0.0.1:8131", "WebSocket base URL")
	subWsURLs := fs.String("sub-ws", "", "comma-separated WebSocket base URLs to spread subscribers across (empty = all use -ws)")
	fs.StringVar(&ep.ControlToken, "control-token", "bench-control-token", "control API token")
	fs.Parse(args)
	warmup, duration, drain, settle := mustDur(cfg.Warmup), mustDur(cfg.Duration), mustDur(cfg.Drain), mustDur(cfg.Settle)
	if cfg.Mode != "rate" && cfg.Mode != "window" {
		fatal(fmt.Errorf("unknown -mode %q", cfg.Mode))
	}

	tn, err := provision(ep, cfg.TenantID)
	if err != nil {
		fatal(err)
	}
	res := wsResult{Scenario: scenario, Kind: "ws", StartedAt: time.Now().UTC(), Config: cfg, Endpoints: ep, Errors: map[string]int64{}}

	t0 := time.Now()
	now := func() int64 { return int64(time.Since(t0)) }
	n := cfg.Subscribers

	maxSeq := 4 << 20
	if cfg.Mode == "rate" {
		maxSeq = int(cfg.RatePerSec*(warmup+duration).Seconds()) + 1024
	}
	counts := make([]atomic.Int32, maxSeq)
	var winLo atomic.Int64
	winLo.Store(math.MaxInt64)
	completed := make(chan struct{}, cfg.Window+4096)
	var publishing atomic.Bool
	publishing.Store(true)

	dialer := websocket.Dialer{HandshakeTimeout: 15 * time.Second, ReadBufferSize: 8192, WriteBufferSize: 8192}
	hdr := http.Header{"Authorization": {tn.basicAuth()}}
	subDialBases := []string{ep.WS}
	if strings.TrimSpace(*subWsURLs) != "" {
		subDialBases = nil
		for _, u := range strings.Split(*subWsURLs, ",") {
			if u = strings.TrimSpace(u); u != "" {
				subDialBases = append(subDialBases, u)
			}
		}
		if len(subDialBases) == 0 {
			subDialBases = []string{ep.WS}
		}
	}
	dialBase := func(wsBase string) (*websocket.Conn, error) {
		c, _, err := dialer.Dial(wsBase+"/v1", hdr)
		if err != nil {
			return nil, err
		}
		if err := awaitAction(c, 1); err != nil {
			c.Close()
			return nil, fmt.Errorf("connected frame: %w", err)
		}
		return c, nil
	}
	dial := func() (*websocket.Conn, error) {
		return dialBase(ep.WS)
	}

	subs := make([]*subscriber, n)
	var subscribeRetries atomic.Int64
	subscribe := func(i int) error {
		c, err := dialBase(subDialBases[i%len(subDialBases)])
		if err != nil {
			return err
		}
		for attempt := 0; ; attempt++ {
			err = c.WriteMessage(websocket.TextMessage, []byte(`{"action":4,"channel":"`+cfg.Channel+`"}`))
			if err == nil {
				err = awaitAction(c, 5)
			}
			if err == nil || attempt == 3 {
				break
			}
			subscribeRetries.Add(1)
		}
		if err != nil {
			c.Close()
			return err
		}
		subs[i] = &subscriber{conn: c}
		return nil
	}

	connectStart := time.Now()
	if err := subscribe(0); err != nil {
		fatal(fmt.Errorf("subscriber 0: %w", err))
	}
	var wg sync.WaitGroup
	sem := make(chan struct{}, 50)
	var connectErr atomic.Value
	for i := 1; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := subscribe(i); err != nil {
				connectErr.Store(fmt.Errorf("subscriber %d: %w", i, err))
			}
		}(i)
	}
	wg.Wait()
	if err, _ := connectErr.Load().(error); err != nil {
		fatal(err)
	}
	pub, err := dial()
	if err != nil {
		fatal(fmt.Errorf("publisher: %w", err))
	}
	res.ConnectSeconds = round2(time.Since(connectStart).Seconds())
	res.SubscribeRetries = subscribeRetries.Load()
	time.Sleep(settle)

	var readers sync.WaitGroup
	for _, s := range subs {
		readers.Add(1)
		go func(s *subscriber) {
			defer readers.Done()
			for {
				_, msg, err := s.conn.ReadMessage()
				recv := now()
				if err != nil {
					if publishing.Load() {
						s.readErr = err
					}
					return
				}
				var f wsFrame
				if json.Unmarshal(msg, &f) != nil || f.Action != 10 {
					s.errFrm++
					continue
				}
				for _, m := range f.Messages {
					seq := m.Data.S
					sent, perr := strconv.ParseInt(m.Data.T, 10, 64)
					if perr != nil || seq < 0 || seq >= int64(maxSeq) {
						s.errFrm++
						continue
					}
					if seq >= winLo.Load() {
						s.samples = append(s.samples, recv-sent)
					}
					if counts[seq].Add(1) == int32(n) {
						select {
						case completed <- struct{}{}:
						default:
						}
					}
				}
			}
		}(s)
	}

	var acks, nacks, pubErrFrames atomic.Int64
	var pubReadErr error
	pubDone := make(chan struct{})
	go func() {
		defer close(pubDone)
		for {
			_, msg, err := pub.ReadMessage()
			if err != nil {
				if publishing.Load() {
					pubReadErr = err
				}
				return
			}
			var f struct {
				Action int `json:"action"`
			}
			json.Unmarshal(msg, &f)
			switch f.Action {
			case 9:
				acks.Add(1)
			case 8:
				nacks.Add(1)
			default:
				pubErrFrames.Add(1)
			}
		}
	}()

	pad := strings.Repeat("x", cfg.PayloadB)
	frame := func(seq int64, sent int64) []byte {
		b := make([]byte, 0, 128+len(pad))
		b = append(b, `{"action":8,"channel":"`...)
		b = append(b, cfg.Channel...)
		b = append(b, `","messages":[{"event":"t","data":{"s":`...)
		b = strconv.AppendInt(b, seq, 10)
		b = append(b, `,"t":"`...)
		b = strconv.AppendInt(b, sent, 10)
		b = append(b, `","p":"`...)
		b = append(b, pad...)
		b = append(b, `"}}]}`...)
		return b
	}

	start := time.Now()
	warmEnd := start.Add(warmup)
	end := warmEnd.Add(duration)
	var seq int64
	var inWindow bool
	var cpuA cpuSnapshot
	var lags []int64
	var stalls int64
	inflight := 0
	for {
		t := time.Now()
		if !inWindow && !t.Before(warmEnd) {
			inWindow = true
			winLo.Store(seq)
			cpuA = takeCPU()
		}
		if !t.Before(end) || seq >= int64(maxSeq) {
			break
		}
		if cfg.Mode == "rate" {
			due := start.Add(time.Duration(float64(seq) / cfg.RatePerSec * 1e9))
			if d := time.Until(due); d > 0 {
				time.Sleep(d)
			}
			if inWindow {
				lags = append(lags, int64(time.Since(due)))
			}
		} else {
			for drained := false; !drained; {
				select {
				case <-completed:
					inflight = max(inflight-1, 0)
				default:
					drained = true
				}
			}
			for inflight >= cfg.Window {
				select {
				case <-completed:
					inflight--
				case <-time.After(2 * time.Second):
					stalls++
					inflight = 0
				}
			}
		}
		if err := pub.WriteMessage(websocket.TextMessage, frame(seq, now())); err != nil {
			fatal(fmt.Errorf("publish seq %d: %w", seq, err))
		}
		seq++
		inflight++
	}
	cpuB := takeCPU()
	windowEnd := time.Now()
	lo := winLo.Load()
	if lo == math.MaxInt64 {
		lo = seq
	}

	drainEnd := time.Now().Add(drain)
	for time.Now().Before(drainEnd) {
		done := true
		for i := lo; i < seq; i++ {
			if counts[i].Load() < int32(n) {
				done = false
				break
			}
		}
		if done {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	publishing.Store(false)
	time.Sleep(700 * time.Millisecond)
	res.ServerStats = serverStats(ep, tn)

	pub.Close()
	for _, s := range subs {
		s.conn.Close()
	}
	readers.Wait()
	<-pubDone

	var all []int64
	for _, s := range subs {
		all = append(all, s.samples...)
		res.Errors["subscriber_unexpected_frames"] += s.errFrm
		if s.readErr != nil {
			res.Errors["subscriber_disconnects"]++
		}
	}
	for i := lo; i < seq; i++ {
		c := int64(counts[i].Load())
		res.Deliveries += min(c, int64(n))
		if c > int64(n) {
			res.Duplicates += c - int64(n)
		}
	}
	res.Errors["publisher_nacks"] = nacks.Load()
	res.Errors["publisher_unexpected_frames"] = pubErrFrames.Load()
	if pubReadErr != nil {
		res.Errors["publisher_disconnects"] = 1
	}
	res.PublishedTotal = seq
	res.PublishedInWindow = seq - lo
	res.WindowSeconds = round2(windowEnd.Sub(warmEnd).Seconds())
	res.ExpectedDeliveries = res.PublishedInWindow * int64(n)
	res.Lost = res.ExpectedDeliveries - res.Deliveries
	res.PublishesPerSec = round2(float64(res.PublishedInWindow) / res.WindowSeconds)
	res.DeliveriesPerSec = round2(float64(res.Deliveries) / res.WindowSeconds)
	res.PublisherAcks = acks.Load()
	res.WindowStalls = stalls
	res.Latency = summarize(all)
	if cfg.Mode == "rate" {
		d := summarize(lags)
		res.PublisherLag = &d
	}
	res.CPUCores = coresUsed(cpuA, cpuB)
	errs := int64(0)
	for _, v := range res.Errors {
		errs += v
	}
	res.Complete = res.Lost == 0 && res.Duplicates == 0 && errs == 0 && stalls == 0 && int64(res.Latency.Count) == res.ExpectedDeliveries
	writeJSON(out, res)
	fmt.Printf("%s: %d pubs in %.1fs (%.0f/s), %.0f deliveries/s, p50 %.2fms p99 %.2fms, lost %d, errors %d, complete=%v\n",
		scenario, res.PublishedInWindow, res.WindowSeconds, res.PublishesPerSec, res.DeliveriesPerSec,
		res.Latency.P50Ms, res.Latency.P99Ms, res.Lost, errs, res.Complete)
}

// awaitAction reads frames until one with the wanted action arrives. An error
// frame (11) or an echo of the request action carrying an error fails.
func awaitAction(c *websocket.Conn, want int) error {
	c.SetReadDeadline(time.Now().Add(15 * time.Second))
	defer c.SetReadDeadline(time.Time{})
	for {
		_, msg, err := c.ReadMessage()
		if err != nil {
			return err
		}
		var f struct {
			Action int             `json:"action"`
			Error  json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal(msg, &f); err != nil {
			return fmt.Errorf("bad frame %q: %w", msg, err)
		}
		if f.Action == want {
			return nil
		}
		if f.Action == 11 || len(f.Error) > 0 {
			return fmt.Errorf("server error frame: %s", msg)
		}
	}
}

func mustDur(s string) time.Duration {
	d, err := time.ParseDuration(s)
	if err != nil {
		fatal(err)
	}
	return d
}

func round2(f float64) float64 { return math.Round(f*100) / 100 }
