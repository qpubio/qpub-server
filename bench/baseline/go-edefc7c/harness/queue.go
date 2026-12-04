package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type queueConfig struct {
	Jobs        int    `json:"jobs"`
	WarmupJobs  int    `json:"warmup_jobs"`
	Concurrency int    `json:"concurrency"`
	BatchSize   int    `json:"batch_size"`
	PayloadB    int    `json:"payload_bytes"`
	Queue       string `json:"queue"`
	TenantID    int    `json:"tenant_id"`
}

type opStats struct {
	Requests int64            `json:"requests"`
	OK       int64            `json:"ok"`
	Errors   map[string]int64 `json:"errors"`
	PerSec   float64          `json:"ok_per_s"`
	Latency  Dist             `json:"latency"`
}

type queueResult struct {
	Scenario        string             `json:"scenario"`
	Kind            string             `json:"kind"`
	StartedAt       time.Time          `json:"started_at"`
	Config          queueConfig        `json:"config"`
	Endpoints       endpoints          `json:"endpoints"`
	EnqueueSeconds  float64            `json:"enqueue_phase_s"`
	DrainSeconds    float64            `json:"drain_phase_s"`
	Enqueue         opStats            `json:"enqueue"`
	Pull            opStats            `json:"pull"`
	Ack             opStats            `json:"ack"`
	EmptyPulls      int64              `json:"empty_pulls"`
	JobsAcked       int64              `json:"jobs_acked"`
	JobsPerSec      float64            `json:"drain_jobs_per_s"`
	DuplicatePulls  int64              `json:"duplicate_pulls"`
	UnpulledJobs    int64              `json:"unpulled_jobs"`
	CPUEnqueue      map[string]float64 `json:"cpu_cores_enqueue"`
	CPUDrain        map[string]float64 `json:"cpu_cores_drain"`
	PGEnqueue       map[string]float64 `json:"postgres_enqueue,omitempty"`
	PGDrain         map[string]float64 `json:"postgres_drain,omitempty"`
	ServerStats     json.RawMessage    `json:"server_stats"`
	ServerJobCounts *jobCounts         `json:"server_job_counts,omitempty"`
	Complete        bool               `json:"complete"`
}

type jobCounts struct {
	Pending   int64 `json:"pending"`
	Scheduled int64 `json:"scheduled"`
	Running   int64 `json:"running"`
	Completed int64 `json:"completed"`
	Failed    int64 `json:"failed"`
	Cancelled int64 `json:"cancelled"`
	DLQ       int64 `json:"dlq"`
}

type queueClient struct {
	base string
	auth map[string]string
	http *http.Client
}

type pulledJob struct {
	ID string `json:"id"`
}

func (q *queueClient) enqueue(i int, pad string) (string, int, error) {
	var resp struct {
		JobID string `json:"job_id"`
	}
	code, err := doJSON(q.http, "POST", q.base+"/jobs", q.auth, map[string]any{"payload": map[string]any{"i": i, "p": pad}}, &resp)
	if err == nil && resp.JobID == "" {
		err = fmt.Errorf("enqueue response without job_id")
	}
	return resp.JobID, code, err
}

func (q *queueClient) pull(worker string, batch int) ([]pulledJob, int, error) {
	var resp struct {
		Jobs []pulledJob `json:"jobs"`
	}
	code, err := doJSON(q.http, "POST", q.base+"/pull", q.auth, map[string]any{"worker_id": worker, "batch_size": batch, "wait": "0s"}, &resp)
	return resp.Jobs, code, err
}

func (q *queueClient) ack(worker, jobID string) (int, error) {
	return doJSON(q.http, "POST", q.base+"/jobs/"+jobID+"/ack", q.auth, map[string]any{"worker_id": worker}, nil)
}

func (q *queueClient) jobCounts(ep endpoints, tenantID, queue string) (jobCounts, error) {
	var counts jobCounts
	hdr := map[string]string{"Authorization": "Bearer " + ep.ControlToken}
	url := ep.Control + "/control/v1/tenants/" + tenantID + "/queues/" + queue + "/jobs/counts"
	_, err := doJSON(q.http, "GET", url, hdr, nil, &counts)
	return counts, err
}

// recorder collects one operation's latencies and outcomes from many workers.
type recorder struct {
	mu      sync.Mutex
	samples []int64
	stats   opStats
}

func newRecorder() *recorder { return &recorder{stats: opStats{Errors: map[string]int64{}}} }

func (r *recorder) record(d time.Duration, code int, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stats.Requests++
	if err != nil {
		key := "transport"
		if code != 0 {
			key = "http_" + strconv.Itoa(code)
		}
		r.stats.Errors[key]++
		return
	}
	r.stats.OK++
	r.samples = append(r.samples, int64(d))
}

func (r *recorder) finish(seconds float64) opStats {
	r.stats.Latency = summarize(r.samples)
	r.stats.PerSec = round2(float64(r.stats.OK) / seconds)
	return r.stats
}

func runQueue(args []string) {
	fs := flag.NewFlagSet("queue", flag.ExitOnError)
	var cfg queueConfig
	var ep endpoints
	var scenario, out string
	fs.StringVar(&scenario, "scenario", "queue", "scenario label written to the result")
	fs.StringVar(&out, "out", "-", "result JSON path")
	fs.IntVar(&cfg.Jobs, "jobs", 20000, "jobs enqueued, then pulled and acked, in the measured phases")
	fs.IntVar(&cfg.WarmupJobs, "warmup-jobs", 1000, "jobs enqueued, pulled, and acked before measuring")
	fs.IntVar(&cfg.Concurrency, "c", 32, "concurrent clients in each phase")
	fs.IntVar(&cfg.BatchSize, "batch", 1, "pull batch_size")
	fs.IntVar(&cfg.PayloadB, "payload", 64, "padding bytes in each job payload")
	fs.StringVar(&cfg.Queue, "queue", "bench", "queue name")
	fs.IntVar(&cfg.TenantID, "tenant", 1001, "tenant id to provision")
	fs.StringVar(&ep.Control, "control", "http://127.0.0.1:8091", "control API base URL")
	fs.StringVar(&ep.REST, "rest", "http://127.0.0.1:8111", "REST API base URL")
	fs.StringVar(&ep.ControlToken, "control-token", "bench-control-token", "control API token")
	fs.Parse(args)

	tn, err := provision(ep, cfg.TenantID)
	if err != nil {
		fatal(err)
	}
	transport := &http.Transport{MaxIdleConns: 4 * cfg.Concurrency, MaxIdleConnsPerHost: 4 * cfg.Concurrency, IdleConnTimeout: time.Minute}
	q := &queueClient{
		base: ep.REST + "/v1/queue/" + cfg.Queue,
		auth: map[string]string{"Authorization": tn.basicAuth()},
		http: &http.Client{Timeout: 30 * time.Second, Transport: transport},
	}
	if _, err := doJSON(q.http, "PUT", q.base, q.auth, map[string]any{}, nil); err != nil {
		fatal(err)
	}
	pad := strings.Repeat("x", cfg.PayloadB)
	res := queueResult{Scenario: scenario, Kind: "queue", StartedAt: time.Now().UTC(), Config: cfg, Endpoints: ep}

	enqueuePhase := func(total int, rec *recorder) []string {
		ids := make([]string, total)
		var next atomic.Int64
		var wg sync.WaitGroup
		for range cfg.Concurrency {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					i := int(next.Add(1)) - 1
					if i >= total {
						return
					}
					t := time.Now()
					id, code, err := q.enqueue(i, pad)
					rec.record(time.Since(t), code, err)
					ids[i] = id
				}
			}()
		}
		wg.Wait()
		return ids
	}

	drainPhase := func(ids []string, pullRec, ackRec *recorder) (acked, empty, dups int64, pulled map[string]bool) {
		want := int64(0)
		for _, id := range ids {
			if id != "" {
				want++
			}
		}
		var mu sync.Mutex
		pulled = map[string]bool{}
		var ackedN, emptyN, dupN atomic.Int64
		var lastProgress atomic.Int64
		lastProgress.Store(time.Now().UnixNano())
		var wg sync.WaitGroup
		for w := range cfg.Concurrency {
			wg.Add(1)
			go func(worker string) {
				defer wg.Done()
				for ackedN.Load() < want && time.Since(time.Unix(0, lastProgress.Load())) < 10*time.Second {
					t := time.Now()
					jobs, code, err := q.pull(worker, cfg.BatchSize)
					if err == nil && len(jobs) == 0 {
						emptyN.Add(1)
						continue
					}
					pullRec.record(time.Since(t), code, err)
					for _, j := range jobs {
						mu.Lock()
						if pulled[j.ID] {
							dupN.Add(1)
						}
						pulled[j.ID] = true
						mu.Unlock()
						t := time.Now()
						code, err := q.ack(worker, j.ID)
						ackRec.record(time.Since(t), code, err)
						if err == nil {
							ackedN.Add(1)
							lastProgress.Store(time.Now().UnixNano())
						}
					}
				}
			}("w" + strconv.Itoa(w))
		}
		wg.Wait()
		return ackedN.Load(), emptyN.Load(), dupN.Load(), pulled
	}

	warmIDs := enqueuePhase(cfg.WarmupJobs, newRecorder())
	drainPhase(warmIDs, newRecorder(), newRecorder())

	enqRec := newRecorder()
	cpuA, pgA := takeCPU(), pgCounters()
	t := time.Now()
	ids := enqueuePhase(cfg.Jobs, enqRec)
	res.EnqueueSeconds = round2(time.Since(t).Seconds())
	cpuB, pgB := takeCPU(), pgCounters()
	res.CPUEnqueue = coresUsed(cpuA, cpuB)
	res.PGEnqueue = pgDelta(pgA, pgB, res.EnqueueSeconds)
	res.Enqueue = enqRec.finish(res.EnqueueSeconds)

	pullRec, ackRec := newRecorder(), newRecorder()
	cpuA, pgA = takeCPU(), pgCounters()
	t = time.Now()
	acked, empty, dups, pulled := drainPhase(ids, pullRec, ackRec)
	res.DrainSeconds = round2(time.Since(t).Seconds())
	cpuB, pgB = takeCPU(), pgCounters()
	res.CPUDrain = coresUsed(cpuA, cpuB)
	res.PGDrain = pgDelta(pgA, pgB, res.DrainSeconds)
	res.Pull = pullRec.finish(res.DrainSeconds)
	res.Ack = ackRec.finish(res.DrainSeconds)
	res.JobsAcked, res.EmptyPulls, res.DuplicatePulls = acked, empty, dups
	res.JobsPerSec = round2(float64(acked) / res.DrainSeconds)
	for _, id := range ids {
		if id != "" && !pulled[id] {
			res.UnpulledJobs++
		}
	}
	time.Sleep(700 * time.Millisecond)
	res.ServerStats = serverStats(ep, tn)
	counts, countsErr := q.jobCounts(ep, tn.ID, cfg.Queue)
	if countsErr != nil {
		fmt.Fprintf(os.Stderr, "job counts: %v\n", countsErr)
	} else {
		res.ServerJobCounts = &counts
	}

	errs := int64(0)
	for _, s := range []opStats{res.Enqueue, res.Pull, res.Ack} {
		for _, v := range s.Errors {
			errs += v
		}
	}
	res.Complete = countsErr == nil && errs == 0 && res.Enqueue.OK == int64(cfg.Jobs) && acked == int64(cfg.Jobs) && dups == 0 && res.UnpulledJobs == 0
	writeJSON(out, res)
	fmt.Printf("%s: enqueue %.0f/s p99 %.2fms | drain %.0f jobs/s, pull p99 %.2fms, ack p99 %.2fms | empty pulls %d, errors %d, complete=%v\n",
		scenario, res.Enqueue.PerSec, res.Enqueue.Latency.P99Ms, res.JobsPerSec, res.Pull.Latency.P99Ms, res.Ack.Latency.P99Ms,
		res.EmptyPulls, errs, res.Complete)
}
