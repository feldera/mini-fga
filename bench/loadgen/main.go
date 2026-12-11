// Command loadgen replays the benchmark's check requests against mini-fga's
// Redis index or OpenFGA at a fixed arrival rate, and reports the latency.
//
// Each line of the batches file asks whether one subject has a relation with
// each of 50 candidate objects. For Redis that is one MGET of 50 keys; for
// OpenFGA, one BatchCheck call with 50 checks.
//
// The load is open: request i is due at start + i/rate, whether or not
// earlier requests have finished. Latency is measured from the time a
// request is due, so a slow response delays the measurement of every
// request queued behind it rather than hiding it.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// batch is one line of the batches file.
type batch struct {
	User     string   `json:"user"`
	Relation string   `json:"relation"`
	Objects  []string `json:"objects"`
}

// client answers one batch; it returns how many candidates are allowed.
type client interface {
	check(b *prepared) (int, error)
}

// prepared holds a batch in the form its engine needs, built before the run.
type prepared struct {
	resp []byte // the Redis command, in RESP
	body []byte // the OpenFGA BatchCheck request
	size int
}

// readBatches loads every batch of a JSON-lines file.
//
// Arguments:
//   - path: the file.
//
// Returns the batches, in file order, or an error.
func readBatches(path string) ([]batch, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var batches []batch
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1<<20), 1<<24)
	for scanner.Scan() {
		var b batch
		if err := json.Unmarshal(scanner.Bytes(), &b); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		batches = append(batches, b)
	}
	return batches, scanner.Err()
}

// respCommand encodes a Redis command in the RESP protocol.
//
// Arguments:
//   - args: the command and its arguments.
//
// Returns the encoded command.
func respCommand(args []string) []byte {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&buf, "$%d\r\n%s\r\n", len(arg), arg)
	}
	return buf.Bytes()
}

// redisConn is one connection to Redis, used by one request at a time.
type redisConn struct {
	conn   net.Conn
	reader *bufio.Reader
}

// redisClient sends MGETs over a fixed pool of connections.
type redisClient struct {
	pool chan *redisConn
}

// newRedisClient opens `conns` connections to a Redis database.
//
// Arguments:
//   - addr: the server, host:port.
//   - db: the database number.
//   - conns: the number of connections.
//
// Returns the client, or an error.
func newRedisClient(addr string, db int, conns int) (*redisClient, error) {
	c := &redisClient{pool: make(chan *redisConn, conns)}
	for i := 0; i < conns; i++ {
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			return nil, err
		}
		rc := &redisConn{conn: conn, reader: bufio.NewReaderSize(conn, 1<<16)}
		if _, err := conn.Write(respCommand([]string{"SELECT", strconv.Itoa(db)})); err != nil {
			return nil, err
		}
		if line, err := rc.reader.ReadString('\n'); err != nil || line != "+OK\r\n" {
			return nil, fmt.Errorf("SELECT %d: %q %v", db, line, err)
		}
		c.pool <- rc
	}
	return c, nil
}

func (c *redisClient) check(b *prepared) (int, error) {
	rc := <-c.pool
	defer func() { c.pool <- rc }()
	if _, err := rc.conn.Write(b.resp); err != nil {
		return 0, err
	}
	header, err := rc.reader.ReadString('\n')
	if err != nil {
		return 0, err
	}
	if len(header) < 3 || header[0] != '*' {
		return 0, fmt.Errorf("unexpected reply %q", header)
	}
	count, err := strconv.Atoi(header[1 : len(header)-2])
	if err != nil || count != b.size {
		return 0, fmt.Errorf("expected %d values, got %q", b.size, header)
	}
	allowed := 0
	for i := 0; i < count; i++ {
		line, err := rc.reader.ReadString('\n')
		if err != nil {
			return 0, err
		}
		if line == "$-1\r\n" {
			continue
		}
		length, err := strconv.Atoi(line[1 : len(line)-2])
		if err != nil {
			return 0, fmt.Errorf("unexpected value header %q", line)
		}
		if _, err := rc.reader.Discard(length + 2); err != nil {
			return 0, err
		}
		allowed++
	}
	return allowed, nil
}

// openFgaClient sends BatchCheck calls over HTTP.
type openFgaClient struct {
	http *http.Client
	url  string
}

func (c *openFgaClient) check(b *prepared) (int, error) {
	response, err := c.http.Post(c.url, "application/json", bytes.NewReader(b.body))
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, err
	}
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("status %d: %s", response.StatusCode, body)
	}
	var reply struct {
		Result map[string]struct {
			Allowed bool            `json:"allowed"`
			Error   json.RawMessage `json:"error"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		return 0, err
	}
	if len(reply.Result) != b.size {
		return 0, fmt.Errorf("expected %d results, got %d", b.size, len(reply.Result))
	}
	allowed := 0
	for _, r := range reply.Result {
		if len(r.Error) > 0 {
			return 0, fmt.Errorf("check error: %s", r.Error)
		}
		if r.Allowed {
			allowed++
		}
	}
	return allowed, nil
}

// waitUntil returns at a given time: it sleeps until shortly before, then
// spins. time.Sleep alone wakes up to a millisecond late, and the latency of
// each request, measured from the time it was due, would include that delay.
//
// Arguments:
//   - due: the time to return at.
func waitUntil(due time.Time) {
	const spin = 2 * time.Millisecond
	if wait := time.Until(due); wait > spin {
		time.Sleep(wait - spin)
	}
	for time.Now().Before(due) {
	}
}

// prepare builds the requests of every batch for an engine.
//
// Arguments:
//   - batches: the batches.
//   - engine: "redis" or "openfga".
//   - modelID: the OpenFGA authorization model.
//
// Returns the requests, in order.
func prepare(batches []batch, engine string, modelID string) ([]prepared, error) {
	out := make([]prepared, len(batches))
	for i, b := range batches {
		out[i].size = len(b.Objects)
		switch engine {
		case "redis":
			args := []string{"MGET"}
			for _, obj := range b.Objects {
				args = append(args, obj+"#"+b.Relation+"@"+b.User)
			}
			out[i].resp = respCommand(args)
		case "openfga":
			type tupleKey struct {
				User     string `json:"user"`
				Relation string `json:"relation"`
				Object   string `json:"object"`
			}
			type item struct {
				TupleKey      tupleKey `json:"tuple_key"`
				CorrelationID string   `json:"correlation_id"`
			}
			request := struct {
				ModelID string `json:"authorization_model_id"`
				Checks  []item `json:"checks"`
			}{ModelID: modelID}
			for j, obj := range b.Objects {
				request.Checks = append(request.Checks, item{tupleKey{b.User, b.Relation, obj}, strconv.Itoa(j)})
			}
			body, err := json.Marshal(request)
			if err != nil {
				return nil, err
			}
			out[i].body = body
		default:
			return nil, fmt.Errorf("unknown engine %q", engine)
		}
	}
	return out, nil
}

// sample is the outcome of one request.
type sample struct {
	sentAt  time.Time
	latency time.Duration // from the time the request was due
	service time.Duration // from the time it was sent
	allowed int
	failed  bool
}

// result is what one run reports, in milliseconds where it is a time.
type result struct {
	Engine          string  `json:"engine"`
	OfferedRate     float64 `json:"offered_batches_per_s"`
	AchievedRate    float64 `json:"achieved_batches_per_s"`
	ChecksPerSecond float64 `json:"achieved_checks_per_s"`
	Requests        int     `json:"requests"`
	Unsent          int     `json:"unsent"`
	Errors          int     `json:"errors"`
	FirstError      string  `json:"first_error,omitempty"`
	AllowedFraction float64 `json:"allowed_fraction"`
	LatencyMs       stats   `json:"latency_ms"`
	ServiceMs       stats   `json:"service_ms"`
	Connections     int     `json:"connections"`
	DurationS       float64 `json:"duration_s"`
	WarmupS         float64 `json:"warmup_s"`
}

type stats struct {
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	P99  float64 `json:"p99"`
	P999 float64 `json:"p99_9"`
	Max  float64 `json:"max"`
	Mean float64 `json:"mean"`
}

// summarize computes the percentiles of a set of durations.
//
// Arguments:
//   - values: the durations; sorted in place.
//
// Returns the percentiles and the mean, in milliseconds.
func summarize(values []time.Duration) stats {
	if len(values) == 0 {
		return stats{}
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	at := func(q float64) float64 {
		index := int(q * float64(len(values)-1))
		return float64(values[index]) / 1e6
	}
	var sum time.Duration
	for _, v := range values {
		sum += v
	}
	return stats{
		P50: at(0.5), P90: at(0.9), P99: at(0.99), P999: at(0.999),
		Max: float64(values[len(values)-1]) / 1e6, Mean: float64(sum) / float64(len(values)) / 1e6,
	}
}

func main() {
	engine := flag.String("engine", "redis", "redis or openfga")
	batchesPath := flag.String("batches", "", "the batches file (checks/batches.jsonl)")
	rate := flag.Float64("rate", 100, "batches per second")
	duration := flag.Duration("duration", 30*time.Second, "how long to measure")
	warmup := flag.Duration("warmup", 5*time.Second, "how long to send before measuring")
	conns := flag.Int("conns", 64, "connections to the engine")
	redisAddr := flag.String("redis", "127.0.0.1:6379", "the Redis server")
	redisDB := flag.Int("redis-db", 0, "the Redis database")
	openfga := flag.String("openfga", "http://127.0.0.1:8081", "the OpenFGA HTTP API")
	storeID := flag.String("store", "", "the OpenFGA store")
	modelID := flag.String("model", "", "the OpenFGA authorization model")
	out := flag.String("out", "", "write the result here as JSON, as well as to stdout")
	flag.Parse()

	batches, err := readBatches(*batchesPath)
	if err != nil || len(batches) == 0 {
		fmt.Fprintln(os.Stderr, "reading batches:", err, len(batches))
		os.Exit(2)
	}
	requests, err := prepare(batches, *engine, *modelID)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	var c client
	switch *engine {
	case "redis":
		c, err = newRedisClient(*redisAddr, *redisDB, *conns)
	case "openfga":
		transport := &http.Transport{MaxIdleConns: *conns, MaxIdleConnsPerHost: *conns, MaxConnsPerHost: *conns}
		c = &openFgaClient{
			http: &http.Client{Transport: transport, Timeout: 60 * time.Second},
			url:  fmt.Sprintf("%s/stores/%s/batch-check", *openfga, *storeID),
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "connecting:", err)
		os.Exit(2)
	}

	total := int((*warmup + *duration).Seconds() * *rate)
	samples := make([]sample, total)
	var firstError atomic.Value
	interval := time.Duration(float64(time.Second) / *rate)
	start := time.Now()
	var wg sync.WaitGroup
	// The pool bounds the requests in flight; a request that waits for a
	// free slot is late, and its latency shows it. A saturated engine falls
	// behind the schedule: the run ends on time all the same, and the
	// requests not sent by then are counted as unsent.
	deadline := start.Add(*warmup + *duration)
	sent := total
	slots := make(chan struct{}, *conns)
	for i := 0; i < total; i++ {
		due := start.Add(time.Duration(i) * interval)
		waitUntil(due)
		if time.Now().After(deadline) {
			sent = i
			break
		}
		slots <- struct{}{}
		wg.Add(1)
		go func(i int, due time.Time) {
			defer func() { <-slots; wg.Done() }()
			sent := time.Now()
			allowed, err := c.check(&requests[i%len(requests)])
			done := time.Now()
			samples[i] = sample{
				sentAt: sent, latency: done.Sub(due), service: done.Sub(sent), allowed: allowed, failed: err != nil,
			}
			if err != nil {
				firstError.CompareAndSwap(nil, err.Error())
			}
		}(i, due)
	}
	wg.Wait()

	// The measured requests are those sent after the warmup.
	measuredFrom := start.Add(*warmup)
	var latencies, services []time.Duration
	measured, errorsSeen, allowed, candidates := 0, 0, 0, 0
	for i, s := range samples[:sent] {
		if s.sentAt.Before(measuredFrom) {
			continue
		}
		measured++
		if s.failed {
			errorsSeen++
			continue
		}
		latencies = append(latencies, s.latency)
		services = append(services, s.service)
		allowed += s.allowed
		candidates += requests[i%len(requests)].size
	}
	r := result{
		Engine:          *engine,
		OfferedRate:     *rate,
		AchievedRate:    float64(measured-errorsSeen) / duration.Seconds(),
		ChecksPerSecond: float64(candidates) / duration.Seconds(),
		Requests:        measured,
		Unsent:          total - sent,
		Errors:          errorsSeen,
		LatencyMs:       summarize(latencies),
		ServiceMs:       summarize(services),
		Connections:     *conns,
		DurationS:       duration.Seconds(),
		WarmupS:         warmup.Seconds(),
	}
	if candidates > 0 {
		r.AllowedFraction = float64(allowed) / float64(candidates)
	}
	if e := firstError.Load(); e != nil {
		r.FirstError = e.(string)
	}
	encoded, _ := json.MarshalIndent(r, "", "  ")
	fmt.Println(string(encoded))
	if *out != "" {
		if err := os.WriteFile(*out, append(encoded, '\n'), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	if errorsSeen > 0 {
		os.Exit(1)
	}
}
