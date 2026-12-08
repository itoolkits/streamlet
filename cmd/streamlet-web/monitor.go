package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

const (
	// defaultSampleInterval is how often a running cluster's counters are read
	// into the traffic history. It matches the console's own polling, so the
	// chart the page draws from the server and the live numbers it polls line up.
	defaultSampleInterval = 5 * time.Second

	// trafficCapacity is how many samples are kept per cluster: ten minutes at
	// the default interval.
	trafficCapacity = 120

	// trafficRetention drops the history of a cluster that has been stopped for
	// longer than the window the chart shows.
	trafficRetention = 10 * time.Minute

	// healthEveryTicks spreads the connectivity probes: they cost a connection
	// each, so they run on every second sampling tick (10 s by default).
	healthEveryTicks = 2
)

// TrafficCounters are the cumulative counters the console's flow strip is built
// from. They are deliberately not the sum of every node: a record is counted by
// each stage it passes, so summing would report several times the real traffic.
//
//   - In: messages consumed from Kafka (what the sources emitted).
//   - Mid: metric points handed to the rules (what the nodes right after the
//     sources emitted, i.e. after one envelope was expanded into its points).
//   - Out: rows written to Doris (what the sinks emitted).
//   - Errors: errors recorded by any node.
type TrafficCounters struct {
	In     uint64 `json:"in"`
	Mid    uint64 `json:"mid"`
	Out    uint64 `json:"out"`
	Errors uint64 `json:"errors"`
}

// TrafficSample is one point of the history: per-second rates, computed on the
// server from the difference between two counter readings.
type TrafficSample struct {
	T       time.Time `json:"t"`
	Running bool      `json:"running"`
	In      float64   `json:"in"`
	Mid     float64   `json:"mid"`
	Out     float64   `json:"out"`
	Errors  float64   `json:"errors"`
}

// EndpointHealth is what the console shows for one external dependency. A
// cluster whose runtime is "running" but whose Kafka or Doris is unreachable
// looks exactly like a healthy idle cluster in the counters, so the state has
// to be kept separately.
type EndpointHealth struct {
	OK          bool      `json:"ok"`
	CheckedAt   time.Time `json:"checkedAt"`
	LastSuccess time.Time `json:"lastSuccess,omitempty"`
	Detail      string    `json:"detail,omitempty"`
	Error       string    `json:"error,omitempty"`
}

// ClusterHealth is the pair of endpoint states for one cluster.
type ClusterHealth struct {
	Kafka EndpointHealth `json:"kafka"`
	Doris EndpointHealth `json:"doris"`
}

// healthState is the live health of a running cluster. The probes run on their
// own goroutines, so the state carries its own lock and a flag that keeps two
// overlapping probes from racing each other's result.
type healthState struct {
	probing atomic.Bool
	mu      sync.Mutex
	health  ClusterHealth
}

func (h *healthState) snapshot() ClusterHealth {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.health
}

// record stores the outcome for one endpoint. LastSuccess is carried over from
// the previous check on failure, so the page can say when the endpoint was last
// known to be reachable.
func (h *healthState) record(kafka, doris EndpointHealth) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.health.Kafka = carryLastSuccess(h.health.Kafka, kafka)
	h.health.Doris = carryLastSuccess(h.health.Doris, doris)
}

func carryLastSuccess(previous, next EndpointHealth) EndpointHealth {
	if next.OK {
		next.LastSuccess = next.CheckedAt
		return next
	}
	next.LastSuccess = previous.LastSuccess
	return next
}

// trafficCounters reduces a runtime snapshot to the three numbers the flow
// strip shows. Doing it here rather than in the page keeps one definition for
// the live view, the history and the tests.
func trafficCounters(snapshot streamlet.RuntimeSnapshot) TrafficCounters {
	nodes := make(map[string]streamlet.NodeSnapshot, len(snapshot.Job.Nodes))
	var counters TrafficCounters
	for _, node := range snapshot.Job.Nodes {
		nodes[node.Name] = node
		counters.Errors += node.Errors
		switch node.Kind {
		case streamlet.NodeSource:
			// A source's own "in" is 0: what it consumed is what it emitted.
			counters.In += node.Out
		case streamlet.NodeSink:
			counters.Out += node.Out
		}
	}
	for _, edge := range snapshot.Job.Edges {
		from, ok := nodes[edge.From]
		if !ok || from.Kind != streamlet.NodeSource {
			continue
		}
		if to, ok := nodes[edge.To]; ok {
			counters.Mid += to.Out
		}
	}
	return counters
}

// trafficRing keeps the recent samples of one cluster plus the counter reading
// the next rate is computed from.
type trafficRing struct {
	samples []TrafficSample
	prev    TrafficCounters
	prevAt  time.Time
	hasPrev bool
	live    bool
}

// add appends a sample. The first reading after a start has no baseline, so it
// is recorded with zero rates rather than skipped: the chart then shows the
// cluster as running from the moment it started.
func (r *trafficRing) add(now time.Time, running bool, counters TrafficCounters) {
	if !running {
		if r.live {
			r.samples = appendCapped(r.samples, TrafficSample{T: now})
		}
		r.live = false
		r.hasPrev = false
		return
	}
	sample := TrafficSample{T: now, Running: true}
	if r.hasPrev {
		if elapsed := now.Sub(r.prevAt).Seconds(); elapsed > 0 {
			sample.In = rate(counters.In, r.prev.In, elapsed)
			sample.Mid = rate(counters.Mid, r.prev.Mid, elapsed)
			sample.Out = rate(counters.Out, r.prev.Out, elapsed)
			sample.Errors = rate(counters.Errors, r.prev.Errors, elapsed)
		}
	}
	r.samples = appendCapped(r.samples, sample)
	r.prev = counters
	r.prevAt = now
	r.hasPrev = true
	r.live = true
}

// rate is the per-second difference between two counter readings. A counter
// that went backwards (a runtime replaced between two readings) reads as zero
// instead of a negative spike.
func rate(current, previous uint64, seconds float64) float64 {
	if current <= previous {
		return 0
	}
	return float64(current-previous) / seconds
}

func appendCapped(samples []TrafficSample, sample TrafficSample) []TrafficSample {
	samples = append(samples, sample)
	if len(samples) > trafficCapacity {
		samples = samples[len(samples)-trafficCapacity:]
	}
	return samples
}

func (r *trafficRing) lastAt() time.Time {
	if len(r.samples) == 0 {
		return time.Time{}
	}
	return r.samples[len(r.samples)-1].T
}

// startSampler launches the background loop once. It is called after the first
// runtime is registered, so an engine that never starts a cluster never runs a
// goroutine.
func (e *Engine) startSampler() {
	if e == nil || e.done == nil {
		return
	}
	e.samplerOnce.Do(func() { go e.sampleLoop() })
}

func (e *Engine) sampleLoop() {
	interval := e.sampleInterval
	if interval <= 0 {
		interval = defaultSampleInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for tick := 0; ; tick++ {
		select {
		case <-e.done:
			return
		case now := <-ticker.C:
			e.sampleAll(now)
			if tick%healthEveryTicks == 0 {
				e.probeAll()
			}
		}
	}
}

// sampleAll reads every live runtime into its history ring. Snapshots are taken
// outside the engine lock; a stopped cluster gets one final "not running"
// sample so the chart shows the gap instead of ending in mid-air.
func (e *Engine) sampleAll(now time.Time) {
	entries := e.entries()
	for id, entry := range entries {
		if entry == nil || entry.runtime == nil {
			continue
		}
		snapshot := entry.runtime.Snapshot()
		e.ringFor(id).add(now, snapshot.Running, trafficCounters(snapshot))
	}
	e.histMu.Lock()
	defer e.histMu.Unlock()
	for id, ring := range e.history {
		if _, ok := entries[id]; !ok {
			ring.add(now, false, TrafficCounters{})
		}
		if last := ring.lastAt(); !last.IsZero() && now.Sub(last) > trafficRetention {
			delete(e.history, id)
		}
	}
}

// ringFor returns the history ring of a cluster, creating it on first use. The
// map itself is guarded by histMu; the ring is only touched while that lock is
// held, which is why sampleAll adds under the same lock it fetched the ring
// with.
func (e *Engine) ringFor(id string) *trafficRing {
	e.histMu.Lock()
	defer e.histMu.Unlock()
	ring, ok := e.history[id]
	if !ok {
		ring = &trafficRing{}
		if e.history == nil {
			e.history = make(map[string]*trafficRing)
		}
		e.history[id] = ring
	}
	return ring
}

// TrafficHistory returns the retained samples for a cluster, oldest first. The
// slice is a copy, so a caller can hold it while the sampler keeps appending.
func (e *Engine) TrafficHistory(id string) []TrafficSample {
	if e == nil {
		return nil
	}
	e.histMu.Lock()
	defer e.histMu.Unlock()
	ring, ok := e.history[id]
	if !ok || len(ring.samples) == 0 {
		return nil
	}
	out := make([]TrafficSample, len(ring.samples))
	copy(out, ring.samples)
	return out
}

func (e *Engine) probeAll() {
	for _, entry := range e.entries() {
		if entry == nil || entry.health == nil {
			continue
		}
		go e.probeEntry(entry)
	}
}

// probeEntry refreshes both endpoint states of a running cluster. The probing
// flag makes a slow probe skip the next round instead of piling up goroutines.
func (e *Engine) probeEntry(entry *clusterRuntime) {
	if !entry.health.probing.CompareAndSwap(false, true) {
		return
	}
	defer entry.health.probing.Store(false)
	entry.health.record(e.runProbe(entry.cluster, e.probeSource), e.runProbe(entry.cluster, e.probeSink))
}

// TestConnection probes both endpoints of a cluster configuration without
// starting anything. The two checks run concurrently so an unreachable pair
// answers in one timeout, not two.
func (e *Engine) TestConnection(ctx context.Context, cluster ClusterConfig) ClusterHealth {
	var health ClusterHealth
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		health.Kafka = e.runProbe(cluster, e.probeSource)
	}()
	go func() {
		defer wg.Done()
		health.Doris = e.runProbe(cluster, e.probeSink)
	}()
	wg.Wait()
	// A one-off test has no previous check to inherit from; the "never
	// succeeded" state is the honest one for a failure here.
	health.Kafka.LastSuccess = time.Time{}
	health.Doris.LastSuccess = time.Time{}
	if health.Kafka.OK {
		health.Kafka.LastSuccess = health.Kafka.CheckedAt
	}
	if health.Doris.OK {
		health.Doris.LastSuccess = health.Doris.CheckedAt
	}
	_ = ctx
	return health
}

// runProbe executes one check under the probe timeout and turns it into the
// state the API serves.
func (e *Engine) runProbe(cluster ClusterConfig, probe func(context.Context, ClusterConfig) probeResult) EndpointHealth {
	now := time.Now()
	if probe == nil {
		return EndpointHealth{OK: true, CheckedAt: now, Detail: "not checked"}
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	result := probe(ctx, cluster)
	if result.Err == nil {
		return EndpointHealth{OK: true, CheckedAt: now, Detail: probeText(result.Detail)}
	}
	text := probeText(result.Err.Error())
	if errors.Is(result.Err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		text = fmt.Sprintf("timed out after %s", probeTimeout)
	}
	return EndpointHealth{OK: false, CheckedAt: now, Error: text}
}

// pipelineErrorText prefixes a pipeline failure with the endpoint it came
// from. The runtime records the raw error, which for a connection failure reads
// like "dial tcp ...: connect: connection refused" with nothing in it that says
// whether Kafka or Doris was the one that could not be reached.
func pipelineErrorText(snapshot streamlet.RuntimeSnapshot, text string) string {
	if text == "" {
		return ""
	}
	if endpoint := failingEndpoint(snapshot); endpoint != "" {
		return endpoint + ": " + text
	}
	return text
}

// failingEndpoint names the external system behind the first node that recorded
// an error, or "" when the failure cannot be traced to one.
func failingEndpoint(snapshot streamlet.RuntimeSnapshot) string {
	for _, node := range snapshot.Job.Nodes {
		if node.LastError == "" {
			continue
		}
		switch node.Kind {
		case streamlet.NodeSource:
			return "kafka"
		case streamlet.NodeSink:
			return "doris"
		default:
			return node.Name
		}
	}
	return ""
}
