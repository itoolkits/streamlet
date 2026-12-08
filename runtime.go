package streamlet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itoolkits/streamlet/state"
)

const (
	StatePending = "pending"
	StateRunning = "running"
	StateStopped = "stopped"
	StateFailed  = "failed"
)

var ErrRuntimeAlreadyStarted = errors.New("streamlet: runtime already started")
var ErrNoStateStore = errors.New("streamlet: no state store configured")

type RuntimeOption func(*Runtime)

func WithStateStore(store state.Store) RuntimeOption {
	return func(r *Runtime) {
		r.store = store
	}
}

func WithDistributedRouter(router DistributedRouter) RuntimeOption {
	return func(r *Runtime) {
		r.router = router
	}
}

// WithFinalCheckpoint controls the "final" checkpoint the runtime writes when a
// run ends. It is on by default. Turn it off when the run is short or the graph
// is large and the end-of-run snapshot of counters is of no use: Snapshot walks
// every node and serialises the whole thing.
func WithFinalCheckpoint(enabled bool) RuntimeOption {
	return func(r *Runtime) {
		r.finalCheckpoint = enabled
	}
}

// WithShutdownTimeout bounds how long each node's Flush/Close hook may run
// during teardown. Zero or negative keeps DefaultShutdownTimeout.
func WithShutdownTimeout(timeout time.Duration) RuntimeOption {
	return func(r *Runtime) {
		if timeout > 0 {
			r.shutdownTimeout = timeout
		}
	}
}

type Runtime struct {
	job             *Job
	store           state.Store
	router          DistributedRouter
	shutdownTimeout time.Duration
	finalCheckpoint bool

	mu         sync.RWMutex
	started    bool
	startedAt  time.Time
	finishedAt time.Time
	err        error
	ctx        context.Context
	cancel     context.CancelCauseFunc
	order      []string

	nodes       map[string]*nodeRuntime
	dispatchers map[string]*dispatcher
	sources     map[string]Source
	processors  map[string]Processor
	sinks       map[string]Sink

	// distMetrics only holds what cannot be pre-resolved: the from/to/service of an
	// inbound envelope are chosen by the peer, so Accept's keys are not known when
	// the graph is built. Outbound routing counts live on the dispatcher instead.
	distMu      sync.Mutex
	distMetrics map[distributedMetricKey]uint64

	// accepts counts Accept calls in flight so Start can rebuild the node maps
	// only after none of them is reading them any more.
	accepts atomic.Int64
	// failed is set by the first pipeline failure. A cancelled run drains what is
	// already in the inboxes; a failed one stops as soon as it can.
	failed atomic.Bool
}

type Handle struct {
	runtime *Runtime
	done    chan struct{}
}

type RuntimeSnapshot struct {
	Job         JobSnapshot                 `json:"job"`
	StartedAt   time.Time                   `json:"startedAt,omitzero"`
	FinishedAt  time.Time                   `json:"finishedAt,omitzero"`
	Running     bool                        `json:"running"`
	Error       string                      `json:"error,omitempty"`
	Distributed []DistributedMetricSnapshot `json:"distributed,omitempty"`
}

type DistributedMetricSnapshot struct {
	Job     string `json:"job"`
	From    string `json:"from,omitempty"`
	To      string `json:"to,omitempty"`
	Service string `json:"service,omitempty"`
	Action  string `json:"action"`
	Result  string `json:"result"`
	Count   uint64 `json:"count"`
}

type distributedMetricKey struct {
	job     string
	from    string
	to      string
	service string
	action  string
	result  string
}

// routeResult is one outcome of routing a record down a distributed edge. The set
// of outcomes is fixed and every edge is known when the graph is built, so the
// counter for a (target, control, result) triple can be resolved once at build
// time. The hot path is then a single atomic add instead of a process-wide mutex
// plus a six-string map key hashed on every record.
type routeResult int

const (
	routeLocalError routeResult = iota
	routeLocal
	routeRouteError
	routeFallbackError
	routeFallbackLocal
	routeLocalOwnerError
	routeLocalOwner
	routeRemoteError
	routeRemote
	routeResultCount
)

// routeResultLabels[control][result] is the string the snapshot reports. Row 1 is
// row 0 with the "control_" prefix the old call sites concatenated per record.
var routeResultLabels = buildRouteResultLabels()

func buildRouteResultLabels() [2][routeResultCount]string {
	labels := [2][routeResultCount]string{0: {
		routeLocalError:      "local_error",
		routeLocal:           "local",
		routeRouteError:      "route_error",
		routeFallbackError:   "fallback_error",
		routeFallbackLocal:   "fallback_local",
		routeLocalOwnerError: "local_owner_error",
		routeLocalOwner:      "local_owner",
		routeRemoteError:     "remote_error",
		routeRemote:          "remote",
	}}
	for i, name := range labels[0] {
		labels[1][i] = "control_" + name
	}
	return labels
}

// routeCounters are the counts of one distributed edge, split by whether the
// record was a control record.
type routeCounters [2][routeResultCount]atomic.Uint64

func controlIndex(control bool) int {
	if control {
		return 1
	}
	return 0
}

type routedRecord struct {
	record     Record
	controlSeq uint64
	// channel is the index of the incoming edge the record arrived on, or -1 for
	// one accepted from a peer. Only watermarks are aligned by it.
	channel int32
	// channelEnd marks the last item of one incoming edge: its upstream closed
	// its output. A shard sees it after every record that edge sent, which is
	// what makes it safe to take the edge out of the watermark alignment — a
	// flag set by the upstream itself would be seen before the watermarks still
	// queued behind it.
	channelEnd bool
}

type nodeShard struct {
	inbox chan routedRecord
	in    atomic.Uint64
	out   atomic.Uint64
	depth atomic.Int64
}

type controlArrival struct {
	record Record
	seen   int
	// forward is the watermark decision taken when the first shard saw the
	// record, so every shard of the node agrees on it.
	forward bool
}

type nodeRuntime struct {
	node          Node
	state         atomic.Int32
	pendingInputs atomic.Int32
	in            atomic.Uint64
	out           atomic.Uint64
	errors        atomic.Uint64
	depth         atomic.Int64
	lastErr       atomic.Value
	shards        []nodeShard
	closed        atomic.Bool
	inFlightSends atomic.Int64
	controlSeq    atomic.Uint64
	controlMu     sync.Mutex
	controls      map[uint64]*controlArrival

	// Watermark alignment: the node's watermark is the minimum over its input
	// channels, never below what was already forwarded. wmSeen/wmHas are guarded
	// by wmMu; wmDone is atomic because every shard writes the flag of the edge
	// it just finished reading.
	wmMu   sync.Mutex
	wmSeen []int64
	wmHas  []bool
	wmLast int64
	wmDone []atomic.Bool
	// drained counts the shards that have read their inbox to the end.
	drained atomic.Int32
}

type dispatcher struct {
	mode    EdgeMode
	hashKey string
	service string
	targets []string
	// channels[i] is the index of edge targets[i] among the incoming edges of that
	// target. Assigned in build().
	channels []int32
	// routes[i] counts the routing outcomes of targets[i]. Allocated once in
	// build(), never resized afterwards, so the send path needs no lock to reach it.
	routes []*routeCounters
	next   atomic.Uint64
}

func NewRuntime(job *Job, opts ...RuntimeOption) *Runtime {
	r := &Runtime{job: job, shutdownTimeout: DefaultShutdownTimeout, finalCheckpoint: true, distMetrics: make(map[distributedMetricKey]uint64)}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

func (r *Runtime) Start(ctx context.Context) (*Handle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r.job == nil {
		return nil, errors.New("streamlet: job is required")
	}
	if err := r.job.Validate(); err != nil {
		return nil, err
	}

	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return nil, ErrRuntimeAlreadyStarted
	}
	r.startedAt = time.Now()
	r.finishedAt = time.Time{}
	r.err = nil
	r.ctx = ctx
	r.mu.Unlock()

	// An Accept that already passed its started check may still be inside send,
	// reading the maps build() is about to rewrite. started is false now, so no
	// new Accept gets that far; wait for the ones already in flight.
	r.waitAcceptsDrained()

	if err := r.build(); err != nil {
		r.recordError(err)
		r.finish()
		handle := &Handle{runtime: r, done: make(chan struct{})}
		close(handle.done)
		return handle, err
	}

	runCtx, cancel := context.WithCancelCause(ctx)
	r.mu.Lock()
	r.cancel = cancel
	// started flips only after build() published the node and dispatcher maps.
	// send/emit/closeOutputs read those maps without a lock: seeing started==true
	// under r.mu is what gives them a happens-before edge with the build() writes.
	r.started = true
	r.mu.Unlock()

	handle := &Handle{runtime: r, done: make(chan struct{})}
	go r.run(runCtx, handle)
	return handle, nil
}

func (r *Runtime) Run(ctx context.Context) error {
	handle, err := r.Start(ctx)
	if err != nil {
		return err
	}
	return handle.Wait()
}

func (h *Handle) Done() <-chan struct{} {
	return h.done
}

func (h *Handle) Wait() error {
	<-h.done
	return h.runtime.Err()
}

func (h *Handle) Snapshot() RuntimeSnapshot {
	return h.runtime.Snapshot()
}

// recordAcceptMetric counts an inbound envelope. This one keeps the map: the
// labels come off the wire, so there is no build-time set to pre-resolve, and an
// RPC round trip already dwarfs a mutex.
func (r *Runtime) recordAcceptMetric(from, to, service, result string) {
	if r == nil || r.job == nil {
		return
	}
	r.distMu.Lock()
	defer r.distMu.Unlock()
	if r.distMetrics == nil {
		r.distMetrics = make(map[distributedMetricKey]uint64)
	}
	r.distMetrics[distributedMetricKey{job: r.job.Name, from: from, to: to, service: service, action: "accept", result: result}]++
}

// distributedSnapshot must be called with r.mu held for reading: it walks the
// dispatchers built by build().
func (r *Runtime) distributedSnapshot() []DistributedMetricSnapshot {
	if r == nil {
		return nil
	}
	job := ""
	if r.job != nil {
		job = r.job.Name
	}
	out := make([]DistributedMetricSnapshot, 0, len(r.distMetrics))
	r.distMu.Lock()
	for key, count := range r.distMetrics {
		out = append(out, DistributedMetricSnapshot{Job: key.job, From: key.from, To: key.to, Service: key.service, Action: key.action, Result: key.result, Count: count})
	}
	r.distMu.Unlock()
	for from, d := range r.dispatchers {
		for i, counters := range d.routes {
			for control := range counters {
				for result := range counters[control] {
					count := counters[control][result].Load()
					if count == 0 {
						continue
					}
					out = append(out, DistributedMetricSnapshot{
						Job: job, From: from, To: d.targets[i], Service: d.service,
						Action: "route", Result: routeResultLabels[control][result], Count: count,
					})
				}
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Action != out[j].Action {
			return out[i].Action < out[j].Action
		}
		if out[i].From != out[j].From {
			return out[i].From < out[j].From
		}
		if out[i].To != out[j].To {
			return out[i].To < out[j].To
		}
		if out[i].Service != out[j].Service {
			return out[i].Service < out[j].Service
		}
		return out[i].Result < out[j].Result
	})
	return out
}

// Accept delivers a record a peer routed to this runtime. The envelope carries the
// hash key of the edge it travelled on, so the target node shards the record the
// same way the sender would have.
func (r *Runtime) Accept(ctx context.Context, envelope RecordEnvelope) error {
	// Counted before the started check so Start can wait for an Accept that is
	// already inside send before it rebuilds the maps send reads.
	r.accepts.Add(1)
	defer r.accepts.Add(-1)
	if envelope.Job != "" && r.job != nil && envelope.Job != r.job.Name {
		r.recordAcceptMetric(envelope.From, envelope.To, envelope.Service, "error")
		return fmt.Errorf("streamlet: envelope job %q does not match runtime job %q", envelope.Job, r.job.Name)
	}
	if envelope.To == "" {
		r.recordAcceptMetric(envelope.From, envelope.To, envelope.Service, "error")
		return errors.New("streamlet: envelope target is required")
	}
	r.mu.RLock()
	started := r.started
	r.mu.RUnlock()
	if !started {
		r.recordAcceptMetric(envelope.From, envelope.To, envelope.Service, "error")
		return errors.New("streamlet: runtime is not running")
	}
	if err := r.send(ctx, envelope.From, envelope.To, envelope.HashKey, -1, envelope.Record); err != nil {
		r.recordAcceptMetric(envelope.From, envelope.To, envelope.Service, "error")
		return err
	}
	r.recordAcceptMetric(envelope.From, envelope.To, envelope.Service, "success")
	return nil
}

func (r *Runtime) waitAcceptsDrained() {
	for r.accepts.Load() != 0 {
		runtime.Gosched()
	}
}

func (r *Runtime) Err() error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.err
}

func (r *Runtime) Snapshot() RuntimeSnapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.job == nil {
		return RuntimeSnapshot{}
	}
	snapshot := RuntimeSnapshot{
		Job:         r.job.Snapshot(),
		StartedAt:   r.startedAt,
		FinishedAt:  r.finishedAt,
		Running:     r.started && r.finishedAt.IsZero(),
		Distributed: r.distributedSnapshot(),
	}
	if r.err != nil {
		snapshot.Error = r.err.Error()
	}
	if len(snapshot.Job.Nodes) > 0 {
		for i := range snapshot.Job.Nodes {
			name := snapshot.Job.Nodes[i].Name
			if nr, ok := r.nodes[name]; ok {
				in, out, depth := nr.counters()
				snapshot.Job.Nodes[i].In = in
				snapshot.Job.Nodes[i].Out = out
				snapshot.Job.Nodes[i].Errors = nr.errors.Load()
				snapshot.Job.Nodes[i].QueueDepth = int(depth)
				snapshot.Job.Nodes[i].State = nr.stateString()
				if v := nr.lastError(); v != "" {
					snapshot.Job.Nodes[i].LastError = v
				}
			}
		}
	}
	return snapshot
}

func (r *Runtime) Checkpoint(ctx context.Context, key string) error {
	if r == nil {
		return errors.New("streamlet: runtime is required")
	}
	if r.job == nil {
		return errors.New("streamlet: job is required")
	}
	if r.store == nil {
		return ErrNoStateStore
	}
	if key == "" {
		key = "checkpoint"
	}
	snapshot := r.Snapshot()
	// Compact JSON: the payload is written to a store and read back, never shown
	// to a person, and indenting a large snapshot is pure overhead.
	payload, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	return r.store.Save(ctx, checkpointKey(r.job.Name, key), state.Snapshot{
		Data:      payload,
		Meta:      map[string]string{"job": r.job.Name, "checkpoint": key},
		CreatedAt: time.Now(),
	})
}

func (r *Runtime) LoadCheckpoint(ctx context.Context, key string) (RuntimeSnapshot, error) {
	if r == nil {
		return RuntimeSnapshot{}, errors.New("streamlet: runtime is required")
	}
	if r.job == nil {
		return RuntimeSnapshot{}, errors.New("streamlet: job is required")
	}
	if r.store == nil {
		return RuntimeSnapshot{}, ErrNoStateStore
	}
	snapshot, ok, err := r.store.Load(ctx, checkpointKey(r.job.Name, key))
	if err != nil {
		return RuntimeSnapshot{}, err
	}
	if !ok {
		return RuntimeSnapshot{}, fmt.Errorf("checkpoint %q not found", key)
	}
	var out RuntimeSnapshot
	if err := json.Unmarshal(snapshot.Data, &out); err != nil {
		return RuntimeSnapshot{}, err
	}
	return out, nil
}

func (r *Runtime) run(ctx context.Context, handle *Handle) {
	defer close(handle.done)
	defer r.finish()

	var wg sync.WaitGroup
	var failOnce sync.Once
	fail := func(err error) {
		if err == nil {
			return
		}
		failOnce.Do(func() {
			r.failed.Store(true)
			r.recordError(err)
			r.cancelWithCause(err)
		})
	}

	order := r.snapshotOrder()
	for _, name := range order {
		node := r.nodes[name]
		switch node.node.Kind {
		case NodeSource:
			wg.Add(1)
			go func(name string, nr *nodeRuntime) {
				defer wg.Done()
				r.runSource(ctx, name, nr, fail)
				r.shutdownNode(ctx, name, nr, fail)
				r.closeOutputs(ctx, name)
			}(name, node)
		default:
			shardCount := node.node.Parallelism
			if shardCount <= 0 {
				shardCount = 1
			}
			var localWG sync.WaitGroup
			localWG.Add(shardCount)
			for shard := 0; shard < shardCount; shard++ {
				wg.Add(1)
				go func(name string, nr *nodeRuntime, shard int) {
					defer wg.Done()
					defer localWG.Done()
					r.runConsumer(ctx, name, nr, shard, fail)
				}(name, node, shard)
			}
			wg.Add(1)
			go func(name string, nr *nodeRuntime, localWG *sync.WaitGroup) {
				defer wg.Done()
				localWG.Wait()
				// Flush before closing outputs so a buffering processor can still
				// emit downstream.
				r.shutdownNode(ctx, name, nr, fail)
				r.closeOutputs(ctx, name)
			}(name, node, &localWG)
		}
	}

	wg.Wait()
	// context.Cause reports Canceled for an ordinary parent cancellation (Ctrl-C,
	// graceful shutdown). Only a cause the pipeline itself raised is a failure.
	if err := context.Cause(ctx); err != nil && !isCancellation(err) && r.Err() == nil {
		r.fail(err)
	}
	if r.store != nil && r.finalCheckpoint {
		_ = r.Checkpoint(context.Background(), "final")
	}
}

// isCancellation reports whether err is a context error. On its own it says
// nothing about the pipeline: a connector may return one from its own timeout
// while the pipeline is healthy.
func isCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// isGracefulStop reports whether err is a component reporting the cancellation of
// the pipeline context. Only then is the error not a failure: a wrapped
// context.Canceled from a connector whose own deadline expired is a real error,
// and swallowing it used to end the whole job with nil.
func isGracefulStop(ctx context.Context, err error) bool {
	return ctx.Err() != nil && isCancellation(err)
}

func (r *Runtime) build() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	plan, err := r.job.runtimePlan()
	if err != nil {
		return err
	}
	nodes := make(map[string]*nodeRuntime, len(plan.nodes))
	incoming := make(map[string]int, len(plan.nodes))
	for _, edge := range plan.edges {
		incoming[edge.To]++
	}
	// Number the edges of every target from 0, in edge order, so a sender can say
	// which of the target's inputs a record belongs to.
	edgeChannel := make([]int32, len(plan.edges))
	nextChannel := make(map[string]int32, len(plan.nodes))
	for i, edge := range plan.edges {
		edgeChannel[i] = nextChannel[edge.To]
		nextChannel[edge.To]++
	}
	for _, node := range plan.nodes {
		if node.Kind == NodeSource {
			nodes[node.Name] = &nodeRuntime{node: node, state: atomic.Int32{}}
			nodes[node.Name].state.Store(int32(0))
			nodes[node.Name].lastErr.Store("")
			continue
		}
		shardCount := node.Parallelism
		if shardCount <= 0 {
			shardCount = 1
		}
		shards := make([]nodeShard, shardCount)
		for i := range shards {
			shards[i].inbox = make(chan routedRecord, node.QueueSize)
		}
		nr := &nodeRuntime{node: node, shards: shards, controls: make(map[uint64]*controlArrival)}
		// One slot per incoming edge plus one for records accepted from peers,
		// whose edge is unknown on this side.
		channels := incoming[node.Name] + 1
		nr.wmSeen = make([]int64, channels)
		nr.wmHas = make([]bool, channels)
		nr.wmDone = make([]atomic.Bool, channels)
		nr.state.Store(int32(0))
		nr.pendingInputs.Store(int32(incoming[node.Name]))
		nr.lastErr.Store("")
		nodes[node.Name] = nr
	}
	dispatchers := make(map[string]*dispatcher)
	for i, edge := range plan.edges {
		d := dispatchers[edge.From]
		if d == nil {
			d = &dispatcher{mode: edge.Mode, hashKey: edge.HashKey, service: edge.Service}
			dispatchers[edge.From] = d
		}
		d.targets = append(d.targets, edge.To)
		d.channels = append(d.channels, edgeChannel[i])
		d.routes = append(d.routes, &routeCounters{})
	}
	r.nodes = nodes
	r.dispatchers = dispatchers
	r.sources = plan.sources
	r.processors = plan.processors
	r.sinks = plan.sinks
	r.order = plan.order
	return nil
}

func (r *Runtime) runSource(ctx context.Context, name string, nr *nodeRuntime, fail func(error)) {
	r.setState(nr, StateRunning)
	r.mu.RLock()
	source := r.sources[name]
	r.mu.RUnlock()
	err := source.Run(ctx, func(record Record) error {
		if err := r.emit(ctx, name, record); err != nil {
			return err
		}
		nr.out.Add(1)
		return nil
	})
	if err != nil && !isGracefulStop(ctx, err) {
		fail(err)
		r.failNode(nr, err)
		return
	}
	r.setState(nr, StateStopped)
}

func (r *Runtime) runConsumer(ctx context.Context, name string, nr *nodeRuntime, shard int, fail func(error)) {
	r.setState(nr, StateRunning)
	defer func() {
		if nr.state.Load() != int32(stateFailed) {
			r.setState(nr, StateStopped)
		}
	}()
	if shard < 0 || shard >= len(nr.shards) {
		return
	}

	impl := r.consumer(name)
	if impl == nil {
		return
	}
	// handle centralizes the "an error came out of the pipeline" decision so a
	// graceful cancellation does not get recorded as a node failure.
	handle := func(err error) bool {
		if err == nil {
			return true
		}
		if isGracefulStop(ctx, err) {
			return false
		}
		fail(err)
		r.failNode(nr, err)
		return false
	}
	nodeShard := &nr.shards[shard]
	inbox := nodeShard.inbox
	for {
		select {
		case <-ctx.Done():
			if r.failed.Load() {
				return
			}
			// A cancelled pipeline still owes the sink everything it accepted.
			r.drainConsumer(ctx, name, nr, nodeShard, impl, handle)
			return
		case item, ok := <-inbox:
			if !ok {
				r.endOfInput(ctx, name, nr, impl, handle)
				return
			}
			if !r.step(ctx, name, nr, nodeShard, impl, item, handle) {
				return
			}
		}
	}
}

// endOfInput passes on a watermark that was held back until the inputs finished.
// Only the last shard to read its inbox to the end does it: another shard may
// still have a watermark queued that would lower the aligned value.
func (r *Runtime) endOfInput(ctx context.Context, name string, nr *nodeRuntime, impl any, handle func(error) bool) {
	if nr.drained.Add(1) != int32(len(nr.shards)) {
		return
	}
	ts, ok := nr.releaseWatermark()
	if !ok {
		return
	}
	handle(r.consume(ctx, name, impl, Watermark(ts)))
}

// drainConsumer processes what is already in a shard inbox after the pipeline
// context was cancelled, until the inbox is closed by its upstreams or the
// shutdown timeout expires. It runs on a context detached from the cancellation:
// the records were accepted, so they must still reach the sink. Only the timeout
// drops records.
func (r *Runtime) drainConsumer(ctx context.Context, name string, nr *nodeRuntime, nodeShard *nodeShard, impl any, handle func(error) bool) {
	timeout := r.shutdownTimeout
	if timeout <= 0 {
		timeout = DefaultShutdownTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	drainCtx := context.WithoutCancel(ctx)
	for {
		select {
		case item, ok := <-nodeShard.inbox:
			if !ok {
				r.endOfInput(drainCtx, name, nr, impl, handle)
				return
			}
			if !r.step(drainCtx, name, nr, nodeShard, impl, item, handle) {
				return
			}
		case <-timer.C:
			return
		}
	}
}

// step processes one item taken from a shard inbox. It reports whether the
// consumer may keep going.
func (r *Runtime) step(ctx context.Context, name string, nr *nodeRuntime, nodeShard *nodeShard, impl any, item routedRecord, handle func(error) bool) bool {
	nodeShard.depth.Add(-1)
	if item.channelEnd {
		nr.finishChannel(item.channel)
		return true
	}
	record := item.record
	if !record.IsControl() {
		nodeShard.in.Add(1)
		if !handle(r.consume(ctx, name, impl, record)) {
			return false
		}
		nodeShard.out.Add(1)
		return true
	}
	control, ready := nr.controlReady(item)
	if !ready {
		return true
	}
	nodeShard.in.Add(1)
	if control.Kind == KindBarrier {
		if !handle(r.handleBarrier(ctx, name, control)) {
			return false
		}
	}
	// The component sees every control record: a processor is expected to pass
	// it on, a sink may flush on it. A barrier used to stop here, which left
	// every node after the first one blind to checkpoints.
	return handle(r.consume(ctx, name, impl, control))
}

func (r *Runtime) consumer(name string) any {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if sink, ok := r.sinks[name]; ok {
		return sink
	}
	if processor, ok := r.processors[name]; ok {
		return processor
	}
	return nil
}

// component resolves a node name to its implementation regardless of kind.
func (r *Runtime) component(name string) any {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if source, ok := r.sources[name]; ok {
		return source
	}
	if sink, ok := r.sinks[name]; ok {
		return sink
	}
	if processor, ok := r.processors[name]; ok {
		return processor
	}
	return nil
}

// shutdownNode runs the node's end-of-input, Flush and Close hooks exactly once,
// after its last worker has stopped and before its outputs are closed. Hook
// failures are real failures: a sink that cannot flush has lost data.
func (r *Runtime) shutdownNode(ctx context.Context, name string, nr *nodeRuntime, fail func(error)) {
	impl := r.component(name)
	if impl == nil {
		return
	}
	if err := r.flushTo(ctx, name, nr, impl); err != nil {
		err = fmt.Errorf("flush node %q: %w", name, err)
		fail(err)
		r.failNode(nr, err)
	}
	if err := flushComponent(ctx, impl, r.shutdownTimeout); err != nil {
		err = fmt.Errorf("flush node %q: %w", name, err)
		fail(err)
		r.failNode(nr, err)
	}
	if err := closeComponent(ctx, impl, r.shutdownTimeout); err != nil {
		err = fmt.Errorf("close node %q: %w", name, err)
		fail(err)
		r.failNode(nr, err)
	}
}

// flushTo lets a node that still owes output release it downstream, while its
// targets are guaranteed to still be open. It runs on a context detached from
// the pipeline so a graceful cancellation still gets the last aggregates out. A
// failed pipeline is skipped.
func (r *Runtime) flushTo(ctx context.Context, name string, nr *nodeRuntime, impl any) error {
	flusher, ok := impl.(EndOfInputFlusher)
	if !ok || r.failed.Load() {
		return nil
	}
	hookCtx, cancel := shutdownContext(ctx, r.shutdownTimeout)
	defer cancel()
	return flusher.FlushTo(hookCtx, func(record Record) error {
		if err := r.emit(hookCtx, name, record); err != nil {
			return err
		}
		nr.out.Add(1)
		return nil
	})
}

func (r *Runtime) consume(ctx context.Context, name string, impl any, record Record) error {
	switch item := impl.(type) {
	case Sink:
		return item.Consume(ctx, record)
	case Processor:
		return item.Process(ctx, record, func(out Record) error {
			return r.emit(ctx, name, out)
		})
	default:
		return nil
	}
}

func (r *Runtime) handleBarrier(ctx context.Context, _ string, record Record) error {
	if record.Meta == nil {
		return nil
	}
	if checkpoint := record.Meta["checkpoint"]; checkpoint != "" {
		return r.Checkpoint(ctx, checkpoint)
	}
	return nil
}

func (r *Runtime) emit(ctx context.Context, from string, record Record) error {
	d := r.dispatchers[from]
	if d == nil || len(d.targets) == 0 {
		return nil
	}
	if len(record.RouteTo) > 0 {
		for _, target := range record.RouteTo {
			if err := r.send(ctx, from, target, d.hashKey, d.channelOf(target), record.Clone()); err != nil {
				return err
			}
		}
		return nil
	}
	switch d.mode {
	case EdgeBroadcast:
		for i, target := range d.targets {
			if err := r.send(ctx, from, target, d.hashKey, d.channel(i), record.Clone()); err != nil {
				return err
			}
		}
		return nil
	case EdgeRoundRobin:
		idx := d.next.Add(1) - 1
		target := d.targets[int(idx%uint64(len(d.targets)))]
		return r.send(ctx, from, target, d.hashKey, d.channel(int(idx%uint64(len(d.targets)))), record)
	case EdgeHash:
		key := dispatchKey(record, d.hashKey)
		if key == "" {
			key = record.Key
		}
		if key == "" {
			key = valueKey(record.Value)
		}
		idx := hashString(key) % uint64(len(d.targets))
		return r.send(ctx, from, d.targets[int(idx)], d.hashKey, d.channel(int(idx)), record)
	case EdgeDistributedHash:
		return r.sendDistributed(ctx, from, d, record)
	case EdgeDirect:
		if record.IsControl() {
			for i, target := range d.targets {
				if err := r.send(ctx, from, target, d.hashKey, d.channel(i), record.Clone()); err != nil {
					return err
				}
			}
		}
		return nil
	default:
		if len(d.targets) != 1 {
			return fmt.Errorf("node %q has multiple targets but unsupported edge mode %q", from, d.mode)
		}
		return r.send(ctx, from, d.targets[0], d.hashKey, d.channel(0), record)
	}
}

func (r *Runtime) sendDistributed(ctx context.Context, from string, d *dispatcher, record Record) error {
	if record.IsControl() {
		for i, target := range d.targets {
			if err := r.routeDistributedTarget(ctx, from, d, i, target, record.Clone(), true); err != nil {
				return err
			}
		}
		return nil
	}
	key := dispatchKey(record, d.hashKey)
	if key == "" {
		key = record.Key
	}
	if key == "" {
		key = valueKey(record.Value)
	}
	idx := int(hashString(key) % uint64(len(d.targets)))
	return r.routeDistributedTarget(ctx, from, d, idx, d.targets[idx], record, false)
}

// routeDistributedTarget sends one record to one target and counts the outcome.
// The counter is reached through the dispatcher's pre-resolved table, so the hot
// path neither locks nor builds a map key.
func (r *Runtime) routeDistributedTarget(ctx context.Context, from string, d *dispatcher, idx int, target string, record Record, control bool) error {
	count := d.count(idx, control)
	if r.router == nil {
		if err := r.send(ctx, from, target, d.hashKey, d.channel(idx), record); err != nil {
			count(routeLocalError)
			return err
		}
		count(routeLocal)
		return nil
	}
	instance, ok, err := r.router.Route(ctx, DistributedRouteRequest{
		Job:     r.job.Name,
		From:    from,
		To:      target,
		Service: d.service,
		HashKey: d.hashKey,
		Record:  record,
	})
	if err != nil {
		count(routeRouteError)
		return err
	}
	if !ok {
		if err := r.send(ctx, from, target, d.hashKey, d.channel(idx), record); err != nil {
			count(routeFallbackError)
			return err
		}
		count(routeFallbackLocal)
		return nil
	}
	if r.router.IsLocal(instance) {
		if err := r.send(ctx, from, target, d.hashKey, d.channel(idx), record); err != nil {
			count(routeLocalOwnerError)
			return err
		}
		count(routeLocalOwner)
		return nil
	}
	if err := r.router.Send(ctx, instance, RecordEnvelope{Job: r.job.Name, From: from, To: target, Service: d.service, HashKey: d.hashKey, Record: record.Clone()}); err != nil {
		count(routeRemoteError)
		return err
	}
	count(routeRemote)
	return nil
}

// channel returns the input index of targets[idx] on the target node, or -1 when
// the dispatcher was not built by build().
func (d *dispatcher) channel(idx int) int32 {
	if idx < 0 || idx >= len(d.channels) {
		return -1
	}
	return d.channels[idx]
}

// channelOf is channel for a target named by a RouteTo record.
func (d *dispatcher) channelOf(target string) int32 {
	for i, candidate := range d.targets {
		if candidate == target {
			return d.channel(i)
		}
	}
	return -1
}

// count returns the increment for one target of this dispatcher. A dispatcher
// built before routes existed (or a hand-built one in a test) counts nothing
// rather than panicking on a short slice.
func (d *dispatcher) count(idx int, control bool) func(routeResult) {
	if idx < 0 || idx >= len(d.routes) {
		return func(routeResult) {}
	}
	counters := &d.routes[idx][controlIndex(control)]
	return func(result routeResult) { counters[result].Add(1) }
}

// send delivers one record to one node. hashKey is the hash key of the edge the
// record travels on: locally it comes from the dispatcher's edge options, for an
// inbound envelope it comes from the envelope. Both must agree, or the same key
// lands on different shards depending on who sent it.
func (r *Runtime) send(ctx context.Context, from string, to string, hashKey string, channel int32, record Record) error {
	target := r.nodes[to]
	if target == nil {
		return fmt.Errorf("streamlet: target %q not found", to)
	}
	if len(target.shards) == 0 {
		return fmt.Errorf("streamlet: target %q cannot receive records", to)
	}
	if !target.beginSend() {
		return fmt.Errorf("streamlet: target %q is closed", to)
	}
	defer target.endSend()
	if record.IsControl() {
		seq := target.controlSeq.Add(1)
		for i := range target.shards {
			if err := target.sendToShard(ctx, i, routedRecord{record: record.Clone(), controlSeq: seq, channel: channel}); err != nil {
				return err
			}
		}
		return nil
	}
	shard := target.pickShard(hashKey, record)
	return target.sendToShard(ctx, shard, routedRecord{record: record, channel: channel})
}

func (r *Runtime) closeOutputs(ctx context.Context, from string) {
	_ = r.closeSingleOutput(ctx, from)
}

func (r *Runtime) closeSingleOutput(ctx context.Context, from string) error {
	d := r.dispatchers[from]
	if d == nil {
		return nil
	}
	for i, target := range d.targets {
		nr := r.nodes[target]
		if nr == nil || len(nr.shards) == 0 {
			continue
		}
		r.endChannel(ctx, nr, d.channel(i))
		if nr.pendingInputs.Add(-1) == 0 {
			if nr.closed.CompareAndSwap(false, true) {
				nr.waitSendsDrained()
				for j := range nr.shards {
					close(nr.shards[j].inbox)
				}
			}
		}
	}
	return nil
}

func (nr *nodeRuntime) counters() (uint64, uint64, int64) {
	in := nr.in.Load()
	out := nr.out.Load()
	depth := nr.depth.Load()
	for i := range nr.shards {
		shard := &nr.shards[i]
		in += shard.in.Load()
		out += shard.out.Load()
		depth += shard.depth.Load()
	}
	return in, out, depth
}

func (nr *nodeRuntime) beginSend() bool {
	if nr.closed.Load() {
		return false
	}
	nr.inFlightSends.Add(1)
	if nr.closed.Load() {
		nr.inFlightSends.Add(-1)
		return false
	}
	return true
}

func (nr *nodeRuntime) endSend() {
	nr.inFlightSends.Add(-1)
}

// waitSendsDrained waits until no send is in flight. The window is a channel
// put, so yield the processor first and only fall back to sleeping when the
// sender is somehow not making progress; time.Sleep(time.Microsecond) alone
// always costs a scheduler timeslice.
func (nr *nodeRuntime) waitSendsDrained() {
	for spins := 0; nr.inFlightSends.Load() != 0; spins++ {
		if spins < 1024 {
			runtime.Gosched()
			continue
		}
		time.Sleep(50 * time.Microsecond)
	}
}

func (nr *nodeRuntime) sendToShard(ctx context.Context, shard int, item routedRecord) error {
	if shard < 0 || shard >= len(nr.shards) {
		return fmt.Errorf("streamlet: node %q shard %d out of range", nr.node.Name, shard)
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case nr.shards[shard].inbox <- item:
		nr.shards[shard].depth.Add(1)
		return nil
	}
}

func (nr *nodeRuntime) pickShard(hashKey string, record Record) int {
	if len(nr.shards) <= 1 {
		return 0
	}
	key := dispatchKey(record, hashKey)
	if key == "" {
		key = record.Key
	}
	if key == "" {
		key = valueKey(record.Value)
	}
	return int(shardHash(key) % uint64(len(nr.shards)))
}

// controlReady aligns a control record across the shards of a node: the shards
// all receive it, and the last one to see it processes it once. It returns the
// record to process and whether it is ready. For a watermark that record is the
// node's aligned watermark, which can be older than the one that arrived: a node
// passes on the minimum over its inputs, not the latest arrival.
func (nr *nodeRuntime) controlReady(item routedRecord) (Record, bool) {
	record := item.record
	forward := true
	if record.Kind == KindWatermark {
		var ts time.Time
		ts, forward = nr.alignedWatermark(item)
		record = Watermark(ts)
	}
	if len(nr.shards) <= 1 {
		return record, forward
	}
	nr.controlMu.Lock()
	defer nr.controlMu.Unlock()
	arrival := nr.controls[item.controlSeq]
	if arrival == nil {
		// The decision is taken once, by the first shard to see the record;
		// asking again per shard would let the shards disagree.
		arrival = &controlArrival{record: record, forward: forward}
		nr.controls[item.controlSeq] = arrival
	}
	arrival.seen++
	if arrival.seen < len(nr.shards) {
		return Record{}, false
	}
	delete(nr.controls, item.controlSeq)
	return arrival.record, arrival.forward
}

// endChannel queues the end-of-edge marker of one incoming edge on every shard
// of the target, in order behind the records that edge already sent.
func (r *Runtime) endChannel(ctx context.Context, nr *nodeRuntime, channel int32) {
	marker := routedRecord{channel: channel, channelEnd: true}
	if ctx.Err() != nil {
		// The pipeline is stopping and a shard may already have given up, so
		// never block here. A marker that does not fit is dropped: the edge then
		// keeps holding its watermark until the input ends, which is the safe
		// direction — a watermark forwarded too early is not recoverable.
		for i := range nr.shards {
			select {
			case nr.shards[i].inbox <- marker:
				nr.shards[i].depth.Add(1)
			default:
			}
		}
		return
	}
	for i := range nr.shards {
		if err := nr.sendToShard(ctx, i, marker); err != nil {
			return
		}
	}
}

// finishChannel marks an input as exhausted; it no longer holds the watermark
// back. It is called by a shard when it reads that edge's end marker.
func (nr *nodeRuntime) finishChannel(channel int32) {
	if channel < 0 || int(channel) >= len(nr.wmDone) {
		return
	}
	nr.wmDone[channel].Store(true)
}

// alignedWatermark folds one watermark into the node's view of its inputs and
// reports the watermark the node should pass on, if any. The node's watermark is
// the minimum over its input channels and never goes backwards, so one source
// cannot close a window another source has not finished filling.
func (nr *nodeRuntime) alignedWatermark(item routedRecord) (time.Time, bool) {
	ts := item.record.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	if len(nr.wmSeen) == 0 {
		return ts, true
	}
	channel := int(item.channel)
	if channel < 0 || channel >= len(nr.wmSeen) {
		// A record accepted from a peer: its edge is unknown on this side, so it
		// gets the slot reserved for it.
		channel = len(nr.wmSeen) - 1
	}
	nano := ts.UnixNano()

	nr.wmMu.Lock()
	defer nr.wmMu.Unlock()
	if !nr.wmHas[channel] || nano > nr.wmSeen[channel] {
		nr.wmSeen[channel] = nano
		nr.wmHas[channel] = true
	}
	if min, ok := nr.alignedWatermarkLocked(false); ok && min > nr.wmLast {
		nr.wmLast = min
		return time.Unix(0, min), true
	}
	return time.Time{}, false
}

// alignedWatermarkLocked is the minimum over the input channels that have
// reported a watermark, and whether the node's watermark can move at all.
//
// An edge that has not reported holds the watermark back for as long as it is
// open: its event time is unknown, and forwarding another edge's watermark
// would close windows it has not finished filling. Once the edge ends — its
// shard read the end marker, so every watermark it sent has been folded in — it
// stops holding. A channel that has reported always counts, finished or not.
//
// Records accepted from a peer share one slot with no end, so a peer that has
// not reported is left out rather than stalling the local watermark for good.
//
// atEnd ignores the open edges: every input has been read to the end, so there
// is nothing left to wait for.
func (nr *nodeRuntime) alignedWatermarkLocked(atEnd bool) (int64, bool) {
	var min int64
	peer := len(nr.wmSeen) - 1
	for i := range nr.wmSeen {
		if nr.wmHas[i] {
			if min == 0 || nr.wmSeen[i] < min {
				min = nr.wmSeen[i]
			}
			continue
		}
		if atEnd || i == peer || nr.wmDone[i].Load() {
			continue
		}
		return 0, false
	}
	return min, min != 0
}

// releaseWatermark is called when a shard inbox is closed, which means every
// input of the node is finished. A watermark held back by an input that ended
// without ever reporting one is released now; there is nothing left to wait for.
// Exactly one shard gets the release.
func (nr *nodeRuntime) releaseWatermark() (time.Time, bool) {
	if len(nr.wmSeen) == 0 {
		return time.Time{}, false
	}
	nr.wmMu.Lock()
	defer nr.wmMu.Unlock()
	min, ok := nr.alignedWatermarkLocked(true)
	if !ok || min <= nr.wmLast {
		return time.Time{}, false
	}
	nr.wmLast = min
	return time.Unix(0, min), true
}

func (r *Runtime) finish() {
	r.mu.Lock()
	r.finishedAt = time.Now()
	r.started = false
	r.mu.Unlock()
}

func (r *Runtime) recordError(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	if r.err == nil {
		r.err = err
	}
	r.mu.Unlock()
}

func (r *Runtime) fail(err error) {
	if err == nil {
		return
	}
	r.recordError(err)
	r.cancelWithCause(err)
}

func (r *Runtime) cancelWithCause(err error) {
	r.mu.RLock()
	cancel := r.cancel
	r.mu.RUnlock()
	if cancel != nil {
		cancel(err)
	}
}

func (r *Runtime) failNode(nr *nodeRuntime, err error) {
	nr.errors.Add(1)
	nr.lastErr.Store(err.Error())
	r.setState(nr, StateFailed)
}

func (r *Runtime) setState(nr *nodeRuntime, state string) {
	switch state {
	case StatePending:
		nr.state.Store(0)
	case StateRunning:
		nr.state.Store(1)
	case StateStopped:
		nr.state.Store(2)
	case StateFailed:
		nr.state.Store(3)
	}
}

func (r *Runtime) snapshotOrder() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, len(r.order))
	copy(out, r.order)
	return out
}

func (nr *nodeRuntime) stateString() string {
	switch nr.state.Load() {
	case 1:
		return StateRunning
	case 2:
		return StateStopped
	case 3:
		return StateFailed
	default:
		return StatePending
	}
}

func (nr *nodeRuntime) lastError() string {
	if v := nr.lastErr.Load(); v != nil {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func checkpointKey(job, checkpoint string) string {
	return fmt.Sprintf("%s/%s", job, checkpoint)
}

func dispatchKey(record Record, field string) string {
	if field == "" {
		return record.Key
	}
	if field == "key" {
		return record.Key
	}
	if record.Meta != nil {
		if value := record.Meta[field]; value != "" {
			return value
		}
	}
	return record.Key
}

// hashString is FNV-1a spelled out. hash/fnv hands back a hash.Hash64 behind an
// interface and takes a []byte, so hashing a string through it allocates twice —
// once for the copy, once for the escaping hasher — on a path that runs for every
// record on every hash edge.
func hashString(value string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	hash := uint64(offset64)
	for i := range len(value) {
		hash ^= uint64(value[i])
		hash *= prime64
	}
	return hash
}

// shardHash derives the shard index hash from the FNV-1a hash of a key. A hash
// edge picks its target with hashString(key) % len(targets); the shard used to be
// picked with the very same value, so with one target per shard a key could only
// ever land on the one shard whose index matched its target and the other shards
// sat idle. The finalizer (the fmix64 step of MurmurHash3) makes the two
// reductions independent while keeping the placement deterministic, so a
// receiving runtime still shards a remote record exactly like the sender would.
// hashString itself is untouched: it decides the target and must not drift.
func shardHash(key string) uint64 {
	h := hashString(key)
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}

// valueKey is the last resort for a record with no key and no hash field: hash
// something derived from the value so equal values still route together. The
// common scalar types are formatted without reflection; anything else falls back
// to fmt, which at least keeps the old behaviour for exotic values.
func valueKey(value any) string {
	switch v := value.(type) {
	case nil:
		return "<nil>"
	case string:
		return v
	case []byte:
		return string(v)
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case int32:
		return strconv.FormatInt(int64(v), 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	case bool:
		return strconv.FormatBool(v)
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64)
	default:
		return fmt.Sprintf("%v", v)
	}
}

const stateFailed = 3
