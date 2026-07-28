package streamlet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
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

	distMu      sync.Mutex
	distMetrics map[distributedMetricKey]uint64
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

type nodeRuntime struct {
	node          Node
	state         atomic.Int32
	pendingInputs atomic.Int32
	in            atomic.Uint64
	out           atomic.Uint64
	errors        atomic.Uint64
	depth         atomic.Int64
	lastErr       atomic.Value
	inbox         chan Record
	inboxMu       sync.RWMutex
	closed        bool
}

type dispatcher struct {
	mode    EdgeMode
	hashKey string
	service string
	targets []string
	next    atomic.Uint64
}

func NewRuntime(job *Job, opts ...RuntimeOption) *Runtime {
	r := &Runtime{job: job, shutdownTimeout: DefaultShutdownTimeout, distMetrics: make(map[distributedMetricKey]uint64)}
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
	r.started = true
	r.startedAt = time.Now()
	r.finishedAt = time.Time{}
	r.err = nil
	r.ctx = ctx
	r.mu.Unlock()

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

func (r *Runtime) recordDistributedMetric(from, to, service, action, result string) {
	if r == nil || r.job == nil {
		return
	}
	r.distMu.Lock()
	defer r.distMu.Unlock()
	if r.distMetrics == nil {
		r.distMetrics = make(map[distributedMetricKey]uint64)
	}
	r.distMetrics[distributedMetricKey{job: r.job.Name, from: from, to: to, service: service, action: action, result: result}]++
}

func (r *Runtime) distributedSnapshot() []DistributedMetricSnapshot {
	if r == nil {
		return nil
	}
	r.distMu.Lock()
	defer r.distMu.Unlock()
	out := make([]DistributedMetricSnapshot, 0, len(r.distMetrics))
	for key, count := range r.distMetrics {
		out = append(out, DistributedMetricSnapshot{Job: key.job, From: key.from, To: key.to, Service: key.service, Action: key.action, Result: key.result, Count: count})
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

func (r *Runtime) Accept(ctx context.Context, envelope RecordEnvelope) error {
	if envelope.Job != "" && r.job != nil && envelope.Job != r.job.Name {
		r.recordDistributedMetric(envelope.From, envelope.To, envelope.Service, "accept", "error")
		return fmt.Errorf("streamlet: envelope job %q does not match runtime job %q", envelope.Job, r.job.Name)
	}
	if envelope.To == "" {
		r.recordDistributedMetric(envelope.From, envelope.To, envelope.Service, "accept", "error")
		return errors.New("streamlet: envelope target is required")
	}
	r.mu.RLock()
	started := r.started
	r.mu.RUnlock()
	if !started {
		r.recordDistributedMetric(envelope.From, envelope.To, envelope.Service, "accept", "error")
		return errors.New("streamlet: runtime is not running")
	}
	if err := r.send(ctx, envelope.From, envelope.To, envelope.Record); err != nil {
		r.recordDistributedMetric(envelope.From, envelope.To, envelope.Service, "accept", "error")
		return err
	}
	r.recordDistributedMetric(envelope.From, envelope.To, envelope.Service, "accept", "success")
	return nil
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
				snapshot.Job.Nodes[i].In = nr.in.Load()
				snapshot.Job.Nodes[i].Out = nr.out.Load()
				snapshot.Job.Nodes[i].Errors = nr.errors.Load()
				snapshot.Job.Nodes[i].QueueDepth = int(nr.depth.Load())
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
	payload, err := json.MarshalIndent(snapshot, "", "  ")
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
				r.closeOutputs(name)
			}(name, node)
		default:
			var localWG sync.WaitGroup
			localWG.Add(node.node.Parallelism)
			for i := 0; i < node.node.Parallelism; i++ {
				wg.Add(1)
				go func(name string, nr *nodeRuntime) {
					defer wg.Done()
					defer localWG.Done()
					r.runConsumer(ctx, name, nr, fail)
				}(name, node)
			}
			wg.Add(1)
			go func(name string, nr *nodeRuntime, localWG *sync.WaitGroup) {
				defer wg.Done()
				localWG.Wait()
				// Flush before closing outputs so a buffering processor can still
				// emit downstream.
				r.shutdownNode(ctx, name, nr, fail)
				r.closeOutputs(name)
			}(name, node, &localWG)
		}
	}

	wg.Wait()
	// context.Cause reports Canceled for an ordinary parent cancellation (Ctrl-C,
	// graceful shutdown). Only a cause the pipeline itself raised is a failure.
	if err := context.Cause(ctx); err != nil && !isCancellation(err) && r.Err() == nil {
		r.fail(err)
	}
	if r.store != nil {
		_ = r.Checkpoint(context.Background(), "final")
	}
}

// isCancellation reports whether err is a plain context cancellation rather than
// a pipeline failure propagated through cancelWithCause.
func isCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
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
	for _, node := range plan.nodes {
		if node.Kind == NodeSource {
			nodes[node.Name] = &nodeRuntime{node: node, state: atomic.Int32{}}
			nodes[node.Name].state.Store(int32(0))
			nodes[node.Name].lastErr.Store("")
			continue
		}
		inbox := make(chan Record, node.QueueSize)
		nr := &nodeRuntime{node: node, inbox: inbox}
		nr.state.Store(int32(0))
		nr.pendingInputs.Store(int32(incoming[node.Name]))
		nr.lastErr.Store("")
		nodes[node.Name] = nr
	}
	dispatchers := make(map[string]*dispatcher)
	for _, edge := range plan.edges {
		d := dispatchers[edge.From]
		if d == nil {
			d = &dispatcher{mode: edge.Mode, hashKey: edge.HashKey, service: edge.Service}
			dispatchers[edge.From] = d
		}
		d.targets = append(d.targets, edge.To)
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
	if err != nil && !isCancellation(err) {
		fail(err)
		r.failNode(nr, err)
		return
	}
	r.setState(nr, StateStopped)
}

func (r *Runtime) runConsumer(ctx context.Context, name string, nr *nodeRuntime, fail func(error)) {
	r.setState(nr, StateRunning)
	defer func() {
		if nr.state.Load() != int32(stateFailed) {
			r.setState(nr, StateStopped)
		}
	}()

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
		if isCancellation(err) {
			return false
		}
		fail(err)
		r.failNode(nr, err)
		return false
	}
	for {
		select {
		case <-ctx.Done():
			return
		case record, ok := <-nr.inbox:
			if !ok {
				return
			}
			nr.depth.Add(-1)
			nr.in.Add(1)
			if record.Kind == KindBarrier {
				if !handle(r.handleBarrier(ctx, name, record)) {
					return
				}
				continue
			}
			if record.Kind == KindWatermark {
				if !handle(r.consume(ctx, name, impl, record)) {
					return
				}
				continue
			}
			if !handle(r.consume(ctx, name, impl, record)) {
				return
			}
			nr.out.Add(1)
		}
	}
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

// shutdownNode runs the node's Flush and Close hooks exactly once, after its
// last worker has stopped and before its outputs are closed. Hook failures are
// real failures: a sink that cannot flush has lost data.
func (r *Runtime) shutdownNode(ctx context.Context, name string, nr *nodeRuntime, fail func(error)) {
	impl := r.component(name)
	if impl == nil {
		return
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
			if err := r.send(ctx, from, target, record.Clone()); err != nil {
				return err
			}
		}
		return nil
	}
	switch d.mode {
	case EdgeBroadcast:
		for _, target := range d.targets {
			if err := r.send(ctx, from, target, record.Clone()); err != nil {
				return err
			}
		}
		return nil
	case EdgeRoundRobin:
		idx := d.next.Add(1) - 1
		target := d.targets[int(idx%uint64(len(d.targets)))]
		return r.send(ctx, from, target, record)
	case EdgeHash:
		key := dispatchKey(record, d.hashKey)
		if key == "" {
			key = record.Key
		}
		if key == "" {
			key = fmt.Sprintf("%v", record.Value)
		}
		idx := hashString(key) % uint64(len(d.targets))
		return r.send(ctx, from, d.targets[int(idx)], record)
	case EdgeDistributedHash:
		return r.sendDistributed(ctx, from, d, record)
	case EdgeDirect:
		if record.IsControl() {
			for _, target := range d.targets {
				if err := r.send(ctx, from, target, record.Clone()); err != nil {
					return err
				}
			}
		}
		return nil
	default:
		if len(d.targets) != 1 {
			return fmt.Errorf("node %q has multiple targets but unsupported edge mode %q", from, d.mode)
		}
		return r.send(ctx, from, d.targets[0], record)
	}
}

func (r *Runtime) sendDistributed(ctx context.Context, from string, d *dispatcher, record Record) error {
	if record.IsControl() {
		for _, target := range d.targets {
			if err := r.routeDistributedTarget(ctx, from, d, target, record.Clone(), "control_"); err != nil {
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
		key = fmt.Sprintf("%v", record.Value)
	}
	idx := hashString(key) % uint64(len(d.targets))
	target := d.targets[int(idx)]
	return r.routeDistributedTarget(ctx, from, d, target, record, "")
}

func (r *Runtime) routeDistributedTarget(ctx context.Context, from string, d *dispatcher, target string, record Record, metricPrefix string) error {
	if r.router == nil {
		if err := r.send(ctx, from, target, record); err != nil {
			r.recordDistributedMetric(from, target, d.service, "route", metricPrefix+"local_error")
			return err
		}
		r.recordDistributedMetric(from, target, d.service, "route", metricPrefix+"local")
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
		r.recordDistributedMetric(from, target, d.service, "route", metricPrefix+"route_error")
		return err
	}
	if !ok {
		if err := r.send(ctx, from, target, record); err != nil {
			r.recordDistributedMetric(from, target, d.service, "route", metricPrefix+"fallback_error")
			return err
		}
		r.recordDistributedMetric(from, target, d.service, "route", metricPrefix+"fallback_local")
		return nil
	}
	if r.router.IsLocal(instance) {
		if err := r.send(ctx, from, target, record); err != nil {
			r.recordDistributedMetric(from, target, d.service, "route", metricPrefix+"local_owner_error")
			return err
		}
		r.recordDistributedMetric(from, target, d.service, "route", metricPrefix+"local_owner")
		return nil
	}
	if err := r.router.Send(ctx, instance, RecordEnvelope{Job: r.job.Name, From: from, To: target, Service: d.service, Record: record.Clone()}); err != nil {
		r.recordDistributedMetric(from, target, d.service, "route", metricPrefix+"remote_error")
		return err
	}
	r.recordDistributedMetric(from, target, d.service, "route", metricPrefix+"remote")
	return nil
}

func (r *Runtime) send(ctx context.Context, _ string, to string, record Record) error {
	r.mu.RLock()
	target := r.nodes[to]
	r.mu.RUnlock()
	if target == nil {
		return fmt.Errorf("streamlet: target %q not found", to)
	}
	if target.inbox == nil {
		return fmt.Errorf("streamlet: target %q cannot receive records", to)
	}
	target.inboxMu.RLock()
	defer target.inboxMu.RUnlock()
	if target.closed {
		return fmt.Errorf("streamlet: target %q is closed", to)
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case target.inbox <- record:
		target.depth.Add(1)
		return nil
	}
}

func (r *Runtime) closeOutputs(from string) {
	_ = r.closeSingleOutput(from)
}

func (r *Runtime) closeSingleOutput(from string) error {
	d := r.dispatchers[from]
	if d == nil {
		return nil
	}
	for _, target := range d.targets {
		if nr := r.nodes[target]; nr != nil && nr.inbox != nil && nr.pendingInputs.Add(-1) == 0 {
			nr.inboxMu.Lock()
			if !nr.closed {
				nr.closed = true
				close(nr.inbox)
			}
			nr.inboxMu.Unlock()
		}
	}
	return nil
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

func hashString(value string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(value))
	return h.Sum64()
}

const stateFailed = 3
