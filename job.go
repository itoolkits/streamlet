package streamlet

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
)

type NodeKind string

const (
	NodeSource    NodeKind = "source"
	NodeProcessor NodeKind = "processor"
	NodeSink      NodeKind = "sink"
)

type EdgeMode string

const (
	EdgeForward    EdgeMode = "forward"
	EdgeBroadcast  EdgeMode = "broadcast"
	EdgeRoundRobin EdgeMode = "round_robin"
	EdgeHash       EdgeMode = "hash"
	EdgeDirect     EdgeMode = "direct"
)

type Node struct {
	Name        string            `json:"name"`
	Kind        NodeKind          `json:"kind"`
	Parallelism int               `json:"parallelism"`
	QueueSize   int               `json:"queueSize"`
	Labels      map[string]string `json:"labels,omitempty"`
}

type Edge struct {
	From    string   `json:"from"`
	To      string   `json:"to"`
	Mode    EdgeMode `json:"mode"`
	HashKey string   `json:"hashKey,omitempty"`
	Service string   `json:"service,omitempty"`
}

type Source interface {
	Name() string
	Run(ctx context.Context, emit func(Record) error) error
}

// Processor transforms a record. Control records (watermarks, barriers) reach
// Process as well, and a processor must pass them on to emit unless it means to
// stop time: the nodes downstream rely on them to trigger windows and to take
// checkpoints. A sink may act on the checkpoint meta of a barrier.
type Processor interface {
	Name() string
	Process(ctx context.Context, record Record, emit func(Record) error) error
}

type Sink interface {
	Name() string
	Consume(ctx context.Context, record Record) error
}

type Validator interface {
	Validate() error
}

type NodeOption func(*Node)

type EdgeOption func(*Edge)

func WithParallelism(n int) NodeOption {
	return func(node *Node) {
		if n > 0 {
			node.Parallelism = n
		}
	}
}

func WithQueueSize(n int) NodeOption {
	return func(node *Node) {
		if n > 0 {
			node.QueueSize = n
		}
	}
}

func WithLabel(key, value string) NodeOption {
	return func(node *Node) {
		if node.Labels == nil {
			node.Labels = make(map[string]string)
		}
		node.Labels[key] = value
	}
}

func WithEdgeMode(mode EdgeMode) EdgeOption {
	return func(edge *Edge) {
		edge.Mode = mode
	}
}

func WithHashKey(key string) EdgeOption {
	return func(edge *Edge) {
		edge.HashKey = key
	}
}

func WithService(service string) EdgeOption {
	return func(edge *Edge) {
		edge.Service = strings.TrimSpace(service)
	}
}

type Job struct {
	mu         sync.RWMutex
	Name       string
	nodes      map[string]*Node
	edges      []*Edge
	sources    map[string]Source
	processors map[string]Processor
	sinks      map[string]Sink
}

func NewJob(name string) *Job {
	return &Job{
		Name:       strings.TrimSpace(name),
		nodes:      make(map[string]*Node),
		sources:    make(map[string]Source),
		processors: make(map[string]Processor),
		sinks:      make(map[string]Sink),
	}
}

func (j *Job) AddSource(name string, source Source, opts ...NodeOption) *Job {
	name = strings.TrimSpace(name)
	j.addNode(name, NodeSource, opts...)
	j.mu.Lock()
	defer j.mu.Unlock()
	j.sources[name] = source
	return j
}

func (j *Job) AddProcessor(name string, processor Processor, opts ...NodeOption) *Job {
	name = strings.TrimSpace(name)
	j.addNode(name, NodeProcessor, opts...)
	j.mu.Lock()
	defer j.mu.Unlock()
	j.processors[name] = processor
	return j
}

func (j *Job) AddSink(name string, sink Sink, opts ...NodeOption) *Job {
	name = strings.TrimSpace(name)
	j.addNode(name, NodeSink, opts...)
	j.mu.Lock()
	defer j.mu.Unlock()
	j.sinks[name] = sink
	return j
}

func (j *Job) Connect(from, to string, opts ...EdgeOption) *Job {
	edge := &Edge{From: strings.TrimSpace(from), To: strings.TrimSpace(to), Mode: EdgeForward}
	for _, opt := range opts {
		opt(edge)
	}
	if edge.Mode == "" {
		edge.Mode = EdgeForward
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	j.edges = append(j.edges, edge)
	return j
}

func (j *Job) Node(name string) (*Node, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	node, ok := j.nodes[name]
	if !ok {
		return nil, false
	}
	clone := *node
	clone.Labels = cloneStringMap(node.Labels)
	return &clone, true
}

func (j *Job) Nodes() []Node {
	j.mu.RLock()
	defer j.mu.RUnlock()
	out := make([]Node, 0, len(j.nodes))
	for _, node := range j.nodes {
		clone := *node
		clone.Labels = cloneStringMap(node.Labels)
		out = append(out, clone)
	}
	sort.Slice(out, func(i, k int) bool { return out[i].Name < out[k].Name })
	return out
}

func (j *Job) Edges() []Edge {
	j.mu.RLock()
	defer j.mu.RUnlock()
	out := make([]Edge, 0, len(j.edges))
	for _, edge := range j.edges {
		clone := *edge
		clone.Mode = edgeMode(edge)
		out = append(out, clone)
	}
	return out
}

func (j *Job) Validate() error {
	j.mu.RLock()
	defer j.mu.RUnlock()

	if j.Name == "" {
		return errors.New("job name is required")
	}
	if len(j.nodes) == 0 {
		return errors.New("job has no nodes")
	}
	for name, node := range j.nodes {
		if strings.TrimSpace(name) == "" {
			return errors.New("node name is required")
		}
		if node.Parallelism <= 0 {
			return fmt.Errorf("node %q has invalid parallelism", name)
		}
		if node.QueueSize <= 0 {
			return fmt.Errorf("node %q has invalid queue size", name)
		}
	}
	for name, node := range j.nodes {
		switch node.Kind {
		case NodeSource:
			source, ok := j.sources[name]
			if !ok || source == nil {
				return fmt.Errorf("source %q missing implementation", name)
			}
			if err := validateComponent(source); err != nil {
				return fmt.Errorf("source %q invalid: %w", name, err)
			}
		case NodeProcessor:
			processor, ok := j.processors[name]
			if !ok || processor == nil {
				return fmt.Errorf("processor %q missing implementation", name)
			}
			if err := validateComponent(processor); err != nil {
				return fmt.Errorf("processor %q invalid: %w", name, err)
			}
		case NodeSink:
			sink, ok := j.sinks[name]
			if !ok || sink == nil {
				return fmt.Errorf("sink %q missing implementation", name)
			}
			if err := validateComponent(sink); err != nil {
				return fmt.Errorf("sink %q invalid: %w", name, err)
			}
		default:
			return fmt.Errorf("node %q has unknown kind %q", name, node.Kind)
		}
	}

	incoming := make(map[string]int, len(j.nodes))
	outgoing := make(map[string][]*Edge, len(j.nodes))
	for _, edge := range j.edges {
		if _, ok := j.nodes[edge.From]; !ok {
			return fmt.Errorf("edge source %q does not exist", edge.From)
		}
		if _, ok := j.nodes[edge.To]; !ok {
			return fmt.Errorf("edge target %q does not exist", edge.To)
		}
		mode := edgeMode(edge)
		if (mode == EdgeHash || mode == EdgeDistributedHash) && edge.HashKey == "" {
			return fmt.Errorf("edge %q -> %q uses hash mode without hash key", edge.From, edge.To)
		}
		if mode == EdgeDistributedHash && edge.Service == "" {
			return fmt.Errorf("edge %q -> %q uses distributed hash mode without service", edge.From, edge.To)
		}
		incoming[edge.To]++
		outgoing[edge.From] = append(outgoing[edge.From], edge)
	}

	for name, node := range j.nodes {
		if node.Kind == NodeSource && incoming[name] > 0 {
			return fmt.Errorf("source %q cannot have incoming edges", name)
		}
		if node.Kind == NodeSink && len(outgoing[name]) > 0 {
			return fmt.Errorf("sink %q cannot have outgoing edges", name)
		}
		// A processor or sink nobody feeds never has its inbox closed: the runtime
		// closes an inbox when the last incoming edge is done, and "no incoming
		// edge" is never done. Left unchecked it hangs Run forever.
		if node.Kind != NodeSource && incoming[name] == 0 {
			return fmt.Errorf("%s %q has no incoming edge; connect a node to it or remove it", node.Kind, name)
		}
	}

	for from, edges := range outgoing {
		if len(edges) <= 1 {
			continue
		}
		mode := edgeMode(edges[0])
		for _, edge := range edges[1:] {
			if edgeMode(edge) != mode {
				return fmt.Errorf("node %q mixes outgoing edge modes; keep one strategy per fan-out", from)
			}
		}
		if mode == EdgeForward {
			return fmt.Errorf("node %q has multiple forward edges; choose broadcast, round robin, hash, or direct", from)
		}
	}

	_, err := j.topologicalOrderLocked()
	return err
}

// edgeMode reports the effective mode of an edge without mutating it. Connect
// already normalizes the zero value, so this only guards edges built by hand.
func edgeMode(edge *Edge) EdgeMode {
	if edge.Mode == "" {
		return EdgeForward
	}
	return edge.Mode
}

func validateComponent(component any) error {
	validator, ok := component.(Validator)
	if !ok {
		return nil
	}
	return validator.Validate()
}

type runtimePlan struct {
	order      []string
	nodes      []Node
	edges      []Edge
	sources    map[string]Source
	processors map[string]Processor
	sinks      map[string]Sink
}

func (j *Job) runtimePlan() (runtimePlan, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	order, err := j.topologicalOrderLocked()
	if err != nil {
		return runtimePlan{}, err
	}
	plan := runtimePlan{
		order:      append([]string(nil), order...),
		nodes:      make([]Node, 0, len(j.nodes)),
		edges:      make([]Edge, 0, len(j.edges)),
		sources:    make(map[string]Source, len(j.sources)),
		processors: make(map[string]Processor, len(j.processors)),
		sinks:      make(map[string]Sink, len(j.sinks)),
	}
	for _, node := range j.nodes {
		clone := *node
		clone.Labels = cloneStringMap(node.Labels)
		plan.nodes = append(plan.nodes, clone)
	}
	for _, edge := range j.edges {
		clone := *edge
		clone.Mode = edgeMode(edge)
		plan.edges = append(plan.edges, clone)
	}
	for name, source := range j.sources {
		plan.sources[name] = source
	}
	maps.Copy(plan.processors, j.processors)
	maps.Copy(plan.sinks, j.sinks)
	return plan, nil
}

// cloneStringMap returns an independent copy of m, or nil when m is empty so
// that JSON snapshots keep omitting the field.
func cloneStringMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	maps.Copy(out, m)
	return out
}

func (j *Job) Order() ([]string, error) {
	return j.TopologicalOrder()
}

func (j *Job) TopologicalOrder() ([]string, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.topologicalOrderLocked()
}

func (j *Job) topologicalOrderLocked() ([]string, error) {
	indegree := make(map[string]int, len(j.nodes))
	adj := make(map[string][]string, len(j.nodes))
	for _, edge := range j.edges {
		indegree[edge.To]++
		adj[edge.From] = append(adj[edge.From], edge.To)
	}
	queue := make([]string, 0, len(j.nodes))
	for name := range j.nodes {
		if indegree[name] == 0 {
			queue = append(queue, name)
		}
	}
	sort.Strings(queue)
	order := make([]string, 0, len(j.nodes))
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		order = append(order, name)
		for _, next := range adj[name] {
			indegree[next]--
			if indegree[next] == 0 {
				// Keep the queue sorted so the order is deterministic, but insert at
				// the right position instead of re-sorting the whole queue.
				at := sort.SearchStrings(queue, next)
				queue = slices.Insert(queue, at, next)
			}
		}
	}
	if len(order) != len(j.nodes) {
		return nil, errors.New("job graph contains a cycle")
	}
	return order, nil
}

func (j *Job) Snapshot() JobSnapshot {
	j.mu.RLock()
	defer j.mu.RUnlock()
	job := JobSnapshot{Name: j.Name}
	for _, node := range j.nodes {
		clone := NodeSnapshot{
			Name:        node.Name,
			Kind:        node.Kind,
			Parallelism: node.Parallelism,
			QueueSize:   node.QueueSize,
			Labels:      cloneStringMap(node.Labels),
		}
		job.Nodes = append(job.Nodes, clone)
	}
	for _, edge := range j.edges {
		job.Edges = append(job.Edges, EdgeSnapshot{From: edge.From, To: edge.To, Mode: edgeMode(edge), HashKey: edge.HashKey})
	}
	sort.Slice(job.Nodes, func(i, k int) bool { return job.Nodes[i].Name < job.Nodes[k].Name })
	sort.Slice(job.Edges, func(i, k int) bool {
		if job.Edges[i].From == job.Edges[k].From {
			return job.Edges[i].To < job.Edges[k].To
		}
		return job.Edges[i].From < job.Edges[k].From
	})
	return job
}

func (j *Job) addNode(name string, kind NodeKind, opts ...NodeOption) {
	name = strings.TrimSpace(name)
	if name == "" {
		panic("streamlet: node name is required")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, exists := j.nodes[name]; exists {
		panic(fmt.Sprintf("streamlet: node %q already exists", name))
	}
	node := &Node{Name: name, Kind: kind, Parallelism: 1, QueueSize: 64}
	for _, opt := range opts {
		opt(node)
	}
	if node.Parallelism <= 0 {
		node.Parallelism = 1
	}
	if node.QueueSize <= 0 {
		node.QueueSize = 64
	}
	j.nodes[name] = node
}

type JobSnapshot struct {
	Name  string         `json:"name"`
	Nodes []NodeSnapshot `json:"nodes"`
	Edges []EdgeSnapshot `json:"edges"`
}

type NodeSnapshot struct {
	Name        string            `json:"name"`
	Kind        NodeKind          `json:"kind"`
	Parallelism int               `json:"parallelism"`
	QueueSize   int               `json:"queueSize"`
	Labels      map[string]string `json:"labels,omitempty"`
	In          uint64            `json:"in"`
	Out         uint64            `json:"out"`
	Errors      uint64            `json:"errors"`
	QueueDepth  int               `json:"queueDepth"`
	State       string            `json:"state"`
	LastError   string            `json:"lastError,omitempty"`
}

type EdgeSnapshot struct {
	From    string   `json:"from"`
	To      string   `json:"to"`
	Mode    EdgeMode `json:"mode"`
	HashKey string   `json:"hashKey,omitempty"`
}
