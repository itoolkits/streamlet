package prometheus

import (
	"maps"
	"net/http"
	"sort"

	streamlet "github.com/itoolkits/streamlet"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Snapshotter interface {
	Snapshot() streamlet.RuntimeSnapshot
}

type Option func(*options)

type options struct {
	constLabels   prom.Labels
	nodeLabelKeys []string
}

func WithConstLabels(labels map[string]string) Option {
	return func(opts *options) {
		opts.constLabels = cloneLabels(labels)
	}
}

func WithNodeLabelKeys(keys ...string) Option {
	return func(opts *options) {
		opts.nodeLabelKeys = append([]string(nil), keys...)
		sort.Strings(opts.nodeLabelKeys)
	}
}

func NewRegistry(snapshotter Snapshotter, opts ...Option) *prom.Registry {
	registry := prom.NewRegistry()
	registry.MustRegister(NewCollector(snapshotter, opts...))
	return registry
}

func NewHandler(snapshotter Snapshotter, opts ...Option) http.Handler {
	return promhttp.HandlerFor(NewRegistry(snapshotter, opts...), promhttp.HandlerOpts{})
}

func NewCollector(snapshotter Snapshotter, opts ...Option) prom.Collector {
	cfg := options{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &collector{snapshotter: snapshotter, opts: cfg}
}

type collector struct {
	snapshotter Snapshotter
	opts        options
}

func (c *collector) Describe(ch chan<- *prom.Desc) {
	descs := c.descs()
	ch <- descs.runtimeRunning
	ch <- descs.runtimeNodeCount
	ch <- descs.runtimeEdgeCount
	ch <- descs.nodeIn
	ch <- descs.nodeOut
	ch <- descs.nodeErrors
	ch <- descs.nodeQueueDepth
	ch <- descs.nodeQueueSize
	ch <- descs.nodeParallelism
	ch <- descs.nodeState
	ch <- descs.distributed
}

func (c *collector) Collect(ch chan<- prom.Metric) {
	if c == nil || c.snapshotter == nil {
		return
	}
	snapshot := c.snapshotter.Snapshot()
	descs := c.descs()
	job := snapshot.Job.Name
	running := 0.0
	if snapshot.Running {
		running = 1
	}
	ch <- prom.MustNewConstMetric(descs.runtimeRunning, prom.GaugeValue, running, job)
	ch <- prom.MustNewConstMetric(descs.runtimeNodeCount, prom.GaugeValue, float64(len(snapshot.Job.Nodes)), job)
	ch <- prom.MustNewConstMetric(descs.runtimeEdgeCount, prom.GaugeValue, float64(len(snapshot.Job.Edges)), job)

	for _, node := range snapshot.Job.Nodes {
		labels := c.nodeLabelValues(snapshot, node)
		ch <- prom.MustNewConstMetric(descs.nodeIn, prom.CounterValue, float64(node.In), labels...)
		ch <- prom.MustNewConstMetric(descs.nodeOut, prom.CounterValue, float64(node.Out), labels...)
		ch <- prom.MustNewConstMetric(descs.nodeErrors, prom.CounterValue, float64(node.Errors), labels...)
		ch <- prom.MustNewConstMetric(descs.nodeQueueDepth, prom.GaugeValue, float64(node.QueueDepth), labels...)
		ch <- prom.MustNewConstMetric(descs.nodeQueueSize, prom.GaugeValue, float64(node.QueueSize), labels...)
		ch <- prom.MustNewConstMetric(descs.nodeParallelism, prom.GaugeValue, float64(node.Parallelism), labels...)
		for _, state := range []string{streamlet.StatePending, streamlet.StateRunning, streamlet.StateStopped, streamlet.StateFailed} {
			value := 0.0
			if node.State == state {
				value = 1
			}
			stateLabels := append(append([]string(nil), labels...), state)
			ch <- prom.MustNewConstMetric(descs.nodeState, prom.GaugeValue, value, stateLabels...)
		}
	}
	for _, item := range snapshot.Distributed {
		ch <- prom.MustNewConstMetric(descs.distributed, prom.CounterValue, float64(item.Count), item.Job, item.From, item.To, item.Service, item.Action, item.Result)
	}
}

type collectorDescs struct {
	runtimeRunning   *prom.Desc
	runtimeNodeCount *prom.Desc
	runtimeEdgeCount *prom.Desc
	nodeIn           *prom.Desc
	nodeOut          *prom.Desc
	nodeErrors       *prom.Desc
	nodeQueueDepth   *prom.Desc
	nodeQueueSize    *prom.Desc
	nodeParallelism  *prom.Desc
	nodeState        *prom.Desc
	distributed      *prom.Desc
}

func (c *collector) descs() collectorDescs {
	nodeLabels := c.nodeVariableLabels()
	return collectorDescs{
		runtimeRunning:   prom.NewDesc("streamlet_runtime_running", "Whether the streamlet runtime is running.", []string{"job"}, c.opts.constLabels),
		runtimeNodeCount: prom.NewDesc("streamlet_runtime_node_count", "Number of nodes in the streamlet job graph.", []string{"job"}, c.opts.constLabels),
		runtimeEdgeCount: prom.NewDesc("streamlet_runtime_edge_count", "Number of edges in the streamlet job graph.", []string{"job"}, c.opts.constLabels),
		nodeIn:           prom.NewDesc("streamlet_node_in_total", "Total records received by a node.", nodeLabels, c.opts.constLabels),
		nodeOut:          prom.NewDesc("streamlet_node_out_total", "Total records emitted by a node.", nodeLabels, c.opts.constLabels),
		nodeErrors:       prom.NewDesc("streamlet_node_errors_total", "Total processing errors observed by a node.", nodeLabels, c.opts.constLabels),
		nodeQueueDepth:   prom.NewDesc("streamlet_node_queue_depth", "Current node queue depth.", nodeLabels, c.opts.constLabels),
		nodeQueueSize:    prom.NewDesc("streamlet_node_queue_size", "Configured node queue size.", nodeLabels, c.opts.constLabels),
		nodeParallelism:  prom.NewDesc("streamlet_node_parallelism", "Configured node parallelism.", nodeLabels, c.opts.constLabels),
		nodeState:        prom.NewDesc("streamlet_node_state", "Node state as a one-hot gauge.", append(nodeLabels, "state"), c.opts.constLabels),
		distributed:      prom.NewDesc("streamlet_distributed_records_total", "Distributed routing and remote accept outcomes.", []string{"job", "from", "to", "service", "action", "result"}, c.opts.constLabels),
	}
}

func (c *collector) nodeVariableLabels() []string {
	labels := []string{"job", "node", "kind"}
	for _, key := range c.opts.nodeLabelKeys {
		labels = append(labels, "label_"+sanitizeLabelName(key))
	}
	return labels
}

func (c *collector) nodeLabelValues(snapshot streamlet.RuntimeSnapshot, node streamlet.NodeSnapshot) []string {
	values := []string{snapshot.Job.Name, node.Name, string(node.Kind)}
	for _, key := range c.opts.nodeLabelKeys {
		values = append(values, node.Labels[key])
	}
	return values
}

func cloneLabels(labels map[string]string) prom.Labels {
	if len(labels) == 0 {
		return nil
	}
	out := make(prom.Labels, len(labels))
	maps.Copy(out, labels)
	return out
}

func sanitizeLabelName(value string) string {
	if value == "" {
		return "empty"
	}
	out := make([]byte, 0, len(value))
	for i := 0; i < len(value); i++ {
		ch := value[i]
		if ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '_' {
			out = append(out, ch)
		} else {
			out = append(out, '_')
		}
	}
	if out[0] >= '0' && out[0] <= '9' {
		return "_" + string(out)
	}
	return string(out)
}
