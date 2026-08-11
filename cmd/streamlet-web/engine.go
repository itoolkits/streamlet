package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/connectors/doris"
	"github.com/itoolkits/streamlet/connectors/kafka"
)

type SourceFactory func(cluster ClusterConfig) streamlet.Source
type SinkFactory func(cluster ClusterConfig, rule Rule) streamlet.Sink

type Engine struct {
	repo          Repository
	sourceFactory SourceFactory
	sinkFactory   SinkFactory

	mu       sync.RWMutex
	runtimes map[string]*clusterRuntime
	locks    map[string]*sync.Mutex
	closed   bool
}

// ErrEngineClosed is returned once Shutdown ran: a late HTTP request must not
// resurrect a runtime the process is already draining.
var ErrEngineClosed = errors.New("engine is shut down")

type clusterRuntime struct {
	cluster ClusterConfig
	rules   []Rule
	runtime *streamlet.Runtime
	handle  *streamlet.Handle
	cancel  context.CancelFunc
	err     error
}

func NewEngine(repo Repository, sourceFactory SourceFactory, sinkFactory SinkFactory) *Engine {
	if sourceFactory == nil {
		sourceFactory = kafkaSourceFactory
	}
	if sinkFactory == nil {
		sinkFactory = dorisSinkFactory
	}
	return &Engine{
		repo:          repo,
		sourceFactory: sourceFactory,
		sinkFactory:   sinkFactory,
		runtimes:      make(map[string]*clusterRuntime),
		locks:         make(map[string]*sync.Mutex),
	}
}

// clusterLock returns the mutex that serialises start/stop/restart for one
// cluster. e.mu only guards the maps; it is released while a runtime is being
// built or drained, so a slow stop cannot block Snapshot or Summaries.
func (e *Engine) clusterLock(id string) *sync.Mutex {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.locks == nil {
		e.locks = make(map[string]*sync.Mutex)
	}
	lock, ok := e.locks[id]
	if !ok {
		lock = &sync.Mutex{}
		e.locks[id] = lock
	}
	return lock
}

func (e *Engine) isClosed() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.closed
}

// register publishes entry as the live runtime for id. It refuses once Shutdown
// has run so a request racing process exit cannot leave an orphan runtime behind.
func (e *Engine) register(id string, entry *clusterRuntime) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrEngineClosed
	}
	if e.runtimes == nil {
		e.runtimes = make(map[string]*clusterRuntime)
	}
	e.runtimes[id] = entry
	return nil
}

func (e *Engine) StartCluster(ctx context.Context, id string) error {
	if e == nil || e.repo == nil {
		return errors.New("engine repository is required")
	}
	if e.isClosed() {
		return ErrEngineClosed
	}
	lock := e.clusterLock(id)
	lock.Lock()
	defer lock.Unlock()
	return e.startLocked(ctx, id)
}

// startLocked assumes the caller holds the cluster lock, which is what makes
// "stop the old runtime, then start the new one" a single atomic step: without it
// two concurrent starts both stopped nothing and both registered, leaking one
// runtime that nothing could ever cancel.
func (e *Engine) startLocked(ctx context.Context, id string) error {
	cluster, err := e.repo.GetCluster(ctx, id)
	if err != nil {
		return err
	}
	if !cluster.Enabled {
		return invalidf("cluster %q is disabled", id)
	}
	rules, err := e.repo.ListEnabledRules(ctx, id)
	if err != nil {
		return err
	}
	if len(rules) == 0 {
		return invalidf("cluster %q has no enabled rules", id)
	}
	job, err := e.BuildJob(cluster, rules)
	if err != nil {
		return err
	}

	if err := e.stopLocked(ctx, id); err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	runtimeCtx, cancel := context.WithCancel(context.Background())
	runtime := streamlet.NewRuntime(job)
	handle, err := runtime.Start(runtimeCtx)
	if err != nil {
		cancel()
		return err
	}
	entry := &clusterRuntime{cluster: cluster, rules: rules, runtime: runtime, handle: handle, cancel: cancel}
	if err := e.register(id, entry); err != nil {
		cancel()
		_ = handle.Wait()
		return err
	}
	go func() {
		err := handle.Wait()
		if err != nil && errors.Is(err, context.Canceled) {
			err = nil
		}
		e.mu.Lock()
		if current := e.runtimes[id]; current == entry {
			current.err = err
		}
		e.mu.Unlock()
	}()
	return nil
}

func (e *Engine) StopCluster(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	lock := e.clusterLock(id)
	lock.Lock()
	defer lock.Unlock()
	return e.stopLocked(ctx, id)
}

func (e *Engine) stopLocked(ctx context.Context, id string) error {
	e.mu.Lock()
	entry, ok := e.runtimes[id]
	if ok {
		delete(e.runtimes, id)
	}
	e.mu.Unlock()
	if !ok {
		return ErrNotFound
	}
	entry.cancel()
	if entry.handle == nil {
		return nil
	}
	// Wait on the handle, but stay bounded by ctx: a node stuck in a shutdown hook
	// must not hold the caller (or the process shutdown budget) forever. The entry
	// is already unregistered, so a late drain cannot be observed as running.
	select {
	case <-entry.handle.Done():
		if err := entry.handle.Wait(); err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("cluster %q did not stop in time: %w", id, ctx.Err())
	}
}

func (e *Engine) RestartCluster(ctx context.Context, id string) error {
	if e == nil || e.repo == nil {
		return errors.New("engine repository is required")
	}
	if e.isClosed() {
		return ErrEngineClosed
	}
	lock := e.clusterLock(id)
	lock.Lock()
	defer lock.Unlock()
	if err := e.stopLocked(ctx, id); err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	return e.startLocked(ctx, id)
}

// Shutdown stops every running cluster and refuses further starts. Without it a
// process exit left the pipelines running until the OS reaped them, so sinks
// never reached their flush hook and in-flight records were lost.
func (e *Engine) Shutdown(ctx context.Context) error {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	ids := make([]string, 0, len(e.runtimes))
	for id := range e.runtimes {
		ids = append(ids, id)
	}
	e.mu.Unlock()
	sort.Strings(ids)
	var errs []error
	for _, id := range ids {
		lock := e.clusterLock(id)
		lock.Lock()
		err := e.stopLocked(ctx, id)
		lock.Unlock()
		if err != nil && !errors.Is(err, ErrNotFound) {
			errs = append(errs, fmt.Errorf("stop cluster %q: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

// runtimeFor returns the live runtime for id together with the last job error,
// both read under the lock the Wait goroutine writes err with — reading entry.err
// after releasing the lock was a data race.
func (e *Engine) runtimeFor(id string) (*streamlet.Runtime, string, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	entry, ok := e.runtimes[id]
	if !ok || entry.runtime == nil {
		return nil, "", false
	}
	lastErr := ""
	if entry.err != nil {
		lastErr = entry.err.Error()
	}
	return entry.runtime, lastErr, true
}

func (e *Engine) Snapshot(id string) (streamlet.RuntimeSnapshot, bool) {
	runtime, _, ok := e.runtimeFor(id)
	if !ok {
		return streamlet.RuntimeSnapshot{}, false
	}
	return runtime.Snapshot(), true
}

func (e *Engine) Snapshots() []streamlet.RuntimeSnapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if len(e.runtimes) == 0 {
		return nil
	}
	snapshots := make([]streamlet.RuntimeSnapshot, 0, len(e.runtimes))
	for _, entry := range e.runtimes {
		if entry == nil || entry.runtime == nil {
			continue
		}
		snapshots = append(snapshots, entry.runtime.Snapshot())
	}
	return snapshots
}

func (e *Engine) Summaries(ctx context.Context) ([]RuntimeSummary, error) {
	clusters, err := e.repo.ListClusters(ctx)
	if err != nil {
		return nil, err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]RuntimeSummary, 0, len(clusters))
	for _, cluster := range clusters {
		summary := RuntimeSummary{ClusterID: cluster.ID, Name: cluster.Name}
		if entry, ok := e.runtimes[cluster.ID]; ok && entry.runtime != nil {
			snapshot := entry.runtime.Snapshot()
			summary.Running = snapshot.Running
			summary.Error = snapshot.Error
			if entry.err != nil && summary.Error == "" {
				summary.Error = entry.err.Error()
			}
			summary.Nodes = len(snapshot.Job.Nodes)
			for _, node := range snapshot.Job.Nodes {
				summary.In += node.In
				summary.Out += node.Out
				summary.Errors += node.Errors
			}
		}
		out = append(out, summary)
	}
	return out, nil
}

func (e *Engine) RuntimeDetail(ctx context.Context, clusterID string) (RuntimeDetail, error) {
	cluster, err := e.repo.GetCluster(ctx, clusterID)
	if err != nil {
		return RuntimeDetail{}, err
	}
	if cluster.ID == "" {
		return RuntimeDetail{}, ErrNotFound
	}
	runtime, lastErr, ok := e.runtimeFor(clusterID)
	if !ok {
		return RuntimeDetail{ClusterID: cluster.ID, Name: cluster.Name}, nil
	}
	snapshot := runtime.Snapshot()
	detail := RuntimeDetail{
		ClusterID: cluster.ID,
		Name:      cluster.Name,
		Running:   snapshot.Running,
		Error:     snapshot.Error,
		JobName:   snapshot.Job.Name,
		Snapshot:  snapshot,
	}
	if detail.Error == "" {
		detail.Error = lastErr
	}
	for _, node := range snapshot.Job.Nodes {
		detail.Nodes = append(detail.Nodes, RuntimeNodeDetail{
			Name:        node.Name,
			Kind:        string(node.Kind),
			Parallelism: node.Parallelism,
			QueueSize:   node.QueueSize,
			QueueDepth:  node.QueueDepth,
			In:          node.In,
			Out:         node.Out,
			Errors:      node.Errors,
			State:       node.State,
			LastError:   node.LastError,
			Labels:      cloneMap(node.Labels),
		})
		detail.Totals.Nodes++
		detail.Totals.In += node.In
		detail.Totals.Out += node.Out
		detail.Totals.Errors += node.Errors
		detail.Totals.QueueDepth += node.QueueDepth
	}
	for _, edge := range snapshot.Job.Edges {
		detail.Edges = append(detail.Edges, RuntimeEdgeDetail{
			From:    edge.From,
			To:      edge.To,
			Mode:    string(edge.Mode),
			HashKey: edge.HashKey,
		})
	}
	sort.Slice(detail.Nodes, func(i, j int) bool {
		if detail.Nodes[i].Errors != detail.Nodes[j].Errors {
			return detail.Nodes[i].Errors > detail.Nodes[j].Errors
		}
		if detail.Nodes[i].QueueDepth != detail.Nodes[j].QueueDepth {
			return detail.Nodes[i].QueueDepth > detail.Nodes[j].QueueDepth
		}
		return detail.Nodes[i].Name < detail.Nodes[j].Name
	})
	sort.Slice(detail.Edges, func(i, j int) bool {
		if detail.Edges[i].From != detail.Edges[j].From {
			return detail.Edges[i].From < detail.Edges[j].From
		}
		if detail.Edges[i].To != detail.Edges[j].To {
			return detail.Edges[i].To < detail.Edges[j].To
		}
		return detail.Edges[i].Mode < detail.Edges[j].Mode
	})
	return detail, nil
}

func (e *Engine) BuildJob(cluster ClusterConfig, rules []Rule) (*streamlet.Job, error) {
	if len(rules) == 0 {
		return nil, errors.New("at least one enabled rule is required")
	}
	job := streamlet.NewJob("metric-cluster-"+cluster.ID).
		AddSource("kafka", e.sourceFactory(cluster), streamlet.WithLabel("cluster", cluster.ID)).
		AddProcessor("expand-envelope", expandEnvelopeProcessor(), streamlet.WithLabel("cluster", cluster.ID)).
		Connect("kafka", "expand-envelope")

	for _, rule := range rules {
		if err := rule.Validate(); err != nil {
			return nil, fmt.Errorf("rule %q: %w", rule.ID, err)
		}
		matchName := nodeName("match", rule.ID)
		windowName := nodeName("window", rule.ID)
		sinkName := nodeName("doris", rule.ID)
		labels := []streamlet.NodeOption{
			streamlet.WithLabel("cluster", cluster.ID),
			streamlet.WithLabel("rule", rule.ID),
			streamlet.WithLabel("metrics", strings.Join(rule.MetricNames(), ",")),
			streamlet.WithLabel("writeMode", rule.writeMode()),
		}
		if rule.writeMode() == "direct" {
			job.AddProcessor(matchName, directRuleProcessor(rule), labels...).
				AddSink(sinkName, e.sinkFactory(cluster, rule), labels...).
				Connect("expand-envelope", matchName).
				Connect(matchName, sinkName)
			continue
		}
		job.AddProcessor(matchName, matchRuleProcessor(rule), labels...)
		size, slide, delay, err := rule.WindowDurations()
		if err != nil {
			return nil, err
		}
		var window streamlet.Processor
		if strings.EqualFold(rule.WindowType, "sliding") {
			window = streamlet.NewSlidingWindow(windowName, size, slide, delay, aggregateRuleWindow(rule))
		} else {
			window = streamlet.NewTumblingWindow(windowName, size, delay, aggregateRuleWindow(rule))
		}
		job.AddProcessor(windowName, window, labels...).
			AddSink(sinkName, e.sinkFactory(cluster, rule), labels...).
			Connect("expand-envelope", matchName).
			Connect(matchName, windowName).
			Connect(windowName, sinkName)
	}
	if err := job.Validate(); err != nil {
		return nil, err
	}
	return job, nil
}

func kafkaSourceFactory(cluster ClusterConfig) streamlet.Source {
	return kafka.NewSource("kafka", &kafka.SourceConfig{
		Brokers:       cluster.KafkaBrokers,
		Topics:        cluster.KafkaTopics,
		ConsumerGroup: cluster.KafkaConsumerGroup,
		ClientID:      cluster.KafkaClientID,
		Decode:        DecodeKafkaMessage,
	})
}

func dorisSinkFactory(cluster ClusterConfig, rule Rule) streamlet.Sink {
	encode := EncodeDorisRecord
	if rule.writeMode() == "direct" {
		encode = EncodeDirectDorisRecord
	}
	// FlushInterval was already validated, so a parse failure here can only mean an
	// empty value: fall through to the connector default rather than failing a job
	// build over a tuning knob.
	flushInterval, _ := time.ParseDuration(cluster.DorisFlushInterval)
	return doris.NewSink("doris", &doris.SinkConfig{
		FEURL:         cluster.DorisFEURL,
		Database:      cluster.DorisDatabase,
		Table:         cluster.DorisTable,
		User:          cluster.DorisUser,
		Password:      cluster.DorisPassword,
		Format:        cluster.DorisFormat,
		Columns:       cluster.DorisColumns,
		LabelPrefix:   "streamlet-" + cluster.ID + "-" + rule.ID,
		Encode:        encode,
		BatchSize:     cluster.DorisBatchSize,
		FlushInterval: flushInterval,
		MaxRetries:    cluster.DorisMaxRetries,
	})
}

func DecodeKafkaMessage(message kafka.Message) (streamlet.Record, error) {
	var envelope MetricEnvelope
	if err := json.Unmarshal(message.Value, &envelope); err != nil {
		return streamlet.Record{}, err
	}
	if envelope.Topic == "" {
		envelope.Topic = message.Topic
	}
	return streamlet.DataAt(envelope.Topic+"/"+envelope.Svc, envelope, message.Timestamp), nil
}

func EncodeDorisRecord(record streamlet.Record) ([]byte, error) {
	if record.Kind != streamlet.KindData {
		return nil, nil
	}
	return json.Marshal(record.Value)
}

func EncodeDirectDorisRecord(record streamlet.Record) ([]byte, error) {
	if record.Kind != streamlet.KindData {
		return nil, nil
	}
	metric, ok := record.Value.(MetricRecord)
	if !ok {
		return nil, fmt.Errorf("expected MetricRecord, got %T", record.Value)
	}
	row := DirectDorisRow{}
	for key, value := range metric.Tag {
		row[key] = value
	}
	row["time"] = metric.Timestamp
	for name, value := range metric.Metric {
		row[name] = value
	}
	return json.Marshal(row)
}

func expandEnvelopeProcessor() streamlet.Processor {
	return streamlet.NewProcessor("expand-envelope", func(ctx context.Context, record streamlet.Record, emit func(streamlet.Record) error) error {
		if record.Kind != streamlet.KindData {
			return emit(record)
		}
		envelope, ok := record.Value.(MetricEnvelope)
		if !ok {
			return fmt.Errorf("expected MetricEnvelope, got %T", record.Value)
		}
		for _, point := range envelope.Data {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			timestamp, err := parseMetricTime(point.Time)
			if err != nil {
				return err
			}
			metric := MetricRecord{
				Topic:     envelope.Topic,
				Service:   envelope.Svc,
				Timestamp: timestamp,
				Tag:       cloneMap(point.Tag),
				Metric:    cloneFloatMap(point.Metric),
			}
			if err := emit(streamlet.DataAt(envelope.Topic+"/"+envelope.Svc, metric, timestamp)); err != nil {
				return err
			}
		}
		return nil
	})
}

func directRuleProcessor(rule Rule) streamlet.Processor {
	return streamlet.NewProcessor(nodeName("match", rule.ID), func(ctx context.Context, record streamlet.Record, emit func(streamlet.Record) error) error {
		if record.Kind != streamlet.KindData {
			return emit(record)
		}
		metric, ok := record.Value.(MetricRecord)
		if !ok {
			return fmt.Errorf("expected MetricRecord, got %T", record.Value)
		}
		matched := rule.MatchedMetrics(metric)
		if len(matched) == 0 {
			return nil
		}
		direct := MetricRecord{
			Topic:     metric.Topic,
			Service:   metric.Service,
			Timestamp: metric.Timestamp,
			Tag:       rule.TagsFor(metric),
			Metric:    make(map[string]float64, len(matched)),
		}
		for _, name := range matched {
			direct.Metric[name] = metric.Metric[name]
		}
		return emit(streamlet.DataAt(rule.ID+"|direct", direct, metric.Timestamp))
	})
}

func matchRuleProcessor(rule Rule) streamlet.Processor {
	return streamlet.NewProcessor(nodeName("match", rule.ID), func(ctx context.Context, record streamlet.Record, emit func(streamlet.Record) error) error {
		if record.Kind != streamlet.KindData {
			return emit(record)
		}
		metric, ok := record.Value.(MetricRecord)
		if !ok {
			return fmt.Errorf("expected MetricRecord, got %T", record.Value)
		}
		matched := rule.MatchedMetrics(metric)
		if len(matched) == 0 {
			return nil
		}
		for _, metricName := range matched {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			ruleMetric := RuleMetric{
				RuleID:      rule.ID,
				ClusterID:   rule.ClusterID,
				Topic:       metric.Topic,
				Service:     metric.Service,
				Metric:      metricName,
				Aggregation: rule.Aggregation,
				Tag:         rule.TagsFor(metric),
				Value:       metric.Metric[metricName],
				Timestamp:   metric.Timestamp,
			}
			if err := emit(streamlet.DataAt(rule.GroupKey(metric, metricName), ruleMetric, metric.Timestamp)); err != nil {
				return err
			}
		}
		return nil
	})
}

func aggregateRuleWindow(rule Rule) streamlet.WindowAggregator {
	return func(ctx context.Context, state streamlet.WindowState) (streamlet.Record, error) {
		if len(state.Records) == 0 {
			return streamlet.Record{}, nil
		}
		var first RuleMetric
		var count int
		var sum float64
		min := math.Inf(1)
		max := math.Inf(-1)
		for i, record := range state.Records {
			select {
			case <-ctx.Done():
				return streamlet.Record{}, ctx.Err()
			default:
			}
			metric, ok := record.Value.(RuleMetric)
			if !ok {
				return streamlet.Record{}, fmt.Errorf("expected RuleMetric, got %T", record.Value)
			}
			if i == 0 {
				first = metric
			}
			count++
			sum += metric.Value
			if metric.Value < min {
				min = metric.Value
			}
			if metric.Value > max {
				max = metric.Value
			}
		}
		value := sum
		switch strings.ToLower(rule.Aggregation) {
		case "count":
			value = float64(count)
		case "avg":
			value = sum / float64(count)
		case "min":
			value = min
		case "max":
			value = max
		}
		out := AggregatedMetric{
			RuleID:      rule.ID,
			ClusterID:   rule.ClusterID,
			Metric:      first.Metric,
			Aggregation: rule.Aggregation,
			Tag:         cloneMap(first.Tag),
			Value:       value,
			Count:       count,
			WindowStart: state.Start,
			WindowEnd:   state.End,
		}
		return streamlet.DataAt(state.Key, out, state.End), nil
	}
}

func parseMetricTime(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, errors.New("metric time is required")
	}
	layouts := []string{"2006-01-02 15:04:05", time.RFC3339Nano, time.RFC3339}
	for _, layout := range layouts {
		parsed, err := time.ParseInLocation(layout, value, time.Local)
		if err == nil {
			return parsed, nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid metric time %q", value)
}

func nodeName(prefix, id string) string {
	id = strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z':
			return r
		case r >= 'A' && r <= 'Z':
			return r
		case r >= '0' && r <= '9':
			return r
		case r == '-' || r == '_':
			return r
		default:
			return '-'
		}
	}, id)
	id = strings.Trim(id, "-")
	if id == "" {
		id = "rule"
	}
	return prefix + "-" + id
}

func cloneMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}

func cloneFloatMap(in map[string]float64) map[string]float64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]float64, len(in))
	maps.Copy(out, in)
	return out
}
