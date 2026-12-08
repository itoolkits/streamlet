package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/connectors/kafka"
	"github.com/itoolkits/streamlet/internal/safeurl"
)

func TestBuildJobUsesDirectPathWithoutWindow(t *testing.T) {
	repo := NewMemoryRepository()
	cluster := testCluster()
	rule := Rule{ID: "rule-direct", ClusterID: cluster.ID, Name: "raw bandwidth", Topic: "metric-test-1", Service: "ip-metric", Metrics: []string{"inbps", "outbps"}, TagKeys: []string{"tag1", "tag2"}, WriteMode: "direct", Enabled: true}
	rule.Normalize(time.Unix(100, 0))
	if _, err := repo.SaveCluster(context.Background(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	if _, err := repo.SaveRule(context.Background(), rule); err != nil {
		t.Fatalf("save rule: %v", err)
	}
	engine := NewEngine(repo, func(cluster ClusterConfig) streamlet.Source {
		return streamlet.ChannelSource("test-source", make(chan streamlet.Record))
	}, func(cluster ClusterConfig, rule Rule) streamlet.Sink {
		return streamlet.NewSink("capture", func(ctx context.Context, record streamlet.Record) error { return nil })
	})
	job, err := engine.BuildJob(cluster, []Rule{rule})
	if err != nil {
		t.Fatalf("build job: %v", err)
	}
	snapshot := job.Snapshot()
	for _, node := range snapshot.Nodes {
		if strings.Contains(node.Name, "window-") {
			t.Fatalf("direct path should not create window node: %+v", snapshot.Nodes)
		}
	}
}

func TestDecodeKafkaMessageParsesEnvelope(t *testing.T) {
	payload := []byte(`{"topic":"metric-test-1","svc":"ip-metric","data":[{"time":"2023-01-01 12:00:00","tag":{"tag1":"ip"},"metric":{"inbps":1666.12}}]}`)
	record, err := DecodeKafkaMessage(kafka.Message{Topic: "fallback", Value: payload, Timestamp: time.Unix(1, 0)})
	if err != nil {
		t.Fatalf("decode kafka message: %v", err)
	}
	envelope, ok := record.Value.(MetricEnvelope)
	if !ok {
		t.Fatalf("record value = %T, want MetricEnvelope", record.Value)
	}
	if envelope.Topic != "metric-test-1" || envelope.Svc != "ip-metric" || len(envelope.Data) != 1 {
		t.Fatalf("unexpected envelope: %+v", envelope)
	}
}

func TestEncodeDirectDorisRecordMarshalsWideRow(t *testing.T) {
	payload, err := EncodeDirectDorisRecord(streamlet.Data("k", MetricRecord{Topic: "metric-test-1", Service: "ip-metric", Timestamp: time.Unix(100, 0), Tag: map[string]string{"tag1": "ip", "tag2": "cluster"}, Metric: map[string]float64{"inbps": 10, "outbps": 20}}))
	if err != nil {
		t.Fatalf("encode direct doris record: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if decoded["tag1"] != "ip" || decoded["tag2"] != "cluster" {
		t.Fatalf("unexpected tags: %+v", decoded)
	}
	if _, ok := decoded["time"]; !ok {
		t.Fatalf("missing time column: %+v", decoded)
	}
	if decoded["inbps"] != float64(10) || decoded["outbps"] != float64(20) {
		t.Fatalf("unexpected metrics: %+v", decoded)
	}
}

func TestEncodeDorisRecordMarshalsAggregatedMetric(t *testing.T) {
	payload, err := EncodeDorisRecord(streamlet.Data("k", AggregatedMetric{RuleID: "rule-1", Value: 3.5, Count: 2}))
	if err != nil {
		t.Fatalf("encode doris record: %v", err)
	}
	var decoded AggregatedMetric
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if decoded.RuleID != "rule-1" || decoded.Value != 3.5 || decoded.Count != 2 {
		t.Fatalf("unexpected payload: %+v", decoded)
	}
}

func TestEngineBuildJobAggregatesRuleBranch(t *testing.T) {
	input := make(chan streamlet.Record, 8)
	output := make(chan streamlet.Record, 8)
	cluster := testCluster()
	rule := testRule("rule-1", cluster.ID)
	engine := NewEngine(NewMemoryRepository(), func(cluster ClusterConfig) streamlet.Source {
		return streamlet.ChannelSource("test-source", input)
	}, func(cluster ClusterConfig, rule Rule) streamlet.Sink {
		return streamlet.NewSink("capture", func(ctx context.Context, record streamlet.Record) error {
			output <- record
			return nil
		})
	})
	job, err := engine.BuildJob(cluster, []Rule{rule})
	if err != nil {
		t.Fatalf("build job: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handle, err := streamlet.NewRuntime(job).Start(ctx)
	if err != nil {
		t.Fatalf("start runtime: %v", err)
	}
	input <- streamlet.Data("env", MetricEnvelope{Topic: "metric-test-1", Svc: "ip-metric", Data: []MetricPoint{
		{Time: "2023-01-01 12:00:00", Tag: map[string]string{"tag1": "ip"}, Metric: map[string]float64{"inbps": 1, "outbps": 10}},
		{Time: "2023-01-01 12:00:10", Tag: map[string]string{"tag1": "ip"}, Metric: map[string]float64{"inbps": 2, "outbps": 20}},
	}})
	input <- streamlet.Watermark(time.Date(2023, 1, 1, 12, 1, 1, 0, time.Local))
	seen := make(map[string]AggregatedMetric)
	deadline := time.After(2 * time.Second)
	for len(seen) < 2 {
		select {
		case record := <-output:
			agg, ok := record.Value.(AggregatedMetric)
			if !ok {
				continue
			}
			seen[agg.Metric] = agg
		case <-deadline:
			t.Fatalf("timed out waiting for aggregates, saw: %+v", seen)
		}
	}
	if seen["inbps"].Value != 3 || seen["inbps"].Count != 2 || seen["inbps"].RuleID != rule.ID {
		t.Fatalf("unexpected inbps aggregate: %+v", seen["inbps"])
	}
	if seen["outbps"].Value != 30 || seen["outbps"].Count != 2 || seen["outbps"].RuleID != rule.ID {
		t.Fatalf("unexpected outbps aggregate: %+v", seen["outbps"])
	}
	cancel()
	if err := handle.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("wait runtime: %v", err)
	}
}

func TestEngineRuntimeDetailProjectsSnapshot(t *testing.T) {
	input := make(chan streamlet.Record)
	repo := NewMemoryRepository()
	cluster := testCluster()
	rule := testRule("rule-1", cluster.ID)
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	if _, err := repo.SaveRule(t.Context(), rule); err != nil {
		t.Fatalf("save rule: %v", err)
	}
	engine := NewEngine(repo, func(cluster ClusterConfig) streamlet.Source {
		return streamlet.ChannelSource("test-source", input)
	}, func(cluster ClusterConfig, rule Rule) streamlet.Sink {
		return streamlet.NewSink("capture", func(ctx context.Context, record streamlet.Record) error { return nil })
	})
	if err := engine.StartCluster(t.Context(), cluster.ID); err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	defer func() { _ = engine.StopCluster(t.Context(), cluster.ID) }()
	detail, err := engine.RuntimeDetail(t.Context(), cluster.ID)
	if err != nil {
		t.Fatalf("runtime detail: %v", err)
	}
	if detail.ClusterID != cluster.ID || detail.Name != cluster.Name || !detail.Running {
		t.Fatalf("unexpected detail header: %+v", detail)
	}
	if detail.JobName != "metric-cluster-"+cluster.ID {
		t.Fatalf("job name = %q", detail.JobName)
	}
	if detail.Totals.Nodes != len(detail.Nodes) || detail.Totals.Nodes == 0 {
		t.Fatalf("unexpected totals/nodes: totals=%+v nodes=%d", detail.Totals, len(detail.Nodes))
	}
	if len(detail.Edges) == 0 {
		t.Fatal("expected runtime detail to include edges")
	}
	if detail.Snapshot.Job.Name != detail.JobName {
		t.Fatalf("snapshot job name = %q, detail = %q", detail.Snapshot.Job.Name, detail.JobName)
	}
}

func testCluster() ClusterConfig {
	cluster := ClusterConfig{ID: "cluster-1", Name: "prod", KafkaBrokers: []string{"127.0.0.1:9092"}, KafkaTopics: []string{"metric-test-1"}, KafkaConsumerGroup: "streamlet", DorisFEURL: "http://doris", DorisDatabase: "ods", DorisTable: "metrics", Enabled: true}
	cluster.Normalize(time.Unix(100, 0))
	return cluster
}

func testRule(id, clusterID string) Rule {
	rule := Rule{ID: id, ClusterID: clusterID, Name: "sum bandwidth", Topic: "metric-test-1", Service: "ip-metric", Metrics: []string{"inbps", "outbps"}, TagKeys: []string{"tag1"}, Aggregation: "sum", WindowType: "tumbling", WindowSize: "1m", Enabled: true}
	rule.Normalize(time.Unix(100, 0))
	return rule
}

// TestNodeNameIsInjective pins the encoding used for graph node names: mapping
// every disallowed character to '-' made "a.b" and "a-b" the same node, and
// AddProcessor panics on a duplicate name.
func TestNodeNameIsInjective(t *testing.T) {
	seen := map[string]string{}
	for _, id := range []string{"a.b", "a-b", "a b", "a~b", "a~2Eb", "", "rule", "a/b", "ü", "a_1", "A-B"} {
		name := nodeName("match", id)
		if previous, ok := seen[name]; ok {
			t.Fatalf("ids %q and %q both map to %q", previous, id, name)
		}
		seen[name] = id
	}
	if got := nodeName("match", "rule-1"); got != "match-rule-1" {
		t.Fatalf("nodeName(match, rule-1) = %q, want match-rule-1", got)
	}
}

// TestBuildJobRejectsRuleIDsOutsideTheIDPattern pins the second line of defence
// behind the injective nodeName: a rule stored before IDs were validated must
// fail the build with an error, not panic inside AddProcessor.
func TestBuildJobRejectsRuleIDsOutsideTheIDPattern(t *testing.T) {
	cluster := testCluster()
	engine := NewEngine(NewMemoryRepository(), func(ClusterConfig) streamlet.Source {
		return streamlet.ChannelSource("test-source", make(chan streamlet.Record))
	}, func(ClusterConfig, Rule) streamlet.Sink {
		return streamlet.NewSink("capture", func(context.Context, streamlet.Record) error { return nil })
	})
	if _, err := engine.BuildJob(cluster, []Rule{testRule("a.b", cluster.ID), testRule("a-b", cluster.ID)}); err == nil {
		t.Fatal("build job accepted a rule id outside the id pattern")
	}
	job, err := engine.BuildJob(cluster, []Rule{testRule("a-b", cluster.ID), testRule("a_b", cluster.ID)})
	if err != nil {
		t.Fatalf("build job: %v", err)
	}
	matches := 0
	for _, node := range job.Snapshot().Nodes {
		if strings.HasPrefix(node.Name, "match-") {
			matches++
		}
	}
	if matches != 2 {
		t.Fatalf("match nodes = %d, want 2", matches)
	}
}

func TestWatermarkGeneratorEmitsMonotonicWatermarks(t *testing.T) {
	processor := watermarkGenerator(5 * time.Second)
	var emitted []streamlet.Record
	emit := func(record streamlet.Record) error {
		emitted = append(emitted, record)
		return nil
	}
	ctx := context.Background()
	base := time.Date(2023, 1, 1, 12, 0, 0, 0, time.Local)

	if err := processor.Process(ctx, streamlet.DataAt("k", 1, base), emit); err != nil {
		t.Fatalf("process: %v", err)
	}
	if len(emitted) != 2 || emitted[0].Kind != streamlet.KindData || emitted[1].Kind != streamlet.KindWatermark {
		t.Fatalf("first record emitted %+v, want the record followed by a watermark", emitted)
	}
	if got := emitted[1].Timestamp; !got.Equal(base.Add(-5 * time.Second)) {
		t.Fatalf("watermark = %s, want max event time minus the lag", got)
	}

	// A watermark from upstream is forwarded untouched, and a record inside the
	// same second does not produce a second watermark.
	emitted = emitted[:0]
	if err := processor.Process(ctx, streamlet.Watermark(base), emit); err != nil {
		t.Fatalf("process watermark: %v", err)
	}
	if err := processor.Process(ctx, streamlet.DataAt("k", 2, base.Add(time.Minute)), emit); err != nil {
		t.Fatalf("process: %v", err)
	}
	if len(emitted) != 2 || emitted[0].Kind != streamlet.KindWatermark || emitted[1].Kind != streamlet.KindData {
		t.Fatalf("emitted %+v, want only the forwarded watermark and the record", emitted)
	}

	// After the interval, a later record advances the watermark again.
	emitted = emitted[:0]
	time.Sleep(watermarkInterval + 50*time.Millisecond)
	if err := processor.Process(ctx, streamlet.DataAt("k", 3, base.Add(2*time.Minute)), emit); err != nil {
		t.Fatalf("process: %v", err)
	}
	if len(emitted) != 2 || emitted[1].Kind != streamlet.KindWatermark {
		t.Fatalf("emitted %+v, want the record followed by a watermark", emitted)
	}
	if got := emitted[1].Timestamp; !got.Equal(base.Add(2*time.Minute - 5*time.Second)) {
		t.Fatalf("watermark = %s, want the advanced event time minus the lag", got)
	}
}

// TestEnginePipelineAggregatesWithoutSourceWatermarks is the end-to-end form of
// P0-2: the web pipeline used to have no watermark generator at all, so windows
// only ever opened.
func TestEnginePipelineAggregatesWithoutSourceWatermarks(t *testing.T) {
	input := make(chan streamlet.Record, 8)
	output := make(chan streamlet.Record, 8)
	cluster := testCluster()
	rule := testRule("rule-1", cluster.ID)
	engine := NewEngine(NewMemoryRepository(), func(ClusterConfig) streamlet.Source {
		return streamlet.ChannelSource("test-source", input)
	}, func(ClusterConfig, Rule) streamlet.Sink {
		return streamlet.NewSink("capture", func(ctx context.Context, record streamlet.Record) error {
			select {
			case output <- record:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	})
	job, err := engine.BuildJob(cluster, []Rule{rule})
	if err != nil {
		t.Fatalf("build job: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handle, err := streamlet.NewRuntime(job).Start(ctx)
	if err != nil {
		t.Fatalf("start runtime: %v", err)
	}
	defer func() { _ = handle.Wait() }()

	input <- streamlet.Data("env", MetricEnvelope{Topic: "metric-test-1", Svc: "ip-metric", Data: []MetricPoint{
		{Time: "2023-01-01 12:00:00", Tag: map[string]string{"tag1": "ip"}, Metric: map[string]float64{"inbps": 1, "outbps": 10}},
	}})
	// The generator rate-limits by wall clock, so the record that closes the
	// first window has to arrive after the interval.
	time.Sleep(watermarkInterval + 50*time.Millisecond)
	input <- streamlet.Data("env", MetricEnvelope{Topic: "metric-test-1", Svc: "ip-metric", Data: []MetricPoint{
		{Time: "2023-01-01 12:01:01", Tag: map[string]string{"tag1": "ip"}, Metric: map[string]float64{"inbps": 2, "outbps": 20}},
	}})

	seen := make(map[string]AggregatedMetric)
	deadline := time.After(3 * time.Second)
	for len(seen) < 2 {
		select {
		case record := <-output:
			if agg, ok := record.Value.(AggregatedMetric); ok {
				seen[agg.Metric] = agg
			}
		case <-deadline:
			t.Fatalf("timed out waiting for aggregates, saw: %+v", seen)
		}
	}
	if seen["inbps"].Value != 1 || seen["inbps"].Count != 1 {
		t.Fatalf("unexpected inbps aggregate: %+v", seen["inbps"])
	}
	if seen["outbps"].Value != 10 || seen["outbps"].Count != 1 {
		t.Fatalf("unexpected outbps aggregate: %+v", seen["outbps"])
	}
	cancel()
}

// TestDorisURLIsCheckedAgainstThePolicy pins the SSRF guard on the address the
// sink PUTs to with the configured credentials.
func TestDorisURLIsCheckedAgainstThePolicy(t *testing.T) {
	previous := dorisURLPolicy
	defer func() { dorisURLPolicy = previous }()

	dorisURLPolicy = safeurl.Policy{AllowPrivate: true}
	for _, raw := range []string{"file:///etc/passwd", "gopher://127.0.0.1:8030/_", "http://169.254.169.254/latest/meta-data/", "http://127.0.0.1:8030", "http://localhost:8030", "http://[::1]:8030", "doris:8030"} {
		cluster := testCluster()
		cluster.DorisFEURL = raw
		if err := cluster.Validate(); err == nil {
			t.Errorf("Validate() accepted dorisFEURL %q", raw)
		}
	}
	// The normal deployment — an FE on a private network — keeps working.
	for _, raw := range []string{"http://10.0.0.5:8030", "https://doris.example.com"} {
		cluster := testCluster()
		cluster.DorisFEURL = raw
		if err := cluster.Validate(); err != nil {
			t.Errorf("Validate() rejected dorisFEURL %q: %v", raw, err)
		}
	}

	// A loopback FE has to be opted in explicitly.
	dorisURLPolicy = safeurl.Policy{AllowedHosts: []string{"127.0.0.1"}, AllowPrivate: true}
	cluster := testCluster()
	cluster.DorisFEURL = "http://127.0.0.1:8030"
	if err := cluster.Validate(); err != nil {
		t.Fatalf("Validate() with allowlist: %v", err)
	}
}

// TestStartRejectsClusterStoredUnderLooserPolicy pins that starting a cluster
// re-checks the stored address against the policy this process runs with.
func TestStartRejectsClusterStoredUnderLooserPolicy(t *testing.T) {
	previous := dorisURLPolicy
	defer func() { dorisURLPolicy = previous }()

	dorisURLPolicy = safeurl.Policy{AllowedHosts: []string{"127.0.0.1"}, AllowPrivate: true}
	repo := NewMemoryRepository()
	cluster := testCluster()
	cluster.DorisFEURL = "http://127.0.0.1:8030"
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	if _, err := repo.SaveRule(t.Context(), testRule("rule-1", cluster.ID)); err != nil {
		t.Fatalf("save rule: %v", err)
	}
	engine := NewEngine(repo, func(ClusterConfig) streamlet.Source {
		return streamlet.ChannelSource("test-source", make(chan streamlet.Record))
	}, func(ClusterConfig, Rule) streamlet.Sink {
		return streamlet.NewSink("capture", func(context.Context, streamlet.Record) error { return nil })
	})

	dorisURLPolicy = safeurl.Policy{AllowPrivate: true}
	if err := engine.StartCluster(t.Context(), cluster.ID); err == nil {
		_ = engine.StopCluster(t.Context(), cluster.ID)
		t.Fatal("start accepted a cluster whose Doris FE is no longer allowed")
	}
}
