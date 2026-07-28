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
