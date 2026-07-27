package main

import (
	"testing"
	"time"
)

func TestRuleValidationAndMatching(t *testing.T) {
	rule := Rule{
		ID:          "rule-1",
		ClusterID:   "cluster-1",
		Name:        "ingress sum",
		Topic:       "metric-test-1",
		Service:     "ip-metric",
		Metrics:     []string{"outbps", "inbps"},
		TagKeys:     []string{"tag2", "tag1"},
		Aggregation: "sum",
		WindowType:  "sliding",
		WindowSize:  "1m",
		WindowSlide: "30s",
		Enabled:     true,
	}
	rule.Normalize(time.Unix(100, 0))
	if err := rule.Validate(); err != nil {
		t.Fatalf("validate rule: %v", err)
	}
	record := MetricRecord{Topic: "metric-test-1", Service: "ip-metric", Tag: map[string]string{"tag1": "ip", "tag2": "cluster"}, Metric: map[string]float64{"inbps": 10, "outbps": 20}}
	if !rule.Matches(record) {
		t.Fatal("rule should match record")
	}
	matched := rule.MatchedMetrics(record)
	if len(matched) != 2 || matched[0] != "inbps" || matched[1] != "outbps" {
		t.Fatalf("matched metrics = %v", matched)
	}
	if got, want := rule.GroupKey(record, "inbps"), "rule-1|inbps|tag1=ip|tag2=cluster"; got != want {
		t.Fatalf("group key = %q, want %q", got, want)
	}
}

func TestDirectRuleValidationSkipsWindowConfig(t *testing.T) {
	rule := Rule{ClusterID: "cluster-1", Name: "raw bandwidth", Metrics: []string{"inbps", "outbps"}, TagKeys: []string{"tag1", "tag2"}, WriteMode: "direct"}
	rule.Normalize(time.Unix(100, 0))
	if err := rule.Validate(); err != nil {
		t.Fatalf("validate direct rule: %v", err)
	}
	if rule.writeMode() != "direct" {
		t.Fatalf("write mode = %q", rule.writeMode())
	}
}

func TestRuleValidationRejectsBadWindow(t *testing.T) {
	rule := Rule{ClusterID: "cluster-1", Name: "bad", Metric: "inbps", Aggregation: "sum", WindowType: "sliding", WindowSize: "1m"}
	rule.Normalize(time.Unix(100, 0))
	if err := rule.Validate(); err == nil {
		t.Fatal("expected missing sliding window slide to fail")
	}
}

func TestClusterValidation(t *testing.T) {
	cluster := ClusterConfig{Name: "prod", KafkaBrokers: []string{"127.0.0.1:9092"}, KafkaTopics: []string{"metrics"}, KafkaConsumerGroup: "streamlet", DorisFEURL: "http://doris", DorisDatabase: "ods", DorisTable: "metrics"}
	cluster.Normalize(time.Unix(100, 0))
	if err := cluster.Validate(); err != nil {
		t.Fatalf("validate cluster: %v", err)
	}
}
