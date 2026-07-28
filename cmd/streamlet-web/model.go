package main

import (
	"sort"
	"strings"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

type ClusterConfig struct {
	ID                 string   `json:"id"`
	Name               string   `json:"name"`
	Service            string   `json:"service"`
	KafkaBrokers       []string `json:"kafkaBrokers"`
	KafkaTopics        []string `json:"kafkaTopics"`
	KafkaConsumerGroup string   `json:"kafkaConsumerGroup"`
	KafkaClientID      string   `json:"kafkaClientID"`
	DorisFEURL         string   `json:"dorisFEURL"`
	DorisDatabase      string   `json:"dorisDatabase"`
	DorisTable         string   `json:"dorisTable"`
	DorisUser          string   `json:"dorisUser,omitempty"`
	// DorisPassword is accepted from clients and persisted, but never served
	// back: Redacted clears it and reports DorisPasswordSet instead.
	DorisPassword    string `json:"dorisPassword,omitempty"`
	DorisPasswordSet bool   `json:"dorisPasswordSet,omitempty"`
	DorisFormat      string `json:"dorisFormat"`
	DorisColumns     string `json:"dorisColumns,omitempty"`
	// DorisBatchSize, DorisFlushInterval and DorisMaxRetries tune the sink's
	// batching: rows are held until the count is reached or the stream stays quiet
	// for the interval. Zero/empty keeps the connector defaults, which is what most
	// clusters want; the fields exist because the right batch size depends on how
	// many tablet versions the target table can absorb.
	DorisBatchSize     int       `json:"dorisBatchSize,omitempty"`
	DorisFlushInterval string    `json:"dorisFlushInterval,omitempty"`
	DorisMaxRetries    int       `json:"dorisMaxRetries,omitempty"`
	Enabled            bool      `json:"enabled"`
	CreatedAt          time.Time `json:"createdAt"`
	UpdatedAt          time.Time `json:"updatedAt"`
}

// Redacted returns a copy safe to serve over the API. The stored password stays
// inside the process; clients only learn whether one is configured.
func (c ClusterConfig) Redacted() ClusterConfig {
	c.DorisPasswordSet = c.DorisPassword != ""
	c.DorisPassword = ""
	return c
}

// RedactClusters redacts a slice in place and returns it, so list handlers
// cannot forget a single element.
func RedactClusters(clusters []ClusterConfig) []ClusterConfig {
	for i := range clusters {
		clusters[i] = clusters[i].Redacted()
	}
	return clusters
}

type Rule struct {
	ID          string    `json:"id"`
	ClusterID   string    `json:"clusterID"`
	Name        string    `json:"name"`
	Topic       string    `json:"topic,omitempty"`
	Service     string    `json:"service,omitempty"`
	Metric      string    `json:"metric,omitempty"`
	Metrics     []string  `json:"metrics,omitempty"`
	TagKeys     []string  `json:"tagKeys"`
	WriteMode   string    `json:"writeMode"`
	Aggregation string    `json:"aggregation"`
	WindowType  string    `json:"windowType"`
	WindowSize  string    `json:"windowSize"`
	WindowSlide string    `json:"windowSlide,omitempty"`
	Delay       string    `json:"delay,omitempty"`
	Enabled     bool      `json:"enabled"`
	CreatedAt   time.Time `json:"createdAt"`
	UpdatedAt   time.Time `json:"updatedAt"`
}

type MetricEnvelope struct {
	Topic string        `json:"topic"`
	Svc   string        `json:"svc"`
	Data  []MetricPoint `json:"data"`
}

type MetricPoint struct {
	Time   string             `json:"time"`
	Tag    map[string]string  `json:"tag"`
	Metric map[string]float64 `json:"metric"`
}

type MetricRecord struct {
	Topic     string             `json:"topic"`
	Service   string             `json:"service"`
	Timestamp time.Time          `json:"timestamp"`
	Tag       map[string]string  `json:"tag"`
	Metric    map[string]float64 `json:"metric"`
}

type RuleMetric struct {
	RuleID      string            `json:"ruleID"`
	ClusterID   string            `json:"clusterID"`
	Topic       string            `json:"topic"`
	Service     string            `json:"service"`
	Metric      string            `json:"metric"`
	Aggregation string            `json:"aggregation"`
	Tag         map[string]string `json:"tag"`
	Value       float64           `json:"value"`
	Timestamp   time.Time         `json:"timestamp"`
}

type AggregatedMetric struct {
	RuleID      string            `json:"ruleID"`
	ClusterID   string            `json:"clusterID"`
	Metric      string            `json:"metric"`
	Aggregation string            `json:"aggregation"`
	Tag         map[string]string `json:"tag"`
	Value       float64           `json:"value"`
	Count       int               `json:"count"`
	WindowStart time.Time         `json:"windowStart"`
	WindowEnd   time.Time         `json:"windowEnd"`
}

type DirectDorisRow map[string]any

type RuntimeSummary struct {
	ClusterID string `json:"clusterID"`
	Name      string `json:"name"`
	Running   bool   `json:"running"`
	Error     string `json:"error,omitempty"`
	Nodes     int    `json:"nodes"`
	In        uint64 `json:"in"`
	Out       uint64 `json:"out"`
	Errors    uint64 `json:"errors"`
}

type RuntimeTotals struct {
	Nodes      int    `json:"nodes"`
	In         uint64 `json:"in"`
	Out        uint64 `json:"out"`
	Errors     uint64 `json:"errors"`
	QueueDepth int    `json:"queueDepth"`
}

type RuntimeNodeDetail struct {
	Name        string            `json:"name"`
	Kind        string            `json:"kind"`
	Parallelism int               `json:"parallelism"`
	QueueSize   int               `json:"queueSize"`
	QueueDepth  int               `json:"queueDepth"`
	In          uint64            `json:"in"`
	Out         uint64            `json:"out"`
	Errors      uint64            `json:"errors"`
	State       string            `json:"state"`
	LastError   string            `json:"lastError,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
}

type RuntimeEdgeDetail struct {
	From    string `json:"from"`
	To      string `json:"to"`
	Mode    string `json:"mode"`
	HashKey string `json:"hashKey,omitempty"`
}

type RuntimeDetail struct {
	ClusterID string                    `json:"clusterID"`
	Name      string                    `json:"name"`
	Running   bool                      `json:"running"`
	Error     string                    `json:"error,omitempty"`
	JobName   string                    `json:"jobName,omitempty"`
	Totals    RuntimeTotals             `json:"totals"`
	Nodes     []RuntimeNodeDetail       `json:"nodes"`
	Edges     []RuntimeEdgeDetail       `json:"edges"`
	Snapshot  streamlet.RuntimeSnapshot `json:"snapshot"`
}

func (c *ClusterConfig) Normalize(now time.Time) {
	c.ID = strings.TrimSpace(c.ID)
	c.Name = strings.TrimSpace(c.Name)
	c.Service = strings.TrimSpace(c.Service)
	c.KafkaBrokers = cleanStrings(c.KafkaBrokers)
	c.KafkaTopics = cleanStrings(c.KafkaTopics)
	c.KafkaConsumerGroup = strings.TrimSpace(c.KafkaConsumerGroup)
	c.KafkaClientID = strings.TrimSpace(c.KafkaClientID)
	c.DorisFEURL = strings.TrimSpace(c.DorisFEURL)
	c.DorisDatabase = strings.TrimSpace(c.DorisDatabase)
	c.DorisTable = strings.TrimSpace(c.DorisTable)
	c.DorisUser = strings.TrimSpace(c.DorisUser)
	c.DorisFormat = strings.TrimSpace(c.DorisFormat)
	c.DorisColumns = strings.TrimSpace(c.DorisColumns)
	c.DorisFlushInterval = strings.TrimSpace(c.DorisFlushInterval)
	if c.DorisBatchSize < 0 {
		c.DorisBatchSize = 0
	}
	if c.DorisMaxRetries < 0 {
		c.DorisMaxRetries = 0
	}
	// DorisPasswordSet is derived on the way out; never trust or persist it.
	c.DorisPasswordSet = false
	if c.Service == "" {
		c.Service = "metrics"
	}
	if c.DorisFormat == "" {
		c.DorisFormat = "json"
	}
	if c.CreatedAt.IsZero() {
		c.CreatedAt = now
	}
	c.UpdatedAt = now
}

func (c ClusterConfig) Validate() error {
	if strings.TrimSpace(c.Name) == "" {
		return invalidf("cluster name is required")
	}
	if len(c.KafkaBrokers) == 0 {
		return invalidf("at least one kafka broker is required")
	}
	if len(c.KafkaTopics) == 0 {
		return invalidf("at least one kafka topic is required")
	}
	if strings.TrimSpace(c.KafkaConsumerGroup) == "" {
		return invalidf("kafka consumer group is required")
	}
	if strings.TrimSpace(c.DorisFEURL) == "" || strings.TrimSpace(c.DorisDatabase) == "" || strings.TrimSpace(c.DorisTable) == "" {
		return invalidf("doris fe url, database and table are required")
	}
	if c.DorisFlushInterval != "" {
		interval, err := time.ParseDuration(c.DorisFlushInterval)
		if err != nil || interval <= 0 {
			return invalidf("invalid dorisFlushInterval %q", c.DorisFlushInterval)
		}
	}
	return nil
}

func (r *Rule) Normalize(now time.Time) {
	r.ID = strings.TrimSpace(r.ID)
	r.ClusterID = strings.TrimSpace(r.ClusterID)
	r.Name = strings.TrimSpace(r.Name)
	r.Topic = strings.TrimSpace(r.Topic)
	r.Service = strings.TrimSpace(r.Service)
	r.Metric = strings.TrimSpace(r.Metric)
	r.Metrics = cleanStrings(r.Metrics)
	if r.Metric != "" && len(r.Metrics) == 0 {
		r.Metrics = []string{r.Metric}
	}
	if r.Metric == "" && len(r.Metrics) == 1 {
		r.Metric = r.Metrics[0]
	}
	r.TagKeys = cleanStrings(r.TagKeys)
	r.WriteMode = strings.ToLower(strings.TrimSpace(r.WriteMode))
	r.Aggregation = strings.ToLower(strings.TrimSpace(r.Aggregation))
	r.WindowType = strings.ToLower(strings.TrimSpace(r.WindowType))
	r.WindowSize = strings.TrimSpace(r.WindowSize)
	r.WindowSlide = strings.TrimSpace(r.WindowSlide)
	r.Delay = strings.TrimSpace(r.Delay)
	if r.Aggregation == "" {
		r.Aggregation = "sum"
	}
	if r.WindowType == "" {
		r.WindowType = "tumbling"
	}
	if r.CreatedAt.IsZero() {
		r.CreatedAt = now
	}
	r.UpdatedAt = now
}

func (r Rule) Validate() error {
	if strings.TrimSpace(r.ClusterID) == "" {
		return invalidf("rule clusterID is required")
	}
	if strings.TrimSpace(r.Name) == "" {
		return invalidf("rule name is required")
	}
	if len(r.MetricNames()) == 0 {
		return invalidf("rule metrics is required")
	}
	mode := r.writeMode()
	if mode != "aggregate" && mode != "direct" {
		return invalidf("unsupported writeMode %q", r.WriteMode)
	}
	if strings.ToLower(r.Aggregation) == "" {
		r.Aggregation = "sum"
	}
	if mode == "direct" {
		return nil
	}
	switch strings.ToLower(r.Aggregation) {
	case "sum", "count", "avg", "min", "max":
	default:
		return invalidf("unsupported aggregation %q", r.Aggregation)
	}
	size, err := time.ParseDuration(r.WindowSize)
	if err != nil || size <= 0 {
		return invalidf("invalid windowSize %q", r.WindowSize)
	}
	switch strings.ToLower(r.WindowType) {
	case "tumbling":
	case "sliding":
		slide, err := time.ParseDuration(r.WindowSlide)
		if err != nil || slide <= 0 {
			return invalidf("invalid windowSlide %q", r.WindowSlide)
		}
	default:
		return invalidf("unsupported windowType %q", r.WindowType)
	}
	if r.Delay != "" {
		delay, err := time.ParseDuration(r.Delay)
		if err != nil || delay < 0 {
			return invalidf("invalid delay %q", r.Delay)
		}
	}
	return nil
}

func (r Rule) MetricNames() []string {
	metrics := cleanStrings(r.Metrics)
	if strings.TrimSpace(r.Metric) != "" {
		metrics = cleanStrings(append(metrics, r.Metric))
	}
	return metrics
}

func (r Rule) writeMode() string {
	mode := strings.ToLower(strings.TrimSpace(r.WriteMode))
	if mode == "" {
		return "aggregate"
	}
	return mode
}

func (r Rule) WindowDurations() (time.Duration, time.Duration, time.Duration, error) {
	size, err := time.ParseDuration(r.WindowSize)
	if err != nil {
		return 0, 0, 0, err
	}
	slide := size
	if strings.EqualFold(r.WindowType, "sliding") {
		slide, err = time.ParseDuration(r.WindowSlide)
		if err != nil {
			return 0, 0, 0, err
		}
	}
	var delay time.Duration
	if r.Delay != "" {
		delay, err = time.ParseDuration(r.Delay)
		if err != nil {
			return 0, 0, 0, err
		}
	}
	return size, slide, delay, nil
}

func (r Rule) Matches(record MetricRecord) bool {
	return len(r.MatchedMetrics(record)) > 0
}

func (r Rule) MatchedMetrics(record MetricRecord) []string {
	if r.Topic != "" && r.Topic != record.Topic {
		return nil
	}
	if r.Service != "" && r.Service != record.Service {
		return nil
	}
	metrics := r.MetricNames()
	out := make([]string, 0, len(metrics))
	for _, metric := range metrics {
		if _, ok := record.Metric[metric]; ok {
			out = append(out, metric)
		}
	}
	return out
}

func (r Rule) GroupKey(record MetricRecord, metric string) string {
	parts := []string{r.ID, metric}
	for _, key := range r.TagKeys {
		parts = append(parts, key+"="+record.Tag[key])
	}
	return strings.Join(parts, "|")
}

func (r Rule) TagsFor(record MetricRecord) map[string]string {
	out := make(map[string]string, len(r.TagKeys))
	for _, key := range r.TagKeys {
		if value, ok := record.Tag[key]; ok {
			out[key] = value
		}
	}
	return out
}

func cleanStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
