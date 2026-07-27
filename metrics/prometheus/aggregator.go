package prometheus

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/itoolkits/streamlet/cluster"
)

type AggregatorConfig struct {
	Coordinator cluster.Coordinator
	Service     string
	MetricsPath string
	HTTPClient  *http.Client
	Timeout     time.Duration
	InstanceURL func(cluster.ServiceInstance) string
}

type Aggregator struct {
	cfg    AggregatorConfig
	client *http.Client
}

func NewAggregator(cfg AggregatorConfig) http.Handler {
	if cfg.MetricsPath == "" {
		cfg.MetricsPath = "/metrics"
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 2 * time.Second
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: cfg.Timeout}
	}
	return &Aggregator{cfg: cfg, client: client}
}

func (a *Aggregator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if a == nil || a.cfg.Coordinator == nil {
		http.Error(w, "prometheus aggregator not configured", http.StatusServiceUnavailable)
		return
	}
	ctx := r.Context()
	instances, err := a.cfg.Coordinator.Instances(ctx, a.cfg.Service)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	results := a.scrape(ctx, instances)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	for _, result := range results {
		if result.body != "" {
			_, _ = io.WriteString(w, result.body)
			if !strings.HasSuffix(result.body, "\n") {
				_, _ = io.WriteString(w, "\n")
			}
		}
		status := "success"
		value := 0
		if result.err != nil {
			status = "error"
			value = 1
		}
		_, _ = fmt.Fprintf(w, "streamlet_metrics_scrape_error{service=%q,instance=%q,status=%q} %d\n", result.service, result.instanceID, status, value)
	}
}

type scrapeResult struct {
	service    string
	instanceID string
	body       string
	err        error
}

func (a *Aggregator) scrape(ctx context.Context, instances []cluster.ServiceInstance) []scrapeResult {
	results := make([]scrapeResult, len(instances))
	var wg sync.WaitGroup
	for i, instance := range instances {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = a.scrapeInstance(ctx, instance)
		}()
	}
	wg.Wait()
	return results
}

func (a *Aggregator) scrapeInstance(ctx context.Context, instance cluster.ServiceInstance) scrapeResult {
	result := scrapeResult{service: instance.Service, instanceID: instance.ID}
	metricsURL := a.instanceURL(instance)
	if metricsURL == "" {
		result.err = fmt.Errorf("streamlet prometheus: instance %q has no metrics url", instance.ID)
		return result
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, metricsURL, nil)
	if err != nil {
		result.err = err
		return result
	}
	resp, err := a.client.Do(req)
	if err != nil {
		result.err = err
		return result
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		result.err = fmt.Errorf("streamlet prometheus: scrape %q returned %s", instance.ID, resp.Status)
		return result
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		result.err = err
		return result
	}
	result.body = string(body)
	return result
}

func (a *Aggregator) instanceURL(instance cluster.ServiceInstance) string {
	if a.cfg.InstanceURL != nil {
		return a.cfg.InstanceURL(instance)
	}
	if value := strings.TrimSpace(instance.Meta["metrics_url"]); value != "" {
		return value
	}
	if value := strings.TrimSpace(instance.Meta["metrics_addr"]); value != "" {
		return joinMetricsURL(value, a.cfg.MetricsPath)
	}
	return joinMetricsURL(instance.Address, a.cfg.MetricsPath)
}

func joinMetricsURL(addr, metricsPath string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ""
	}
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		addr = "http://" + addr
	}
	parsed, err := url.Parse(addr)
	if err != nil {
		return ""
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/") + "/" + strings.TrimLeft(metricsPath, "/")
	return parsed.String()
}
