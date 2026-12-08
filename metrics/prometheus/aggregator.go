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
	"github.com/itoolkits/streamlet/internal/safeurl"
)

const (
	// DefaultMaxConcurrency bounds how many instances one scrape talks to at
	// once. Without a cap a large cluster turns every /metrics request into a
	// burst of hundreds of connections.
	DefaultMaxConcurrency = 8
	// DefaultMaxBodyBytes caps the body accepted from one instance. The response
	// is copied into this process' /metrics output, so an instance that answers
	// with gigabytes must not be able to exhaust memory.
	DefaultMaxBodyBytes = 8 << 20
)

type AggregatorConfig struct {
	Coordinator cluster.Coordinator
	Service     string
	MetricsPath string
	HTTPClient  *http.Client
	Timeout     time.Duration
	InstanceURL func(cluster.ServiceInstance) string
	// AllowedHosts lists hosts or CIDRs that may be scraped even when they are
	// loopback or link-local, which are refused by default. A worker on a
	// private network needs no entry.
	AllowedHosts []string
	// DenyPrivate also refuses private-network targets. Off by default because
	// the workers being scraped normally live on one.
	DenyPrivate bool
	// MaxConcurrency bounds parallel scrapes; <=0 uses DefaultMaxConcurrency.
	MaxConcurrency int
	// MaxBodyBytes caps one instance's response; <=0 uses DefaultMaxBodyBytes.
	MaxBodyBytes int64
}

type Aggregator struct {
	cfg            AggregatorConfig
	client         *http.Client
	policy         safeurl.Policy
	maxConcurrency int
	maxBodyBytes   int64
}

func NewAggregator(cfg AggregatorConfig) http.Handler {
	if cfg.MetricsPath == "" {
		cfg.MetricsPath = "/metrics"
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 2 * time.Second
	}
	if cfg.MaxConcurrency <= 0 {
		cfg.MaxConcurrency = DefaultMaxConcurrency
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = DefaultMaxBodyBytes
	}
	policy := safeurl.Policy{AllowedHosts: cfg.AllowedHosts, AllowPrivate: !cfg.DenyPrivate}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: cfg.Timeout}
	}
	// The instance list is registration data, not operator configuration: anyone
	// who can register an instance chooses the URL this process fetches. Dialing
	// through the policy is what keeps that from reaching the metadata service or
	// a loopback admin port, including after DNS rebinding.
	client = policy.WrapClient(client)
	return &Aggregator{cfg: cfg, client: client, policy: policy, maxConcurrency: cfg.MaxConcurrency, maxBodyBytes: cfg.MaxBodyBytes}
}

func (a *Aggregator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if a == nil || a.cfg.Coordinator == nil {
		http.Error(w, "prometheus aggregator not configured", http.StatusServiceUnavailable)
		return
	}
	// Discovery gets the same budget as one scrape, so a wedged coordinator
	// cannot hold the request open indefinitely.
	ctx, cancel := context.WithTimeout(r.Context(), a.cfg.Timeout)
	defer cancel()
	instances, err := a.cfg.Coordinator.Instances(ctx, a.cfg.Service)
	if err != nil {
		// The backend error can carry a DSN or an internal address.
		http.Error(w, "streamlet prometheus: instance discovery failed", http.StatusBadGateway)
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
	slots := make(chan struct{}, a.maxConcurrency)
	var wg sync.WaitGroup
	for i, instance := range instances {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			case <-ctx.Done():
				results[i] = scrapeResult{service: instance.Service, instanceID: instance.ID, err: ctx.Err()}
				return
			}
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
	if err := a.policy.Check(metricsURL); err != nil {
		result.err = fmt.Errorf("streamlet prometheus: instance %q: %w", instance.ID, err)
		return result
	}
	// The client's timeout covers the whole exchange; this bounds the time an
	// instance can hold a concurrency slot.
	ctx, cancel := context.WithTimeout(ctx, a.cfg.Timeout)
	defer cancel()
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
	body, err := io.ReadAll(io.LimitReader(resp.Body, a.maxBodyBytes+1))
	if err != nil {
		result.err = err
		return result
	}
	if int64(len(body)) > a.maxBodyBytes {
		result.err = fmt.Errorf("streamlet prometheus: scrape %q returned more than %d bytes", instance.ID, a.maxBodyBytes)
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
