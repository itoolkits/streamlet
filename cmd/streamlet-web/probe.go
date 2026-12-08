package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// probeTimeout bounds one connectivity check. It is short on purpose: a probe
// runs while a cluster is live, and an unreachable endpoint must show up as
// "unreachable" within seconds rather than hold a goroutine for the length of a
// normal client timeout.
const probeTimeout = 3 * time.Second

// maxProbeDetail caps what an external service's error text may contribute to a
// response. The text is the caller's own endpoint talking back, but it is still
// untrusted input and a probe must not become a way to read a long internal
// string out of the process.
const maxProbeDetail = 240

// probeResult is the outcome of one check. Detail carries a short confirmation
// on success ("3 topics reachable"); Error carries the reason on failure.
type probeResult struct {
	Detail string
	Err    error
}

// probeKafka reports whether the cluster's brokers answer and its topics exist.
// It opens its own short-lived client: the running source keeps polling a broker
// it cannot reach forever without reporting an error, so "the runtime is
// running" says nothing about connectivity and has to be asked separately.
func probeKafka(ctx context.Context, cluster ClusterConfig) probeResult {
	if len(cluster.KafkaBrokers) == 0 {
		return probeResult{Err: errors.New("no kafka brokers configured")}
	}
	clientID := "streamlet-web-probe"
	if cluster.KafkaClientID != "" {
		clientID = cluster.KafkaClientID + "-probe"
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(cluster.KafkaBrokers...), kgo.ClientID(clientID))
	if err != nil {
		return probeResult{Err: err}
	}
	defer client.Close()
	if err := client.Ping(ctx); err != nil {
		return probeResult{Err: err}
	}
	if len(cluster.KafkaTopics) == 0 {
		return probeResult{Detail: "broker reachable"}
	}
	// Ping only proves a broker answers. A typo in a topic name is the other
	// half of "it starts but nothing arrives", and metadata is the cheapest way
	// to catch it. Auto-creation stays off, so a missing topic is an error here
	// instead of a topic that silently appears.
	req := kmsg.NewPtrMetadataRequest()
	for _, topic := range cluster.KafkaTopics {
		entry := kmsg.NewMetadataRequestTopic()
		entry.Topic = kmsg.StringPtr(topic)
		req.Topics = append(req.Topics, entry)
	}
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return probeResult{Err: err}
	}
	var problems []string
	for _, topic := range resp.Topics {
		if topic.ErrorCode == 0 {
			continue
		}
		name := ""
		if topic.Topic != nil {
			name = *topic.Topic
		}
		problems = append(problems, fmt.Sprintf("%s (%s)", name, kerr.ErrorForCode(topic.ErrorCode)))
	}
	if len(problems) > 0 {
		return probeResult{Err: fmt.Errorf("topic check failed: %s", strings.Join(problems, ", "))}
	}
	return probeResult{Detail: fmt.Sprintf("%d topics reachable", len(resp.Topics))}
}

// probeDoris reports whether the FE answers and accepts the configured
// credentials for the target table. It asks for the table schema rather than
// the unauthenticated bootstrap endpoint, so a wrong user, password, database
// or table fails here instead of on the first batch of rows.
func probeDoris(ctx context.Context, cluster ClusterConfig) probeResult {
	if cluster.DorisFEURL == "" || cluster.DorisDatabase == "" || cluster.DorisTable == "" {
		return probeResult{Err: errors.New("doris fe url, database and table are required")}
	}
	endpoint, err := dorisSchemaURL(cluster.DorisFEURL, cluster.DorisDatabase, cluster.DorisTable)
	if err != nil {
		return probeResult{Err: err}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return probeResult{Err: err}
	}
	if cluster.DorisUser != "" || cluster.DorisPassword != "" {
		req.SetBasicAuth(cluster.DorisUser, cluster.DorisPassword)
	}
	// The guarded client is what keeps this endpoint from becoming a way to
	// reach the host's own ports or the cloud metadata service: the probe dials
	// through the same policy the sink does.
	resp, err := guardedDorisClient().Do(req)
	if err != nil {
		return probeResult{Err: err}
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return probeResult{Err: fmt.Errorf("doris rejected the credentials (status %d)", resp.StatusCode)}
	case resp.StatusCode < 200 || resp.StatusCode >= 300:
		return probeResult{Err: fmt.Errorf("doris returned status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))}
	case readErr != nil:
		return probeResult{Err: fmt.Errorf("doris response unreadable: %w", readErr)}
	}
	// A 2xx is not proof on its own: a proxy in front of the FE can answer with
	// HTML. Doris wraps its own answers in a small JSON envelope whose status
	// field is 0 on success, and an envelope with a non-zero status is a failure
	// even when the HTTP status said 200.
	var envelope struct {
		Status   *int   `json:"status"`
		Code     *int   `json:"code"`
		Message  string `json:"msg"`
		Message2 string `json:"message"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return probeResult{Err: fmt.Errorf("doris returned a non-JSON body: %s", strings.TrimSpace(string(body)))}
	}
	status := 0
	if envelope.Status != nil {
		status = *envelope.Status
	} else if envelope.Code != nil {
		status = *envelope.Code
	}
	if status != 0 {
		message := envelope.Message
		if message == "" {
			message = envelope.Message2
		}
		return probeResult{Err: fmt.Errorf("doris reported status %d: %s", status, message)}
	}
	return probeResult{Detail: fmt.Sprintf("table %s.%s reachable", cluster.DorisDatabase, cluster.DorisTable)}
}

// dorisSchemaURL builds the schema endpoint for a table. Each path segment is
// escaped so a database or table name containing a slash cannot point the
// request at a different path on the same host.
func dorisSchemaURL(baseURL, database, table string) (string, error) {
	base, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil {
		return "", err
	}
	base.Path = path.Join(base.Path, "api", url.PathEscape(database), url.PathEscape(table), "_schema")
	return base.String(), nil
}

// probeText renders a probe outcome as one short line safe to put in a JSON
// response: newlines and tabs collapse, and the text is cut to a fixed length.
func probeText(text string) string {
	text = strings.TrimSpace(strings.NewReplacer("\n", " ", "\r", " ", "\t", " ").Replace(text))
	for strings.Contains(text, "  ") {
		text = strings.ReplaceAll(text, "  ", " ")
	}
	if len(text) > maxProbeDetail {
		text = text[:maxProbeDetail] + "…"
	}
	return text
}

// connectionFailure reports a short reason when err is a failure to reach an
// external service rather than a fault in this process. Only typed errors are
// matched: a storage layer that happens to return the text "dial tcp ..." must
// still be answered with the generic message, because that text can carry a DSN
// or an internal address nobody outside should read.
//
// The reason deliberately drops the address: which endpoint failed is reported
// by the caller that knows (the probe result, the failing node), and the raw
// text stays in the server log.
func connectionFailure(err error) (string, bool) {
	if err == nil {
		return "", false
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return "host could not be resolved", true
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if reason, ok := connectionFailure(urlErr.Err); ok {
			return reason, true
		}
	}
	switch {
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused", true
	case errors.Is(err, syscall.ECONNRESET):
		return "connection reset by peer", true
	case errors.Is(err, syscall.EHOSTUNREACH), errors.Is(err, syscall.ENETUNREACH):
		return "network unreachable", true
	case errors.Is(err, os.ErrDeadlineExceeded), errors.Is(err, context.DeadlineExceeded):
		return "timed out", true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		if opErr.Op == "dial" {
			return "could not connect", true
		}
		return "connection failed", true
	}
	var kerrErr *kerr.Error
	if errors.As(err, &kerrErr) {
		return "kafka error: " + kerrErr.Error(), true
	}
	return "", false
}
