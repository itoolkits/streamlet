package doris

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

// Defaults for the batching policy. Doris turns every Stream Load into a tablet
// version, so one request per record is what produces "-235 too many versions";
// batching is the documented way to use it. The idle window keeps a slow stream
// from sitting in the buffer forever, and MaxBatchDelay bounds the latency of a
// steady stream that never reaches BatchSize.
const (
	DefaultBatchSize      = 500
	DefaultBatchBytes     = 8 << 20
	DefaultFlushInterval  = time.Second
	DefaultMaxBatchDelay  = 5 * time.Second
	DefaultRetryBackoff   = 200 * time.Millisecond
	DefaultRequestTimeout = 30 * time.Second
)

// ErrClosed is returned by Consume once Close has run. The sink no longer owns
// an idle timer, so a record that arrived late would sit in the buffer forever;
// reporting it lets the runtime stop instead of silently losing the batch.
var ErrClosed = errors.New("streamlet doris: sink is closed")

// ErrRowsFiltered reports a Stream Load that Doris accepted (Status "Success")
// but that dropped rows on data-quality grounds. The load is done — the batch is
// committed minus the filtered rows — so this is reported rather than retried.
var ErrRowsFiltered = errors.New("streamlet doris: stream load filtered rows")

type SinkConfig struct {
	FEURL       string
	Database    string
	Table       string
	User        string
	Password    string
	Format      string
	Columns     string
	LabelPrefix string
	Headers     map[string]string
	Encode      func(streamlet.Record) ([]byte, error)
	HTTPClient  *http.Client

	// BatchSize is the row count that triggers a flush. <=0 uses DefaultBatchSize.
	BatchSize int
	// BatchBytes is the encoded-payload size that triggers a flush before the row
	// count does. <=0 uses DefaultBatchBytes.
	BatchBytes int
	// FlushInterval is the idle window: once no record arrives for this long, the
	// buffer is written out. <=0 uses DefaultFlushInterval; negative-free zero is
	// the normal case, so the sink always has a time-based trigger.
	FlushInterval time.Duration
	// MaxBatchDelay bounds how long the oldest buffered row may wait, so a stream
	// that keeps trickling (and therefore never goes idle) still lands on time.
	// <=0 uses DefaultMaxBatchDelay.
	MaxBatchDelay time.Duration
	// MaxRetries is the number of extra attempts per batch. Retries reuse the
	// batch label, which is what makes them safe: Doris dedups by label.
	MaxRetries int
	// RetryBackoff is the base delay between attempts, multiplied by the attempt
	// number. <=0 uses DefaultRetryBackoff.
	RetryBackoff time.Duration
	// RequestTimeout bounds one send end to end, including retries and the
	// backoff sleeps between them. It is what the idle timer uses, since that
	// send has no caller context to inherit. <=0 uses DefaultRequestTimeout.
	RequestTimeout time.Duration
}

// streamLoadResponse mirrors the body Doris returns for a Stream Load. The field
// names are the ones StreamLoadContext::to_json writes (verified against the
// Doris 2.0 / 2.1 / 3.0 sources): the counters carry a "Rows" suffix.
type streamLoadResponse struct {
	Status               string `json:"Status"`
	Message              string `json:"Message"`
	ExistingJobStatus    string `json:"ExistingJobStatus"`
	ErrorURL             string `json:"ErrorURL"`
	NumberTotalRows      int    `json:"NumberTotalRows"`
	NumberLoadedRows     int    `json:"NumberLoadedRows"`
	NumberFilteredRows   int    `json:"NumberFilteredRows"`
	NumberUnselectedRows int    `json:"NumberUnselectedRows"`
}

// Sink buffers encoded rows and writes them with one Stream Load per batch. It is
// safe for the parallel consumers of a single node to share.
type Sink struct {
	name   string
	cfg    *SinkConfig
	encode func(streamlet.Record) ([]byte, error)
	client *http.Client
	format string

	batchSize  int
	batchBytes int
	idleWindow time.Duration
	maxDelay   time.Duration
	reqTimeout time.Duration

	mu     sync.Mutex
	buf    []byte // newline-delimited rows, no trailing newline
	rows   int
	size   int
	oldest time.Time
	timer  *time.Timer
	// pending parks an error produced by a send that has no caller to return to
	// (the idle timer), so it surfaces on the next Consume / Flush / Close.
	pending  error
	closed   bool
	labelSeq uint64

	// idle tracks a send the idle timer already started. It is incremented while
	// s.mu is held and only after the closed check, so once Close has set closed
	// no further increment can race with its Wait.
	idle sync.WaitGroup
}

func NewSink(name string, cfg *SinkConfig) *Sink {
	if cfg == nil {
		cfg = &SinkConfig{}
	}
	encode := cfg.Encode
	if encode == nil {
		encode = defaultEncode
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: DefaultRequestTimeout}
	}
	format := cfg.Format
	if format == "" {
		format = "json"
	}
	return &Sink{
		name:       name,
		cfg:        cfg,
		encode:     encode,
		client:     client,
		format:     format,
		batchSize:  positive(cfg.BatchSize, DefaultBatchSize),
		batchBytes: positive(cfg.BatchBytes, DefaultBatchBytes),
		idleWindow: positiveDuration(cfg.FlushInterval, DefaultFlushInterval),
		maxDelay:   positiveDuration(cfg.MaxBatchDelay, DefaultMaxBatchDelay),
		reqTimeout: requestTimeout(cfg, client),
	}
}

// requestTimeout resolves the bound on a single send. An explicit RequestTimeout
// wins; otherwise the HTTP client's own timeout is reused, so a caller that tuned
// the client gets the same bound on the detached idle send.
func requestTimeout(cfg *SinkConfig, client *http.Client) time.Duration {
	if cfg.RequestTimeout > 0 {
		return cfg.RequestTimeout
	}
	if client != nil && client.Timeout > 0 {
		return client.Timeout
	}
	return DefaultRequestTimeout
}

func (s *Sink) Name() string { return s.name }

func (s *Sink) Consume(ctx context.Context, record streamlet.Record) error {
	if err := s.validate(); err != nil {
		return err
	}
	payload, err := s.encode(record)
	if err != nil {
		return err
	}
	payload = bytes.TrimRight(payload, "\r\n")
	if len(payload) == 0 {
		return nil
	}

	s.mu.Lock()
	if s.closed {
		// Close stopped the idle timer, so anything buffered from here on would
		// never be written. Report it rather than dropping the record silently.
		s.mu.Unlock()
		return ErrClosed
	}
	// A flush the idle timer ran on its own has no caller to return to, so its
	// error is parked here and reported on the next record instead of being lost.
	if err := s.takePendingLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.rows > 0 {
		s.buf = append(s.buf, '\n')
	}
	s.buf = append(s.buf, payload...)
	s.rows++
	s.size += len(payload) + 1
	now := time.Now()
	if s.oldest.IsZero() {
		s.oldest = now
	}
	if s.rows < s.batchSize && s.size < s.batchBytes && now.Sub(s.oldest) < s.maxDelay {
		s.armLocked()
		s.mu.Unlock()
		return nil
	}
	batch, label, rows := s.takeBatchLocked()
	s.mu.Unlock()
	return s.send(ctx, batch, label, rows)
}

// Flush implements streamlet.Flusher: the runtime calls it once no further record
// can reach the sink, so a partial batch still lands before the process exits.
func (s *Sink) Flush(ctx context.Context) error {
	s.mu.Lock()
	pending := s.takePendingLocked()
	batch, label, rows := s.takeBatchLocked()
	s.mu.Unlock()
	if len(batch) == 0 {
		return pending
	}
	return errors.Join(pending, s.send(ctx, batch, label, rows))
}

// Close implements streamlet.Closer. It stops the idle timer, flushes what is
// left, and waits for a send the timer had already started so that batch cannot
// land after Close returned (with its error unreported).
func (s *Sink) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	batch, label, rows := s.takeBatchLocked()
	s.mu.Unlock()

	var err error
	if len(batch) > 0 {
		err = s.send(ctx, batch, label, rows)
	}
	// No increment can happen after closed was set above, so this cannot deadlock
	// or miss a send that started a moment earlier.
	s.idle.Wait()

	s.mu.Lock()
	idleErr := s.takePendingLocked()
	s.mu.Unlock()
	return errors.Join(err, idleErr)
}

func (s *Sink) validate() error {
	if s.cfg.FEURL == "" || s.cfg.Database == "" || s.cfg.Table == "" {
		return errors.New("streamlet doris: feurl, database and table are required")
	}
	return nil
}

// armLocked (re)starts the idle timer. Every record pushes it back, so the timer
// only fires once the stream actually goes quiet.
func (s *Sink) armLocked() {
	if s.closed {
		return
	}
	if s.timer == nil {
		s.timer = time.AfterFunc(s.idleWindow, s.flushIdle)
		return
	}
	s.timer.Reset(s.idleWindow)
}

// flushIdle writes the buffer out after the idle window. It runs on the timer
// goroutine, detached from any request, so it carries its own deadline: without
// one the retry loop in send could keep re-sending a batch long after the
// pipeline stopped caring.
func (s *Sink) flushIdle() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	// Counted under s.mu while closed is still false, so Close's Wait sees it.
	s.idle.Add(1)
	batch, label, rows := s.takeBatchLocked()
	s.mu.Unlock()
	if len(batch) == 0 {
		s.idle.Done()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.reqTimeout)
	err := s.send(ctx, batch, label, rows)
	cancel()
	s.idle.Done()
	if err != nil {
		s.mu.Lock()
		s.pending = errors.Join(s.pending, err)
		s.mu.Unlock()
	}
}

// takeBatchLocked detaches the buffered rows and mints the label they will be
// loaded under. The label is fixed per batch so a retry is a duplicate Doris can
// recognise rather than a second insert.
func (s *Sink) takeBatchLocked() ([]byte, string, int) {
	if s.timer != nil {
		s.timer.Stop()
	}
	buf := s.buf
	rows := s.rows
	s.buf = nil
	s.rows = 0
	s.size = 0
	s.oldest = time.Time{}
	if rows == 0 {
		return nil, "", 0
	}
	s.labelSeq++
	prefix := s.cfg.LabelPrefix
	if prefix == "" {
		prefix = "streamlet"
	}
	return buf, fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), s.labelSeq), rows
}

// A batch buffer is deliberately not recycled. The HTTP transport can still be
// reading the request body after RoundTrip has returned — a server that answers
// before it has consumed the whole body leaves the write goroutine mid-read — so
// reusing the backing array for the next batch could rewrite bytes that are
// still on their way to the socket. One allocation per batch is the cheaper
// price.

func (s *Sink) takePendingLocked() error {
	err := s.pending
	s.pending = nil
	return err
}

func (s *Sink) send(ctx context.Context, payload []byte, label string, rows int) error {
	if len(payload) == 0 {
		return nil
	}
	backoff := positiveDuration(s.cfg.RetryBackoff, DefaultRetryBackoff)
	attempts := s.cfg.MaxRetries + 1
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		err := sendStreamLoad(ctx, s.client, s.cfg, s.format, label, payload, attempt > 1)
		if err == nil {
			return nil
		}
		lastErr = err
		// A filtered batch is already committed minus the bad rows, and re-sending
		// it under the same label only earns "label already exists". One attempt
		// is all it deserves.
		if errors.Is(err, ErrRowsFiltered) || attempt == attempts || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
			return errors.Join(lastErr, ctx.Err())
		case <-time.After(backoff * time.Duration(attempt)):
		}
	}
	return fmt.Errorf("streamlet doris: load %d rows failed: %w", rows, lastErr)
}

// maxResponseBytes bounds how much of a Stream Load response is read into memory.
// Doris answers with a small JSON object; a much larger body means something
// between the sink and the FE is answering instead, and that must not be buffered.
const maxResponseBytes = 1 << 20

func sendStreamLoad(ctx context.Context, client *http.Client, cfg *SinkConfig, format, label string, payload []byte, retry bool) error {
	endpoint, err := streamLoadURL(cfg.FEURL, cfg.Database, cfg.Table)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("format", format)
	req.Header.Set("label", label)
	req.Header.Set("read_json_by_line", "true")
	if cfg.Columns != "" {
		req.Header.Set("columns", cfg.Columns)
	}
	for k, v := range cfg.Headers {
		req.Header.Set(k, v)
	}
	if cfg.User != "" || cfg.Password != "" {
		req.SetBasicAuth(cfg.User, cfg.Password)
	}

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("streamlet doris: stream load failed: status=%s body=%s", resp.Status, strings.TrimSpace(string(body)))
	}
	if readErr != nil {
		return fmt.Errorf("streamlet doris: stream load response unreadable: %w", readErr)
	}
	if len(body) > maxResponseBytes {
		return fmt.Errorf("streamlet doris: stream load response is larger than %d bytes", maxResponseBytes)
	}
	// A 2xx with no parsable body is not proof the rows landed: a proxy or a
	// redirected FE can answer 200 with HTML. Treat it as a failure instead of
	// dropping the batch on the floor.
	var parsed streamLoadResponse
	if len(bytes.TrimSpace(body)) == 0 {
		return errors.New("streamlet doris: stream load returned an empty body")
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return fmt.Errorf("streamlet doris: stream load returned a non-JSON body: %w: %s", err, strings.TrimSpace(string(body)))
	}
	// "Publish Timeout" is not a failure: the rows are committed and Doris says no
	// retry is needed, only that visibility may lag. It is the one non-success
	// status that must not be escalated.
	if strings.EqualFold(parsed.Status, "success") || strings.EqualFold(parsed.Status, "publish timeout") {
		// Doris reports Success even when it dropped rows for data quality (that
		// is what max_filter_ratio buys). Those rows are gone, and ErrorURL is the
		// only handle on them, so this has to be an error the caller can see.
		if parsed.NumberFilteredRows > 0 {
			return fmt.Errorf("%w: loaded=%d total=%d filtered=%d error_url=%s",
				ErrRowsFiltered, parsed.NumberLoadedRows, parsed.NumberTotalRows, parsed.NumberFilteredRows, parsed.ErrorURL)
		}
		return nil
	}
	// On a retry the label is the same one the previous attempt used, so
	// "already exists" means that attempt did land: treating it as an error
	// would turn a successful load into an endless retry.
	if retry && isDuplicateLabel(parsed.Status, parsed.Message) {
		return nil
	}
	return fmt.Errorf("streamlet doris: stream load rejected: status=%s message=%s error_url=%s loaded=%d total=%d filtered=%d",
		parsed.Status, parsed.Message, parsed.ErrorURL, parsed.NumberLoadedRows, parsed.NumberTotalRows, parsed.NumberFilteredRows)
}

func isDuplicateLabel(status, message string) bool {
	text := strings.ToLower(status + " " + message)
	return strings.Contains(text, "label already exists") || strings.Contains(text, "duplicate label")
}

func streamLoadURL(baseURL, database, table string) (string, error) {
	base, err := url.Parse(baseURL)
	if err != nil {
		return "", err
	}
	base.Path = path.Join(base.Path, "api", database, table, "_stream_load")
	return base.String(), nil
}

func positive(value, fallback int) int {
	if value > 0 {
		return value
	}
	return fallback
}

func positiveDuration(value, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}
	return fallback
}

func defaultEncode(record streamlet.Record) ([]byte, error) {
	switch value := record.Value.(type) {
	case nil:
		return nil, nil
	case []byte:
		return append([]byte(nil), value...), nil
	case string:
		return []byte(value), nil
	default:
		return json.Marshal(value)
	}
}
