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
	DefaultBatchSize     = 500
	DefaultBatchBytes    = 8 << 20
	DefaultFlushInterval = time.Second
	DefaultMaxBatchDelay = 5 * time.Second
	DefaultRetryBackoff  = 200 * time.Millisecond
)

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
}

type streamLoadResponse struct {
	Status         string `json:"Status"`
	Message        string `json:"Message"`
	ErrorURL       string `json:"ErrorURL"`
	NumberTotal    int    `json:"NumberTotal"`
	NumberLoaded   int    `json:"NumberLoaded"`
	NumberFiltered int    `json:"NumberFiltered"`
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
	idle       time.Duration
	maxDelay   time.Duration

	mu       sync.Mutex
	rows     [][]byte
	size     int
	oldest   time.Time
	timer    *time.Timer
	pending  error
	closed   bool
	labelSeq uint64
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
		client = &http.Client{Timeout: 30 * time.Second}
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
		idle:       positiveDuration(cfg.FlushInterval, DefaultFlushInterval),
		maxDelay:   positiveDuration(cfg.MaxBatchDelay, DefaultMaxBatchDelay),
	}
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
	// A flush the idle timer ran on its own has no caller to return to, so its
	// error is parked here and reported on the next record instead of being lost.
	if err := s.takePendingLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	s.rows = append(s.rows, payload)
	s.size += len(payload) + 1
	now := time.Now()
	if s.oldest.IsZero() {
		s.oldest = now
	}
	if len(s.rows) < s.batchSize && s.size < s.batchBytes && now.Sub(s.oldest) < s.maxDelay {
		s.armLocked()
		s.mu.Unlock()
		return nil
	}
	batch, label := s.takeBatchLocked()
	s.mu.Unlock()
	return s.send(ctx, batch, label)
}

// Flush implements streamlet.Flusher: the runtime calls it once no further record
// can reach the sink, so a partial batch still lands before the process exits.
func (s *Sink) Flush(ctx context.Context) error {
	s.mu.Lock()
	pending := s.takePendingLocked()
	batch, label := s.takeBatchLocked()
	s.mu.Unlock()
	if len(batch) == 0 {
		return pending
	}
	return errors.Join(pending, s.send(ctx, batch, label))
}

// Close implements streamlet.Closer. It flushes what is left and stops the idle
// timer so no goroutine outlives the pipeline.
func (s *Sink) Close(ctx context.Context) error {
	err := s.Flush(ctx)
	s.mu.Lock()
	s.closed = true
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	s.mu.Unlock()
	return err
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
		s.timer = time.AfterFunc(s.idle, s.flushIdle)
		return
	}
	s.timer.Reset(s.idle)
}

// flushIdle writes the buffer out after the idle window. It runs on the timer
// goroutine, detached from any request, so it uses the client timeout as its bound.
func (s *Sink) flushIdle() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	batch, label := s.takeBatchLocked()
	s.mu.Unlock()
	if len(batch) == 0 {
		return
	}
	if err := s.send(context.Background(), batch, label); err != nil {
		s.mu.Lock()
		s.pending = errors.Join(s.pending, err)
		s.mu.Unlock()
	}
}

// takeBatchLocked detaches the buffered rows and mints the label they will be
// loaded under. The label is fixed per batch so a retry is a duplicate Doris can
// recognise rather than a second insert.
func (s *Sink) takeBatchLocked() ([][]byte, string) {
	if s.timer != nil {
		s.timer.Stop()
	}
	rows := s.rows
	s.rows = nil
	s.size = 0
	s.oldest = time.Time{}
	if len(rows) == 0 {
		return nil, ""
	}
	s.labelSeq++
	prefix := s.cfg.LabelPrefix
	if prefix == "" {
		prefix = "streamlet"
	}
	return rows, fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), s.labelSeq)
}

func (s *Sink) takePendingLocked() error {
	err := s.pending
	s.pending = nil
	return err
}

func (s *Sink) send(ctx context.Context, rows [][]byte, label string) error {
	if len(rows) == 0 {
		return nil
	}
	// read_json_by_line is set on the request, so newline-delimited rows are what
	// Doris expects for every supported format here.
	payload := bytes.Join(rows, []byte("\n"))
	backoff := positiveDuration(s.cfg.RetryBackoff, DefaultRetryBackoff)
	attempts := s.cfg.MaxRetries + 1
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		err := sendStreamLoad(ctx, s.client, s.cfg, s.format, label, payload, attempt > 1)
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt == attempts || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
			return errors.Join(lastErr, ctx.Err())
		case <-time.After(backoff * time.Duration(attempt)):
		}
	}
	return fmt.Errorf("streamlet doris: load %d rows failed: %w", len(rows), lastErr)
}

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

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("streamlet doris: stream load failed: status=%s body=%s", resp.Status, strings.TrimSpace(string(body)))
	}
	var parsed streamLoadResponse
	if len(body) > 0 && json.Unmarshal(body, &parsed) == nil {
		if strings.EqualFold(parsed.Status, "success") {
			return nil
		}
		// On a retry the label is the same one the previous attempt used, so
		// "already exists" means that attempt did land: treating it as an error
		// would turn a successful load into an endless retry.
		if retry && isDuplicateLabel(parsed.Status, parsed.Message) {
			return nil
		}
		return fmt.Errorf("streamlet doris: stream load rejected: status=%s message=%s error_url=%s loaded=%d total=%d filtered=%d", parsed.Status, parsed.Message, parsed.ErrorURL, parsed.NumberLoaded, parsed.NumberTotal, parsed.NumberFiltered)
	}
	return nil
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
