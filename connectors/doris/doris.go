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
	"time"

	streamlet "github.com/itoolkits/streamlet"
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

	BatchSize    int
	MaxRetries   int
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

func NewSink(name string, cfg *SinkConfig) streamlet.Sink {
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
	return streamlet.NewSink(name, func(ctx context.Context, record streamlet.Record) error {
		if cfg.FEURL == "" || cfg.Database == "" || cfg.Table == "" {
			return errors.New("streamlet doris: feurl, database and table are required")
		}
		payload, err := encode(record)
		if err != nil {
			return err
		}
		return sendStreamLoad(ctx, client, cfg, format, payload)
	})
}

func sendStreamLoad(ctx context.Context, client *http.Client, cfg *SinkConfig, format string, payload []byte) error {
	endpoint, err := streamLoadURL(cfg.FEURL, cfg.Database, cfg.Table)
	if err != nil {
		return err
	}
	label := cfg.LabelPrefix
	if label == "" {
		label = "streamlet"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("format", format)
	req.Header.Set("label", fmt.Sprintf("%s-%d", label, time.Now().UnixNano()))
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
		if parsed.Status != "Success" && !strings.EqualFold(parsed.Status, "success") {
			return fmt.Errorf("streamlet doris: stream load rejected: status=%s message=%s error_url=%s loaded=%d total=%d filtered=%d", parsed.Status, parsed.Message, parsed.ErrorURL, parsed.NumberLoaded, parsed.NumberTotal, parsed.NumberFiltered)
		}
	}
	return nil
}

func streamLoadURL(baseURL, database, table string) (string, error) {
	base, err := url.Parse(baseURL)
	if err != nil {
		return "", err
	}
	base.Path = path.Join(base.Path, "api", database, table, "_stream_load")
	return base.String(), nil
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
