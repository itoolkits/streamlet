package syslog

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

const (
	// DefaultBufferSize is the datagram buffer size of a UDP source.
	DefaultBufferSize = 64 * 1024
	// DefaultMaxConnections bounds the connections a TCP source serves at once.
	DefaultMaxConnections = 128
	// maxPRI is the largest PRI value RFC 5424 allows: facility 23, severity 7.
	maxPRI = 191
	// acceptPollInterval is how often a blocked accept checks for cancellation.
	acceptPollInterval = 250 * time.Millisecond
)

type SourceConfig struct {
	Network    string
	Addr       string
	BufferSize int
	// MaxConnections bounds how many TCP connections are served at once. Extra
	// connections wait in the listener backlog instead of being dropped.
	// <=0 uses DefaultMaxConnections.
	MaxConnections int
	Decode         func([]byte) (streamlet.Record, error)
	// OnDecodeError, when set, is called for every datagram or line the decoder
	// rejected. The source skips it either way; the callback only decides who
	// learns about it. It must not block.
	OnDecodeError func(data []byte, err error)
	// Stats, when set, receives the counters for what the source had to skip.
	Stats *SourceStats
}

// SourceStats counts what a source had to drop to stay alive. The counters are
// cumulative and safe for concurrent use.
type SourceStats struct {
	// DecodeErrors counts datagrams and lines the decoder rejected.
	DecodeErrors atomic.Int64
	// ConnErrors counts TCP connections that ended on a read error (a line longer
	// than bufio's limit, a reset, ...). The source keeps serving other peers.
	ConnErrors atomic.Int64
}

func NewSource(name string, cfg *SourceConfig) streamlet.Source {
	if cfg == nil {
		cfg = &SourceConfig{}
	}
	network := cfg.Network
	if network == "" {
		network = "udp"
	}
	addr := cfg.Addr
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	decode := cfg.Decode
	if decode == nil {
		decode = Parse
	}
	stats := cfg.Stats
	if stats == nil {
		stats = &SourceStats{}
	}
	return streamlet.NewSource(name, func(ctx context.Context, emit func(streamlet.Record) error) error {
		listener, err := net.ListenPacket(network, addr)
		if err != nil {
			if strings.HasPrefix(network, "tcp") {
				return runSyslogTCP(ctx, network, addr, cfg, decode, stats, emit)
			}
			return err
		}
		defer listener.Close()

		bufSize := cfg.BufferSize
		if bufSize <= 0 {
			bufSize = DefaultBufferSize
		}
		buf := make([]byte, bufSize)
		for {
			if err := listener.SetDeadline(time.Now().Add(acceptPollInterval)); err != nil {
				return err
			}
			n, remote, err := listener.ReadFrom(buf)
			if err != nil {
				var ne net.Error
				if errors.As(err, &ne) && ne.Timeout() {
					select {
					case <-ctx.Done():
						return ctx.Err()
					default:
						continue
					}
				}
				if errors.Is(err, net.ErrClosed) {
					return nil
				}
				return err
			}
			record, err := decode(buf[:n])
			if err != nil {
				// One malformed datagram is not a reason to stop listening: a
				// single bad sender would take the whole job down.
				stats.DecodeErrors.Add(1)
				if cfg.OnDecodeError != nil {
					cfg.OnDecodeError(append([]byte(nil), buf[:n]...), err)
				}
				continue
			}
			ensureMeta(&record)
			record.Meta["transport"] = network
			record.Meta["remote_addr"] = remote.String()
			if record.Timestamp.IsZero() {
				record.Timestamp = time.Now()
			}
			if err := emit(record); err != nil {
				return err
			}
		}
	})
}

func runSyslogTCP(ctx context.Context, network, addr string, cfg *SourceConfig, decode func([]byte) (streamlet.Record, error), stats *SourceStats, emit func(streamlet.Record) error) error {
	listener, err := net.Listen(network, addr)
	if err != nil {
		return err
	}
	maxConns := cfg.MaxConnections
	if maxConns <= 0 {
		maxConns = DefaultMaxConnections
	}

	var (
		mu    sync.Mutex
		conns = make(map[net.Conn]struct{})
		wg    sync.WaitGroup
	)
	closeConns := func() {
		mu.Lock()
		for c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
	}
	// Readers block in Scan until their peer sends something, so a cancelled
	// context has to close the connections; otherwise the wait below would hang
	// until every client disconnected on its own.
	stop := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			closeConns()
		case <-stop:
		}
	}()
	defer func() {
		close(stop)
		_ = listener.Close()
		closeConns()
		wg.Wait()
	}()

	errCh := make(chan error, 1)
	sem := make(chan struct{}, maxConns)
	for {
		if tcpl, ok := listener.(*net.TCPListener); ok {
			_ = tcpl.SetDeadline(time.Now().Add(acceptPollInterval))
		}
		conn, err := listener.Accept()
		if err != nil {
			select {
			case runErr := <-errCh:
				return runErr
			default:
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
					continue
				}
			}
			if errors.Is(err, net.ErrClosed) {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return nil
			}
			return err
		}
		select {
		case sem <- struct{}{}:
		case runErr := <-errCh:
			_ = conn.Close()
			return runErr
		case <-ctx.Done():
			_ = conn.Close()
			return ctx.Err()
		}

		mu.Lock()
		conns[conn] = struct{}{}
		mu.Unlock()
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			defer func() { <-sem }()
			defer func() {
				mu.Lock()
				delete(conns, c)
				mu.Unlock()
				_ = c.Close()
			}()
			if err := serveConn(c, network, decode, cfg.OnDecodeError, stats, emit); err != nil {
				trySendError(errCh, err)
			}
		}(conn)
	}
}

// serveConn reads newline-delimited messages from one connection. A decode error
// costs that line, not the connection; only an emit error stops the source.
func serveConn(c net.Conn, network string, decode func([]byte) (streamlet.Record, error), onDecodeError func([]byte, error), stats *SourceStats, emit func(streamlet.Record) error) error {
	scanner := bufio.NewScanner(c)
	for scanner.Scan() {
		data := scanner.Bytes()
		record, err := decode(data)
		if err != nil {
			stats.DecodeErrors.Add(1)
			if onDecodeError != nil {
				onDecodeError(append([]byte(nil), data...), err)
			}
			continue
		}
		ensureMeta(&record)
		record.Meta["transport"] = network
		record.Meta["remote_addr"] = c.RemoteAddr().String()
		if record.Timestamp.IsZero() {
			record.Timestamp = time.Now()
		}
		if err := emit(record); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		if errors.Is(err, net.ErrClosed) || errors.Is(err, context.Canceled) {
			return nil
		}
		// A peer that resets the connection, or sends a line longer than bufio
		// accepts, costs that connection only.
		stats.ConnErrors.Add(1)
	}
	return nil
}

func trySendError(errCh chan<- error, err error) {
	select {
	case errCh <- err:
	default:
	}
}

// Parse turns one syslog message into a record. The value stays the message
// with the PRI stripped, as before; the timestamp, when the message carries one
// in RFC 3164 or RFC 5424 form, lands in record.Timestamp.
func Parse(data []byte) (streamlet.Record, error) {
	message := strings.TrimSpace(string(data))
	record := streamlet.Data("", message)
	if strings.HasPrefix(message, "<") {
		if end := strings.IndexByte(message, '>'); end > 1 {
			pri := message[1:end]
			value, err := strconv.Atoi(pri)
			if err != nil || value < 0 || value > maxPRI {
				return streamlet.Record{}, fmt.Errorf("streamlet syslog: invalid PRI %q, want 0..%d", pri, maxPRI)
			}
			record.Meta = map[string]string{"pri": pri}
			message = strings.TrimSpace(message[end+1:])
			record.Value = message
		}
	}
	if record.Meta == nil {
		record.Meta = make(map[string]string)
	}
	record.Meta["connector"] = "syslog"
	record.Timestamp = parseTimestamp(message)
	return record, nil
}

// parseTimestamp returns the timestamp of an RFC 5424 or RFC 3164 message, or
// the zero time when there is none. Callers treat a zero timestamp as "arrival
// time", so a wrong guess here only costs accuracy, never data.
func parseTimestamp(message string) time.Time {
	if ts, ok := parseRFC5424Timestamp(message); ok {
		return ts
	}
	if ts, ok := parseRFC3164Timestamp(message); ok {
		return ts
	}
	return time.Time{}
}

// parseRFC5424Timestamp reads "<version> <RFC3339 timestamp> ...". The nil value
// "-" and a non-RFC3339 field both mean "no timestamp".
func parseRFC5424Timestamp(message string) (time.Time, bool) {
	version, rest, ok := strings.Cut(message, " ")
	if !ok || version == "" {
		return time.Time{}, false
	}
	for _, r := range version {
		if r < '0' || r > '9' {
			return time.Time{}, false
		}
	}
	field, _, _ := strings.Cut(rest, " ")
	if field == "" || field == "-" {
		return time.Time{}, false
	}
	ts, err := time.Parse(time.RFC3339Nano, field)
	if err != nil {
		return time.Time{}, false
	}
	return ts, true
}

// parseRFC3164Timestamp reads "MMM _D hh:mm:ss", the 15-character header RFC 3164
// puts after the PRI. The format carries no year and no zone, so the current
// year and the local zone are assumed.
func parseRFC3164Timestamp(message string) (time.Time, bool) {
	const header = len("Jan _2 15:04:05")
	if len(message) < header {
		return time.Time{}, false
	}
	ts, err := time.Parse("Jan _2 15:04:05", message[:header])
	if err != nil {
		return time.Time{}, false
	}
	now := time.Now()
	return time.Date(now.Year(), ts.Month(), ts.Day(), ts.Hour(), ts.Minute(), ts.Second(), 0, now.Location()), true
}

func ensureMeta(record *streamlet.Record) {
	if record.Meta == nil {
		record.Meta = make(map[string]string)
	}
}

func ExampleParse() {
	record, _ := Parse([]byte("<34>Oct 11 22:14:15 host app: hello"))
	fmt.Println(record.Meta["pri"])
	// Output: 34
}
