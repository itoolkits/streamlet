package udp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

type SourceConfig struct {
	Addr       string
	Port       int
	BufferSize int
	PacketSize int
	Decode     func([]byte) (streamlet.Record, error)
}

type SinkConfig struct {
	Addr   string
	Port   int
	Encode func(streamlet.Record) ([]byte, error)
	// DialRetryBackoff is how long the sink waits before dialing again after a
	// failed dial. A resolve or dial failure used to be cached for the lifetime
	// of the sink, so one transient DNS hiccup disabled it permanently.
	// <=0 uses DefaultDialRetryBackoff.
	DialRetryBackoff time.Duration
}

// DefaultDialRetryBackoff is how long a failed dial is remembered before the
// sink tries again.
const DefaultDialRetryBackoff = time.Second

func NewSource(name string, cfg *SourceConfig) streamlet.Source {
	if cfg == nil {
		cfg = &SourceConfig{}
	}
	decode := cfg.Decode
	if decode == nil {
		decode = func(data []byte) (streamlet.Record, error) {
			return streamlet.Data("", string(data)), nil
		}
	}
	addr := resolveAddr(cfg.Addr, cfg.Port)
	return streamlet.NewSource(name, func(ctx context.Context, emit func(streamlet.Record) error) error {
		udpAddr, err := net.ResolveUDPAddr("udp", addr)
		if err != nil {
			return err
		}
		conn, err := net.ListenUDP("udp", udpAddr)
		if err != nil {
			return err
		}
		defer conn.Close()

		bufSize := cfg.PacketSize
		if bufSize <= 0 {
			bufSize = 64 * 1024
		}
		buf := make([]byte, bufSize)
		for {
			if err := conn.SetReadDeadline(time.Now().Add(250 * time.Millisecond)); err != nil {
				return err
			}
			n, remote, err := conn.ReadFromUDP(buf)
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
				return err
			}
			if record.Meta == nil {
				record.Meta = make(map[string]string)
			}
			record.Meta["remote_addr"] = remote.String()
			record.Meta["transport"] = "udp"
			if record.Timestamp.IsZero() {
				record.Timestamp = time.Now()
			}
			if err := emit(record); err != nil {
				return err
			}
		}
	})
}

// Sink writes one datagram per record over a single reused socket. The first
// Consume resolves the address and dials; every later one is a bare Write.
type Sink struct {
	name   string
	addr   string
	encode func(streamlet.Record) ([]byte, error)

	mu      sync.Mutex
	conn    *net.UDPConn
	dialErr error
	// nextDial is when a failed dial may be retried. A successful conn is cached
	// for the lifetime of the sink; only the failure gets an expiry.
	nextDial time.Time
	backoff  time.Duration
	closed   bool
}

// Seams for the tests: neither a resolve failure nor a dial failure can be
// provoked reliably through the real network stack.
var (
	resolveUDPAddr = net.ResolveUDPAddr
	dialUDP        = net.DialUDP
)

func NewSink(name string, cfg *SinkConfig) *Sink {
	if cfg == nil {
		cfg = &SinkConfig{}
	}
	encode := cfg.Encode
	if encode == nil {
		encode = defaultEncode
	}
	backoff := cfg.DialRetryBackoff
	if backoff <= 0 {
		backoff = DefaultDialRetryBackoff
	}
	return &Sink{name: name, addr: resolveAddr(cfg.Addr, cfg.Port), encode: encode, backoff: backoff}
}

// defaultEncode writes bytes as bytes. fmt.Append on a []byte produced its Go
// literal ("[1 2 3]"), which is not what any receiver of a datagram wants.
func defaultEncode(record streamlet.Record) ([]byte, error) {
	switch value := record.Value.(type) {
	case []byte:
		return value, nil
	case string:
		return []byte(value), nil
	default:
		return fmt.Append(nil, record.Value), nil
	}
}

func (s *Sink) Name() string { return s.name }

func (s *Sink) Consume(ctx context.Context, record streamlet.Record) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	data, err := s.encode(record)
	if err != nil {
		return err
	}
	conn, err := s.dial()
	if err != nil {
		return err
	}
	_, err = conn.Write(data)
	return err
}

// Close implements streamlet.Closer. A sink that never sent anything never
// dialed, so this is a no-op rather than an error.
func (s *Sink) Close(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.conn == nil {
		return nil
	}
	conn := s.conn
	s.conn = nil
	return conn.Close()
}

// dial resolves and connects once. Doing it per record cost a resolve, a socket,
// a connect and a close on every datagram — four syscalls to send one. A failed
// dial is remembered only until nextDial, so the sink recovers on its own.
func (s *Sink) dial() (*net.UDPConn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, net.ErrClosed
	}
	if s.conn != nil {
		return s.conn, nil
	}
	if s.dialErr != nil && time.Now().Before(s.nextDial) {
		return nil, s.dialErr
	}
	udpAddr, err := resolveUDPAddr("udp", s.addr)
	if err != nil {
		s.dialErr, s.nextDial = err, time.Now().Add(s.backoff)
		return nil, err
	}
	conn, err := dialUDP("udp", nil, udpAddr)
	if err != nil {
		s.dialErr, s.nextDial = err, time.Now().Add(s.backoff)
		return nil, err
	}
	s.conn, s.dialErr = conn, nil
	return conn, nil
}

func resolveAddr(addr string, port int) string {
	if addr != "" {
		return addr
	}
	if port <= 0 {
		return "127.0.0.1:0"
	}
	return fmt.Sprintf("127.0.0.1:%d", port)
}
