package syslog

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

type SourceConfig struct {
	Network    string
	Addr       string
	BufferSize int
	Decode     func([]byte) (streamlet.Record, error)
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
	return streamlet.NewSource(name, func(ctx context.Context, emit func(streamlet.Record) error) error {
		listener, err := net.ListenPacket(network, addr)
		if err != nil {
			if strings.HasPrefix(network, "tcp") {
				return runSyslogTCP(ctx, network, addr, decode, emit)
			}
			return err
		}
		defer listener.Close()

		bufSize := cfg.BufferSize
		if bufSize <= 0 {
			bufSize = 64 * 1024
		}
		buf := make([]byte, bufSize)
		for {
			if err := listener.SetDeadline(time.Now().Add(250 * time.Millisecond)); err != nil {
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
				return err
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

func runSyslogTCP(ctx context.Context, network, addr string, decode func([]byte) (streamlet.Record, error), emit func(streamlet.Record) error) error {
	listener, err := net.Listen(network, addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	for {
		if tcpl, ok := listener.(*net.TCPListener); ok {
			_ = tcpl.SetDeadline(time.Now().Add(250 * time.Millisecond))
		}
		conn, err := listener.Accept()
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
		go func(c net.Conn) {
			defer c.Close()
			scanner := bufio.NewScanner(c)
			for scanner.Scan() {
				record, err := decode(scanner.Bytes())
				if err != nil {
					return
				}
				ensureMeta(&record)
				record.Meta["transport"] = network
				record.Meta["remote_addr"] = c.RemoteAddr().String()
				if record.Timestamp.IsZero() {
					record.Timestamp = time.Now()
				}
				_ = emit(record)
			}
		}(conn)
	}
}

func Parse(data []byte) (streamlet.Record, error) {
	message := strings.TrimSpace(string(data))
	record := streamlet.Data("", message)
	if strings.HasPrefix(message, "<") {
		if end := strings.IndexByte(message, '>'); end > 1 {
			pri := message[1:end]
			record.Meta = map[string]string{"pri": pri}
			message = strings.TrimSpace(message[end+1:])
			record.Value = message
		}
	}
	if record.Meta == nil {
		record.Meta = make(map[string]string)
	}
	record.Meta["connector"] = "syslog"
	return record, nil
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
