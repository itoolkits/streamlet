package udp

import (
	"context"
	"errors"
	"fmt"
	"net"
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
}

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

func NewSink(name string, cfg *SinkConfig) streamlet.Sink {
	if cfg == nil {
		cfg = &SinkConfig{}
	}
	encode := cfg.Encode
	if encode == nil {
		encode = func(record streamlet.Record) ([]byte, error) {
			return fmt.Append(nil, record.Value), nil
		}
	}
	addr := resolveAddr(cfg.Addr, cfg.Port)
	return streamlet.NewSink(name, func(ctx context.Context, record streamlet.Record) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		data, err := encode(record)
		if err != nil {
			return err
		}
		udpAddr, err := net.ResolveUDPAddr("udp", addr)
		if err != nil {
			return err
		}
		conn, err := net.DialUDP("udp", nil, udpAddr)
		if err != nil {
			return err
		}
		defer conn.Close()
		_, err = conn.Write(data)
		return err
	})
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
