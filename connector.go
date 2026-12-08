package streamlet

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"time"
)

type RecordEncoder func(Record) ([]byte, error)

type RecordDecoder func([]byte) (Record, error)

func ChannelSource(name string, ch <-chan Record) Source {
	return NewSource(name, func(ctx context.Context, emit func(Record) error) error {
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case record, ok := <-ch:
				if !ok {
					return nil
				}
				if err := emit(record); err != nil {
					return err
				}
			}
		}
	})
}

func SliceSource[T any](name string, values []T, key func(T) string) Source {
	return NewSource(name, func(ctx context.Context, emit func(Record) error) error {
		for _, value := range values {
			if err := emit(Data(key(value), value)); err != nil {
				return err
			}
		}
		return nil
	})
}

func WriterSink(name string, w io.Writer, encode RecordEncoder) Sink {
	return NewSink(name, func(ctx context.Context, record Record) error {
		if encode == nil {
			return fmt.Errorf("writer sink %q missing encoder", name)
		}
		data, err := encode(record)
		if err != nil {
			return err
		}
		_, err = w.Write(append(data, '\n'))
		return err
	})
}

func FileSink(name string, file *os.File, encode RecordEncoder) Sink {
	return WriterSink(name, file, encode)
}

func TCPSource(name string, conn net.Conn, decode RecordDecoder) Source {
	return NewSource(name, func(ctx context.Context, emit func(Record) error) error {
		defer conn.Close()
		// scanner.Scan blocks inside Read, which nothing but closing the
		// connection can interrupt: without this a cancelled pipeline had to wait
		// for the peer to hang up.
		stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
		defer stop()
		scanner := bufio.NewScanner(conn)
		for scanner.Scan() {
			record, err := decode(scanner.Bytes())
			if err != nil {
				return err
			}
			if err := emit(record); err != nil {
				return err
			}
		}
		if err := scanner.Err(); err != nil {
			// The close that unblocked the read is this cancellation, not a
			// connection failure.
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		return nil
	})
}

func TickerSource(name string, interval time.Duration, fn func(time.Time) Record) Source {
	return NewSource(name, func(ctx context.Context, emit func(Record) error) error {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case ts := <-ticker.C:
				record := fn(ts)
				if err := emit(record); err != nil {
					return err
				}
			}
		}
	})
}
