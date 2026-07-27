package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

func main() {
	if err := channelExample(); err != nil {
		log.Fatal(err)
	}
	if err := writerExample(); err != nil {
		log.Fatal(err)
	}
	if err := tickerExample(); err != nil {
		log.Fatal(err)
	}
}

func channelExample() error {
	input := make(chan streamlet.Record, 2)
	input <- streamlet.Data("a", "from channel")
	input <- streamlet.Data("b", "also from channel")
	close(input)

	job := streamlet.NewJob("channel-connector").
		AddSource("channel", streamlet.ChannelSource("channel", input)).
		AddSink("print", streamlet.NewSink("print", func(ctx context.Context, record streamlet.Record) error {
			fmt.Printf("channel: %s=%v\n", record.Key, record.Value)
			return nil
		})).
		Connect("channel", "print")
	return streamlet.NewRuntime(job).Run(context.Background())
}

func writerExample() error {
	var out bytes.Buffer
	job := streamlet.NewJob("slice-writer").
		AddSource("slice", streamlet.SliceSource("slice", []string{"one", "two"}, func(v string) string { return v })).
		AddSink("writer", streamlet.WriterSink("writer", &out, func(record streamlet.Record) ([]byte, error) {
			return fmt.Appendf(nil, "%s:%v", record.Key, record.Value), nil
		})).
		Connect("slice", "writer")
	if err := streamlet.NewRuntime(job).Run(context.Background()); err != nil {
		return err
	}
	fmt.Print(out.String())
	return nil
}

func tickerExample() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	seen := 0
	job := streamlet.NewJob("ticker").
		AddSource("ticks", streamlet.TickerSource("ticks", time.Millisecond, func(now time.Time) streamlet.Record {
			return streamlet.Data(now.Format("15:04:05.000"), "tick")
		})).
		AddSink("stop-after-two", streamlet.NewSink("stop-after-two", func(ctx context.Context, record streamlet.Record) error {
			fmt.Printf("ticker: %s\n", record.Key)
			seen++
			if seen == 2 {
				cancel()
			}
			return nil
		})).
		Connect("ticks", "stop-after-two")
	err := streamlet.NewRuntime(job).Run(ctx)
	if err != nil && err != context.Canceled {
		return err
	}
	return nil
}
