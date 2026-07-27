package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/dashboard"
	"github.com/itoolkits/streamlet/state"
)

func main() {
	builder := streamlet.NewBuilder("demo-stream")
	source := streamlet.NewSource("source", func(ctx context.Context, emit func(streamlet.Record) error) error {
		for i := 1; i <= 5; i++ {
			if err := emit(streamlet.Data("demo", i)); err != nil {
				return err
			}
			if i == 3 {
				if err := emit(streamlet.Watermark(time.Unix(int64(i), 0))); err != nil {
					return err
				}
			}
		}
		return emit(streamlet.Barrier("demo-checkpoint"))
	})

	stream := streamlet.FromSource[int](builder, "source", source, streamlet.WithQueueSize(16))
	stream = streamlet.Map(stream, "double", func(ctx context.Context, value int) (int, error) {
		return value * 2, nil
	}, streamlet.WithQueueSize(16))
	stream.Sink("sink", streamlet.NewSink("sink", func(ctx context.Context, record streamlet.Record) error {
		fmt.Printf("sink: kind=%s key=%s value=%v ts=%s\n", record.Kind, record.Key, record.Value, record.Timestamp.Format(time.RFC3339))
		return nil
	}), streamlet.WithQueueSize(16))

	job, err := builder.Build()
	if err != nil {
		log.Fatal(err)
	}
	runtime := streamlet.NewRuntime(job, streamlet.WithStateStore(state.NewMemoryStore()))
	handler := dashboard.New(runtime)
	go func() {
		log.Println("dashboard listening on http://127.0.0.1:8080")
		if err := http.ListenAndServe("127.0.0.1:8080", handler); err != nil {
			log.Println(err)
		}
	}()

	if err := runtime.Run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
