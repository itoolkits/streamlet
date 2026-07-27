package main

import (
	"context"
	"fmt"
	"log"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/state"
)

func main() {
	store := state.NewMemoryStore()
	source := streamlet.NewSource("input", func(ctx context.Context, emit func(streamlet.Record) error) error {
		if err := emit(streamlet.DataAt("account-1", 100, time.Unix(1, 0))); err != nil {
			return err
		}
		return emit(streamlet.Barrier("after-first-batch"))
	})

	job := streamlet.NewJob("checkpoint-example").
		AddSource("input", source).
		AddSink("discard", streamlet.NewDiscardSink("discard")).
		Connect("input", "discard")

	runtime := streamlet.NewRuntime(job, streamlet.WithStateStore(store))
	if err := runtime.Run(context.Background()); err != nil {
		log.Fatal(err)
	}

	checkpoint, err := runtime.LoadCheckpoint(context.Background(), "after-first-batch")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("loaded checkpoint for job %q with %d nodes\n", checkpoint.Job.Name, len(checkpoint.Job.Nodes))
}
