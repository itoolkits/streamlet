package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	tail "github.com/itoolkits/streamlet/connectors/tail"
)

func main() {
	dir, err := os.MkdirTemp("", "streamlet-tail-example-")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	path := filepath.Join(dir, "app.log")
	if err := os.WriteFile(path, []byte("boot\n"), 0o600); err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	records := make(chan streamlet.Record, 8)
	errs := make(chan error, 1)
	source := tail.NewSource("tail", &tail.SourceConfig{Paths: []string{path}, Follow: true, PollInterval: 20 * time.Millisecond})
	go func() {
		errs <- source.Run(ctx, func(record streamlet.Record) error {
			records <- record
			return nil
		})
	}()

	printNext(records, "initial")

	rotated := filepath.Join(dir, "app.log.1")
	if err := os.Rename(path, rotated); err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("after rename\n"), 0o600); err != nil {
		log.Fatal(err)
	}
	printNext(records, "rename/recreate")

	if err := os.Remove(path); err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("after delete\n"), 0o600); err != nil {
		log.Fatal(err)
	}
	printNext(records, "delete/recreate")

	cancel()
	if err := <-errs; err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func printNext(records <-chan streamlet.Record, label string) {
	select {
	case record := <-records:
		line := record.Value.(tail.Line)
		fmt.Printf("%s: %s\n", label, line.Line)
	case <-time.After(time.Second):
		log.Fatalf("timed out waiting for %s line", label)
	}
}
